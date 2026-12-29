"""The expression language of the semantic catalog, MVP subset (spec section 7; format spec, "The
expression language").

An expression is a nested list ``[operator, argument...]``: the neutral tree stored in an Expression
record's ``ast`` and evaluated the same way in every language.  This module gives:

* :func:`check_ast`, the static check of a tree (shape and arity of every node; ``root`` and
  ``cell`` origins only in queries);
* :func:`evaluate`, the normative evaluation on one element, which reads cells, roots and catalogued
  defaults through a :class:`Reader`;
* :func:`to_planner`, the translation of a simple predicate into the planner's
  :class:`~proto_db.query.terms.Term` / ``And`` / ``Or`` / ``Not`` so that indexes answer it;
* :func:`dependencies`, the attribute and role names an expression reads from its own element;
* :func:`parse`, the Python text form (R277), parsed by a hand-written tokenizer and
  recursive-descent parser whose grammar is the subset's, not Python's.

Comparisons call :func:`proto_db.query.terms.compare`, the code :meth:`Term.matches` runs, so an
indexed answer and a scanned one cannot diverge (D28, preflight F14).  An absent value is the
stored own attribute, then the catalogued default, else ``MISSING``; never a language's ``None``
(preflight F15).  A predicate on a field with a catalogued default is never given to the planner,
because an index sees ``MISSING`` where evaluation sees the default (preflight F16).

Absent, unknown and no value (spec section 12, D83)
    ``MISSING`` is absent: nothing is stored (``is_missing``).  ``UNKNOWN`` (exists, not known) and ``NO_VALUE``
    (known not to exist) are opt-in values a writer stores in a field that declares ``unknown_allowed``; they are
    read as themselves (``is_unknown``, ``has_no_value``).  The language stays two-valued at the boolean level,
    as it is for ``MISSING``: every comparison with either is false (``!=`` included, and between two of them),
    ``in`` holds for neither, and a logic operand that is either counts as false, so ``not`` of such a comparison
    is true; a tree that must tell them apart says so with ``is_unknown`` and ``has_no_value``.  Arithmetic
    propagates them: an operand ``UNKNOWN`` gives ``UNKNOWN``; otherwise an operand ``NO_VALUE`` gives
    ``NO_VALUE`` (both win over ``MISSING``; an operand of a wrong kind is refused whatever the other is).
    ``sum``, ``min``, ``max`` and ``avg`` skip both, as they skip ``MISSING``; ``count`` counts members.  Every
    ``UNKNOWN`` term an aggregate skips is counted (:func:`counting_skipped`), so a query answer says how many
    unknown values its figure does not cover; a skipped ``NO_VALUE`` is not counted, since the figure over the
    values that exist is exact.

An evaluation error names an operand by its type only, never by its value (:func:`describe_operand`):
a scalar may be a personal value, and a record, a collection or a handle may hold one.  Such an error
also carries that description as its ``semantic_operand``, so a report that withholds the message (the
agent interface) can still name the operand's type.
"""
from __future__ import annotations

import contextlib
import contextvars
import datetime
import keyword
from collections.abc import Collection
from decimal import ROUND_HALF_EVEN, Context, Decimal, DecimalException, Inexact, InvalidOperation, MAX_EMAX, MAX_PREC, MIN_EMIN, \
    Overflow, Rounded, Underflow

from ..collections.base import IndexedCollection
from ..collections.lists import List
from ..collections.sets import Set
from ..core.dbobject import DBObject
from ..errors import ProtoNotSupportedError, ProtoUserError, ProtoValidationError
from ..refusals import refused
from ..indexing.keyspec import _step as _stored_step
from ..query.expressions import And, Expression, Not, Or
from ..query.terms import MIRRORED, Term, compare
from .budget import _BUDGET
from .scopes import EMPTY, in_scope, scope_active
from ..values import MISSING, NO_VALUE, UNKNOWN, MutableObject, canonical, is_atom, is_orderable, order_key, \
    values_equal

__all__ = ["Reader", "checking", "checking_reached", "reached", "charged", "agent_rules", "total_rules", "refusing",
           "counting_skipped", "PREDICATES", "Periods", "reading_periods", "in_period", "instant_of_kind",
           "reading_instant", "period_holds",
           "check_kinds", "check_ast", "evaluate", "to_planner", "dependencies", "parse", "unwrap_entry", "describe_operand",
           "ARITHMETIC", "COMPARISONS", "AGGREGATES", "RESERVED", "DIVISION_PRECISION", "MAX_EXPRESSION_DEPTH"]

#: The arithmetic operators (R264).
ARITHMETIC = frozenset({"+", "-", "*", "/"})
#: The significant digits of a division's result (rounded half-even).
DIVISION_PRECISION = 28
#: The aggregate operators; ``count`` takes no term.
AGGREGATES = frozenset({"sum", "count", "min", "max", "avg"})
#: The comparison operators (D28 semantics).
COMPARISONS = frozenset({"==", "!=", "<", "<=", ">", ">="})
#: The one-operand predicates on what a value is: absent (``MISSING``), ``UNKNOWN`` or ``NO_VALUE`` (D83).
PREDICATES = frozenset({"is_missing", "is_unknown", "has_no_value"})
#: Operators the format reserves and this revision does not specify: a reader that meets one raises
#: ``ProtoNotSupportedError``.  ``valid_at`` was reserved until valid time was specified (D109).
RESERVED = frozenset({"exists", "all", "reach"})
#: The deepest nesting of operator lists an expression may have (the root node is at depth 1).
MAX_EXPRESSION_DEPTH = 128

#: The origins of a ``via``; ``root`` and ``cell`` are valid in queries only (R265).
_QUERY_ORIGINS = frozenset({"root", "cell"})

#: Decimal arithmetic without rounding: ``+``, ``-`` and ``*`` of finite decimals are exact at this
#: precision, and any signal that would lose a digit is trapped.
_EXACT = Context(prec=MAX_PREC, Emax=MAX_EMAX, Emin=MIN_EMIN, traps=[InvalidOperation, Overflow, Inexact, Rounded])
_DECIMAL_OPS = {"+": _EXACT.add, "-": _EXACT.subtract, "*": _EXACT.multiply}
#: Division: the quotient at :data:`DIVISION_PRECISION` digits, rounded half-even (an inexact result is not an error);
#: a quotient outside the range of decimals, too large or too small to keep its digits, is an error (never a silent 0).
_DIVIDE = Context(prec=DIVISION_PRECISION, rounding=ROUND_HALF_EVEN, Emax=MAX_EMAX, Emin=MIN_EMIN,
                  traps=[InvalidOperation, Overflow, Underflow])


# -- reading what the element does not hold ---------------------------------------------------------

class Reader:
    """What evaluation reads beyond the element itself: cells, roots and catalogued defaults.

    The base class has no database: :meth:`cell` and :meth:`root` raise ``ProtoUserError``, so an
    expression that reaches an identity handle without a reader fails loudly, and :meth:`default`
    knows no catalog.  The semantic layer subclasses it over a snapshot or a transaction.
    """

    def cell(self, name: str):
        """The value of the mutable cell ``name`` (a record), or ``None`` when there is no such cell."""
        raise ProtoUserError(f"Evaluating this expression reaches the identity handle {name!r}: pass a reader "
                             f"that reads cells")

    def root(self, name: str):
        """The value of the root ``name``, or ``None`` when there is no such root."""
        raise ProtoUserError(f"Evaluating this expression reads the root {name!r}: pass a reader that reads roots")

    def default(self, element, name: str):
        """The catalogued ``default`` of the field ``name`` of ``element``'s type, or ``MISSING``."""
        return MISSING

    def absent(self, element, name: str):
        """What a path step ``name`` that is not the last reads when the record ``element`` does not hold it:
        ``MISSING`` (the path is missing).  A reader that refuses absent attributes raises instead."""
        return MISSING

    def follow(self, value):
        """The element a role's stored value designates: an identity handle is dereferenced (``MISSING``
        when its cell is absent), a version-bound reference ``{"entity": handle, "version": record}``
        (spec section 6, R260) gives the version, and anything else is the element itself."""
        if isinstance(value, MutableObject):
            found = self.cell(value.name)
            return MISSING if found is None else found
        if isinstance(value, dict) and value.keys() == {"entity", "version"} \
                and isinstance(value["entity"], MutableObject):
            return value["version"]
        return value

    def follow_role(self, holder, step: str, value):
        """The element the stored value ``value`` of the role ``step`` of the record ``holder`` designates: what
        :meth:`follow` gives.  A reader over a catalog follows a role bound by lineage to the member of its target's
        lineage whose period holds at the date read (D111)."""
        return self.follow(value)

    def period(self, element):
        """The period (``validity``, D109: ``{"start", "end", "kind"}``) of the type of the record ``element``, or
        ``None`` when it has none.  The base class knows no catalog: it answers the period the query being run reads
        (:func:`reading_periods`), else ``None``."""
        state = _PERIODS.get()
        return None if state is None else state.periods.get(getattr(type(element), "__type_name__", None))

    def members(self, value):
        """The members a role's stored value holds, not yet followed: the elements of a ``many`` end
        (a List or a Set, in its iteration order), the single target of a ``one`` end, none for an absent
        or nil value.  Each member is a record, an identity handle or a version-bound reference; anything
        else is refused when it is reached (:func:`_identity`)."""
        if value is MISSING or value is None:
            return ()
        if isinstance(value, (List, Set)):
            return value.elements()
        return (value,)


_NO_READER = Reader()

#: The check of every member a traversal reaches, while :func:`checking_reached` holds it (else ``None``).
_REACHED: contextvars.ContextVar = contextvars.ContextVar("proto_db_semantic_reached", default=None)


@contextlib.contextmanager
def checking_reached(check):
    """While the block runs in this context, call ``check(holder, step, member)`` for every member a path or a
    traversal reaches, before anything of the member is read: ``holder`` is the record whose attribute
    ``step`` held it (``None`` for a ``cell`` origin, ``step`` then being the cell's name) and ``member`` the
    record reached (a handle followed, a version-bound reference's version, or a record held inline).  A
    check that raises stops the evaluation.  The agent interface uses it to verify that a member has the type
    its role or its cell declares (:mod:`proto_db.agent.operations`, "Sensitivity")."""
    token = _REACHED.set(check)
    try:
        yield
    finally:
        _REACHED.reset(token)


def checking() -> bool:
    """Whether a check of reached members is held (:func:`checking_reached`) in this context."""
    return _REACHED.get() is not None


def reached(holder, step: str, member) -> None:
    """Report ``member``, reached through ``step`` of ``holder``, to the check :func:`checking_reached` holds, and
    charge it to the evaluation budget of the call (:func:`~proto_db.semantic.budget.evaluation_budget`, D123)."""
    check = _REACHED.get()
    budget = _BUDGET.get()
    if (check is None and budget is None) or member is MISSING:
        return
    if scope_active() is not None and not in_scope(member, "reached"):
        return                              # a member out of scope is never read: never checked, never charged (D118)
    if budget is not None:
        budget.charge()
    if check is not None:
        check(holder, step, member)


def charged(member) -> None:
    """Charge ``member``, reached without a holder to report it to (a root's members, the members a planned query over
    a stored end lists), to the evaluation budget of the call, when there is one and the scope reads it (D123)."""
    budget = _BUDGET.get()
    if budget is not None and member is not MISSING and (scope_active() is None or in_scope(member, "reached")):
        budget.charge()


# -- valid time (D109) -------------------------------------------------------------------------------------------

def instant_of_kind(value, kind: str) -> bool:
    """Whether ``value`` is an instant of the period kind ``kind``: a ``date`` that is not a datetime for ``"date"``,
    a ``datetime`` for ``"datetime"``."""
    if kind == "datetime":
        return isinstance(value, datetime.datetime)
    return isinstance(value, datetime.date) and not isinstance(value, datetime.datetime)


def _absent(value) -> bool:
    return value is MISSING or value is None or value is UNKNOWN or value is NO_VALUE


def period_holds(period, record, instant, owner: str) -> bool:
    """Whether the record ``record`` of the type ``owner``, whose period is ``period`` (``{"start", "end", "kind"}``),
    holds at ``instant``: ``start <= instant < end`` (an absent end is open; a record without a start never holds).
    An instant of another kind than the period's is ``ProtoValidationError``."""
    if not instant_of_kind(instant, period["kind"]):
        error = ProtoValidationError(
            f"The period of {owner!r} is of {period['kind']}s, and the instant it is read at is "
            f"{describe_operand(instant)}: give the instant as a {period['kind']}")
        error.semantic_plain = True
        raise error
    start, end = _stored_step(record, period["start"]), _stored_step(record, period["end"])
    if _absent(start):
        return False
    try:
        return start <= instant and (_absent(end) or instant < end)
    except TypeError:
        error = ProtoValidationError(
            f"The period of {owner!r} and the instant it is read at do not compare (one has a time zone and the other "
            f"has none): give the instant as the period's values are stored")
        error.semantic_plain = True
        raise error from None


class Periods:
    """The record periods a query reads (valid time, D109): ``periods`` maps every type with a period to its
    ``validity``; ``instant`` is the query's ``valid_at`` (``None``: every period is read); ``recomputed`` holds the
    ``(type name, attribute)`` of each maintained aggregate over members with a period, which a query at a date
    computes over the members that hold then instead of reading the stored sum of every period.  ``seen`` collects the
    types with a period whose records the query read with no date, so over every period; ``at_now`` those whose
    records a role bound by lineage resolved at the current date because the query had none (D131)."""

    __slots__ = ("instant", "periods", "recomputed", "seen", "at_now", "_resolved")

    def __init__(self, instant, periods, recomputed=frozenset()):
        self.instant, self.periods, self.recomputed = instant, periods, frozenset(recomputed)
        self.seen: set = set()
        self.at_now: set = set()
        self._resolved: dict = {}       # id -> record of each record a lineage role resolved at now (kept alive)

    def holds(self, record) -> bool:
        """Whether the record ``record`` is read: always, unless its type has a period and the query reads at an
        instant outside it."""
        owner = getattr(type(record), "__type_name__", None)
        period = self.periods.get(owner) if isinstance(owner, str) else None
        if period is None:
            return True
        if self._resolved.get(id(record)) is record:
            return True                 # resolved at the current date by a lineage role: not a read of every period
        self.seen.add(owner)
        return self.instant is None or period_holds(period, record, self.instant, owner)

    def resolved_now(self, record) -> None:
        """Record that a role bound by lineage resolved ``record`` at the current date (the query has no date)."""
        owner = getattr(type(record), "__type_name__", None)
        if isinstance(owner, str) and owner in self.periods:
            self.at_now.add(owner)
            self._resolved[id(record)] = record


#: The periods the query being run in this context reads (:func:`reading_periods`), or ``None``.
_PERIODS: contextvars.ContextVar = contextvars.ContextVar("proto_db_semantic_periods", default=None)


@contextlib.contextmanager
def reading_periods(state: Periods):
    """While the block runs in this context, every member a query reads through a role, a ``via``, an aggregate, a
    root or an extent, and every target a path follows, is kept only when ``state`` holds it (:meth:`Periods.holds`):
    a query at a date (D109).  A cell named as an origin is read as it is."""
    token = _PERIODS.set(state)
    try:
        yield state
    finally:
        _PERIODS.reset(token)


def in_period(record) -> bool:
    """Whether the query being run keeps ``record`` (:func:`reading_periods`); ``True`` outside one."""
    state = _PERIODS.get()
    return True if state is None else state.holds(record)


def resolved_at_now(record) -> None:
    """Tell the query being run, if any, that a role bound by lineage resolved ``record`` at the current date, the
    query having no date (D131: its caveat is ``valid_time_now``, not ``valid_time_unrestricted``)."""
    state = _PERIODS.get()
    if state is not None and state.instant is None:
        state.resolved_now(record)


def reading_instant(default=None):
    """The instant a role bound by lineage is read at (D111): the date of the query being run in this context (its
    ``valid_at``, which a session's date fills when the query gives none), else ``default`` (the session's date, or
    ``None``: now)."""
    state = _PERIODS.get()
    return state.instant if state is not None and state.instant is not None else default


def _recomputed(record, name: str) -> bool:
    """Whether the query being run computes the maintained aggregate ``name`` of ``record`` at its date instead of
    reading its stored value (:class:`Periods`)."""
    if scope_active() is not None and _maintained(record, name):
        return True                         # a scoped read computes every maintained aggregate in its scope (D116)
    state = _PERIODS.get()
    return state is not None and state.instant is not None and \
        (getattr(type(record), "__type_name__", None), name) in state.recomputed


def _target_in_scope(value) -> bool:
    """Whether a stored role value ``value`` (a handle or a version-bound reference; any other value is not a
    reference) designates a record in the scope of the read in progress."""
    view = scope_active()
    if isinstance(value, MutableObject):
        return view.visible_cell(value.name)
    if isinstance(value, dict) and value.keys() == {"entity", "version"} and isinstance(value["entity"], MutableObject):
        return view.holds(value["version"])
    return True


def _maintained(record, name: str) -> bool:
    """Whether ``name`` is a maintained aggregate of ``record``'s type in the catalog of the scoped read in progress."""
    view = scope_active()
    entity = view.model["entities"].get(getattr(type(record), "__type_name__", None)) if view is not None else None
    return entity is not None and any(e["name"] == name and e.get("kind") == "computed_stored"
                                      for e in entity.get("attributes", ()))


#: Whether the agent-query rules hold in this context (:func:`agent_rules`; :func:`total_rules` suspends them).
_AGENT: contextvars.ContextVar = contextvars.ContextVar("proto_db_semantic_agent", default=False)

#: The name of each D28 type rank, as a refusal names an operand's kind (by its rank, never its value).
_RANK_NAMES = ("missing", "nil", "boolean", "number", "text", "bytes", "date", "time", "time with a time zone",
               "datetime", "datetime with a time zone", "duration", "uuid", "tuple", "record", "identity handle",
               "unknown value", "value known not to exist")


@contextlib.contextmanager
def _rules(on: bool):
    token = _AGENT.set(on)
    try:
        yield
    finally:
        _AGENT.reset(token)


def agent_rules():
    """While the block runs in this context, a comparison of the expression the agent wrote follows the
    agent-query rule (spec section 11, R283): when its present operands have different D28 type ranks it raises
    (:func:`check_kinds`) instead of being false.  The agent interface enters it around the evaluation of an
    agent's query; every catalog-declared expression evaluated meanwhile (a computed attribute, an aggregate, a
    maintained key) runs under :func:`total_rules`, so derived fields stay total functions as D28 defines them.
    (Whether a ``root`` or ``cell`` origin exists is checked on the agent's tree before evaluation, by the agent
    interface.)

    A context variable is copied into a thread started while it is set (``sys.flags.thread_inherit_context``),
    and that thread would keep the rules after the block: no thread is started inside an agent query today, and
    code that starts one lazily there must pass it a fresh ``contextvars.Context()``."""
    return _rules(True)


def total_rules():
    """While the block runs, D28 holds unchanged even inside :func:`agent_rules`: the evaluation of a
    catalog-declared expression (constraints, derived fields, aggregates and keys are total functions)."""
    return _rules(False)


def refusing() -> bool:
    """Whether the agent-query rules (:func:`agent_rules`) hold in this context."""
    return _AGENT.get()


def check_kinds(op: str, left, right) -> None:
    """Under :func:`agent_rules`, refuse the comparison ``left op right`` when both operands are present (neither
    MISSING nor nil), orderable, and of different D28 type ranks: D28 makes it false for every value, so an
    agent would read a plausible empty answer.  The message names the operator and the two kinds only, and is
    marked ``semantic_plain`` so the agent boundary (:func:`proto_db.semantic.entities.scrubbed`) reports it as
    it is.  A MISSING or nil operand, an operand no rank orders (a list, a map, NaN, a version-bound reference)
    and every comparison outside the rules keep D28's semantics; an ``UNKNOWN`` or ``NO_VALUE`` operand makes the
    comparison false (D83), never a refusal."""
    if not _AGENT.get() or left is MISSING or right is MISSING or left is None or right is None \
            or left is UNKNOWN or right is UNKNOWN or left is NO_VALUE or right is NO_VALUE:
        return
    if not (is_orderable(left) and is_orderable(right)):
        return
    lrank, rrank = order_key(left)[0], order_key(right)[0]
    if lrank != rrank:
        error = ProtoValidationError(
            f"Operator {op!r} compares a {_RANK_NAMES[lrank]} with a {_RANK_NAMES[rrank]}: values of different kinds "
            f"are never equal or ordered, so an agent query refuses the comparison instead of answering it as false")
        refused(error, "query.wrong_kind")
        error.semantic_plain = True
        raise error


# -- the static check -------------------------------------------------------------------------------

def _is_node(node) -> bool:
    return isinstance(node, list) and bool(node) and isinstance(node[0], str)


def _name(value, what: str, op: str) -> str:
    if not isinstance(value, str) or not value:
        raise ProtoValidationError(f"Operator {op!r} needs {what} as a non-empty str, not {value!r}")
    return value


def _arity(op: str, args: list, low: int, high: int | None) -> None:
    if len(args) < low or (high is not None and len(args) > high):
        wanted = (f"{low}" if high == low else f"{low} or {high}" if high == low + 1 else
                  f"at least {low}" if high is None else f"{low} to {high}")
        raise ProtoValidationError(f"Operator {op!r} takes {wanted} operand(s), not {len(args)}")


def _check_origin(origin, in_query: bool) -> None:
    if not _is_node(origin):
        raise ProtoValidationError(f"A 'via' origin is ['self'], ['root', name] or ['cell', name], not {origin!r}")
    op = origin[0]
    if op == "self":
        _arity(op, origin[1:], 0, 0)
    elif op in _QUERY_ORIGINS:
        _check_query_origin(origin, in_query)
    else:
        raise ProtoValidationError(f"A 'via' origin is ['self'], ['root', name] or ['cell', name], not {op!r}")


def _check_query_origin(node, in_query: bool) -> None:
    op = node[0]
    _arity(op, node[1:], 1, 1)
    _name(node[1], "a name", op)
    if not in_query:
        raise ProtoValidationError(f"The origin {op!r} is valid in queries only")


def _too_deep() -> ProtoValidationError:
    return ProtoValidationError(f"The expression nests deeper than MAX_EXPRESSION_DEPTH ({MAX_EXPRESSION_DEPTH}) "
                                f"operator lists")


def _children(node, in_query: bool) -> list:
    """Check one node's operator and arity (not its operands' own shape) and return the operand
    expressions to check next."""
    if not _is_node(node):
        raise ProtoValidationError(f"An expression is a non-empty list [operator, argument...] whose operator is "
                                   f"a str, not {node!r}")
    op, args = node[0], node[1:]
    if op == "const":
        _arity(op, args, 1, 1)
        canonical(args[0])
        return []
    if op == "attr":
        _arity(op, args, 1, None)
        for step in args:
            _name(step, "every path step", op)
        return []
    if op in ARITHMETIC or op in COMPARISONS or op == "in":
        _arity(op, args, 2, 2)
        return args
    if op in PREDICATES or op == "valid_at":
        _arity(op, args, 1, 1)
        return args
    if op in ("and", "or"):
        _arity(op, args, 1, None)
        return args
    if op == "not":
        _arity(op, args, 1, 1)
        return args
    if op in AGGREGATES:
        if op == "count":
            _arity(op, args, 1, 2)
        else:
            _arity(op, args, 2, 3)
        over = args[0]
        if isinstance(over, str):
            _name(over, "a role name, a via expression or a root as 'over'", op)
            return list(args[1:])
        if _is_node(over) and over[0] in ("via", "root"):
            return list(args)
        raise ProtoValidationError(f"Operator {op!r} needs a role name, a via expression or a root as 'over', "
                                   f"not {over!r}")
    if op == "via":
        _arity(op, args, 2, None)
        _check_origin(args[0], in_query)
        for role in args[1:]:
            _name(role, "every role", op)
        return []
    if op == "root":
        _check_query_origin(node, in_query)
        return []
    if op in ("self", "cell"):
        raise ProtoValidationError(f"{op!r} is valid only as the origin of a 'via'")
    if op in RESERVED:
        raise ProtoNotSupportedError(f"Operator {op!r} is reserved by the format and not specified by this revision")
    raise ProtoValidationError(f"Operator {op!r} is not in the expression language")


def check_ast(ast, *, in_query: bool = False) -> None:
    """Check that ``ast`` is a tree of the expression language (spec section 7).

    Every node is checked for its operator and arity; a ``const`` must hold a canonical value, names
    must be non-empty strings, and no node is deeper than :data:`MAX_EXPRESSION_DEPTH` (the root node
    is at depth 1, an operand one deeper than its operator; a ``via`` origin is part of its ``via``).
    ``root`` (an origin, or a bare root) and ``cell`` (an origin) are refused unless ``in_query``.
    ``ProtoValidationError`` names the offending operator; a reserved operator (``exists``,
    ``all``, ...) raises ``ProtoNotSupportedError``.  Kinds of values (a float in arithmetic, a non-boolean
    in logic) are checked by :func:`evaluate`, where the values are known.
    """
    stack = [(ast, 1)]
    while stack:
        node, depth = stack.pop()
        if depth > MAX_EXPRESSION_DEPTH:
            raise _too_deep()
        stack.extend((child, depth + 1) for child in _children(node, in_query))


# -- evaluation -------------------------------------------------------------------------------------

def evaluate(ast, element, *, reader: Reader | None = None):
    """Evaluate ``ast`` with ``element`` as the current element.

    Returns a canonical value, ``MISSING``, or a tuple of members (for ``via``).  ``reader`` reads
    cells (dereferencing identity handles), roots and catalogued defaults; without one, reaching a
    handle or a root raises ``ProtoUserError`` and no field has a default.  An invalid tree raises
    as :func:`check_ast` does, at the node evaluation reaches: nodes it does not reach (after an
    ``or`` that is already true) are not checked, so a reader checks a whole tree with
    :func:`check_ast` before evaluating it (as the catalog verification and ``check_query`` do).
    ``root`` and ``cell`` origins are evaluated (whether a tree may use them is :func:`check_ast`'s
    decision).
    """
    reader = _NO_READER if reader is None else reader
    return _eval(ast, reader.follow(element), reader, 1)


def _eval(node, element, reader: Reader, depth: int):
    """Evaluate ``node`` at ``depth``.  The recursion takes at most two Python frames per level (this
    function, and the generator of ``and``/``or``), so a tree within :data:`MAX_EXPRESSION_DEPTH`
    needs at most ``2 * MAX_EXPRESSION_DEPTH`` frames, well within Python's default limit of 1000."""
    if depth > MAX_EXPRESSION_DEPTH:
        raise _too_deep()
    operands = _children(node, True)
    op, below = node[0], depth + 1
    if op == "const":
        return canonical(node[1])
    if op == "attr":
        return _read_path(element, node[1:], reader)
    if op in ARITHMETIC:
        return _arithmetic(op, _eval(operands[0], element, reader, below), _eval(operands[1], element, reader, below))
    if op in COMPARISONS:
        left, right = _eval(operands[0], element, reader, below), _eval(operands[1], element, reader, below)
        check_kinds(op, left, right)
        return compare(left, op, right)
    if op == "and":
        return all(_truth(op, _eval(operand, element, reader, below)) for operand in operands)
    if op == "or":
        return any(_truth(op, _eval(operand, element, reader, below)) for operand in operands)
    if op == "not":
        return not _truth(op, _eval(operands[0], element, reader, below))
    if op in PREDICATES:
        return _eval(operands[0], element, reader, below) is _PREDICATE_VALUES[op]
    if op == "valid_at":
        return _valid_at(element, _eval(operands[0], element, reader, below), reader)
    if op == "in":
        return _contains(_eval(operands[0], element, reader, below), _eval(operands[1], element, reader, below))
    if op in ("via", "root"):
        return _members_of(node, element, reader)
    return _aggregate(op, node[1:], element, reader, depth)


def _valid_at(element, instant, reader: Reader) -> bool:
    """``["valid_at", instant]``: whether the period of the record ``element`` holds at ``instant`` (D109)."""
    period = reader.period(element) if is_atom(element) else None
    if period is None:
        raise _operand_error(f"Operator 'valid_at' reads the period of the record, and {describe_operand(element)} "
                             f"has no period (its type declares no __validity__)", element)
    return period_holds(period, element, instant, getattr(type(element), "__type_name__", None))


#: The value each predicate tests for.
_PREDICATE_VALUES = {"is_missing": MISSING, "is_unknown": UNKNOWN, "has_no_value": NO_VALUE}


def _read_path(element, steps, reader: Reader):
    """``["attr", step...]``: every step but the last follows a ``one`` role; the last reads the stored
    own attribute, then the catalogued default, else MISSING (preflight F15)."""
    value = element
    for step in steps[:-1]:
        stored = _stored_step(value, step)
        if stored is MISSING and is_atom(value):
            stored = reader.absent(value, step)
        holder, value = value, reader.follow_role(value, step, stored)
        if value is MISSING:
            return MISSING
        reached(holder, step, value)
        if not in_period(value):
            return MISSING                  # a target that does not hold at the query's date (D109)
        if not in_scope(value, "path"):
            return MISSING                  # a target out of the caller's scope reads as absent (D116)
    found = _stored_step(value, steps[-1])
    if found is not MISSING and _recomputed(value, steps[-1]):
        found = MISSING                     # a maintained aggregate over periods: computed at the date (D109)
    elif found is not MISSING and scope_active() is not None and not _target_in_scope(found):
        return MISSING                      # a reference into another slice reads as absent (D116)
    return reader.default(value, steps[-1]) if found is MISSING and is_atom(value) else found


def describe_operand(value) -> str:
    """How an error message names ``value``: by its type, never by its value or its contents (a scalar may
    be a personal value, and a record's ``repr`` shows every field): ``a missing value``, ``None``, ``an
    identity handle``, ``a version-bound reference``, ``an unknown value``, ``a value known not to exist``, ``a record of type T`` (its type name), ``a collection
    (T)`` (its Python type), else the article and the Python type (``a str``, ``an int``, ``a Decimal``)."""
    if value is MISSING:
        return "a missing value"
    if value is UNKNOWN:
        return "an unknown value"
    if value is NO_VALUE:
        return "a value known not to exist"
    if value is None:
        return "None"
    if isinstance(value, MutableObject):
        return "an identity handle"
    if isinstance(value, dict) and value.keys() == {"entity", "version"}:
        return "a version-bound reference"
    name = type(value).__name__
    if isinstance(value, IndexedCollection) or \
            (isinstance(value, Collection) and not is_atom(value) and not isinstance(value, (str, bytes))):
        return f"a collection ({name})"
    if is_atom(value):
        type_name = getattr(type(value), "__type_name__", None)
        return f"a record of type {type_name if isinstance(type_name, str) else name}"
    return f"{'an' if name[:1].lower() in 'aeiou' else 'a'} {name}"


def _operand_error(message: str, value) -> ProtoValidationError:
    """A ``ProtoValidationError`` with ``message`` (which names ``value`` by :func:`describe_operand`) that
    carries that description as ``semantic_operand``."""
    error = ProtoValidationError(message)
    error.semantic_operand = describe_operand(value)
    return error


def _number(op: str, value):
    if value is MISSING or value is UNKNOWN or value is NO_VALUE \
            or (type(value) is not bool and isinstance(value, int)):
        return value
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise _operand_error(f"Operator {op!r} needs a finite decimal, not an infinite or NaN one", value)
        return value
    raise _operand_error(f"Operator {op!r} takes int and decimal operands only, not {describe_operand(value)}", value)


def _divide(left, right):
    """``left / right`` for two present numbers: the decimal quotient at :data:`DIVISION_PRECISION` digits,
    rounded half-even (an int divided by an int gives a decimal); a zero divisor raises, naming no value."""
    if right == 0:
        raise ProtoValidationError("division by zero in '/'")
    try:
        return _DIVIDE.divide(Decimal(left), Decimal(right))
    except DecimalException as e:
        raise ProtoValidationError("Operator '/' cannot give its result: it is outside the range of decimals") from e


def _arithmetic(op: str, left, right):
    """``+``, ``-``, ``*`` or ``/`` (R264): ``+``, ``-`` and ``*`` are exact over int and decimal, ``/`` is the
    decimal quotient of :func:`_divide`; an ``UNKNOWN`` operand gives ``UNKNOWN``, else a ``NO_VALUE`` one gives
    ``NO_VALUE`` (D83), else MISSING in gives MISSING.  An operand of any other kind raises even when the other is
    MISSING, UNKNOWN or NO_VALUE, so a wrong kind is never masked."""
    left, right = _number(op, left), _number(op, right)
    if left is UNKNOWN or right is UNKNOWN:
        return UNKNOWN
    if left is NO_VALUE or right is NO_VALUE:
        return NO_VALUE
    if left is MISSING or right is MISSING:
        return MISSING
    if op == "/":
        return _divide(left, right)
    if isinstance(left, int) and isinstance(right, int):
        return left + right if op == "+" else left - right if op == "-" else left * right
    try:
        return _DECIMAL_OPS[op](Decimal(left), Decimal(right))
    except DecimalException as e:
        raise ProtoValidationError(f"Operator {op!r} cannot give its result exactly: it needs more digits than "
                                   f"exact decimal arithmetic keeps") from e


def _contains(value, collection) -> bool:
    """``["in", a, b]``: whether some item of the list or tuple ``b`` equals ``a`` (:func:`values_equal`); a
    MISSING, UNKNOWN or NO_VALUE ``a`` is in nothing (D83).  Any other ``b`` (MISSING included) raises."""
    if not isinstance(collection, (list, tuple)):
        raise _operand_error(f"Operator 'in' needs a list or a tuple as its second operand, not "
                             f"{describe_operand(collection)}", collection)
    if value is MISSING or value is UNKNOWN or value is NO_VALUE:
        return False
    return any(values_equal(value, item) for item in collection)


def _truth(op: str, value, what: str = "an operand") -> bool:
    """A logic operand of ``op``: a boolean, or MISSING, UNKNOWN or NO_VALUE, each of which counts as false (D83)."""
    if value is True or value is False:
        return value
    if value is MISSING or value is UNKNOWN or value is NO_VALUE:
        return False
    raise _operand_error(f"Operator {op!r} needs a boolean as {what}, not {describe_operand(value)}", value)


def _identity(member):
    """What makes two reached members one member of a set (I2): an identity handle by its cell name, a
    version-bound reference by its entity's cell name and its version's oid, a record by its oid.  A
    role holds nothing else: any other value is refused."""
    if isinstance(member, MutableObject):
        return "handle", member.name
    if isinstance(member, dict) and member.keys() == {"entity", "version"} \
            and isinstance(member["entity"], MutableObject) and is_atom(member["version"]):
        return "version", member["entity"].name, member["version"].oid
    if is_atom(member):
        return "record", member.oid
    raise _operand_error(f"A role holds records, identity handles or version-bound references, "
                         f"not {describe_operand(member)}", member)


def _reach(raws, found: list, seen: dict, reader: Reader, holder=None, step=None) -> None:
    """Append to ``found`` each member of ``raws`` not yet ``seen``, followed; a handle whose cell is absent
    contributes nothing.  With a ``holder``, every member (also one already reached from another holder) is
    reported as reached through its ``step`` (:func:`reached`)."""
    for raw in raws:
        key = _identity(raw)
        if key in seen:
            followed = seen[key]
        else:
            followed = seen[key] = reader.follow(raw) if holder is None else reader.follow_role(holder, step, raw)
            if followed is not MISSING and in_period(followed) and in_scope(followed, "aggregate"):
                found.append(followed)
        if holder is not None and followed is not MISSING:
            reached(holder, step, followed)


def _members_of(node, element, reader: Reader) -> tuple:
    """The members a ``via`` or a bare ``root`` gives: from the origin, through each role in turn, the set
    reached, in first-reached order (each member of the previous hop in its order, then its end's
    collection in that collection's order), each member once."""
    origin, roles = (node, ()) if node[0] == "root" else (node[1], node[2:])
    kind, current, current_origin = origin[0], [], None
    if kind == "self":
        current = [element]
    elif kind == "cell":
        found = reader.cell(origin[1])
        if found is not None and not in_scope(found, "aggregate"):
            found = None                    # an origin out of the caller's scope reads as absent (D116)
        current = [] if found is None else [found]
        current_origin = found
        if found is not None:
            reached(None, origin[1], found)
    else:
        _reach(reader.members(reader.root(origin[1])), current, {}, reader)
    view = scope_active()
    for role in roles:
        hop, seen = [], {}
        for member in current:
            stored = _stored_step(member, role)
            if view is not None and isinstance(stored, (List, Set)):
                # In a scoped read, the caller's bucket of the per-end index when it serves the end (D150).
                stored, _ = view.end_slice(member, role, stored, origin[1] if kind == "cell" and member is
                                           current_origin else None)
                stored = None if stored is EMPTY else stored
            _reach(map(unwrap_entry, reader.members(stored)), hop, seen, reader, member, role)
        current = hop
    return tuple(current)


def unwrap_entry(raw):
    """The member an element of a role's collection stands for (format spec, "Traversal"): an **entry
    record** -- a record of the plain record type ``proto_db.core.dbobject.DBObject``, without parents,
    whose fields are ``member`` and optionally ``key``, which a ``many`` end with a maintained key stores
    (spec section 6, R262) -- stands for its ``member``; any other element for itself."""
    if type(raw) is DBObject and not raw._persisted_parents():
        own = raw._own
        if "member" in own and own.keys() <= {"member", "key"}:
            return own["member"]
    return raw


def _aggregate(op: str, args, element, reader: Reader, depth: int):
    """``["sum", over, term, where?]``, ``["count", over, where?]`` and ``["min" | "max" | "avg", over, term,
    where?]``: a sum is a left fold of ``+`` from the int 0 over the contributing terms (so the int 0 over
    none); a member whose term is MISSING contributes nothing; a member for which ``where`` is not true is not
    a member; a term that is UNKNOWN or NO_VALUE contributes nothing either (D83).  ``min`` and ``max`` give the
    least or greatest contributing term by :func:`order_key` (the first of equal ones; under :func:`agent_rules` a comparison across type ranks is refused, :func:`check_kinds`),
    ``avg`` the :func:`_divide` quotient of the sum by the number of contributing terms; with none, each is
    MISSING."""
    over, below = args[0], depth + 1
    if isinstance(over, str):
        members = _members_of(["via", ["self"], over], element, reader)
    else:
        if below > MAX_EXPRESSION_DEPTH:
            raise _too_deep()
        _children(over, True)
        members = _members_of(over, element, reader)
    term, where = (args[1], args[2] if len(args) > 2 else None) if op != "count" else \
        (None, args[1] if len(args) > 1 else None)

    def terms():
        for member in members:
            if where is not None and not _truth(op, _eval(where, member, reader, below), "its where"):
                continue
            yield 1 if term is None else _eval(term, member, reader, below)
    return fold_terms(op, terms(), term)


def fold_terms(op: str, values, term=None):
    """The aggregate ``op`` (``sum``, ``count``, ``min``, ``max`` or ``avg``) of the terms ``values`` (an iterable,
    each a term's value or ``MISSING``), as :func:`_aggregate` folds them; ``count`` counts every value it is
    given.  A value that is ``UNKNOWN`` or ``NO_VALUE`` is skipped (D83); the ``UNKNOWN`` ones skipped are
    counted under the node ``term`` (the aggregate's term in its tree) while :func:`counting_skipped` holds a
    count.  The query engine folds the terms of a group with it."""
    total, count, best, skipped = 0, 0, MISSING, 0
    for value in values:
        if op == "count":
            count += 1
        elif value is UNKNOWN or value is NO_VALUE:
            skipped += value is UNKNOWN
        elif op in ("min", "max"):
            if value is not MISSING:
                _orderable(op, value)
                best = value if best is MISSING else _extreme(op, best, value)
        else:
            value = _number(op, value)
            if value is not MISSING:
                count += 1
                total = _arithmetic("+", total, value)
    if skipped:
        _note_skipped(term, skipped)
    if op == "count":
        return count
    if op == "avg":
        return MISSING if count == 0 else _divide(total, count)
    return best if op in ("min", "max") else total


#: The counts of skipped UNKNOWN terms, by the identity of the term node, while :func:`counting_skipped` holds one.
_SKIPPED: contextvars.ContextVar = contextvars.ContextVar("proto_db_semantic_skipped", default=None)


@contextlib.contextmanager
def counting_skipped():
    """While the block runs in this context, count the ``UNKNOWN`` terms every aggregate skips (D83): the block
    receives a dict from ``id(term node)`` to the number skipped, summed over every member and every evaluation of
    that node.  The query engine maps the nodes of its tree to their slash paths to report them as caveats; a node
    that is not in the tree (a catalog-declared expression evaluated meanwhile) is not reported.  A node object
    used twice in one tree is counted once, under one of its places."""
    counts: dict = {}
    token = _SKIPPED.set(counts)
    try:
        yield counts
    finally:
        _SKIPPED.reset(token)


def _note_skipped(term, skipped: int) -> None:
    counts = _SKIPPED.get()
    if counts is not None and term is not None:
        counts[id(term)] = counts.get(id(term), 0) + skipped


def _orderable(op: str, value) -> None:
    """Refuse a ``min`` or ``max`` term that has no order key (a list, a map, NaN), whatever the member count."""
    if not is_orderable(value):
        raise _operand_error(f"Operator {op!r} needs terms that have an order, not {describe_operand(value)}", value)


def _extreme(op: str, best, value):
    """The one of ``best`` and ``value`` that ``min`` or ``max`` keeps: ``value`` only when it orders strictly
    before (``min``) or after (``max``) ``best``, so the first of equal terms stays."""
    check_kinds(op, best, value)
    low, high = order_key(value), order_key(best)
    return value if (low < high if op == "min" else low > high) else best


# -- translation to the planner ---------------------------------------------------------------------

def to_planner(ast, *, defaults: Collection[str] = ()) -> Expression | None:
    """The planner expression equivalent to ``ast``, or ``None`` when it must run as a residual.

    ``[cmp, ["attr", name], ["const", v]]`` (or mirrored) becomes ``Term(name, cmp, v)``, and
    ``and``/``or``/``not`` of such become ``And``/``Or``/``Not``; anything else (two attributes, a
    path, arithmetic, an operand no index orders) is ``None``.  ``defaults`` names the fields that
    declare a catalogued default: a predicate on one is ``None``, because an index sees MISSING where
    evaluation sees the default (preflight F16).  The tree is checked first (:func:`check_ast`, as in a
    query).
    """
    check_ast(ast, in_query=True)
    defaulted = frozenset(defaults)
    return _translate(ast, defaulted)


def _single_attr(node) -> str | None:
    if node[0] == "attr" and len(node) == 2 and "." not in node[1] and not node[1].startswith("@"):
        return node[1]
    return None


def _translate(node, defaulted: frozenset) -> Expression | None:
    op = node[0]
    if op in COMPARISONS:
        left, right = node[1], node[2]
        if right[0] == "const" and _single_attr(left):
            name, value = _single_attr(left), right[1]
        elif left[0] == "const" and _single_attr(right):
            name, value, op = _single_attr(right), left[1], MIRRORED[op]
        else:
            return None
        if name in defaulted:
            return None
        try:
            return Term(name, op, value)
        except ProtoValidationError:        # MISSING, or an operand no index orders: a residual
            return None
    if op in ("and", "or"):
        parts = [_translate(operand, defaulted) for operand in node[1:]]
        if any(part is None for part in parts):
            return None
        if len(parts) == 1:
            return parts[0]
        return And(*parts) if op == "and" else Or(*parts)
    if op == "not":
        inner = _translate(node[1], defaulted)
        return None if inner is None else Not(inner)
    return None


# -- dependencies -----------------------------------------------------------------------------------

def dependencies(ast) -> frozenset:
    """The attribute and role names ``ast`` reads from its own element: the first step of every
    ``attr``, the ``over`` role of an aggregate and the first role of a ``via`` from ``self``.  What
    an aggregate's ``term`` and ``where`` read belongs to its members, not to this element; a ``via``
    from a root or a cell reads nothing of it."""
    check_ast(ast, in_query=True)
    names: set = set()
    stack = [ast]
    while stack:
        node = stack.pop()
        op = node[0]
        if op == "attr":
            names.add(node[1])
        elif op in AGGREGATES:
            over = node[1]
            if isinstance(over, str):
                names.add(over)
            else:
                stack.append(over)
        elif op == "via":
            if node[1][0] == "self":
                names.add(node[2])
        elif op not in ("const", "root"):
            stack.extend(node[1:])
    return frozenset(names)


# -- the text form (R277) ---------------------------------------------------------------------------

_COMPARISON_TOKENS = ("==", "!=", "<=", ">=", "<", ">")
_WORD_OPERATORS = frozenset({"and", "or", "not"})
_ESCAPES = {"\\": "\\", "'": "'", '"': '"'}


def _is_digit(ch: str) -> bool:
    """An ASCII digit: the text form's numbers are written with ``0`` to ``9`` only."""
    return "0" <= ch <= "9"


def _refuse(column: int, message: str):
    raise ProtoValidationError(f"Expression text, column {column}: {message}")


def _tokens(text: str):
    """Yield ``(kind, value, column)`` tokens lazily, so that the first construct outside the subset is
    the one reported.  Kinds: ``name``, ``int``, ``decimal``, ``str``, ``op`` and finally ``end``."""
    i, n = 0, len(text)
    while i < n:
        ch, column = text[i], i + 1
        if ch.isspace():
            i += 1
        elif ch.isalpha() or ch == "_":
            j = i + 1
            while j < n and (text[j].isalnum() or text[j] == "_"):
                j += 1
            word = text[i:j]
            if not word.isidentifier():
                _refuse(column, f"{word!r} is not a name")
            yield "name", word, column
            i = j
        elif _is_digit(ch):
            j = i
            while j < n and _is_digit(text[j]):
                j += 1
            kind = "int"
            if j + 1 < n and text[j] == "." and _is_digit(text[j + 1]):
                j += 1
                while j < n and _is_digit(text[j]):
                    j += 1
                kind = "decimal"
            if j < n and (text[j].isalnum() or text[j] in "_."):
                _refuse(column, "a number is an integer or a decimal (digits, a point, digits); no exponent, "
                                "underscore or suffix")
            literal = text[i:j]
            yield kind, int(literal) if kind == "int" else Decimal(literal), column
            i = j
        elif ch in "'\"":
            j, chars = i + 1, []
            while j < n and text[j] != ch:
                if text[j] == "\\":
                    escaped = text[j + 1] if j + 1 < n else ""
                    if escaped not in _ESCAPES:
                        _refuse(j + 1, "the only escapes are \\\\, \\' and \\\"")
                    chars.append(_ESCAPES[escaped])
                    j += 2
                else:
                    chars.append(text[j])
                    j += 1
            if j >= n:
                _refuse(column, "the string is not terminated")
            yield "str", "".join(chars), column
            i = j + 1
        elif text.startswith(("**", "//"), i):
            _refuse(column, f"{text[i:i + 2]!r} is not in the expression subset")
        elif text.startswith(_COMPARISON_TOKENS[:4], i):
            yield "op", text[i:i + 2], column
            i += 2
        elif ch in "<>+-*/().":
            yield "op", ch, column
            i += 1
        else:
            _refuse(column, f"{ch!r} is not in the expression subset")
    yield "end", None, n + 1


#: Binding power of the operators, lowest first; the prefix ``not`` binds between ``and`` and the comparisons.
_PRECEDENCE = {"or": 1, "and": 2, "not": 3, **{op: 4 for op in _COMPARISON_TOKENS}, "+": 5, "-": 5, "*": 6, "/": 6}
_OPEN = "("


class _Group:
    """A parenthesized operand on the parser's stack: kept apart so that ``(a and b) and c`` is not
    flattened into one ``and``."""

    __slots__ = ("tree",)

    def __init__(self, tree):
        self.tree = tree


def _tree(operand):
    return operand.tree if isinstance(operand, _Group) else operand


class _Parser:
    """An operator-precedence (shunting-yard) parser of the subset's grammar, lowest precedence first::

        or_expr    := and_expr ("or" and_expr)*
        and_expr   := not_expr ("and" not_expr)*
        not_expr   := "not" not_expr | comparison
        comparison := sum [cmp sum]                  (no chained comparison)
        sum        := product (("+" | "-") product)*
        product    := operand (("*" | "/") operand)*
        operand    := "(" or_expr ")" | literal | "-" number | name ("." name)*

    It is iterative (an operand stack and an operator stack), so no text can exhaust Python's
    recursion; parentheses and ``not`` nest at most :data:`MAX_EXPRESSION_DEPTH` deep, and the tree is
    then checked like any other (:func:`check_ast`).
    """

    def __init__(self, text: str):
        self._tokens = _tokens(text)
        self._operands: list = []
        self._operators: list = []      # (operator, column); "(" for an open parenthesis
        self._nesting = 0               # open parentheses and pending 'not's on the operator stack
        self._advance()

    def _advance(self) -> None:
        self.kind, self.value, self.column = next(self._tokens)

    def _is(self, kind: str, value=None) -> bool:
        return self.kind == kind and (value is None or self.value == value)

    def _refuse_here(self, expected: str):
        if self.kind == "name" and keyword.iskeyword(self.value) and self.value not in _WORD_OPERATORS:
            _refuse(self.column, f"{self.value!r} is not in the expression subset")
        found = "the end of the text" if self.kind == "end" else repr(self.value)
        _refuse(self.column, f"expected {expected}, found {found}")

    def _binary(self):
        """The binary operator at the current token, or ``None``."""
        if self.kind == "name":
            if self.value in ("or", "and"):
                return self.value
            if self.value in ("in", "is"):
                self._refuse_here("an operator")
        elif self.kind == "op" and self.value in _PRECEDENCE:
            return self.value
        return None

    def _push(self, op: str) -> None:
        if op in (_OPEN, "not"):
            if self._nesting >= MAX_EXPRESSION_DEPTH:
                _refuse(self.column, f"the text nests deeper than MAX_EXPRESSION_DEPTH ({MAX_EXPRESSION_DEPTH}) "
                                     f"parentheses and 'not's")
            self._nesting += 1
        self._operators.append(op)

    def _reduce(self) -> str:
        """Apply the operator on top of the stack to its operands; return it."""
        op = self._operators.pop()
        if op == "not":
            self._nesting -= 1
            self._operands.append(["not", _tree(self._operands.pop())])
            return op
        right, left = _tree(self._operands.pop()), self._operands.pop()
        if op in ("and", "or") and not isinstance(left, _Group) and left[0] == op:
            left.append(right)              # a and b and c: one node (the chain built at this level)
        else:
            self._operands.append([op, _tree(left), right])
            return op
        self._operands.append(left)
        return op

    def parse(self) -> list:
        while True:
            self._operand()                 # also takes the prefix 'not's and '('s before it
            while self._is("op", ")") and _OPEN in self._operators:
                while self._operators[-1] != _OPEN:
                    self._reduce()
                self._operators.pop()
                self._nesting -= 1
                self._operands.append(_Group(_tree(self._operands.pop())))
                self._advance()
            op = self._binary()
            if op is None:
                break
            precedence, chained = _PRECEDENCE[op], False
            while self._operators and self._operators[-1] != _OPEN \
                    and _PRECEDENCE[self._operators[-1]] >= precedence:
                chained |= self._reduce() in _COMPARISON_TOKENS and op in _COMPARISON_TOKENS
            if chained:
                _refuse(self.column, "chained comparisons are not in the expression subset")
            self._push(op)
            self._advance()
        if not self._is("end"):
            self._refuse_here("')'" if _OPEN in self._operators else "an operator or the end of the text")
        if _OPEN in self._operators:
            self._refuse_here("')'")
        while self._operators:
            self._reduce()
        return _tree(self._operands.pop())

    def _operand(self) -> None:
        """Read the prefix 'not's and '('s, then one operand, onto the stacks."""
        while True:
            if self._is("op", _OPEN):
                self._push(_OPEN)
                self._advance()
            elif self._is("name", "not") and not (self._operators and self._operators[-1] != _OPEN
                                                  and _PRECEDENCE[self._operators[-1]] > _PRECEDENCE["not"]):
                self._push("not")
                self._advance()
            else:
                break
        kind, value, column = self.kind, self.value, self.column
        if kind in ("int", "decimal", "str"):
            self._advance()
            self._operands.append(["const", value])
        elif self._is("op", "-"):
            self._advance()
            if self.kind not in ("int", "decimal"):
                _refuse(column, "a unary '-' applies only to a number")
            self._operands.append(["const", -self.value])
            self._advance()
        elif kind == "name" and not keyword.iskeyword(value):
            steps = [value]
            self._advance()
            while self._is("op", "."):
                dot = self.column
                self._advance()
                if self.kind != "name" or keyword.iskeyword(self.value):
                    _refuse(dot, "a dotted path needs a name after '.'")
                steps.append(self.value)
                self._advance()
            if self._is("op", _OPEN):
                _refuse(self.column, "function calls are not in the expression subset")
            self._operands.append(["attr", *steps])
        else:
            self._refuse_here("an operand")


def parse(text: str) -> list:
    """Parse the Python text form of an expression (R277) into its tree.

    The subset: names and dotted paths (``attr``), literals (``'text'`` or ``"text"`` with the escapes
    ``\\\\``, ``\\'`` and ``\\"``; integers; decimals ``digits.digits``, exact; a ``-`` before a
    number), ``+ - * /``, the six comparisons (not chained), ``and``/``or``/``not`` and parentheses.
    Anything else -- ``in``, ``is``, function calls, ``//``, other keywords such as ``None`` -- raises
    ``ProtoValidationError`` naming its column (1-based).  The text is a convenience: the tree is the
    normative form, and it is what is stored.
    """
    if not isinstance(text, str):
        raise ProtoValidationError(f"An expression text is a str, not {type(text).__name__}")
    tree = _Parser(text).parse()
    try:
        check_ast(tree)
    except ProtoValidationError as e:
        raise ProtoValidationError(f"Expression text: {e}") from e
    return tree
