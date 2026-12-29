"""Entities and relations through the semantic session (spec sections 6, 7 and 10; ruling R260, R262, R272;
Task 6 of the semantic-model plan).

The semantic session (:mod:`proto_db.semantic.session`) delegates its operations here.  Each operation reads
and writes cells of its transaction at once, under the precondition model (D73; the intents mode was removed
before release, R53): every cell it reads records its value as a precondition (``Transaction.get_mutable``),
every cell it changes is written with ``Transaction.set_mutable``, which records one too; the unit is the
cell.  A session over a ``Snapshot`` reads only; its write operations raise
``ProtoUserError`` (preflight F24).

The session gives the operations their store (``_store``), their lock (``_guard``) and the names of the
cells they create (``_new_cell``).

Storage (spec section 6)
    - An entity lives in a mutable cell named ``<type name>#<32 hex digits>`` (R260) whose value is a record
      of its semantic class; the cell's :class:`~proto_db.values.MutableObject` handle is its identity.
    - A ``one`` end (cardinality ``one`` or ``0..1``) is an attribute of the version holding the target's
      handle, or ``{"entity": handle, "version": record}`` for ``binding="version"`` (the product as sold).
      It is absent until first linked and holds nil after an unlink.  A ``one`` end that is linked is never
      overwritten: linking it again is refused ("unlink it first"); an unlink and a link in one transaction
      move it.
    - ``binding="version"`` binds the target's **field version**, current when the operation is applied (the
      transaction's view, validated by the precondition on the target's cell at commit):
      the committed record the transaction read while the target's fields equal it; otherwise the
      transaction's kept record for the target while the fields equal it; otherwise the record in view,
      which becomes the kept record.  The rule reads the fields only, never how they were written (an
      update to the same value keeps the committed record bound; fields back to a kept state bind the
      kept record again).  Writes to the target's own ends and maintained aggregates
      never start a new bound version (each line joining ``Product.order_lines`` would otherwise bind a
      record no commit ever holds), and a later field change does not move an earlier binding.  The
      committed record of a target that holds the inverse end can never be bound: it holds the binder, and
      immutable records hold no cycle.
    - A relationship atom is created by ``relate`` with every one of its roles: an atom never changes, so a
      participant it lacks could never be added.
    - A record of a type with a period (``validity``, D109) stores its bounds in two fields of the period's kind; a
      change in the world to an identified atom is :meth:`Operations.supersede` (its end set, a successor related
      with the same roles from that instant), a correction an ``update``.
    - **Lineage** (D111): ``supersede`` also records that the successor succeeds the atom.  The cell record of the
      successor holds its predecessors under the key ``~predecessors``, the atom's its successors under
      ``~successors``, each a tuple of cell handles (:data:`PREDECESSORS`, :data:`SUCCESSORS`; a key that holds
      ``~`` is never a declared name).  They are system data of the record, not elements of the type: no other
      operation writes them (``unrelate`` of the last member of a lineage takes it out of its predecessors'
      successors), every rewrite of the record keeps them, and a record never superseded stores neither.  A ``one``
      end bound by ``lineage`` stores the handle it was given, as one bound by identity; reading it follows the
      links to the member whose period holds at the date read (:func:`resolve_lineage`): the session's
      ``valid_at`` or a query's, else now.
    - An atom of an **identified** relationship (``__identified__ = True``, D108) lives in a cell of its own, named
      ``<type name>#<32 hex digits>`` as an entity's, and every end that holds it holds the cell's handle (or the
      ``{member, key}`` entry with the handle as member, for an end with a maintained key).  It has the identity of
      an entity: ``update`` rewrites its cell (its fields only: a role would move it between ends, so ``unrelate``
      and ``relate`` change one), it carries notes, it is read as of any version, a role of another relationship may
      target it, and a row reading it names its cell.  ``unrelate`` removes the handle from every end and removes the
      cell (earlier versions keep it); it is refused while an end of the atom holds something.
    - A ``many`` end (``many`` or ``1..*``) is an attribute holding a ``List`` (``ordered``) or a ``Set`` of
      its members: the handles of the entities, or the relationship atoms themselves.  It is absent until
      its first link, then keeps its collection (empty after the last unlink); it never holds nil.  A relationship atom
      lives once: every end that holds it references the same atom (one oid).
    - ``index_by`` (R262) is declared on the end that holds the collection or on its inverse ``one`` end (a
      relationship's ``Role``): a path of one member attribute is ``RangeIndex(f"by_{path}", path)`` on the
      collection (whose members must then be records: an index reads stored attributes, never through a
      handle).  A path ``role.attribute`` through an identity role of the member is a **maintained key**: the
      collection holds entry records ``{member, key}`` (plain ``DBObject``\\ s, format 4) indexed by
      ``RangeIndex("by_role_attribute", "key")``, and every change of the keyed attribute, or of the member's
      role, re-keys the entries in the same transaction.  Other shapes (a longer path, a path through a
      version-bound role or a non-stored attribute, two maintained keys, a maintained key beside member
      paths, a maintained key with no way back from the member to its collection) raise
      ``ProtoNotSupportedError`` when the end is written.
    - A maintained aggregate (``computed_stored``, R272) is stored in its owner's version, created as the int
      0, and moved by deltas (spec section 10): when a member joins or leaves its ``over`` end, by the
      member's contribution; when a member changes, by the contribution after minus the one before (its
      ``term`` where its ``where`` is true).  It is never recomputed over its collection, with one exception:
      an aggregate a later module added to a type whose entities existed before is absent from their records;
      it reads as computed from the relation's current members, and the first write that moves it stores it,
      seeded by that one computation (spec section 5: attributes are addable).  A change of an
      aggregate is a change of its owner, so it moves the aggregates the owner contributes to, along the
      inverses.  A maintained aggregate over a ``one`` end, or on a relationship (whose atoms never change),
      is ``ProtoNotSupportedError``.

Atomicity
    A transaction is meant for one thread at a time; a misuse from several threads sees each call happen
    entirely before or after each semantic operation.  The transaction's one lock gives that
    (``Transaction.semantic_operation``; "Locks" on ``Transaction``):

    - every write operation (create, update, link, unlink, relate, with the version bindings inside them)
      holds the lock throughout, and checks the transaction is active once it holds it, so an operation
      that waited for a commit or an abort fails before its first step;
    - every read of a session over a transaction (get, navigate, query, and a version's attribute, whose
      roles navigate) holds it for the call, so it sees an operation entirely or not at all; a session over
      a ``Snapshot`` reads an immutable version and takes no lock;
    - iterating :class:`Members` is many calls, not one read: each member's current version is read as the
      iteration reaches it, each read atomic on its own (like iterating any collection another thread
      writes);
    - the transaction's own methods (``get_mutable``, ``set_mutable`` and the others that read or write its
      state) hold the lock for the call, and so do ``commit`` and ``abort``: a commit from another thread
      waits for the operation in progress and publishes all of it, and one made from inside an operation
      on its own thread (a computed attribute, a hook) is refused (``ProtoUserError``).

Constraints (spec section 10; :mod:`proto_db.semantic.constraints`)
    The outermost write operation (a primitive, or an intent with everything it runs) is all
    or nothing in the transaction (``Transaction.semantic_operation``): it checks the enforced invariants of
    the entities whose operands it changed, on the transaction's view, before it returns; a violation
    (``ProtoConstraintError``), like any failure, undoes its writes, and the transaction goes on.  The
    commit checks the cardinality of every entity the operations wrote.

Versions and navigation
    The session gives :class:`Version`\\ s: views over a stored record that navigate.  ``version.record`` is
    the stored ``DBObject``, ``version.entity`` the identity handle (``None`` for a relationship atom), and
    attribute access reads the record (fields, defaults, computed attributes, through the session's
    registry), except that a role navigates: a ``one`` end gives the target's current version (its bound
    version for ``binding="version"``, the member of its lineage that holds at the date read for
    ``binding="lineage"``), a ``many`` end gives :class:`Members` (for a session with a ``valid_at``, only the members
    whose period holds then, when they have one; D111).  ``version["name"]`` reads an
    attribute named like ``entity`` or ``record``.

    An intent of the version's type (``order.add_line``) is a :class:`BoundIntent`: calling it invokes the
    intent through the session (:meth:`Operations.invoke`).  ``version._bound`` marks the version a role binds.

    :class:`Members` is the member view of a ``many`` end (preflight row 44): it yields the members as
    versions, never the entries a maintained-key end stores.  ``members.collection`` is the stored ``List``
    or ``Set`` (``None`` while the end holds nothing), ``members.ordered`` says which.

The query engine (preflight F17, F18)
    :meth:`Operations.query` is the session's single query engine.  The tree is spec section 11's
    ``{"from", "of_type"?, "where"?, "select"?, "aggregate"?, "group_by"?, "order_by"?, "limit"?, "as_of"?,
    "since"?, "valid_at"?}`` (``since``: the version a series started at, D105; ``valid_at``: the instant the query
    reads the world at, D109, whose member reads :func:`~proto_db.semantic.expressions.reading_periods` filters;
    both catalog mode only).  A
    ``from`` is a ``via`` from a cell or a root, a bare root, or a type's extent (``["extent", type name]``, every
    current entity of the type and its subtypes in cell name order, :meth:`Operations._extent`; catalog mode only,
    Task 22e).  When ``from`` ends in a ``many``
    end of one element (``["via", ["cell", name], ..., role]``), the conjuncts of ``where`` that the planner
    can answer exactly go to it over that end's stored collection, so its indexes answer them: over a
    maintained-key end, a conjunct on the key's path is rewritten to ``["attr", "key"]`` over the entries
    before :func:`~proto_db.semantic.expressions.to_planner` (which stays single-name); over an end of
    records, a conjunct on stored fields.  A conjunct on a field with a catalogued default, a computed
    attribute, a path, or over an end of handles runs as a residual on the members.  ``explain`` says which:
    ``{"from", "plan", "indexed", "residual"}``.  With ``members=True`` a query without an aggregate also
    answers ``"members"``: the version each row reads, row by row (the agent interface names each row's
    entity and type with it, :mod:`proto_db.agent.operations`).  With ``selection``, a callable from a member's
    type name to the paths to select for it, a member's row evaluates only those paths (the agent interface
    never evaluates a path it withholds).  An evaluation failure (see :data:`_EVALUATION_FAILURES`) propagates
    with its message, tagged with the part of the query it arose in (``semantic_part``: the ``from``, the
    ``where``, the aggregate or a selected path); :func:`scrubbed` reports it by that part, its kind and its
    operand's type only (the agent interface).  Raw planning (no catalog) reads the kind of every element of
    the collection once, and only when some conjunct could plan (see :meth:`Operations._indexed`).
    A term never reads an attribute that is not there as missing (a sum over it would answer 0): with a
    catalog, a path step the members' type does not declare is refused before anything is read
    (:meth:`Operations._check_declared`), and a row whose type the ``from`` does not tell is checked as it is
    read: by the catalog if its type is catalogued, by what it stores otherwise (:class:`_QueryReader`); over
    stored structure alone, a step a row does not store is refused when it is read (:class:`StoredReader`).  A
    declared attribute a member does not hold is its default or MISSING, as before.
"""
from __future__ import annotations

import base64
import contextlib
import contextvars
import copy
import datetime
import functools
from collections.abc import Mapping
from typing import NamedTuple

from .. import resolution
from ..collections.lists import List
from ..collections.sets import Set
from ..core.atom import Atom
from ..core.dbobject import DBObject
from ..errors import ProtoClosedError, ProtoConstraintError, ProtoCorruptionError, ProtoNotSupportedError, \
    ProtoUserError, ProtoValidationError
from ..refusals import REFUSAL_ATTRIBUTE, refused
from ..indexing.keyspec import _step as _stored_step
from ..indexing.range import RangeIndex
from ..query.expressions import And
from ..query.linq import from_collection
from ..query.terms import Term
from ..values import MISSING, NO_VALUE, UNKNOWN, MutableObject, canonical, is_atom, is_orderable, order_key, \
    values_equal
from . import compose as _compose
from . import constraints as _constraints
from . import scopes as _scopes
from . import rules as _rules
from . import kinds as _kinds
from .classes import IntentContext
from .migrations import check_value_type
from .descriptors import RegistryReader
from .statements import is_catalog_computed
from .expressions import (AGGREGATES, Periods, Reader, counting_skipped, in_period, instant_of_kind, period_holds,
                          reading_instant, resolved_at_now, reading_periods, _arithmetic, check_kinds, charged, checking, reached, refusing, total_rules, _identity, _number, _operand_error, _truth, check_ast, describe_operand, fold_terms,
                          evaluate, to_planner, unwrap_entry)

__all__ = ["Version", "Members", "BoundIntent", "SessionContext", "Operations", "Schema", "StoredReader", "check_query",
           "query_stored", "scrubbed", "is_evaluation_failure", "VALID_AT_WITHOUT_CATALOG"]

#: The end cardinalities that hold one target; the others hold a collection.
_SINGLE = frozenset({"one", "0..1"})
#: The keys of a query tree (spec section 11).
_QUERY_KEYS = frozenset({"from", "of_type", "where", "select", "aggregate", "group_by", "order_by", "limit", "as_of",
                         "since", "valid_at"})


#: The refusal of a ``since`` where no catalog is read (raw mode, the stored structure alone): a definition lives in
#: the catalog, so there is nothing to compare (D105).
SINCE_WITHOUT_CATALOG = ("A query's 'since' compares the definitions of the model at two versions, and without the "
                         "semantic catalog (raw mode, the stored structure alone) there are no definitions to compare: "
                         "query without 'since'")


#: The refusal of a ``valid_at`` where no catalog is read (raw mode): the periods of the records are declared by the
#: catalog (D109).
VALID_AT_WITHOUT_CATALOG = ("A query's 'valid_at' reads the records whose period holds at that instant, and without "
                            "the semantic catalog (raw mode, the stored structure alone) no type declares a period: "
                            "query without 'valid_at'")


def _invalid(detail: str) -> ProtoValidationError:
    return ProtoValidationError(detail)


#: What evaluating an expression over unexpected values raises: the expression language's own errors, and
#: what a Python-only computed attribute raises over a value it does not expect.  :func:`scrubbed` reports
#: these by their kind only; anything else (a storage or a corruption error, a closed space) propagates.
_EVALUATION_FAILURES = (ProtoValidationError, ProtoNotSupportedError, ProtoUserError, ArithmeticError, TypeError,
                        ValueError, LookupError, AttributeError)

#: The parts of a query an evaluation failure is tagged with (a selected path names itself).
_FROM, _WHERE, _AGGREGATE = "the query's 'from'", "the query's 'where'", "the query's aggregate"
_GROUP, _ORDER = "the query's 'group_by'", "the query's 'order_by'"
#: The operators whose operands a term's declared-attribute check follows (their ``attr`` reads the member);
#: the others (``via``, ``root``, aggregates, constants) read other elements, or nothing.
_CHECKED_OPERATORS = frozenset({"+", "-", "*", "==", "!=", "<", "<=", ">", ">=", "and", "or", "not"})


def _tag(error: BaseException, part: str) -> None:
    """Record on ``error`` the part of the query it arose in, unless a part nearer to it already did."""
    if getattr(error, "semantic_part", None) is None:
        error.semantic_part = part


def _tagged(part: str, run, *args):
    """``run(*args)``; an evaluation failure propagates unchanged, tagged with ``part`` (:func:`_tag`)."""
    try:
        return run(*args)
    except _EVALUATION_FAILURES as error:
        _tag(error, part)
        raise


def _plain(error: ProtoValidationError) -> ProtoValidationError:
    """Mark ``error`` as one whose message holds no stored value (it names only what the query names and a
    type), so :func:`scrubbed` reports it as it is."""
    error.semantic_plain = True
    return error


def _not_stored(element, name: str) -> ProtoValidationError:
    """The refusal of a path step ``name`` that the record ``element`` does not store (raw mode)."""
    return refused(_plain(_invalid(f"The attribute {name!r} is not stored in {describe_operand(element)}")),
                   "query.unknown_attribute", field=name)


def is_evaluation_failure(error: BaseException) -> bool:
    """Whether ``error`` is what evaluating over unexpected values raises (:data:`_EVALUATION_FAILURES`), not a
    storage, corruption or closed-space failure."""
    return isinstance(error, _EVALUATION_FAILURES) and not isinstance(error, ProtoClosedError)


def scrubbed(operation: str, run, *args, log=None):
    """``run(*args)``, reporting an evaluation failure (:func:`is_evaluation_failure`) without any value it may
    hold (the agent interface, :mod:`proto_db.agent.operations`): it becomes a ``ProtoValidationError`` that
    names the part it arose in (the query part the engine tagged, else ``operation``), the failure's kind and,
    when the evaluator named one, the operand's type (:func:`~proto_db.semantic.expressions.describe_operand`),
    never the failure's message.  It is raised outside the handler, so no exception that holds a value is
    chained to it.  A ``LookupError`` or an ``AttributeError`` (likely a programming error) is also logged, with
    the original exception, to ``log`` at WARNING.  Any other failure (a storage or a corruption error, a closed
    space) propagates unchanged."""
    try:
        return run(*args)
    except _EVALUATION_FAILURES as error:
        if not is_evaluation_failure(error):
            raise
        if log is not None and isinstance(error, (LookupError, AttributeError)):
            log.warning("Evaluating %s failed with %s; the agent was told the kind only", operation,
                        type(error).__name__, exc_info=error)
        marked = getattr(error, REFUSAL_ATTRIBUTE, None) or {}
        part = getattr(error, "semantic_part", None)
        operand = getattr(error, "semantic_operand", None)
        kind = type(error).__name__
        plain = str(error) if getattr(error, "semantic_plain", False) else None
    # The code, field, rule and declared hint of a coded failure are model text (D113); its entity and values are not
    # carried over: they may hold stored values.
    marks = {key: marked.get(key) for key in ("field", "rule", "hint")}
    if plain is not None:                   # names only what the query names and a type (see _plain)
        reported = _invalid(f"{part}: {plain}" if isinstance(part, str) else plain)
        if marked.get("code"):
            refused(reported, marked["code"], **marks)
        raise reported
    on = f", on {operand}" if isinstance(operand, str) else ""
    raise refused(_invalid(f"Evaluating {part if isinstance(part, str) else operation} failed ({kind}{on}); the "
                           f"failure's message is not reported, since it may hold a stored value"),
                  marked.get("code") or "evaluation.failed", **marks)


def _kind(element: Mapping) -> str:
    """``role``, or the attribute's ``kind`` (``field``, ``computed``, ``computed_stored``)."""
    return "role" if "target" in element else element.get("kind", "field")


def single_end(element: Mapping) -> bool:
    """Whether the end ``element`` (a role, or a relation item) holds one target, not a collection."""
    return element["cardinality"] in _SINGLE


def many_step_refusal(owner: str, step: str) -> str:
    """The text that refuses an ``attr`` step, not the last, through the many end ``step`` of ``owner``: a path names
    one value, and the members of a many end are reached by a ``via``.  One text for both places that judge it, the
    query's catalog check (:meth:`Operations.check_declared`) and the ``many_step`` diagnostic
    (:mod:`~proto_db.semantic.diagnostics`)."""
    return (f"{owner}.{step} is a many end, so the path does not name one value: use a via over {step!r} "
            f"(and read the attribute of its members)")


def _unset(value) -> bool:
    return value is MISSING or value is None


def _handle_of(value):
    """The identity handle a ``one`` end's stored value designates, or ``None``."""
    if isinstance(value, MutableObject):
        return value
    if isinstance(value, dict) and isinstance(value.get("entity"), MutableObject):
        return value["entity"]
    return None


def _same_value(stored, given) -> bool:
    """Whether the field value ``stored`` (read from an atom) is the value ``given``: the same exact token, as the key
    check compares values (``True`` is not ``1``, ``Decimal("1")`` is not ``1``); absent is none."""
    return stored is not MISSING and _constraints._same(stored, given)


def _atomic(method):
    """Run the write operation ``method`` holding its transaction's lock (see "Atomicity"): the session's
    guard, once its store is known to be writable (a session over a snapshot raises ``ProtoUserError``).  The
    outermost operation of a transaction checks the enforced invariants of the entities it changed before it returns, and is undone
    in the transaction when it raises (see "Constraints")."""
    @functools.wraps(method)
    def run(self, *args, **kwargs):
        self.session._store()
        with self.session._guard() as top:
            result = method(self, *args, **kwargs)
            if top:
                self._check_operation()
            return result
    return run


def _consistent(method):
    """Run the read ``method`` holding the lock of the session's transaction, if the session reads one (a
    snapshot never changes): see "Atomicity"."""
    @functools.wraps(method)
    def run(self, *args, **kwargs):
        if self.session is None:
            return method(self, *args, **kwargs)
        with self.session._guard():
            return method(self, *args, **kwargs)
    return run


# -- the catalog, read for operations ------------------------------------------------------------------------

class _Key(NamedTuple):
    """A maintained key (R262): the member's identity ``role``, the ``attribute`` of its ``target`` type
    read through it, the declared ``path`` and the ``index`` name."""
    role: str
    attribute: str
    path: str
    index: str
    target: str


class _EndIndex:
    """How the ``many`` end ``end`` of ``owner`` stores its members (see "Storage")."""

    __slots__ = ("owner", "end", "member_type", "inverse", "ordered", "indexes", "key", "records", "refusal")

    def __init__(self, schema: "Schema", owner: str, end: str, element: Mapping):
        self.owner, self.end = owner, end
        self.member_type = element["target"]
        self.inverse = element.get("inverse")
        self.ordered = bool(element.get("ordered"))
        self.records = schema.is_relationship(self.member_type) and not schema.identified(self.member_type)
        self.indexes, self.key, self.refusal = [], None, None
        where = f"The end {end!r} of {owner!r}"
        if element.get("binding", "identity") != "identity":
            self.refusal = f"{where} is a many end bound by version; this release binds a one end only"
            return
        inverse = None if self.inverse is None else schema.element(self.member_type, self.inverse)
        paths = list(element.get("index_by", ()))
        if inverse is not None and "target" in inverse and single_end(inverse):
            paths += [p for p in inverse.get("index_by", ()) if p not in paths]
        plain = []
        for path in paths:
            steps = path.split(".")
            name = "by_" + "_".join(steps)
            if len(steps) == 1:
                plain.append((name, schema.key(self.member_type, path)))    # the stored key it files by (D78)
                continue
            role = schema.lookup(self.member_type, steps[0])
            target = None if role is None or "target" not in role else schema.lookup(role["target"], steps[1])
            if len(steps) != 2 or role is None or "target" not in role or not single_end(role) \
                    or role.get("binding", "identity") != "identity" or target is None or _kind(target) != "field":
                self.refusal = (f"{where}: the index path {path!r} is neither a member attribute nor an identity "
                                f"role followed by a stored field of its target")
                return
            if self.key is not None:
                self.refusal = (f"{where} declares two maintained keys ({self.key.path!r}, {path!r}); an entry has "
                                f"one key")
                return
            self.key = _Key(steps[0], steps[1], path, name, role["target"])
        if self.key is not None and plain:
            self.refusal = (f"{where} declares a maintained key ({self.key.path!r}) beside member paths "
                            f"({[p for _, p in plain]}); its entries index the key only")
            return
        if self.key is not None and (inverse is None or schema.element(self.member_type, self.key.role).get(
                "inverse") is None):
            self.refusal = (f"{where} declares the maintained key {self.key.path!r}, and a re-key finds its entries "
                            f"through the inverses of this end and of the member's role {self.key.role!r}, which "
                            f"one of them lacks")
            return
        if plain and not self.records:
            held = "the handles of the identified relationship's atoms" if schema.identified(self.member_type) \
                else "entity handles"
            self.refusal = (f"{where}: the index paths {[p for _, p in plain]} index stored attributes of records, and "
                            f"this end holds {held}")
            return
        self.indexes = [(self.key.index, "key")] if self.key is not None else plain

    @property
    def entries(self) -> bool:
        return self.key is not None

    def check(self) -> None:
        if self.refusal is not None:
            raise ProtoNotSupportedError(self.refusal)


class Schema:
    """The composed catalog of a session, indexed for its operations.  A retired element or type (decision D78) is
    not indexed: the operations refuse it like an undeclared name, and a read of it is refused naming the
    migration.  An alias (a name a rename left) reads the element's current name; a write by an alias writes it
    while the rename is not ``complete`` (``closed``: the ``(type, alias)`` pairs whose rename is complete), and is
    refused after.  A record stores an element under its storage key (:meth:`key`), which a migration may have
    moved off its name; :meth:`moved` maps a name (current or alias) to it."""

    def __init__(self, model: Mapping, closed: frozenset = frozenset(), retired_by: Mapping | None = None):
        self.model = model
        self._retired_by = {} if retired_by is None else retired_by    # (owner, name) -> the op that retired it
        self._elements = {name: {e["name"]: e for e in entity.get("attributes", []) + entity.get("roles", [])
                                 if not e.get("retired")}
                          for name, entity in model["entities"].items()}
        self._aliases = {name: {alias: e["name"] for e in entity.get("attributes", []) + entity.get("roles", [])
                                if not e.get("retired") for alias in e.get("aliases", ())}
                         for name, entity in model["entities"].items()}
        self._retired = {name: {n: e for e in entity.get("attributes", []) + entity.get("roles", []) if e.get("retired")
                                for n in (e["name"], *e.get("aliases", ()))}
                         for name, entity in model["entities"].items()}
        self._moved = {}
        for type_name, entity in model["entities"].items():
            table = {}
            for e in entity.get("attributes", []) + entity.get("roles", []):
                if e.get("retired"):
                    continue
                key = e.get("storage", e["name"])
                for n in (e["name"], *e.get("aliases", ())):
                    if n != key:
                        table[n] = (e["name"], key)
            if table:
                self._moved[type_name] = table
        self._closed = closed
        self._intents = {name: {i["name"]: i for i in entity.get("intents", [])}
                         for name, entity in model["entities"].items()}
        self._subtypes: dict = {}
        self._ends: dict = {}
        self._keyed: dict = {}
        self._computed_kinds: dict = {}
        #: Whether a type of the catalog declares an attribute scope key, whose records the scope index files (D116).
        self.scope_indexed = any(_scopes.attribute_keys(entity) for entity in model["entities"].values())
        #: The ``many`` ends the per-end scope index files (D150): empty in a catalog without scopes (S5).
        self.end_plans = _scopes.end_plans(model)

    def entity(self, type_name: str) -> dict:
        found = self.model["entities"].get(type_name) if isinstance(type_name, str) else None
        if found is None:
            raise _invalid(f"The semantic catalog describes no type {type_name!r}")
        if found.get("retired"):
            raise _invalid(f"The semantic catalog describes no current type {type_name!r}: it is retired")
        return found

    def has(self, type_name) -> bool:
        return isinstance(type_name, str) and not self.model["entities"].get(type_name, {"retired": True}).get(
            "retired", False)

    @property
    def migrated(self) -> bool:
        """Whether a migration moved or retired any name of the catalog."""
        return bool(self._moved) or any(self._retired.values())

    def current_name(self, type_name, name: str) -> str:
        """The current name of the element ``name`` of ``type_name`` (``name`` itself unless it is an alias)."""
        return self._aliases.get(type_name, {}).get(name, name)

    def lookup(self, type_name, name: str):
        """The element ``name`` of ``type_name`` by its current name or an alias; ``None`` when there is none (a
        retired element included)."""
        return self.element(type_name, self.current_name(type_name, name))

    def check_not_retired(self, type_name, name: str, where: str) -> None:
        """Refuse ``name`` when it names a retired element of ``type_name`` (by its name or an alias), naming the
        migration that retired it."""
        element = self._retired.get(type_name, {}).get(name)
        if element is not None:
            owner = element.get("inherited_from", type_name)
            op = self._retired_by.get((owner, element["name"]), "retire")
            raise _invalid(f"{where}: {name!r} of {type_name!r} is retired (the {op!r} migration of "
                           f"{owner}.{element['name']}); a current read or write refuses it, it is not an absent "
                           f"attribute (a snapshot of an earlier version still reads it)")

    def key(self, type_name, name: str) -> str:
        """The storage key of the element ``name`` (by its current name or an alias) of ``type_name``."""
        moved = self._moved.get(type_name)
        found = None if moved is None else moved.get(name)
        return name if found is None else found[1]

    def keys(self, type_name, fields: Mapping) -> dict:
        """``fields`` (current name -> value) keyed by storage key, as a record of ``type_name`` stores them."""
        moved = self._moved.get(type_name)
        if not moved:
            return dict(fields)
        return {self.key(type_name, name): value for name, value in fields.items()}

    def moved(self, type_name, name: str):
        """``(current name, storage key)`` when a record of ``type_name`` stores the element ``name`` (current name
        or alias) under another key than ``name``; ``None`` otherwise.  A retired name is refused
        (:meth:`check_not_retired`): it is not an absent attribute."""
        if type_name in self._retired and name in self._retired[type_name]:
            self.check_not_retired(type_name, name, "read")
        moved = self._moved.get(type_name)
        return None if moved is None else moved.get(name)

    def python_read(self, record, name: str):
        """What Python code inside a semantic operation reads as ``record.name`` when the record does not hold
        ``name`` (the hook :func:`proto_db.resolution.reading_migrated` installs): the value under the element's
        storage key, or the current name's value for an alias; :data:`~proto_db.resolution.UNMOVED` when the name
        is not migrated or the record holds nothing under the key."""
        type_name = getattr(type(record), "__type_name__", None)
        found = self.moved(type_name, name)
        if found is None:
            return resolution.UNMOVED
        current, key = found
        value = _stored_step(record, key)
        if value is not MISSING:
            return value
        return resolution.UNMOVED if current == name else getattr(record, current)

    def written_name(self, type_name, name: str, where: str) -> str:
        """The name a write by ``name`` writes on ``type_name``: the current name of an alias while its rename is not
        complete; ``ProtoValidationError`` for a retired element and for an alias whose rename is complete."""
        self.check_not_retired(type_name, name, where)
        current = self._aliases.get(type_name, {}).get(name)
        if current is None:
            return name
        if any((owner, name) in self._closed for owner in _compose.linearization(self.model, type_name)):
            raise _invalid(f"{where}: {name!r} is an alias of {current!r} of {type_name!r}, and its rename is "
                           f"complete: an alias is read, never written; write {current!r}")
        return current

    def is_relationship(self, type_name: str) -> bool:
        return "roles" in self.model["entities"].get(type_name, {})

    def identified(self, type_name: str) -> bool:
        """Whether ``type_name`` is an identified relationship: its atoms live in cells of their own (D108)."""
        return bool(self.model["entities"].get(type_name, {}).get("identified"))

    def element(self, type_name: str, name: str):
        return self._elements.get(type_name, {}).get(name)

    def elements(self, type_name: str) -> dict:
        return self._elements.get(type_name, {})

    def term_kind(self, type_name, node):
        """The kind of the term ``node`` on an entity of ``type_name``, as the catalog declares it, or ``None``
        (:func:`~proto_db.semantic.kinds.term_kind`)."""
        return _kinds.term_kind(self.model["entities"], type_name, node)

    def computed_kind(self, type_name: str, name: str):
        """The kind of the value of the computed attribute (or aggregate, or defined concept) ``name`` of
        ``type_name``: the kind of its expression, or ``None``.  Memoized: a schema's catalog never changes."""
        key = (type_name, name)
        if key not in self._computed_kinds:
            element = self.element(type_name, name)
            self._computed_kinds[key] = None if element is None or "expression" not in element else \
                _kinds.term_kind(self.model["entities"], type_name, element["expression"]["ast"])
        return self._computed_kinds[key]

    def intent(self, type_name: str, name: str):
        """The composed intent ``name`` of ``type_name``, or ``None``."""
        return self._intents.get(type_name, {}).get(name)

    def subtypes(self, type_name: str) -> frozenset:
        found = self._subtypes.get(type_name)
        if found is None:
            found = self._subtypes[type_name] = _compose.subtypes(self.model, type_name)
        return found

    def is_a(self, type_name: str, supertype: str) -> bool:
        return self.has(supertype) and type_name in self.subtypes(supertype)

    def aggregates_over(self, type_name: str, end: str) -> list:
        """The maintained aggregates of ``type_name`` over its end ``end``: ``(name, tree)`` pairs."""
        return [(e["name"], e["expression"]["ast"]) for e in self.elements(type_name).values()
                if e.get("kind") == "computed_stored" and e["expression"]["ast"][1] == end]

    def has_aggregates_over(self, type_name: str, end: str) -> bool:
        """Whether ``type_name`` or one of its subtypes maintains an aggregate over its end ``end``."""
        return self.has(type_name) and any(self.aggregates_over(sub, end) for sub in self.subtypes(type_name))

    def single_ends(self, type_name: str) -> list:
        """The ``one`` ends of ``type_name`` that have an inverse: where its versions are members."""
        return [e for e in self.elements(type_name).values() if "target" in e and single_end(e) and e.get("inverse")]

    def end_index(self, owner: str, end: str) -> _EndIndex:
        key = (owner, end)
        found = self._ends.get(key)
        if found is None:
            found = self._ends[key] = _EndIndex(self, owner, end, self.element(owner, end))
        return found

    def keyed_ends(self, type_name: str, attribute: str | None = None, role: str | None = None) -> list:
        """The maintained-key ends whose key reads ``attribute`` of an entity of ``type_name`` (the key's
        target), or whose key goes through the role ``role`` of a member of ``type_name``."""
        key = (type_name, attribute, role)
        found = self._keyed.get(key)
        if found is None:
            found = []
            for owner, elements in self._elements.items():
                for element in elements.values():
                    if "target" not in element or single_end(element):
                        continue
                    info = self.end_index(owner, element["name"])
                    if info.refusal is not None or info.key is None:
                        continue
                    if attribute is not None and info.key.attribute == attribute \
                            and self.is_a(type_name, info.key.target) \
                            or role is not None and info.key.role == role and self.is_a(type_name, info.member_type):
                        found.append(info)
            self._keyed[key] = found
        return found

    def plannable(self, type_name: str) -> frozenset:
        """The attribute names of ``type_name`` whose evaluation is their stored value in every subtype: fields
        without a catalogued default, and maintained aggregates (preflight F16).  An element a migration renamed
        or moved (it keeps an alias, or its storage key is not its name) is not plannable: the planner reads a
        stored record by the name the query gives, and a record holds the element under its storage key, or under
        the key it had before the migration while it is not converted (a relationship atom is never rewritten),
        which only evaluation through the conversion reads (D78)."""
        names = None
        for sub in self.subtypes(type_name):
            here = {n for n, e in self.elements(sub).items()
                    if (e.get("kind") == "computed_stored" or _kind(e) == "field" and "default" not in e)
                    and not e.get("aliases") and e.get("storage", n) == n}
            names = here if names is None else names & here
        return frozenset(names or ())


# -- versions -------------------------------------------------------------------------------------------------

class Version:
    """A version of an entity or a relationship atom, as a semantic session gives it (see "Versions and
    navigation" in the module docstring).  Immutable.  The version of an atom of an identified relationship has
    an ``entity``, its cell's handle (D108)."""

    __slots__ = ("_session", "_record", "_entity", "_bound", "_stored")

    def __init__(self, session, record, entity: MutableObject | None = None, bound: bool = False, stored=None):
        object.__setattr__(self, "_session", session)
        object.__setattr__(self, "_record", record)
        object.__setattr__(self, "_entity", entity)
        object.__setattr__(self, "_bound", bound)       # the version a role binds, not the cell's
        # The stored record this version reads (``record`` is its conversion when a migration applies, a new record):
        # what identifies a relationship atom, which has no cell (Task 22c fix round 4).  Private: a public name
        # would shadow a field of that name.
        object.__setattr__(self, "_stored", record if stored is None else stored)

    @property
    def record(self):
        """The stored record (a ``DBObject`` of the type's semantic class)."""
        return self._record

    @property
    def entity(self) -> MutableObject | None:
        """The handle of the entity this is a version of (or of the identified relationship atom, D108); ``None`` for
        an atom of a relationship that is not identified."""
        return self._entity

    @property
    def oid(self):
        """The record's oid."""
        return self._record.oid

    def __getattr__(self, name: str):
        if name.startswith("_"):
            raise AttributeError(name)
        return self._session._operations().attribute(self, name)

    def note(self, name: str, value) -> None:
        """Set the note ``name`` of this version's entity to ``value`` (``None`` removes it): what
        :meth:`SemanticSession.note <proto_db.semantic.session.SemanticSession.note>` does (decision D82).  An
        attribute named ``note`` reads as ``version["note"]``."""
        self._session.note(self._identity("note"), name, value)

    def notes(self) -> dict:
        """The notes of this version's entity in the session's version: what :meth:`SemanticSession.notes
        <proto_db.semantic.session.SemanticSession.notes>` gives.  An attribute named ``notes`` reads as
        ``version["notes"]``."""
        return self._session.notes(self._identity("notes"))

    def _identity(self, where: str) -> MutableObject:
        if self._entity is None:
            raise ProtoValidationError(f"{where}: a relationship atom has no identity, so it carries no notes; name an "
                                       f"entity, or declare the relationship __identified__ = True so that its atoms "
                                       f"live in cells of their own")
        return self._entity

    def __getitem__(self, name: str):
        """The attribute ``name``, also one named like ``entity`` or ``record``."""
        if not isinstance(name, str) or not name or name.startswith("_"):
            raise ProtoValidationError(f"{name!r} is not an attribute name")
        return self._session._operations().attribute(self, name)

    def __setattr__(self, name, value):
        raise ProtoUserError("A version is immutable; change an entity through the semantic session (update, link)")

    def __eq__(self, other):
        if not isinstance(other, Version):
            return NotImplemented
        return self._entity == other._entity and self._record.oid == other._record.oid

    def __hash__(self):
        return hash(("Version", self._entity, self._record.oid))

    def __repr__(self):
        where = self._entity.name if self._entity is not None else type(self._record).__type_name__
        return f"<Version of {where}: {self._record!r}>"


class BoundIntent:
    """An intent of a version the session gave, as attribute access returns it (``order.add_line``): calling
    it binds the arguments to the intent's signature and invokes it through the session
    (:meth:`~proto_db.semantic.SemanticSession.invoke`), which applies it on the transaction's cells.  Called
    while an intent runs, it runs as part of that intent."""

    __slots__ = ("_session", "_version", "_invoker")

    def __init__(self, session, version: Version, invoker):
        self._session = session
        self._version = version
        self._invoker = invoker

    @property
    def name(self) -> str:
        """The intent's name."""
        return self._invoker.name

    def __call__(self, *args, **kwargs):
        from .classes import _arguments
        arguments = _arguments(self._invoker._function, self._version._record, args, kwargs)
        return self._session.invoke(self._version, self.name, **arguments)

    def __repr__(self) -> str:
        return f"<intent {self.name!r} of {self._version!r}>"


class SessionContext(IntentContext):
    """The :class:`~proto_db.semantic.IntentContext` of an intent invoked through a session: ``target`` is the
    target's handle, and the operations are the session's, on the transaction's cells.  The receiver passed to the implementation (``self``, the
    target's stored record) names the target wherever an entity is expected (``order=self``)."""

    def __init__(self, operations: "Operations", target: MutableObject, receiver):
        super().__init__(target)
        self._operations = operations
        self._receiver = receiver

    def _entity(self, value):
        return self.target if value is self._receiver else value

    def _given(self, given: Mapping) -> dict:
        return {name: self._entity(value) for name, value in given.items()}

    def create(self, type_name: str, **fields):
        return self._operations.create(type_name, self._given(fields))

    def get(self, handle):
        return self._operations.get(self._entity(handle))

    def update(self, handle, **changes):
        self._operations.update(self._entity(handle), changes)

    def link(self, source, role: str, target):
        self._operations.link(self._entity(source), role, self._entity(target))

    def unlink(self, source, role: str, target):
        self._operations.link(self._entity(source), role, self._entity(target), add=False)

    def relate(self, type_name: str, **roles_and_fields):
        return self._operations.relate(type_name, self._given(roles_and_fields))

    def unrelate(self, atom, /, **roles_and_fields):
        self._operations.unrelate(atom, self._given(roles_and_fields))


class CallerContext(SessionContext):
    """The :class:`SessionContext` of an intent that runs in its caller's slice (``runs_as="caller"``, the default;
    D149): every read the body makes reads as the scoped ``reads`` (the :class:`Operations` of the caller's session)
    reads.  ``get`` reads a record out of the slice as absent, the versions it gives (and those ``relate`` gives)
    navigate and evaluate in the slice, and the body runs with the slice as the read in progress, so a computed
    attribute it reads on its receiver is computed there.  Its writes are made by ``operations``, the unscoped
    operations of the same transaction, with no read in progress: what a write evaluates (the propagation of maintained
    aggregates, the checks of the operation and of the commit) reads every record, as for an intent that runs with its
    definer's rights (D139).  ``invoke`` applies an intent called on one of its versions as part of this intent."""

    def __init__(self, operations: "Operations", target: MutableObject, receiver, reads: "Operations"):
        super().__init__(operations, target, receiver)
        self.reads = reads

    def get(self, handle):
        return self.reads.get(self._entity(handle))

    def invoke(self, target, name: str, arguments: Mapping):
        """An intent called on a version this context gave, while the intent runs: part of it, in the same slice."""
        with _scopes.reading_scope(None):
            return self._operations.invoke(target, name, arguments, caller=self.reads)

    def create(self, type_name: str, **fields):
        with _scopes.reading_scope(None):
            return super().create(type_name, **fields)

    def update(self, handle, **changes):
        with _scopes.reading_scope(None):
            super().update(handle, **changes)

    def link(self, source, role: str, target):
        with _scopes.reading_scope(None):
            super().link(source, role, target)

    def unlink(self, source, role: str, target):
        with _scopes.reading_scope(None):
            super().unlink(source, role, target)

    def relate(self, type_name: str, **roles_and_fields):
        with _scopes.reading_scope(None):
            found = super().relate(type_name, **roles_and_fields)
        return Version(self.reads.session, found._record, found._entity, found._bound, found._stored)

    def unrelate(self, atom, /, **roles_and_fields):
        with _scopes.reading_scope(None):
            super().unrelate(atom, **roles_and_fields)


def _same_keys(one: Mapping, other: Mapping) -> bool:
    """Whether two ``{dimension: key value}`` of the per-end index (D150) file a member in the same buckets."""
    if one.keys() != other.keys():
        return False
    for dimension, value in one.items():
        theirs = other[dimension]
        if (value is _scopes._UNFILED) != (theirs is _scopes._UNFILED):
            return False
        if value is not _scopes._UNFILED and \
                _scopes.marker_digest(value) != _scopes.marker_digest(theirs):
            return False
    return True


class Members:
    """The members of a ``many`` end, as versions, in the stored collection's order (row 44: a
    maintained-key end yields its members, never its entries).  Navigated by a session with a ``valid_at`` (D111),
    an end whose members have a period gives only those whose period holds then (``holds``, a test of a member's
    record); its length, positions and membership are those of the members it gives."""

    __slots__ = ("_session", "_collection", "_ordered", "_entries", "_holds")

    def __init__(self, session, collection, ordered: bool, entries: bool, holds=None):
        self._session = session
        self._collection = collection
        self._ordered = ordered
        self._entries = entries
        self._holds = holds

    @property
    def collection(self):
        """The stored ``List`` or ``Set`` (for a maintained-key end, of entries); ``None`` while the end
        holds nothing.  It is the stored collection, every period included, also when the members are read at a
        date."""
        return self._collection

    @property
    def ordered(self) -> bool:
        """Whether the end is ordered (a ``List``) or not (a ``Set``)."""
        return self._ordered

    def _raw(self, element):
        return element.member if self._entries else element

    def __len__(self) -> int:
        if self._collection is None:
            return 0
        return self._collection.count if self._holds is None else sum(1 for _ in self)

    def __iter__(self):
        if self._collection is None:
            return
        operations = self._session._operations()
        for element in self._collection.elements():
            found = operations.version_of(self._raw(element))
            if found is not None and (self._holds is None or self._holds(found.record)):
                yield found

    def __getitem__(self, index: int):
        if not self._ordered:
            raise ProtoUserError("The members of an unordered end have no positions")
        if self._collection is None:
            raise IndexError(index)
        if self._holds is not None:
            return list(self)[index]
        return self._session._operations().version_of(self._raw(self._collection.get_at(index)))

    def __contains__(self, item) -> bool:
        raw = item.entity if isinstance(item, Version) and item.entity is not None else \
            item._record if isinstance(item, Version) else item
        try:
            wanted = _identity(raw)
        except ProtoValidationError:
            return False
        if self._collection is None:
            return False
        for element in self._collection.elements():
            if _identity(self._raw(element)) == wanted:
                if self._holds is None:
                    return True
                found = self._session._operations().version_of(self._raw(element))
                return found is not None and self._holds(found.record)
        return False

    def __repr__(self):
        return f"<Members ({'ordered' if self._ordered else 'unordered'}, {len(self)})>"


# -- operations -----------------------------------------------------------------------------------------------

class _SessionReader(RegistryReader):
    """The evaluation reader of a session: cells through its source (so a transaction records the reads),
    roots likewise, defaults through the registry chain (preflight F15)."""

    def root(self, name: str):
        return self._source.get_root_object(name)


#: The defined concepts being evaluated in this context, as ``(id(record), name)``: one that reads itself, directly or
#: through another, is refused instead of recursing without end.
_EVALUATING: contextvars.ContextVar = contextvars.ContextVar("proto_db_semantic_concepts", default=frozenset())


def evaluate_concept(element: Mapping, record, name: str, reader):
    """The value of the defined concept ``element`` (a computed attribute only the catalog declares, a defined concept
    or a data-declared one: :func:`~proto_db.semantic.statements.is_catalog_computed`) named
    ``name`` on ``record``: its expression evaluated with ``record`` as the current element, through ``reader``.
    It is catalog-declared, so the language's total rules apply as for a computed attribute
    (:func:`~proto_db.semantic.expressions.total_rules`).  A concept that reads itself is ``ProtoValidationError``."""
    key = (id(record), name)
    active = _EVALUATING.get()
    if key in active:
        raise _invalid(f"The defined concept {name!r} of {getattr(type(record), '__type_name__', None)!r} reads "
                       f"itself")
    token = _EVALUATING.set(active | {key})
    try:
        with total_rules():
            return evaluate(element["expression"]["ast"], record, reader=reader)
    finally:
        _EVALUATING.reset(token)


class _ConceptReader(_SessionReader):
    """The session's reader over a catalog: a defined concept, which no code declares, is evaluated from its
    expression (:func:`evaluate_concept`); every other default is the registry chain's.  A role bound by lineage is
    followed to the member that holds at the date read (:meth:`follow_role`): the query's, else ``valid_at`` (the
    session's date), else now."""

    def __init__(self, source, schema: "Schema", convert=None, valid_at=None):
        super().__init__(source)
        self._schema = schema
        self._convert = convert         # the session's conversion of a stored record (D78), or None
        self._valid_at = valid_at       # the session's valid-time date (D111), or None

    def cell(self, name: str):
        found = super().cell(name)
        found = found if found is None or self._convert is None else self._convert(found, MutableObject(name))
        view = _scopes.scope_active()
        if view is not None and found is not None:
            view.note(found, name)          # its many ends are served by the per-end index (D150)
        return found

    def follow(self, value):
        found = super().follow(value)
        if self._convert is not None and not isinstance(value, MutableObject) and isinstance(found, DBObject):
            return self._convert(found)     # an atom or a bound version; a handle's cell is converted by cell()
        return found

    def follow_role(self, holder, step: str, value):
        """What :meth:`follow` gives, except through a role bound by lineage (D111): the member of the lineage of the
        cell ``value`` names whose period holds at the date read (:func:`resolve_lineage`), ``MISSING`` when none
        does."""
        if isinstance(value, MutableObject) and is_atom(holder):
            type_name = getattr(type(holder), "__type_name__", None)
            element = self._schema.lookup(type_name, step) if self._schema.has(type_name) else None
            if element is not None and element.get("binding") == "lineage":
                instant = reading_instant(self._valid_at)
                found = resolve_lineage(self, self._schema, value, instant)
                if found is None:
                    return MISSING
                if instant is None:
                    resolved_at_now(found[1])      # read at the current date, not over every period (D131)
                return found[1]
        return self.follow(value)

    def period(self, element):
        """The period (``validity``, D109) the catalog declares for the type of ``element``, or ``None``."""
        type_name = getattr(type(element), "__type_name__", None)
        return self._schema.entity(type_name).get("validity") if self._schema.has(type_name) else None

    def _moved(self, element, name: str):
        """``(value, name)``: the value ``element`` stores for ``name`` under its storage key (an alias or a moved key,
        decision D78) and the element's current name, or ``(MISSING, current name)``; a retired name is refused."""
        found = self._schema.moved(getattr(type(element), "__type_name__", None), name)
        if found is None:
            return MISSING, name
        return _stored_step(element, found[1]), found[0]

    def absent(self, element, name: str):
        found, name = self._moved(element, name)
        if found is not MISSING:
            return found
        return super().absent(element, name)

    def default(self, element, name: str):
        found, name = self._moved(element, name)
        if found is not MISSING:
            return found
        type_name = getattr(type(element), "__type_name__", None)
        declared = self._schema.element(type_name, name)
        if declared is not None and is_catalog_computed(declared):
            found = evaluate_concept(declared, element, name, self)
        else:
            found = super().default(element, name)
        if declared is not None and "expression" in declared:
            # A computed value answers in its expression's kind: a decimal sum over no member is the decimal 0 (D89).
            found = _kinds.in_kind(found, self._schema.computed_kind(type_name, name))
        return found


class CompositionReader(_ConceptReader):
    """The reader of the install audit of an invariant (:func:`proto_db.semantic.migrations.audit_install`): the
    session's reader over ``source`` (a snapshot) and the composition the install would commit (``schema``), whose
    defaults and catalog-expression computed attributes are those of the composition when the snapshot's registry,
    which lacks the modules being installed, declares none.  An invariant over a field the same install adds then
    reads the field's default, as it will after the commit."""

    def default(self, element, name: str):
        found = super().default(element, name)
        if found is not MISSING:
            return found
        declared = self._schema.lookup(getattr(type(element), "__type_name__", None), name)
        if declared is None:
            return MISSING
        if "default" in declared:
            return declared["default"]
        if declared.get("kind") == "computed" and "expression" in declared:
            return evaluate_concept(declared, element, name, self)
        return MISSING


class _QueryReader(_ConceptReader):
    """The session's reader while a catalog-mode query evaluates its terms: a path step a row does not hold is
    never read as missing unless the row's type declares it.  A row of a catalogued type follows the catalog
    (an attribute its type or one of its subtypes declares is its default or MISSING when the row does not hold
    it, as everywhere; an undeclared one is refused); a row of a type the catalog does not describe follows the
    raw rule (what it stores is read, and at a path's last step also what it inherits; anything else is
    refused, an inherited intermediate step with a message that says so).  The planning check
    (:meth:`Operations._check_declared`) refuses what it can before anything is read; this covers rows whose
    type the ``from`` does not tell."""

    def _declared(self, element, name: str) -> bool:
        type_name = getattr(type(element), "__type_name__", None)
        if not self._schema.has(type_name):
            return False
        if all(self._schema.lookup(t, name) is None for t in self._schema.subtypes(type_name)):
            raise _plain(_invalid(f"The type {type_name!r} declares no attribute or role {name!r}"))
        return True             # declared by the type or one of its subtypes, as the planning check reads it

    def default(self, element, name: str):
        if self._declared(element, name):
            return super().default(element, name)
        found = _SessionReader.default(self, element, name)
        if found is MISSING:
            raise _not_stored(element, name)
        return found

    def absent(self, element, name: str):
        if self._declared(element, name):
            return super().absent(element, name)
        if _SessionReader.default(self, element, name) is not MISSING:
            raise _plain(_invalid(f"The path step {name!r} of {describe_operand(element)} is inherited, not stored; "
                                  f"a query reads an inherited value only at the last step of a path"))
        raise _not_stored(element, name)


class StoredReader(Reader):
    """The evaluation reader of a query over stored structure alone (``schema=None``; the agent interface's
    raw mode): cells and roots of the source, no catalogued default, and no reserved root (``__`` names hold
    the database's own structures, catalog included).  A path step naming an attribute the record does not
    store is refused (:func:`_not_stored`), never read as missing: with no catalog, nothing says the attribute
    exists, and a sum over it would answer 0.  A stored ``None`` is a value."""

    def __init__(self, source):
        self._source = source

    def default(self, element, name: str):
        raise _not_stored(element, name)

    def absent(self, element, name: str):
        raise _not_stored(element, name)

    def cell(self, name: str):
        return self._source.get_mutable(name)

    def root(self, name: str):
        if name.startswith("__"):
            raise _invalid(f"The root {name!r} is not available")
        return self._source.get_root_object(name)


# -- lineage (D111) ----------------------------------------------------------------------------------------------------

#: The key under which the cell record of a successor holds its predecessors (a tuple of cell handles; D111).
PREDECESSORS = "~predecessors"
#: The key under which the cell record of a superseded atom holds its successors (a tuple of cell handles; D111).
SUCCESSORS = "~successors"
#: Both lineage keys: system data of a record, never elements of its type.
LINEAGE_KEYS = (PREDECESSORS, SUCCESSORS)


def lineage_links(record, key: str) -> tuple:
    """The handles ``record`` holds under the lineage key ``key`` (:data:`PREDECESSORS` or :data:`SUCCESSORS`), in
    the order they were written; ``()`` when it holds none."""
    found = _stored_step(record, key)
    return () if _unset(found) else tuple(found)


def with_links(record, key: str, links: tuple):
    """A new, unsaved version of ``record`` holding ``links`` under the lineage key ``key``, or not holding the key
    when ``links`` is empty (a record outside every lineage stores neither key)."""
    if links:
        return record.with_(**{key: tuple(links)})
    state = record._state()
    if key not in state:
        return record
    legacy = record._take_legacy(state)
    del state[key]
    new = type(record)._from_state(state, record.context)._carry(legacy)
    parents = record._persisted_parents()
    if parents:
        object.__setattr__(new, "_parents", parents)
    return new


def _bounds(period: Mapping, record) -> tuple:
    """``(start, end)`` of ``record``'s period as stored, each ``None`` when it holds no value."""
    out = []
    for bound in ("start", "end"):
        value = _stored_step(record, period[bound])
        out.append(None if value is MISSING or value is None or value is UNKNOWN or value is NO_VALUE else value)
    return tuple(out)


def _now(period: Mapping, record):
    """The instant "now" for ``record``'s period: today (in UTC) for a period of dates; the current UTC instant for a
    period of datetimes, naive when the record's start is (a naive and an aware datetime do not compare)."""
    now = datetime.datetime.now(datetime.timezone.utc)
    if period["kind"] == "date":
        return now.date()
    start = _bounds(period, record)[0]
    return now.replace(tzinfo=None) if isinstance(start, datetime.datetime) and start.tzinfo is None else now


def resolve_lineage(reader, schema: "Schema", handle: MutableObject, instant=None):
    """``(handle, record)`` of the member of the lineage of ``handle`` whose period holds at ``instant`` (``None``:
    now, :func:`_now`), or ``None`` when no member holds then (a lapsed fact, or a cell that no longer exists).  Cells
    are read through ``reader`` (converted, and through a transaction recorded as reads).  From the cell given, the
    search walks backward through predecessors while the instant is before a member's start, and forward through
    successors while it is at or after a member's end; the periods along a lineage follow one another, as
    ``supersede`` writes them.  More than one member holding at the instant (a lineage that a split made) is
    ``ProtoValidationError`` naming them: a role follows one member, never a silent pick."""
    record = reader.cell(handle.name)
    if record is None:
        return None
    type_name = getattr(type(record), "__type_name__", None)
    period = schema.entity(type_name).get("validity") if schema.has(type_name) else None
    if not period:
        raise _invalid(f"The role bound by lineage designates {handle.name!r}, a {type_name!r}, which has no period; "
                       f"a lineage is read at a date")
    if instant is None:
        instant = _now(period, record)
    holding, seen, frontier = [], {handle.name}, [(handle, record)]
    while frontier:
        following = []
        for member, member_record in frontier:
            owner = getattr(type(member_record), "__type_name__", None)
            if period_holds(period, member_record, instant, owner):
                holding.append((member, member_record))
                continue
            start = _bounds(period, member_record)[0]
            backward = start is not None and instant < start
            for link in lineage_links(member_record, PREDECESSORS if backward else SUCCESSORS):
                if link.name in seen:
                    continue
                seen.add(link.name)
                found = reader.cell(link.name)
                if found is not None:
                    following.append((link, found))
        frontier = following
    if len(holding) > 1:
        names = sorted(member.name for member, _ in holding)
        raise _plain(_invalid(
            f"The lineage of {handle.name!r} has {len(holding)} members whose period holds at "
            f"{_instant_text(instant)}: {names}; a role bound by lineage follows one of them.  Read the lineage "
            f"(SemanticSession.lineage) and name the member meant, or read at another date"))
    return holding[0] if holding else None


def _instant_text(instant) -> str:
    return instant.isoformat() if isinstance(instant, datetime.date) else repr(instant)


class Operations:
    """The operations of one semantic session (see the module docstring); built per call by the session.
    With ``schema=None`` it is the query engine over stored structure alone (:func:`query_stored`)."""

    __slots__ = ("session", "source", "schema", "reader", "scope")

    def __init__(self, session, source, schema: Schema | None, reader: Reader | None = None):
        self.session = session
        self.source = source
        self.schema = schema
        #: The scope rule of the session's principal (D116), or None: an unscoped session reads everything.
        self.scope = None if session is None or schema is None else session._scope_view(schema.model)
        if reader is None:
            reader = _SessionReader(source) if schema is None else \
                _ConceptReader(source, schema, self._convert, self.valid_at)
        self.reader = reader

    @property
    def valid_at(self):
        """The session's valid-time date (D111), or ``None``."""
        return None if self.session is None else self.session.valid_at

    def _convert(self, record, entity: MutableObject | None = None, *, notes: bool = True):
        """``record`` as the migrations of its type describe it (the session's conversion, decision D78); ``entity``
        is its identity, when known.  ``notes`` false for a version a role binds: the notes of that version cannot be
        resolved (its record carries no version, and may never have been a committed value of the cell), so a
        ``promote_note`` does not apply to it, on this path as on the expression path (:meth:`_ConceptReader.follow`,
        which converts a bound version without an identity; D82)."""
        return record if self.session is None else \
            self.session._converted(record, self.schema.model, entity, notes=notes)

    @contextlib.contextmanager
    def reading(self):
        """Resolution and evaluation read with the session's source as the reader (its registry)."""
        token = resolution.set_reader(self.source)
        moved = None if self.schema is None or not self.schema.migrated else \
            resolution.reading_migrated(self.schema.python_read)
        try:
            if self.scope is None:
                yield
            else:
                with _scopes.reading_scope(self.scope):
                    yield
        finally:
            if moved is not None:
                resolution.reset_migrated(moved)
            resolution.reset_reader(token)

    def _hidden(self, record) -> bool:
        """Whether the session's scope hides ``record`` (D116): never for an unscoped session."""
        return self.scope is not None and not self.scope.visible(record)

    # -- cells ------------------------------------------------------------------------------------------

    def handle(self, value, where: str) -> MutableObject:
        """The identity handle of ``value``: a handle, or a version of an entity the session gave."""
        if isinstance(value, MutableObject):
            return value
        if isinstance(value, Version) and value.entity is not None:
            return value.entity
        if isinstance(value, Version):
            raise _invalid(f"{where}: a relationship atom has no identity; name an entity, or declare the relationship "
                           f"__identified__ = True so that its atoms live in cells of their own")
        raise _invalid(f"{where}: an entity is given by its handle (MutableObject) or a version obtained from the "
                       f"session, not {type(value).__name__}")

    def record(self, handle: MutableObject, where: str) -> tuple:
        """``(record, type name)`` of the entity ``handle`` in the source's view (through a
        transaction, the read records the cell's precondition)."""
        record = self.source.get_mutable(handle.name)
        if record is None or self._hidden(record):
            # A record out of the session's scope reads as absent: the same answer as a missing one (D116).
            raise _invalid(f"{where}: the cell {handle.name!r} does not exist")
        type_name = getattr(type(record), "__type_name__", None)
        if not self.schema.has(type_name) or not is_atom(record):
            raise _invalid(f"{where}: the cell {handle.name!r} holds no entity of the semantic catalog "
                           f"({type(record).__name__})")
        return self._convert(record, handle), type_name

    @_consistent
    def version_of(self, raw):
        """The version a stored role value designates: a handle's current version, a bound version, an
        atom; ``None`` for nothing linked or an absent cell.  It holds the transaction's lock (see
        "Atomicity"): a member read of an iteration (:class:`Members`) happens entirely before or after
        another thread's operation."""
        if _unset(raw):
            return None
        if isinstance(raw, MutableObject):
            record = self.source.get_mutable(raw.name)
            return None if record is None or self._hidden(record) else \
                Version(self.session, self._convert(record, raw), raw)
        if isinstance(raw, dict) and isinstance(raw.get("entity"), MutableObject):
            if self._hidden(raw["version"]):
                return None
            return Version(self.session, self._convert(raw["version"], raw["entity"], notes=False), raw["entity"],
                           bound=True)
        if is_atom(raw):
            return None if self._hidden(raw) else Version(self.session, self._convert(raw), None, stored=raw)
        raise _operand_error(f"A role holds records, identity handles or version-bound references, not "
                             f"{describe_operand(raw)}", raw)

    def _write(self, handle: MutableObject, old, new) -> None:
        """Write ``new`` in ``handle``'s cell and move the aggregates ``old`` contributed to."""
        self.session._store().set_mutable(handle.name, new)
        self._index_scope(handle.name, old, new)
        self._propagate(old, new)

    def _index_scope(self, name: str, old, new) -> None:
        """Move the scope index's markers of the record in the cell ``name`` from ``old`` to ``new`` (D116): only in a
        catalog that declares an attribute scope key, so a database without one writes what it wrote before (S5).
        Then the per-end index (:meth:`_index_ends`, D150)."""
        if self.schema is not None and self.schema.scope_indexed:
            _scopes.write_markers(self.session._store(), self.schema.model, name, old, new)
        if self.schema is not None and self.schema.end_plans:
            self._index_ends(name, old, new)

    # -- the per-end scope index (D150) -------------------------------------------------------------------------

    def _read_cell(self, name: str):
        return self.session._store().get_mutable(name)

    def _file_member(self, holder: MutableObject, type_name: str, end: str, info: "_EndIndex", raw, member,
                     element, add: bool) -> None:
        """File (``add``) or unfile the stored ``element`` of the member ``raw`` (whose record is ``member``) in the
        bucket of its key of the end ``end`` of ``holder``, for each dimension of the end's plan."""
        plan = self.schema.end_plans.get((type_name, end))
        if plan is None:
            return
        tr = self.session._store()
        record = member if is_atom(member) else self._read_cell(raw.name) if isinstance(raw, MutableObject) else None
        keys = {} if record is None else _scopes.end_keys(plan, record, self._read_cell)
        for dimension, value in keys.items():
            if value is _scopes._UNFILED:
                continue
            name = _scopes.end_bucket_name(holder.name, end, dimension, value)
            bucket = tr.get_mutable(name)
            if add:
                bucket = self._new_collection(info) if bucket is None else bucket
                bucket = bucket.append_last(element) if info.ordered else bucket.add(element)
                self._put_bucket(name, bucket)
            elif not self._unfile(name, info, raw, element):
                self._unfile_anywhere(holder.name, end, dimension, info, raw)

    def _put_bucket(self, name: str, bucket) -> None:
        tr = self.session._store()
        if bucket is None or not bucket.count:
            if tr.get_mutable(name) is not None:
                tr.remove_mutable(name)
        elif tr.get_mutable(name) is None:
            tr.new_mutable(name, bucket)
        else:
            tr.set_mutable(name, bucket)

    def _unfile(self, name: str, info: "_EndIndex", raw, element=None) -> bool:
        """Remove the member ``raw`` from the bucket cell ``name``; whether it was there."""
        bucket = self.session._store().get_mutable(name)
        if bucket is None:
            return False
        if element is not None and not info.ordered and not info.entries:
            if not bucket.has(element):
                return False
            self._put_bucket(name, bucket.remove(element))
            return True
        found = self._find(bucket, info, raw)
        if found is None:
            return False
        position, stored = found
        self._put_bucket(name, bucket.remove_at(position) if info.ordered else bucket.remove(stored))
        return True

    def _unfile_anywhere(self, holder: str, end: str, dimension: str, info: "_EndIndex", raw) -> None:
        """Remove ``raw`` from whichever bucket of ``dimension`` of the end holds it (a member filed under a key it no
        longer has: never after a semantic write, only after one outside the semantic layer not yet healed)."""
        prefix = f"{_scopes.END_PREFIX}{holder}#{end}#{dimension}#"
        for name in list(_scopes._names_from(self.session._store(), prefix)):
            parsed = _scopes.parse_end_bucket(name)
            if parsed is not None and parsed[:3] == (holder, end, dimension) and self._unfile(name, info, raw):
                return

    def _refile_entry(self, holder: MutableObject, type_name: str, info: "_EndIndex", raw, old, new) -> None:
        """Replace, in the bucket that files ``raw``, its entry ``old`` by ``new`` (a re-keyed maintained key)."""
        plan = self.schema.end_plans.get((type_name, info.end))
        if plan is None:
            return
        record = self._read_cell(raw.name) if isinstance(raw, MutableObject) else raw
        if record is None:
            return
        for dimension, value in _scopes.end_keys(plan, record, self._read_cell).items():
            if value is _scopes._UNFILED:
                continue
            name = _scopes.end_bucket_name(holder.name, info.end, dimension, value)
            bucket = self.session._store().get_mutable(name)
            found = self._find(bucket, info, raw)
            if found is None:
                continue
            position, stored = found
            self._put_bucket(name, bucket.set_at(position, new) if info.ordered else bucket.remove(stored).add(new))

    def _move_filed(self, holder: str, plan, raw, old_keys: dict, new_keys: dict) -> None:
        """Move the member ``raw`` of the end ``plan`` of ``holder`` from the buckets of ``old_keys`` to those of
        ``new_keys``, when it is filed (a member not yet linked is filed when it is)."""
        holder_record = self._read_cell(holder)
        if holder_record is None:
            return
        holder_type = getattr(type(holder_record), "__type_name__", None)
        plan = self.schema.end_plans.get((holder_type, plan.end))
        if plan is None:
            return
        info = self.schema.end_index(holder_type, plan.end)
        tr = self.session._store()
        for dimension, _ in plan.dims:
            before, after = old_keys.get(dimension, _scopes._UNFILED), new_keys.get(dimension, _scopes._UNFILED)
            if before is not _scopes._UNFILED and after is not _scopes._UNFILED and \
                    _scopes.end_bucket_name(holder, plan.end, dimension, before) == \
                    _scopes.end_bucket_name(holder, plan.end, dimension, after):
                continue
            element = None
            if before is not _scopes._UNFILED:
                name = _scopes.end_bucket_name(holder, plan.end, dimension, before)
                bucket = tr.get_mutable(name)
                found = self._find(bucket, info, raw)
                if found is not None:
                    element = found[1]
                    self._put_bucket(name, bucket.remove_at(found[0]) if info.ordered else bucket.remove(found[1]))
            if element is None:
                collection = _stored_step(holder_record, plan.end)
                found = self._find(None if _unset(collection) else collection, info, raw)
                if found is None:
                    continue                # not linked to this holder: nothing filed
                element = found[1]
                self._unfile_anywhere(holder, plan.end, dimension, info, raw)
            if after is _scopes._UNFILED:
                continue
            name = _scopes.end_bucket_name(holder, plan.end, dimension, after)
            if info.ordered:
                self._put_bucket(name, self._ordered_bucket(holder, holder_record, plan, info, dimension, after, raw))
            else:
                bucket = tr.get_mutable(name)
                bucket = self._new_collection(info) if bucket is None else bucket
                self._put_bucket(name, bucket.add(element))

    def _ordered_bucket(self, holder: str, holder_record, plan, info, dimension, value, raw):
        """The bucket of ``value`` of an ordered end once ``element`` (of the member ``raw``) joins it, in the end's
        order: the members it holds and the new one, in the order the end's collection gives them (handles compared,
        no member read)."""
        name = _scopes.end_bucket_name(holder, plan.end, dimension, value)
        bucket = self.session._store().get_mutable(name)
        wanted = {_identity(raw)}
        for stored in _scopes._elements_in(bucket):
            wanted.add(_identity(unwrap_entry(stored)))
        out = self._new_collection(info)
        for stored in _scopes._elements_in(_stored_step(holder_record, plan.end)):
            if _identity(unwrap_entry(stored)) in wanted:
                out = out.append_last(stored)
        return out

    def _index_ends(self, name: str, old, new) -> None:
        """Keep the per-end index when the record in the cell ``name`` changes from ``old`` to ``new`` (D150): as a
        member, it moves between the buckets of the ends that hold it when its key changes (its own key, or the
        ``through`` role that names its parent); as a ``through`` parent, the members whose key it governs move with
        it, in every end that holds them; as a holder whose type changed, its ends are filed again."""
        model = self.schema.model
        old_type = None if old is None else getattr(type(old), "__type_name__", None)
        new_type = None if new is None else getattr(type(new), "__type_name__", None)
        if old is not None and new is not None and old_type != new_type:
            make = _scopes._collection_maker(self.session._store(), model)
            for plan in _scopes.plans_for_owner(model, old_type) + _scopes.plans_for_owner(model, new_type):
                found = self.schema.end_plans.get((new_type, plan.end))
                _scopes.rebuild_end(self.session._store(), model, found or plan, name,
                                    new if found is not None else None, make)
        kind = new_type or old_type
        for plan in _scopes.plans_for_member(model, kind):
            before = {} if old is None else _scopes.end_keys(plan, old, self._read_cell)
            after = {} if new is None else _scopes.end_keys(plan, new, self._read_cell)
            if _same_keys(before, after):
                continue
            holders = {h.name for version in (old, new) if version is not None
                       for h in _scopes.holder_handles(_stored_step(version, plan.inverse))}
            for holder in sorted(holders):
                self._move_filed(holder, plan, MutableObject(name), before, after)
        if old is not None:
            self._cascade(kind, old, new, {name: old}, set())

    def _cascade(self, kind: str, old, new, before: dict, seen: set) -> None:
        """A record of ``kind`` changed from ``old`` to ``new`` (``None``: removed): move every member whose key it
        governs through a ``through`` role, in every end that files it, and on down the chain.  ``before`` maps the
        cells changed to their records before the change, so that a member's key before it is computed through them."""
        model = self.schema.model
        for child_type, role, end in _scopes.through_children(model, kind):
            children = {}
            for version in (old, new):
                if version is None:
                    continue
                for element in _scopes._elements_in(_stored_step(version, end)):
                    raw = unwrap_entry(element)
                    key = raw.name if isinstance(raw, MutableObject) else ("atom", id(raw))
                    children.setdefault(key, raw)
            for key, raw in children.items():
                if key in seen:
                    continue
                seen.add(key)
                member = self._read_cell(raw.name) if isinstance(raw, MutableObject) else raw
                member_type = getattr(type(member), "__type_name__", None)
                if member is None or not self.schema.is_a(member_type, child_type):
                    continue
                for plan in _scopes.plans_for_member(model, member_type):
                    if not any(path and path[0] == role for _, path in plan.dims):
                        continue
                    old_keys = _scopes.end_keys(plan, member, self._read_cell, before=before)
                    new_keys = _scopes.end_keys(plan, member, self._read_cell)
                    if _same_keys(old_keys, new_keys):
                        continue
                    for holder in sorted(h.name for h in _scopes.holder_handles(_stored_step(member, plan.inverse))):
                        self._move_filed(holder, plan, raw, old_keys, new_keys)
                if isinstance(raw, MutableObject):
                    self._cascade(member_type, member, member, before, seen)

    def _same_fields(self, type_name: str, one, other) -> bool:
        """Whether the records ``one`` and ``other`` of ``type_name`` hold equal fields (roles, ends and
        maintained aggregates are not fields)."""
        keys = [self.schema.key(type_name, name) for name, element in self.schema.elements(type_name).items()
                if _kind(element) == "field"]
        return all(values_equal(_stored_step(one, key), _stored_step(other, key)) for key in keys)

    def _bound(self, handle: MutableObject, record, type_name: str) -> dict:
        """The value a version-bound role stores for ``handle``, whose record in the transaction's view is
        ``record`` (read with ``get_mutable``, so its precondition validates the committed record at commit):
        ``{"entity", "version"}`` with its field version (see "Storage").  The rule is history-free: the
        committed record while the fields equal it; otherwise the record kept for the transaction while the
        fields equal it; otherwise ``record``, kept from now on."""
        tr = self.session._store()
        committed = tr.snapshot_mutable(handle.name)
        if committed is not None and self._same_fields(type_name, self._convert(committed), record):
            return {"entity": handle, "version": committed}     # bound as stored; converted when read
        while True:
            kept = tr.semantic_field_version(handle.name)
            if kept is not None and self._same_fields(type_name, kept, record):
                return {"entity": handle, "version": kept}
            if tr.set_semantic_field_version(handle.name, kept, record) is record:
                return {"entity": handle, "version": record}

    # -- reading ----------------------------------------------------------------------------------------

    @_consistent
    def get(self, handle) -> Version:
        handle = self.handle(handle, "get")
        record, _ = self.record(handle, "get")
        return Version(self.session, record, handle)


    @_consistent
    def attribute(self, version: Version, name: str):
        record = version._record
        type_name = type(record).__type_name__
        self.schema.check_not_retired(type_name, name, "read")
        name = self.schema.current_name(type_name, name)
        if self.scope is not None and version.entity is not None and not version._bound:
            self.scope.note(record, version.entity.name)    # an aggregate over its ends reads the index (D150)
        if self.schema.intent(type_name, name) is not None:
            from .classes import IntentInvoker
            with self.reading():
                found = resolution.resolve(record, name)[0]
            if not isinstance(found, IntentInvoker):
                raise _invalid(f"The catalog describes the intent {name!r} of {type_name!r}, and the registry resolves "
                               f"{name!r} to {type(found).__name__}, not an intent")
            return BoundIntent(self.session, version, found)
        element = self.schema.element(type_name, name)
        if element is not None and "target" in element:
            return self.navigate(version, name)
        if element is not None and is_catalog_computed(element):
            with self.reading():
                found = evaluate_concept(element, record, name, _ConceptReader(self.source, self.schema,
                                                                               self._convert, self.valid_at))
            return None if found is MISSING else _kinds.in_kind(found, self.schema.computed_kind(type_name, name))
        if self.scope is not None and element is not None and element.get("kind") == "computed_stored":
            with self.reading():            # the stored figure counts every slice: computed in the scope (D116)
                found = evaluate(["attr", name], record, reader=self.reader)
            return None if found is MISSING else self._computed_in_kind(type_name, [name], found)
        with self.reading():
            found = record[name]
        return found if element is None or found is None else self._computed_in_kind(type_name, [name], found)

    @_consistent
    def navigate(self, source, role: str):
        if isinstance(source, Version):
            record = source._record
        else:
            record, _ = self.record(self.handle(source, "navigate"), "navigate")
        type_name = type(record).__type_name__
        self.schema.check_not_retired(type_name, role, "navigate")
        role = self.schema.current_name(type_name, role)
        element = self.schema.element(type_name, role)
        if element is None or "target" not in element:
            raise _invalid(f"{type_name!r} has no role {role!r}")
        value = _stored_step(record, role)
        if single_end(element):
            if element.get("binding") == "lineage" and isinstance(value, MutableObject):
                found = resolve_lineage(self.reader, self.schema, value, self.valid_at)
                return None if found is None or self._hidden(found[1]) else Version(self.session, found[1], found[0])
            return self.version_of(value)
        info = self.schema.end_index(type_name, role)
        holds = self._holding(element["target"])
        if self.scope is not None:          # a member out of scope is absent: counted in no length (D116)
            scope, period = self.scope, holds
            holds = (lambda record: scope.visible(record)) if period is None else \
                (lambda record: scope.visible(record) and period(record))
            if not _unset(value):           # the caller's bucket of the per-end index, when it serves the end (D150)
                cell = source.entity.name if isinstance(source, Version) and source.entity is not None else \
                    source.name if isinstance(source, MutableObject) else None
                value, _ = self.scope.end_slice(record, role, value, cell)
                value = None if value is _scopes.EMPTY else value
        return Members(self.session, None if _unset(value) else value, info.ordered, info.entries, holds)

    def _holding(self, member_type: str):
        """The test :class:`Members` keeps a member by when the session reads at a date (D111): whether the member's
        period holds at the session's ``valid_at``; ``None`` when the session has no date or no type of the members
        has a period."""
        instant = self.valid_at
        if instant is None:
            return None
        periods = {t: self.schema.entity(t)["validity"] for t in self.schema.subtypes(member_type)
                   if self.schema.has(t) and self.schema.entity(t).get("validity")}
        if not periods:
            return None

        def holds(record) -> bool:
            owner = getattr(type(record), "__type_name__", None)
            period = periods.get(owner)
            return period is None or period_holds(period, record, instant, owner)
        return holds

    # -- evaluation ---------------------------------------------------------------------------------------

    def _evaluate(self, tree, element):
        """Evaluate a catalog-declared ``tree`` (an aggregate, its ``where``, a maintained key, a ``requires``):
        a total function, also during an agent query (:func:`~proto_db.semantic.expressions.total_rules`)."""
        with self.reading(), total_rules():
            return evaluate(tree, element, reader=self.reader)

    def _contribution(self, tree, member):
        """What ``member`` (a record) adds to the maintained aggregate ``tree``: its term where its
        ``where`` is true (1 for a count), else the int 0."""
        op = tree[0]
        where = tree[3] if op == "sum" and len(tree) > 3 else tree[2] if op == "count" and len(tree) > 2 else None
        if where is not None and not _truth(op, self._evaluate(where, member), "its where"):
            return 0
        if op == "count":
            return 1
        value = _number(op, self._evaluate(tree[2], member))
        return 0 if value is MISSING else value

    def _moved(self, record, type_name: str, end: str, delta_of, *, settled: bool = False) -> dict:
        """The changes of ``record``'s maintained aggregates over ``end`` by ``delta_of(tree)``.

        An aggregate ``record`` does not store was added by a later module to an entity that existed before
        it (spec section 5: attributes are addable).  The first write that moves it stores it, seeded by one
        full computation over the relation's current members (read in this operation, so its reads are
        validated as any other): the seed plus the delta, or, when ``settled`` (the members already show the
        change, as for a member that changed), the computation alone."""
        changes = {}
        for name, tree in self.schema.aggregates_over(type_name, end):
            delta = delta_of(tree)
            if delta == 0:
                continue
            stored = _stored_step(record, name)
            if stored is MISSING:
                seed = _number(tree[0], self._evaluate(tree, record))
                seed = 0 if seed is MISSING else seed
                changes[name] = seed if settled else _arithmetic("+", seed, delta)
            else:
                changes[name] = _arithmetic("+", stored, delta)
        return changes

    def _propagate(self, old, new) -> None:
        """An entity changed from ``old`` to ``new`` with the same roles: every maintained aggregate it is a
        member of moves by the change of its contribution, along its ``one`` ends (spec section 10)."""
        type_name = type(new).__type_name__
        for element in self.schema.single_ends(type_name):
            owner_handle = _handle_of(_stored_step(new, element["name"]))
            if owner_handle is None or not self.schema.has_aggregates_over(element["target"], element["inverse"]):
                continue
            owner, owner_type = self.record(owner_handle, f"{type_name!r}.{element['name']}")
            changes = self._moved(owner, owner_type, element["inverse"],
                                  lambda tree: _arithmetic("-", self._contribution(tree, new),
                                                           self._contribution(tree, old)), settled=True)
            if changes:
                self._write(owner_handle, owner, owner.with_(**changes))

    # -- collections --------------------------------------------------------------------------------------

    def _new_collection(self, info: _EndIndex):
        tr = self.session._store()
        collection = tr.new_list() if info.ordered else tr.new_set()
        for name, key in info.indexes:
            collection = collection.add_index(RangeIndex(name, key))
        return collection

    def _key(self, info: _EndIndex, member):
        """The maintained key of ``member`` (a record) in the end ``info``: ``role.attribute`` evaluated; an
        ``UNKNOWN`` or ``NO_VALUE`` one is no key (``MISSING``), as an index sees it (D83)."""
        return _as_key(self._evaluate(["attr", info.key.role, info.key.attribute], member))

    def _entry(self, raw, key):
        return DBObject(member=raw) if key is MISSING else DBObject(member=raw, key=key)

    def _find(self, collection, info: _EndIndex, raw, key=MISSING):
        """``(position, stored element)`` of the member ``raw`` in ``collection``, or ``None``.  An entry is
        looked up through the key index when its key is known."""
        if collection is None:
            return None
        wanted = _identity(raw)
        if info.entries and key is not MISSING and not isinstance(collection, List):
            try:
                candidates = from_collection(collection).where(Term("key", "==", key)).to_list()
            except ProtoValidationError:
                candidates = None
            for element in candidates or ():
                if _identity(element.member) == wanted:
                    return None, element
        elif not info.entries and not isinstance(collection, List):
            return (None, raw) if collection.has(raw) else None
        for position, element in enumerate(collection.elements()):
            if _identity(element.member if info.entries else element) == wanted:
                return position, element
        return None

    def _with_member(self, record, type_name: str, end: str, raw, member, add: bool, fresh: bool = False,
                     holder: MutableObject | None = None):
        """``record`` with the member ``raw`` (whose record is ``member``) added to or removed from its
        ``many`` end ``end``, and its aggregates over that end moved by the member's contribution.  A
        ``fresh`` member (an atom just created) is known not to be there.  With ``holder`` (the cell of ``record``),
        the per-end scope index files the change in the same operation (D150)."""
        info = self.schema.end_index(type_name, end)
        info.check()
        collection = _stored_step(record, end)
        collection = None if _unset(collection) else collection
        key = self._key(info, member) if info.entries else MISSING
        found = None if fresh else self._find(collection, info, raw, key)
        where = f"The end {end!r} of {type_name!r}"
        if add:
            if found is not None:
                raise _invalid(f"{where} already holds {describe_operand(raw)}")
            if collection is None:
                collection = self._new_collection(info)
            element = self._entry(raw, key) if info.entries else raw
            collection = collection.append_last(element) if info.ordered else collection.add(element)
        else:
            if found is None:
                raise _invalid(f"{where}: {describe_operand(raw)} is not linked to it")
            position, element = found
            collection = collection.remove_at(position) if info.ordered else collection.remove(element)
        if holder is not None:
            self._file_member(holder, type_name, end, info, raw, member, element, add)
        sign = "+" if add else "-"
        changes = self._moved(record, type_name, end,
                              lambda tree: _arithmetic(sign, 0, self._contribution(tree, member)))
        return record.with_(**{end: collection}, **changes)

    def _rekey(self, owner_handle: MutableObject, info: _EndIndex, raw, old_key, new_key) -> None:
        """Replace the entry of ``raw`` in ``owner_handle``'s end ``info`` keyed ``old_key`` by one keyed
        ``new_key``."""
        if _same_key(old_key, new_key):
            return
        owner, owner_type = self.record(owner_handle, f"re-key of {info.owner!r}.{info.end}")
        collection = _stored_step(owner, info.end)
        found = self._find(None if _unset(collection) else collection, info, raw, old_key)
        if found is None:
            raise ProtoCorruptionError(f"The end {info.end!r} of {owner_handle.name!r} lacks the entry of "
                                       f"{describe_operand(raw)}, which its inverse end holds")
        position, element = found
        entry = self._entry(raw, new_key)
        collection = collection.set_at(position, entry) if info.ordered else collection.remove(element).add(entry)
        self.session._store().set_mutable(owner_handle.name, owner.with_(**{info.end: collection}))
        self._refile_entry(owner_handle, owner_type, info, raw, element, entry)

    def _owner_of(self, info: _EndIndex, member):
        """The handle of the entity whose end ``info`` holds ``member`` (a record), through the inverse."""
        return _handle_of(_stored_step(member, info.inverse))

    # -- writing ----------------------------------------------------------------------------------------

    def _target(self, element: Mapping, value, where: str) -> tuple:
        """``(handle, record, type name)`` of the target ``value`` of the role ``element``, checked with
        ``is_a`` (R280: a subtype instance is accepted where its supertype is declared)."""
        handle = self.handle(value, where)
        record, type_name = self.record(handle, where)
        if not self.schema.is_a(type_name, element["target"]):
            raise _invalid(f"{where}: the target {handle.name!r} is a {type_name!r}, not a {element['target']!r} "
                           f"(or one of its subtypes)")
        return handle, record, type_name

    def _role(self, type_name: str, name: str, where: str) -> dict:
        element = self.schema.element(type_name, name)
        if element is None or "target" not in element:
            raise _invalid(f"{where}: {type_name!r} has no role {name!r}")
        if element.get("participant"):
            raise _invalid(f"{where}: {name!r} is a role of the relationship {type_name!r}; it is set by relate")
        if self.schema.is_relationship(element["target"]):
            raise _invalid(f"{where}: the end {name!r} of {type_name!r} holds atoms of the relationship "
                           f"{element['target']!r}; create them with relate")
        return element

    def _fields(self, type_name: str, given: Mapping, where: str) -> tuple:
        """Split ``given`` into ``(fields, roles)``; refuse what is never written and a missing required
        field."""
        fields, linked = {}, {}
        for given_name, value in given.items():
            name = self.schema.written_name(type_name, given_name, where)
            if name != given_name and name in given:
                raise _invalid(f"{where}: {given_name!r} is an alias of {name!r}; give one of them")
            element = self.schema.element(type_name, name)
            if element is None:
                raise _invalid(f"{where}: {type_name!r} has no attribute or role {name!r}")
            kind = _kind(element)
            if kind == "role":
                linked[name] = (element, value)
            elif kind == "field":
                _check_absence(element, value, type_name, where)
                value = check_value_type(self.schema.model, type_name, element, value, where)
                _check_enumeration(self.schema.model, element, value, type_name, where)
                fields[name] = value
            elif kind == "computed_stored":
                raise _invalid(f"{where}: {name!r} of {type_name!r} is a maintained aggregate; it is never written")
            else:
                raise _invalid(f"{where}: {name!r} of {type_name!r} is computed; it is never written")
        missing = self._required_missing(type_name, lambda name, key: fields.get(name, MISSING))
        if missing:
            raise _missing_required(type_name, missing, f"{where}: {type_name!r} has the required fields {missing} with "
                                                        f"no value; required fields are given at creation")
        return fields, linked

    def _semantic_class(self, type_name: str):
        try:
            cls = Atom._class_for(type_name)
        except ProtoCorruptionError:
            cls = None
        if cls is None or getattr(cls, "_implicit_parent", None) != type_name:
            raise ProtoNotSupportedError(f"{type_name!r} has no Python class in this process; a semantic session "
                                         f"creates records of the semantic class registered for the type")
        return cls

    def _initial_aggregates(self, type_name: str, where: str) -> dict:
        out = {}
        for element in self.schema.elements(type_name).values():
            if element.get("kind") != "computed_stored":
                continue
            over = self.schema.element(type_name, element["expression"]["ast"][1])
            if self.schema.is_relationship(type_name) and not self.schema.identified(type_name) or over is None \
                    or single_end(over):
                raise ProtoNotSupportedError(f"{where}: the maintained aggregate {element['name']!r} of {type_name!r} "
                                             f"is maintained over a many end of an entity or of an identified "
                                             f"relationship only (the atoms of another relationship never change)")
            out[element["name"]] = 0       # the integer 0 of the format; a read gives it in its kind (D89)
        return out

    @_atomic
    def create(self, type_name: str, given: Mapping, cell: str | None = None) -> MutableObject:
        tr = self.session._store()
        where = f"create({type_name!r})"
        entity = self.schema.entity(type_name)
        if "roles" in entity:
            raise _invalid(f"{where}: {type_name!r} is a relationship; its atoms are created with relate")
        _check_instantiable(self.schema, type_name, entity, where)
        cls = self._semantic_class(type_name)
        fields, linked = self._fields(type_name, given, where)
        links = []
        for name, (element, value) in linked.items():
            element = self._role(type_name, name, where)
            if not single_end(element):
                raise _invalid(f"{where}: {name!r} is a many end; link its members after the creation")
            links.append((element, self._target(element, value, f"{where}, {name}")))
        for element, (handle, record, target_type) in links:
            inverse = element.get("inverse")
            if inverse is not None:
                self._check_end(record, target_type, self.schema.element(target_type, inverse), None, add=True,
                                where=f"{where}, {element['name']}")
        with self.reading():
            record = cls(**self.schema.keys(type_name, fields), **self._initial_aggregates(type_name, where))
        handle = tr.new_mutable(self.session._new_cell(type_name) if cell is None else cell, record)
        self._index_scope(handle.name, None, record)
        for element, (target, _, _) in links:
            self._apply_link(handle, element, target)
        return handle

    @_atomic
    def update(self, handle, changes: Mapping) -> None:
        handle = self.handle(handle, "update")
        where = f"update({handle.name!r})"
        old, type_name = self.record(handle, where)
        written = {}
        for given_name, value in changes.items():
            name = self.schema.written_name(type_name, given_name, where)
            if name in written:
                raise _invalid(f"{where}: {given_name!r} and {name!r} name one attribute; give one of them")
            written[name] = value
        changes = written
        for name in changes:
            element = self.schema.element(type_name, name)
            if element is None:
                raise _invalid(f"{where}: {type_name!r} has no attribute or role {name!r}")
            kind = _kind(element)
            if kind == "role" and element.get("participant"):
                raise _invalid(f"{where}: {name!r} is a role of the relationship {type_name!r}, and an atom keeps its "
                               f"roles (a new one would move it between ends): unrelate it and relate a new atom")
            if kind == "role":
                raise _invalid(f"{where}: {name!r} is a role of {type_name!r}; change it with link and unlink")
            if kind != "field":
                what = "a maintained aggregate" if kind == "computed_stored" else "computed"
                raise _invalid(f"{where}: {name!r} of {type_name!r} is {what}; it is never written")
            _check_absence(element, changes[name], type_name, where)
            changes[name] = check_value_type(self.schema.model, type_name, element, changes[name], where, handle.name)
            _check_enumeration(self.schema.model, element, changes[name], type_name, where, cell=handle.name)
            if element.get("transitions"):
                _check_transition(element, self._evaluate(["attr", name], old), changes[name], type_name, where,
                                  handle.name)
        if not changes:
            return
        missing = self._required_missing(type_name, lambda name, key: changes[name], names=changes)
        if missing:
            raise _missing_required(type_name, missing, f"{where}: {missing} of {type_name!r} are required; a write "
                                                        f"cannot leave them without a value", handle.name)
        new = old.with_(**self.schema.keys(type_name, changes))
        rekeys = []
        for name in changes:
            for info in self.schema.keyed_ends(type_name, attribute=name):
                back = self.schema.element(info.member_type, info.key.role)["inverse"]
                members = _stored_step(old, back)
                back_info = self.schema.end_index(type_name, back)
                old_key, new_key = _as_key(self._evaluate(["attr", name], old)), \
                    _as_key(self._evaluate(["attr", name], new))
                for element in ([] if _unset(members) else members.elements()):
                    raw = element.member if back_info.entries else element
                    member = raw if is_atom(raw) else self.record(raw, where)[0]
                    owner = self._owner_of(info, member)
                    if owner is not None:
                        rekeys.append((owner, info, raw, old_key, new_key))
        self._write(handle, old, new)
        for owner, info, raw, old_key, new_key in rekeys:
            self._rekey(owner, info, raw, old_key, new_key)

    def _check_end(self, record, type_name: str, element, other: MutableObject | None, add: bool,
                   where: str) -> None:
        """Refuse a link that would overwrite a ``one`` end, or that is already there; an unlink of what is
        not linked.  ``other`` ``None`` means the new entity being created (never linked yet)."""
        current = _stored_step(record, element["name"])
        if single_end(element):
            linked = _handle_of(current)
            if add and linked is not None:
                raise _invalid(f"{where}: the end {element['name']!r} of {type_name!r} is linked to {linked.name!r}; "
                               f"unlink it first")
            if not add and (linked is None or linked != other):
                raise _invalid(f"{where}: {other.name!r} is not linked to the end {element['name']!r} of "
                               f"{type_name!r}")
            return
        info = self.schema.end_index(type_name, element["name"])
        info.check()
        if other is None:
            return
        found = self._find(None if _unset(current) else current, info, other)
        if add and found is not None:
            raise _invalid(f"{where}: {other.name!r} is already linked to the end {element['name']!r} of {type_name!r}")
        if not add and found is None:
            raise _invalid(f"{where}: {other.name!r} is not linked to the end {element['name']!r} of {type_name!r}")

    def _set_end(self, handle: MutableObject, element: Mapping, other: MutableObject, add: bool) -> None:
        """Set (``add``) or clear one end ``element`` of ``handle`` to ``other``."""
        record, type_name = self.record(handle, "link")
        name = element["name"]
        if not single_end(element):
            member, _ = self.record(other, "link")
            self._write(handle, record, self._with_member(record, type_name, name, other, member, add, holder=handle))
            return
        if add and element.get("binding", "identity") == "version":
            value = self._bound(other, *self.record(other, "link"))
        else:
            value = other if add else None
        new = record.with_(**{name: value})
        rekeys = []
        for info in self.schema.keyed_ends(type_name, role=name):
            if info.inverse == name:
                continue                    # the membership itself changes: the add or remove keys it
            owner = self._owner_of(info, new)
            if owner is not None:
                rekeys.append((owner, info, self._key(info, record), self._key(info, new)))
        self.session._store().set_mutable(handle.name, new)
        if self.schema.end_plans:
            self._index_ends(handle.name, record, new)     # a role key or a through role moves the member (D150)
        for owner, info, old_key, new_key in rekeys:
            self._rekey(owner, info, handle, old_key, new_key)

    def _apply_link(self, source: MutableObject, element: Mapping, target: MutableObject, add: bool = True) -> None:
        self._set_end(source, element, target, add)
        inverse = element.get("inverse")
        if inverse is not None:
            _, target_type = self.record(target, "link")
            self._set_end(target, self.schema.element(target_type, inverse), source, add)

    @_atomic
    def link(self, source, role: str, target, add: bool = True) -> None:
        verb = "link" if add else "unlink"
        handle = self.handle(source, verb)
        where = f"{verb}({handle.name!r}, {role!r})"
        record, type_name = self.record(handle, where)
        element = self._role(type_name, self.schema.written_name(type_name, role, where), where)
        other, other_record, other_type = self._target(element, target, where)
        self._check_end(record, type_name, element, other, add, where)
        inverse = element.get("inverse")
        if inverse is not None:
            self._check_end(other_record, other_type, self.schema.element(other_type, inverse), handle, add, where)
        self._apply_link(handle, element, other, add)

    @_atomic
    def relate(self, type_name: str, given: Mapping) -> Version:
        where = f"relate({type_name!r})"
        entity = self.schema.entity(type_name)
        if "roles" not in entity:
            raise _invalid(f"{where}: {type_name!r} is not a relationship; create it with create")
        _check_instantiable(self.schema, type_name, entity, where)
        cls = self._semantic_class(type_name)
        fields, linked = self._fields(type_name, given, where)
        roles = [role["name"] for role in entity["roles"]]
        missing = [name for name in roles if name not in linked]
        if missing:
            raise _invalid(f"{where}: every role of a relationship is given; {missing} are missing")
        stray = [name for name in linked if name not in roles]
        if stray:
            raise _invalid(f"{where}: {stray} are ends of {type_name!r}, not its roles; a relationship atom is "
                           f"created with its roles and fields")
        identified = self.schema.identified(type_name)
        aggregates = self._initial_aggregates(type_name, where)
        values, owners, holders = {}, [], []
        for name in roles:
            element = self.schema.element(type_name, name)
            handle, record, target_type = self._target(element, linked[name][1], f"{where}, {name}")
            holders.append(handle)
            values[name] = (self._bound(handle, record, target_type) if element.get("binding") == "version"
                            else handle)
            inverse = element.get("inverse")
            if inverse is not None:
                self.schema.end_index(target_type, inverse).check()
                owners.append((handle, inverse))
        with self.reading():
            atom = cls(**self.schema.keys(type_name, fields), **values, **(aggregates if identified else {}))
            if not identified:
                # A rule the model calls structural holds on every atom (Task 22c): an atom never changes, so its
                # invariants are checked here, where it is created, and again at the commit that adds it.
                # The error names the entity of the atom's first role (an atom has no identity of its own).  An
                # identified atom is a cell: the operation checks it as it checks an entity it writes (D108).
                _constraints.check_atom(self.schema.model, type_name, atom, holders[0].name, self.reader)
        member = self.session._store().new_mutable(self.session._new_cell(type_name), atom) if identified else atom
        if identified:
            self._index_scope(member.name, None, atom)
        for handle, inverse in owners:
            record, target_type = self.record(handle, where)
            self._write(handle, record, self._with_member(record, target_type, inverse, member, atom, True, fresh=True,
                                                          holder=handle))
        return Version(self.session, atom, member if identified else None)

    @_atomic
    def supersede(self, atom, at, changes: Mapping) -> Version:
        """:meth:`SemanticSession.supersede`: end the period of the identified atom ``atom`` at ``at`` and relate its
        successor from ``at`` with ``changes`` (D109), linking the two in their lineage (D111)."""
        where = "supersede"
        if is_atom(atom) and not isinstance(atom, Version):
            atom = Version(self.session, atom, None)
        handle = self.handle(atom, where)
        record, type_name = self.record(handle, where)
        entity = self.schema.entity(type_name)
        period = entity.get("validity")
        if not period:
            raise _invalid(f"{where}: {type_name!r} has no period, so nothing of it starts or ends in the world; "
                           f"declare __validity__ = Validity(...) on it, or change it with update")
        if "roles" not in entity:
            raise _invalid(
                f"{where}: {type_name!r} is an entity type, and an entity's period is its existence: it is never "
                f"superseded by another entity.  End it with an update of its end field (update(handle, "
                f"{period['end']}=...)); a change of its values is an update")
        start, end = _constraints.period_of(entity, record, self.reader)
        if not instant_of_kind(at, period["kind"]):
            raise _invalid(f"{where}: the period of {type_name!r} is of {period['kind']}s, so the instant of the change "
                           f"is a {period['kind']}, not {describe_operand(at)}")
        inside = start is not MISSING and start is not None and start < at and \
            (end is MISSING or end is None or at < end)
        if not inside:
            raise _invalid(f"{where}: the change happens at an instant inside the period of the atom (after its "
                           f"{period['start']} and before its {period['end']}, when it has one), so that the atom "
                           f"holds until then and its successor from then on")
        roles = {role["name"] for role in entity["roles"]}
        written = {}
        for given_name, value in changes.items():
            name = self.schema.written_name(type_name, given_name, where)
            if name in roles:
                raise _invalid(f"{where}: {name!r} is one of the roles of {type_name!r}; the successor keeps the roles "
                               f"of the atom it supersedes (unrelate the atom and relate a new one to change them)")
            if name in (period["start"], period["end"]):
                raise _invalid(f"{where}: {name!r} bounds the period, which supersede sets: the atom ends at the "
                               f"instant given and its successor starts there; correct a period with update")
            written[name] = value
        fields = {}
        for name, element in self.schema.elements(type_name).items():
            if _kind(element) != "field":
                continue
            value = _stored_step(record, self.schema.key(type_name, name))
            if value is not MISSING:
                fields[name] = value
        fields.update(written)
        fields[period["start"]] = at
        fields.pop(period["end"], None)
        if end is not MISSING and end is not None:
            fields[period["end"]] = end
        for name in roles:
            value = _stored_step(record, self.schema.key(type_name, name))
            fields[name] = _handle_of(value)
        self.update(handle, {period["end"]: at})
        successor = self.relate(type_name, fields).entity
        self.link_lineage(handle, successor)
        return self.get(successor)

    @_atomic
    def link_lineage(self, predecessor: MutableObject, successor: MutableObject) -> None:
        """Record that the cell ``successor`` succeeds the cell ``predecessor`` (D111): each record gains the other's
        handle, at the end of its :data:`SUCCESSORS` and :data:`PREDECESSORS`.  Its fields, roles and aggregates are
        unchanged.  :meth:`supersede` calls it; a split or a merge will (one predecessor with several successors, or
        several predecessors with one)."""
        for handle, key, other in ((predecessor, SUCCESSORS, successor), (successor, PREDECESSORS, predecessor)):
            record, _ = self.record(handle, "lineage")
            held = lineage_links(record, key)
            if other not in held:
                self.session._store().set_mutable(handle.name, with_links(record, key, held + (other,)))

    @_consistent
    def lineage(self, handle) -> list:
        """:meth:`SemanticSession.lineage`: the members of the lineage of ``handle`` (D111), in the order of their
        periods."""
        handle = self.handle(handle, "lineage")
        record, type_name = self.record(handle, "lineage")
        period = self.schema.entity(type_name).get("validity")
        if not period:
            raise _invalid(f"lineage: {handle.name!r} is a {type_name!r}, which has no period, so it has no lineage "
                           f"(a lineage joins the records that succeed one another in the world)")
        members, pending = {handle.name: (handle, record)}, [(handle, record, key) for key in LINEAGE_KEYS]
        while pending:
            _, member_record, key = pending.pop()
            for link in lineage_links(member_record, key):
                if link.name in members:
                    continue
                found = self.source.get_mutable(link.name)
                if found is None:
                    continue
                found = self._convert(found, link)
                members[link.name] = (link, found)
                pending.append((link, found, key))
        out = []
        for member, member_record in members.values():
            start, end = _bounds(period, member_record)
            out.append({"entity": member, "start": start, "end": end,
                        "predecessors": lineage_links(member_record, PREDECESSORS),
                        "successors": lineage_links(member_record, SUCCESSORS)})
        return sorted(out, key=lambda m: (order_key(m["start"]), m["entity"].name))

    @_atomic
    def unrelate(self, atom, given: Mapping) -> None:
        """Remove one relationship atom from every end that holds it (the inverse end of each of its roles), as an
        ordinary semantic write: each owner is read through the source (a CELL precondition, as ``relate`` reads it)
        and written with the atom removed and its aggregates moved.  ``atom`` is the version of the atom (``relate``
        or a read gave it; ``given`` is then empty), or the relationship's type name with every role and, to tell
        atoms apart, some of its fields in ``given``: exactly one atom must match.  The commit checks what any write
        is checked against (a lower bound of an end, ``one`` or ``1..*``, and the rest of the catalog).  A stored atom
        record (an intent's receiver reads its ends as records) is taken as its version.  An atom of an identified
        relationship (D108) is also given by its cell's handle; its handle leaves every end and its cell is removed
        (:meth:`_unrelate_identified`)."""
        if is_atom(atom) and not isinstance(atom, Version):
            atom = Version(self.session, atom, None)
        if isinstance(atom, MutableObject):
            atom = self.get(atom)
        if isinstance(atom, Version):
            where = "unrelate"
            if given:
                raise _invalid(f"{where}: an atom given by its version takes nothing else")
            if atom.entity is not None:
                record, type_name = self.record(atom.entity, where)
                if not self.schema.identified(type_name):
                    raise _invalid(f"{where}: {atom.entity.name!r} is an entity, not a relationship atom")
                self._unrelate_identified(atom.entity, record, type_name, where)
                return
            record = atom.record
            type_name = getattr(type(record), "__type_name__", None)
            entity = self.schema.entity(type_name) if self.schema.has(type_name) else None
            if entity is None or "roles" not in entity:
                raise _invalid(f"{where}: the version is not an atom of a relationship of the catalog")
            ends = self._atom_ends(type_name, entity, {r["name"]: _handle_of(_stored_step(record, r["name"]))
                                                       for r in entity["roles"]}, where)
            wanted = _identity(atom._stored)     # the stored atom, not its conversion (a new record)
        elif isinstance(atom, str):
            type_name, where = atom, f"unrelate({atom!r})"
            entity = self.schema.entity(type_name)
            if "roles" not in entity:
                raise _invalid(f"{where}: {type_name!r} is not a relationship; unlink an entity's end instead")
            written = {self.schema.written_name(type_name, name, where): value for name, value in given.items()}
            roles = [r["name"] for r in entity["roles"]]
            missing = [name for name in roles if name not in written]
            if missing:
                raise _invalid(f"{where}: an atom is named by every role of its relationship; {missing} are missing")
            targets = {name: self._target(self.schema.element(type_name, name), written[name], f"{where}, {name}")[0]
                       for name in roles}
            fields = {name: value for name, value in written.items() if name not in roles}
            for name in fields:
                if _kind(self.schema.element(type_name, name) or {"kind": None}) != "field":
                    raise _invalid(f"{where}: {type_name!r} has no field {name!r}")
            ends = self._atom_ends(type_name, entity, targets, where)
            if not ends:
                raise _invalid(f"{where}: no end holds the atoms of {type_name!r} (no role has an inverse)")
            owner, owner_record, owner_type, end = ends[0]
            matches = [(name, a) for name, a in _constraints._end_members(
                           owner_record, self.schema.element(owner_type, end), self.reader)
                       if all(_handle_of(_stored_step(a, r)) == targets[r] for r in roles)
                       and all(_same_value(self._evaluate(["attr", f], a), v) for f, v in fields.items())]
            if len(matches) != 1:
                raise _invalid(f"{where}: {len(matches)} atoms of {type_name!r} match the roles and fields given; "
                               f"exactly one must (give more fields, or the atom's version)")
            name, found = matches[0]
            if name is not None:            # an identified atom, read from its cell (D108)
                handle = MutableObject(name)
                self._unrelate_identified(handle, found, getattr(type(found), "__type_name__", None), where)
                return
            wanted = _identity(found)
        else:
            raise _invalid(f"unrelate takes the version of a relationship atom or a relationship's type name, not "
                           f"{type(atom).__name__}")
        for owner, owner_record, owner_type, end in ends:
            element = self.schema.element(owner_type, end)
            found = next((a for a in _constraints._end_atoms(owner_record, element) if _identity(a) == wanted), None)
            if found is None:
                raise _invalid(f"{where}: the end {end!r} of {owner.name!r} does not hold the atom (it was unrelated, "
                               f"or never related)")
            self._write(owner, owner_record, self._with_member(owner_record, owner_type, end, found, found, False,
                                                               holder=owner))

    def _unrelate_identified(self, handle: MutableObject, record, type_name: str, where: str) -> None:
        """Remove the identified atom ``handle`` (whose record is ``record``, of ``type_name``) from every end that
        holds it, moving their aggregates, and remove its cell (earlier versions keep it; D108).  Refused while one of
        the atom's own ends holds something: an atom of another relationship that names it, or a link, would be left
        designating a cell that no longer exists.  An atom of a lineage (D111) is removed only as its last member
        (refused while it has successors, which would be left without a predecessor), and leaves the successors of its
        predecessors: the undo of a ``supersede``."""
        for name, element in self.schema.elements(type_name).items():
            if "target" not in element or element.get("participant"):
                continue
            value = _stored_step(record, self.schema.key(type_name, name))
            held = not _unset(value) and (single_end(element) or value.count > 0)
            if held:
                what = "the atoms of a relationship that names it" if self.schema.is_relationship(element["target"]) \
                    else "links to it"
                raise _invalid(f"{where}: the end {name!r} of {handle.name!r} holds {what}; unrelate or unlink them "
                               f"first, then unrelate the atom")
        successors = lineage_links(record, SUCCESSORS)
        if successors:
            raise _invalid(f"{where}: {handle.name!r} has the successors {[s.name for s in successors]} in its "
                           f"lineage, which would be left succeeding nothing; unrelate them first (the last member of a lineage "
                           f"is unrelated first), or correct the atom with update")
        for predecessor in lineage_links(record, PREDECESSORS):
            found = self.source.get_mutable(predecessor.name)
            if found is None:
                continue
            found = self._convert(found, predecessor)
            kept = tuple(s for s in lineage_links(found, SUCCESSORS) if s != handle)
            self.session._store().set_mutable(predecessor.name, with_links(found, SUCCESSORS, kept))
        entity = self.schema.entity(type_name)
        ends = self._atom_ends(type_name, entity, {r["name"]: _handle_of(_stored_step(record, r["name"]))
                                                   for r in entity["roles"]}, where)
        for owner, owner_record, owner_type, end in ends:
            self._write(owner, owner_record, self._with_member(owner_record, owner_type, end, handle, record, False,
                                                               holder=owner))
        self.session._store().remove_mutable(handle.name)
        self._index_scope(handle.name, record, None)

    def _atom_ends(self, type_name: str, entity: Mapping, targets: Mapping, where: str) -> list:
        """``(owner handle, owner record, owner type, end name)`` of each end that holds the atoms of ``type_name``:
        the inverse end of each role, on that role's target in ``targets`` (role name -> handle), read through the
        source."""
        out = []
        for role in entity["roles"]:
            inverse = role.get("inverse")
            if inverse is None:
                continue
            handle = targets.get(role["name"])
            if handle is None:
                raise _invalid(f"{where}: the atom's role {role['name']!r} holds no entity")
            record, owner_type = self.record(handle, where)
            out.append((handle, record, owner_type, inverse))
        return out

    @_atomic
    def rewrite(self, handle: MutableObject) -> bool:
        """Write the entity ``handle``'s record converted (a backfill, spec section 7.4): read through the source (a
        CELL precondition), written when a migration converted it.  Whether it wrote."""
        stored = self.source.get_mutable(handle.name)
        record, _ = self.record(handle, "backfill")
        if record is stored:
            return False
        self.session._store().set_mutable(handle.name, record)
        self._index_scope(handle.name, stored, record)
        return True

    @_atomic
    def reclassify(self, handle, type_name: str) -> None:
        handle = self.handle(handle, "reclassify")
        where = f"reclassify({handle.name!r}, {type_name!r})"
        record, current = self.record(handle, where)
        entity = self.schema.entity(type_name)
        if "roles" in entity:
            raise _invalid(f"{where}: {type_name!r} is a relationship; an entity is reclassified as an entity type")
        cell_type = handle.name.rpartition("#")[0]
        if not self.schema.is_a(type_name, cell_type):
            raise _invalid(f"{where}: the cell is named for {cell_type!r}, and holds an entity of that type or one of "
                           f"its subtypes; {type_name!r} is not one")
        if type_name == current:
            return
        _check_instantiable(self.schema, type_name, entity, where)
        _check_not_disjoint(self.schema.model, current, type_name, where)
        cls = self._semantic_class(type_name)
        elements = self.schema.elements(type_name)
        declared = {self.schema.key(type_name, name) for name in elements}
        state = record._state()
        legacy = record._take_legacy(state)
        stray = sorted(key for key in state if key not in declared and key not in LINEAGE_KEYS)
        if stray:
            raise _invalid(f"{where}: the record holds {stray}, which {type_name!r} does not declare; a "
                           f"reclassification keeps every stored value")
        missing = sorted(self._required_missing(type_name, lambda name, key: _stored_step(record, key),
                                                defaults=False))
        if missing:
            raise _missing_required(type_name, missing, f"{where}: {type_name!r} requires {missing}, which the record "
                                                        f"does not hold", handle.name)
        for name, element in self.schema.elements(current).items():
            inverse = element.get("inverse") if "target" in element else None
            back = None if inverse is None else self.schema.element(element["target"], inverse)
            if back is not None and not self.schema.is_a(type_name, back["target"]):
                raise _invalid(f"{where}: the end {name!r} is the inverse of {element['target']}.{inverse}, which "
                               f"links a {back['target']!r}; {type_name!r} is not one")
        if not self.schema.is_a(type_name, current):
            self._check_inbound(handle, current, type_name, where)
        new = cls._from_state(state, record.context)._carry(legacy)
        parents = record._persisted_parents()
        if parents:
            object.__setattr__(new, "_parents", parents)
        self.session._store().set_mutable(handle.name, new)
        self._index_scope(handle.name, record, new)

    def _check_inbound(self, handle: MutableObject, current: str, type_name: str, where: str) -> None:
        """Refuse a reclassification of ``handle`` from ``current`` to ``type_name`` (not a subtype of ``current``)
        while a link without an inverse designates it through an end or a role whose declared target ``current``
        satisfies and ``type_name`` does not (the links with an inverse are checked through the entity's own ends).
        Only the cells that can hold such a link are read, each through the source (a CELL precondition), with the
        cell names (CELL_NAMES): a link committed concurrently conflicts the reclassification (P5)."""
        model = self.schema.model["entities"]
        broken = []             # (holder type, end name, the role of the atoms it holds or None, declared target)
        for owner, entity in model.items():
            # An identified relationship's atoms are cells (D108): their roles are read there, as an entity's ends.
            if entity.get("retired") or _constraints.atoms_in_ends(entity):
                continue
            for element in self.schema.elements(owner).values():
                if "target" not in element or element.get("inherited_from"):
                    continue
                target = element["target"]
                if self.schema.is_relationship(target) and not self.schema.identified(target):
                    for role in model[target].get("roles", ()):
                        if role.get("inverse") or role["name"] == element.get("inverse"):
                            continue
                        if self._stops(current, type_name, role["target"]):
                            broken.append((owner, element["name"], role["name"], role["target"]))
                elif not element.get("inverse") and self._stops(current, type_name, target):
                    broken.append((owner, element["name"], None, target))
        if not broken:
            return
        tr = self.session._store()
        names = tr.mutable_names()
        for owner, end, role, target in broken:
            holders = self.schema.subtypes(owner)
            prefixes = set()
            for kind in holders:
                prefixes.update(_compose.linearization(self.schema.model, kind))
            for name in names:
                if name.rpartition("#")[0] not in prefixes:
                    continue
                stored = tr.get_mutable(name)
                if getattr(type(stored), "__type_name__", None) not in holders:
                    continue
                record = self._convert(stored, MutableObject(name))
                if any(found == handle for found in _linked(_stored_step(record, self.schema.key(owner, end)), role)):
                    raise _invalid(f"{where}: {name!r} links it through {owner}.{end}"
                                   f"{'.' + role if role else ''}, which designates a {target!r}, and "
                                   f"{type_name!r} is not one; unlink it first")

    def _stops(self, current: str, type_name: str, target: str) -> bool:
        """Whether an entity of ``current`` satisfies the declared target ``target`` and one of ``type_name`` does
        not."""
        return self.schema.is_a(current, target) and not self.schema.is_a(type_name, target)

    # -- intents (spec sections 4 and 9; R278) -----------------------------------------------------------

    @_atomic
    def invoke(self, target, name: str, arguments: Mapping, caller: "Operations | None" = None):
        """Invoke the intent ``name`` on the entity ``target`` (a handle or a version) with ``arguments`` (by
        parameter name): its ``requires`` is checked on the target's current version, then its
        implementation, found by D62 resolution (so ``_super()`` works), runs with :func:`intent_context`
        bound to a :class:`SessionContext` over these operations.  A result that is a new version of the
        receiver (``self.with_(...)``) updates the target, and the target's current version is returned;
        any other result is returned as it is.

        ``caller`` (D149), the scoped operations of the session that applies the intent, runs the body in that
        session's slice (:class:`CallerContext`): its receiver is the target's record without the maintained
        aggregates it stores (they count every slice), so a read of one computes it in the slice; every other part of
        the call (the ``requires`` here, the writes, the checks) reads with these operations."""
        from .classes import _invoke
        if not isinstance(name, str) or not name:
            raise _invalid(f"An intent is named by a non-empty str, not {name!r}")
        handle = self.handle(target, f"invoke({name!r})")
        where = f"The intent {name!r} of {handle.name!r}"
        record, type_name = self.record(handle, where)
        element = self.schema.intent(type_name, name)
        if element is None:
            raise _invalid(f"{where}: {type_name!r} has no intent named {name!r}")
        self._check_requires(handle, record, type_name, element)
        if caller is None or caller.scope is None:
            with self.reading():
                result = _invoke(record, name, arguments, SessionContext(self, handle, record))
        else:
            receiver = caller._receiver(record, type_name)
            with caller.reading():
                result = _invoke(receiver, name, arguments, CallerContext(self, handle, receiver, caller))
        if isinstance(result, DBObject) and type(result) is type(record):
            return self.get(handle)
        return result

    def _receiver(self, record, type_name: str):
        """``record`` as the receiver of an intent that runs in this scoped session's slice (D149): without the
        maintained aggregates it stores, which count every slice, so that reading one on the receiver computes it in
        the slice (as :meth:`attribute` does); ``record`` itself when its type maintains none."""
        stored = [name for name, element in self.schema.elements(type_name).items()
                  if element.get("kind") == "computed_stored"]
        if not stored:
            return record
        return record._without(*(self.schema.key(type_name, name) for name in stored))

    def _check_requires(self, handle: MutableObject, record, type_name: str, element: Mapping) -> None:
        """The intent's ``requires`` on ``record``, the target's current version: false (MISSING counts
        false) is ``ProtoConstraintError`` naming ``<type>.<intent>.requires``, with the intent's meaning and
        the values it read (spec section 9; preflight F25, F26)."""
        requires = element.get("requires")
        if requires is None:
            return
        if _truth("requires", self._evaluate(requires["ast"], record), "the requires of an intent"):
            return
        with self.reading():
            raise _constraints.requires_error(self.schema.model, type_name, element, handle.name, record,
                                              self.reader)

    # -- constraints (spec section 10) ------------------------------------------------------------------

    def _required_missing(self, type_name: str, value_of, *, defaults: bool = True, names=None) -> list:
        """The one check of ``required`` (Task 22h, D92): the names of the required fields of ``type_name`` (only
        those in ``names``, when given: the fields a write sets) that a write leaves without a value,
        ``value_of(name, storage key)`` giving each field's value (``MISSING`` when it is not given or not stored).
        Nil never satisfies a required field; an absent one is satisfied by its default, which a read gives, unless
        ``defaults`` is false (a reclassification keeps only what the record stores).  It judges what a write does,
        never data the write does not touch: an entity stored without a required field stays writable (review C1)."""
        return [name for name, element in self.schema.elements(type_name).items()
                if (names is None or name in names) and _kind(element) == "field" and element.get("required")
                and _without_value(element, value_of(name, self.schema.key(type_name, name)), defaults)]

    def check_constraints(self, touched: Mapping, before: Mapping | None, *, cardinality: bool = True,
                          invariants: bool = True) -> None:
        """:func:`proto_db.semantic.constraints.check_constraints` over the session's catalog, reading through
        its source (a transaction's reads record their preconditions)."""
        with self.reading():
            _constraints.check_constraints(self.schema.model, touched, self.reader, before=before,
                                           cardinality=cardinality, invariants=invariants)

    def _check_operation(self) -> None:
        """At the end of the outermost operation of a transaction, still inside it: the enforced
        invariants of the entities whose operands it changed (the cells it wrote, against their values before
        it), on the transaction's view."""
        tr = self.session._store()
        changes = tr.semantic_changes()
        touched = {}
        for name in changes:
            record = tr.get_mutable(name)
            if record is not None:
                touched[MutableObject(name)] = record
        if touched:
            self.check_constraints(touched, changes, cardinality=False)

    # -- the query engine (preflight F17, F18) ---------------------------------------------------------

    def _version(self) -> dict:
        """The version the engine reads, ``{"number", "ref"}`` (preflight F23)."""
        if self.session is not None:
            return self.session.version()
        return {"number": self.source.version, "ref": base64.b64encode(self.source.ref).decode("ascii")}

    def _selected(self, member, select, selection) -> dict:
        """The row of ``member``: the paths ``select`` names, or, with ``selection``, the paths
        ``selection(member's type name)`` gives -- the only paths evaluated; a failure is tagged with its path."""
        if selection is None:
            names = select
        else:
            names = selection(getattr(type(member), "__type_name__", None))
        row = {}
        for name in names:
            try:
                value = self._path(name, member)
            except _EVALUATION_FAILURES as error:
                _tag(error, f"the selected path {name!r}")
                raise
            if value is not MISSING:
                if self.scope is not None and isinstance(value, (List, Set)):
                    value = self._end_in_slice(member, name, value)
                row[name] = value if self.scope is None else self._in_scope_value(value)
        return row

    def _end_in_slice(self, member, name: str, value):
        """The collection a selected path ``name`` that ends at a ``many`` end reads in a scoped session: the caller's
        bucket of the per-end index when it serves the end (D150), else the stored collection ``value``."""
        steps = name.split(".")
        holder = member
        if len(steps) > 1:
            holder = evaluate(["attr", *steps[:-1]], member, reader=self.reader)
            if not is_atom(holder):
                return value
        last = steps[-1] if self.schema is None else \
            self.schema.current_name(getattr(type(holder), "__type_name__", None), steps[-1])
        found, _ = self.scope.end_slice(holder, last, value)
        return self._new_empty(value) if found is _scopes.EMPTY else found

    def _new_empty(self, value):
        """An empty collection of the kind of ``value`` (what a selected end with no member in the slice shows)."""
        return _scopes.ScopedMembers((), "list" if isinstance(value, List) else "set")

    def _in_scope_value(self, value):
        """A selected ``value`` as a scoped session shows it (D116): a handle, a version-bound reference or a record out
        of scope reads as absent (``None``), and a collection as the tuple of its members in scope (its count is theirs),
        so no selected path names, or counts, what the caller may not read."""
        if isinstance(value, MutableObject):
            record = self.source.get_mutable(value.name)
            return value if record is not None and self.scope.visible(record) else None
        if isinstance(value, dict) and isinstance(value.get("entity"), MutableObject):
            return value if self.scope.holds(value.get("version")) else None
        if isinstance(value, (List, Set)):
            kept = []
            for element in value.elements():
                member = self._in_scope_value(unwrap_entry(element))
                if member is not None:
                    kept.append(member)
            return _scopes.ScopedMembers(kept, "list" if isinstance(value, List) else "set")
        if is_atom(value) and not self.scope.holds(value):
            return None
        return value

    def _path(self, name: str, member):
        value = evaluate(["attr", *name.split(".")], member, reader=self.reader)
        if self.schema is None or value is MISSING:
            return value
        return self._computed_in_kind(getattr(type(member), "__type_name__", None), name.split("."), value)

    def _computed_in_kind(self, type_name, steps, value):
        """``value``, read through the path ``steps`` from an entity of ``type_name``, in the kind of its computed
        attribute's expression when the path ends at one (D89): a maintained aggregate, created as the integer 0
        (format spec), reads as the decimal 0 when it sums decimals.  Any other value as it is."""
        for step in steps[:-1]:
            element = self.schema.element(type_name, step)
            if element is None or "target" not in element:
                return value
            type_name = element["target"]
        element = self.schema.element(type_name, steps[-1])
        if element is None or "expression" not in element:
            return value
        return _kinds.in_kind(value, self.schema.computed_kind(type_name, steps[-1]))

    def _evaluated(self, part: str, term, member):
        """``term`` evaluated on ``member``; a failure is tagged with the query ``part`` the term belongs to."""
        try:
            return evaluate(term, member, reader=self.reader)
        except _EVALUATION_FAILURES as error:
            _tag(error, part)
            raise

    def _in_term_kind(self, value, member_type, node):
        """The aggregate ``value`` of the term ``node`` over members of ``member_type`` in the kind the catalog
        declares for the term (D89): a sum of a decimal term over no member (or over ints an earlier writer stored)
        is a decimal, as every other sum of that term."""
        if self.schema is None or member_type is None or value is MISSING:
            return value
        return _kinds.in_kind(value, self.schema.term_kind(member_type, node))

    def _aggregated(self, op: str, members, node):
        """The aggregate ``op`` of the term ``node`` over ``members``; ``MISSING`` where ``min``, ``max`` or ``avg``
        has no contributing term."""
        return fold_terms(op, (evaluate(node, member, reader=self.reader) for _, member in members), node)

    def _grouped(self, members, group_by, aggregate) -> list:
        """The rows ``{"group": [values], op: value}`` of ``members`` grouped by the terms ``group_by``, in the
        order the groups first appear.  Members whose group term is ``MISSING`` (or nil) form one group, whose value
        :meth:`_query` gives as ``None`` once the rows are ordered and cut; a group none of whose terms contribute has
        no ``op`` key."""
        op, node = aggregate[0], aggregate[1] if len(aggregate) > 1 else None
        groups: dict = {}
        for _, member in members:
            values = [self._evaluated(_GROUP, term, member) for term in group_by]
            if self.scope is not None:      # a group value out of scope (a hidden customer) groups as absent (D116)
                values = [value if value is MISSING else self._in_scope_value(value) for value in values]
            values = [MISSING if value is None else value for value in values]       # nil and absent group together
            for value in values:
                _tagged(_GROUP, _checked_order, "group_by", value)
            key = tuple(order_key(value) for value in values)
            terms = groups.setdefault(key, (values, []))[1]
            terms.append(1 if node is None else self._evaluated(_AGGREGATE, node, member))
        rows = []
        for values, terms in groups.values():
            row = {"group": values}
            result = _tagged(_AGGREGATE, fold_terms, op, terms, node)
            if result is not MISSING:
                row[op] = result
            rows.append(row)
        return rows

    @staticmethod
    def _row_keys(row: dict, order_by, group_by) -> list:
        """The values a grouped ``row`` is ordered by: its aggregate (``"aggregate"``) or one of its group values."""
        return [next((v for k, v in row.items() if k != "group"), MISSING) if term == "aggregate"
                else row["group"][group_by.index(term)] for term, _ in order_by]

    def _ordered(self, items, keys_of, order_by, part):
        """``items`` sorted by ``order_by`` (``[term, "asc" | "desc"]`` items): ``keys_of(item)`` gives the item's
        values, one per item of ``order_by``.  Stable, so ties keep their scan order; a value no order ranks raises,
        and under the agent rules two kinds of different ranks are refused as a comparison of them is.  A MISSING
        value sorts last, ``asc`` or ``desc``, after the UNKNOWN and then the NO_VALUE ones (D83)."""
        keyed = [(item, keys_of(item)) for item in items]
        for index, (_, direction) in reversed(list(enumerate(order_by))):
            for _, values in keyed:
                _tagged(part, _checked_order, "order_by", values[index])
            descending = direction == "desc"
            # a MISSING value sorts last in both directions (as min and max skip it); ties keep their order
            keyed.sort(key=lambda pair: _sort_key(pair[1][index], descending), reverse=descending)
            present = [pair[1][index] for pair in keyed if not any(pair[1][index] is last for last in _LAST)]
            for left, right in zip(present, present[1:]):
                _tagged(part, check_kinds, "order_by", left, right)
        return [item for item, _ in keyed]

    @_consistent
    def query(self, tree: Mapping, *, with_members: bool = False, selection=None) -> dict:
        check_query(tree)
        version = self._version()
        if "as_of" in tree and tree["as_of"] != version["ref"]:
            raise ProtoUserError("This session reads one version; to read another, open a session over "
                                 "Database.snapshot_at(<ref>) and query it")
        origin, where, select, aggregate = tree["from"], tree.get("where"), tree.get("select"), tree.get("aggregate")
        of_type = tree.get("of_type")
        if origin[0] == "extent" and self.schema is None:
            raise _plain(_invalid("A query's 'from' extent needs the semantic catalog: the catalog says which types "
                                  "are the subtypes of a type and where their entities are; over stored structure "
                                  "alone, start at a cell or a root"))
        if "since" in tree and (self.schema is None or self.session is None):
            raise refused(_plain(_invalid(SINCE_WITHOUT_CATALOG)), "mode.not_available")
        if "valid_at" in tree and self.schema is None:
            raise refused(_plain(_invalid(VALID_AT_WITHOUT_CATALOG)), "mode.not_available")
        if self.schema is not None:
            self.check_declared(tree)
        # Resolved before anything is read: a 'since' that names no earlier version of this one is refused first.
        since = None if "since" not in tree else self.session._since_version(tree["since"])
        session_reader = self.reader
        if self.schema is not None and type(session_reader) is _ConceptReader:
            self.reader = _QueryReader(self.source, self.schema, self._convert, self.valid_at)
        try:
            return self._query(tree, version, origin, where, select, aggregate, of_type, with_members, selection,
                               since)
        finally:
            self.reader = session_reader

    def _periods(self, tree) -> Periods | None:
        """The periods the query ``tree`` reads (D109; catalog mode, else ``None``): every type with a period, the
        tree's ``valid_at`` (``None`` when it has none), and the maintained aggregates over members with a period,
        which a query at a date computes at that date."""
        if self.schema is None:
            return None
        entities = self.schema.model["entities"]
        periods = {name: entity["validity"] for name, entity in entities.items() if entity.get("validity")}
        if not periods:
            return None
        recomputed = set()
        for name, entity in entities.items():
            for element in entity.get("attributes", ()):
                if element.get("kind") != "computed_stored":
                    continue
                over = self.schema.element(name, element["expression"]["ast"][1])
                target = None if over is None else over.get("target")
                if target is not None and any(t in periods for t in self.schema.subtypes(target)):
                    recomputed.add((name, element["name"]))
        return Periods(tree.get("valid_at"), periods, recomputed)

    def period_types(self, tree) -> list:
        """The types with a period (D109) whose records the query ``tree`` reads, as the catalog tells before anything
        is read, in name order: its members' type (``of_type``, or the type its ``from`` reaches) and its subtypes,
        the targets of the roles its ``from`` crosses, and every type its terms (selected paths included) read or
        reach through a role, through the expressions of the computed elements they read (catalog mode)."""
        direct, lineage = self._period_reads(tree)
        return sorted(set(direct) | set(lineage))

    def _period_reads(self, tree) -> tuple:
        """``(direct, through lineage)``: the types of :meth:`period_types` split by how a query without a date reads
        them (D131).  ``through lineage`` are those reached only through a role bound by lineage (the target of such a
        role, and what an ``attr`` path reads after it), which resolves at the current date; ``direct`` the others,
        whose records are read over every period.  A type reached both ways is in both."""
        entities = self.schema.model["entities"]
        direct: set = set()
        lineage: set = set()

        def add(type_name, into: set) -> None:
            if isinstance(type_name, str) and self.schema.has(type_name):
                into.update(t for t in self.schema.subtypes(type_name) if entities[t].get("validity"))

        def bound_by_lineage(element) -> bool:
            return element is not None and element.get("binding") == "lineage"

        def after_lineage(base_type, steps) -> bool:
            """Whether one of ``steps`` before the last crosses a role bound by lineage, from ``base_type``."""
            type_name = base_type
            for step in steps[:-1]:
                element = self.schema.element(type_name, step) if self.schema.has(type_name) else None
                if element is None:
                    return False
                if bound_by_lineage(element):
                    return True
                type_name = element.get("target")
            return False
        used, base = self._static_types(tree["from"])
        base = tree.get("of_type") or base
        last = self.schema.element(*used[-1]) if used else None
        add(base, lineage if bound_by_lineage(last) else direct)
        for owner, role in used:
            element = self.schema.element(owner, role) or {}
            add(element.get("target"), lineage if bound_by_lineage(element) else direct)
        members = sorted(self.schema.subtypes(base)) if base is not None and self.schema.has(base) else []
        for read in _rules._tree_reads(self.schema.model, members, tree, select=True).found:
            into = lineage if read.steps is not None and any(after_lineage(m, read.steps) for m in members) \
                else direct
            add(read.type_name, into)
            if read.element is not None:
                add(read.element.get("target"), lineage if bound_by_lineage(read.element) else into)
        return sorted(direct), sorted(lineage)

    def _check_valid_at(self, tree) -> None:
        """Refuse, before anything is read, a ``valid_at`` of another kind than the period of a type the query
        reads (D109), and the operator ``valid_at`` on records of a type without a period or at an instant of another
        kind (catalog mode)."""
        entities = self.schema.model["entities"]
        if "valid_at" in tree:
            for type_name in self.period_types(tree):
                kind = entities[type_name]["validity"]["kind"]
                if not instant_of_kind(tree["valid_at"], kind):
                    raise _plain(_invalid(f"A query's 'valid_at' is the instant it reads the world at, and the period "
                                          f"of {type_name!r} is of {kind}s: give 'valid_at' as a {kind}, not "
                                          f"{describe_operand(tree['valid_at'])} (a query that gives none reads at "
                                          f"its session's)"))
        base = tree.get("of_type") or self._static_types(tree["from"])[1]
        terms = [(_WHERE, tree.get("where"))]
        aggregate = tree.get("aggregate")
        if aggregate and len(aggregate) > 1:
            terms.append((_AGGREGATE, aggregate[1]))
        terms += [(_GROUP, term) for term in tree.get("group_by") or ()]
        terms += [(_ORDER, term) for term, _ in tree.get("order_by") or () if term != "aggregate"]
        for part, term in terms:
            found = None if term is None else _kinds.period_refusal(entities, base, term)
            if found is not None:
                raise _plain(_invalid(f"{part}: {found}"))

    def _query(self, tree, version, origin, where, select, aggregate, of_type, with_members, selection,
               since=None) -> dict:
        periods = self._periods(tree)
        reading = reading_periods(periods) if periods is not None else contextlib.nullcontext()
        with self.reading(), counting_skipped() as skipped, reading:
            members, explain, member_type, used = self._members(origin, where)
            if of_type is not None:
                allowed = self.schema.subtypes(of_type) if self.schema is not None else frozenset({of_type})
                members = [(raw, m) for raw, m in members if getattr(type(m), "__type_name__", None) in allowed]
                member_type = of_type
            scanned = members                       # the scan read every member, whatever order and limit keep
            group_by, order_by, limit = tree.get("group_by"), tree.get("order_by"), tree.get("limit")
            if group_by is not None:
                rows = self._grouped(members, group_by, aggregate)
                if len(aggregate) > 1:
                    rows = [{**row, aggregate[0]: self._in_term_kind(row[aggregate[0]], member_type, aggregate[1])}
                            if aggregate[0] in row else row for row in rows]
                if order_by is not None:
                    rows = self._ordered(rows, lambda row: self._row_keys(row, order_by, group_by), order_by, _ORDER)
            elif aggregate is not None:
                value = len(members) if aggregate[0] == "count" else \
                    self._in_term_kind(_tagged(_AGGREGATE, self._aggregated, aggregate[0], members, aggregate[1]),
                                       member_type, aggregate[1])
                rows = [{} if value is MISSING else {aggregate[0]: value}]
            else:
                if order_by is not None:
                    members = self._ordered(members, lambda pair: [
                        self._evaluated(_ORDER, term, pair[1]) for term, _ in order_by],
                        order_by, _ORDER)
                if limit is not None:
                    members = members[:limit]
                if select is not None:
                    rows = [self._selected(member, select, selection) for _, member in members]
                else:
                    rows = [self._row_version(raw, member) for raw, member in members]
            if group_by is not None:
                if limit is not None:
                    rows = rows[:limit]
                rows = [{**row, "group": [None if value is MISSING else value for value in row["group"]]}
                        for row in rows]
        reads = [t for t in (where, aggregate[1] if aggregate and len(aggregate) > 1 else None) if t is not None]
        reads += list(group_by or ()) + [term for term, _ in order_by or () if term != "aggregate"]
        reads += [["attr", *name.split(".")] for name in select or ()]
        types = [member_type] if member_type is not None else \
            sorted({getattr(type(m), "__type_name__", type(m).__name__) for _, m in scanned})
        terms = [] if self.schema is None else self._terms(used, types, reads)
        answer = {"rows": rows, "explain": explain, "version": version, "query": copy.deepcopy(dict(tree)),
                  "terms": terms}
        if self.schema is None or self.session is None:
            caveats = []
        elif self.scope is None:
            caveats = _rules.query_caveats(self.schema.model, types, tree, self.session.reports,
                                           self.session.write_reports)
        else:
            # A report counts and samples every slice: a scoped read names the rule, never its report (D116).
            caveats = [{**caveat, "report_withheld": "scope"} for caveat in
                       _rules.query_caveats(self.schema.model, types, tree, dict, dict)]
        if periods is not None and periods.instant is None:
            # A read of records with a period at no date reads every period: said once per type (D109); a role bound
            # by lineage read at no date resolved at the current date instead, which is said apart (D131).
            direct, lineage = self._period_reads(tree)
            caveats += [{"kind": "valid_time_unrestricted", "type_name": type_name}
                        for type_name in sorted(set(direct) | periods.seen)]
            caveats += [{"kind": "valid_time_now", "type_name": type_name}
                        for type_name in sorted(set(lineage) | periods.at_now)]
        if since is not None:
            caveats += self.session._definition_caveats(self.schema.model, types, tree, since)
        caveats += _skipped_caveats(tree, skipped)
        if caveats:
            answer["caveats"] = caveats
        if with_members and aggregate is None:
            answer["members"] = [self._row_version(raw, member) for raw, member in members]
        return answer

    def check_declared(self, tree) -> None:
        """Refuse (``ProtoValidationError``), before anything is read, a query ``tree`` (of a valid shape) that
        names what the catalog does not declare: an ``of_type`` that is no type, a step of its ``from`` path, or a
        term (:meth:`_check_declared`).  Catalog mode only; it reads the catalog alone."""
        of_type = tree.get("of_type")
        if of_type is not None:
            self.schema.entity(of_type)
        if tree["from"][0] == "extent":
            self.schema.entity(tree["from"][1])
        self._check_declared(tree["from"], of_type, tree)
        self._check_valid_at(tree)

    def _check_declared(self, origin, of_type, tree) -> None:
        """Refuse, before anything is read, a step of the ``from`` path or a term whose path names an attribute or
        a role that the type it is read on does not declare (catalog mode): read as missing, a step would make a
        count answer 0 and a term a sum, with confidence.  The ``from`` path of a ``via`` from a cell the catalog
        types is checked from that type, subtypes included (a cell named for a supertype may hold an entity
        reclassified into a subtype).  The members' type is ``of_type`` or the type the ``from`` reaches,
        subtypes included; when the ``from`` says nothing about it (a root origin, or a cell the catalog does not
        type), no term is refused here: each row is checked as it is read (:class:`_QueryReader`).  A step after an
        attribute that is not a role, or one starting with ``@``, is not checked."""
        if origin[0] == "via" and origin[1][0] == "cell":
            start = origin[1][1].rsplit("#", 1)[0]
            if self.schema.has(start):
                self._check_path(_FROM, origin[2:], start)
        where, aggregate, select = tree.get("where"), tree.get("aggregate"), tree.get("select")
        base = of_type if of_type is not None else self._static_types(origin)[1]
        if base is None:
            return
        terms = [(_WHERE, where), (_AGGREGATE, aggregate[1] if aggregate and len(aggregate) > 1 else None)]
        terms += [(_GROUP, term) for term in tree.get("group_by") or ()]
        terms += [(_ORDER, term) for term, _ in tree.get("order_by") or () if term != "aggregate"]
        terms += [(f"the selected path {name!r}", ["attr", *name.split(".")]) for name in select or ()]
        for part, term in terms:
            stack = [] if term is None else [term]
            while stack:
                node = stack.pop()
                if not (isinstance(node, list) and node and isinstance(node[0], str)):
                    continue
                if node[0] == "attr":
                    self._check_path(part, node[1:], base)
                elif node[0] in _CHECKED_OPERATORS:
                    stack.extend(node[1:])

    def _check_path(self, part: str, steps, base: str) -> None:
        """Check the steps of one ``attr`` (or of the ``from`` path, ``part`` :data:`_FROM`) from members of the
        catalogued type ``base``.  A step of an ``attr``, not its last, through a many end is refused
        (:func:`many_step_refusal`): it names no single value, and read anyway it fails on the collection, or reads
        as missing (an empty answer) where the end holds no member.  A ``via`` follows a many end."""
        for index, step in enumerate(steps):
            if not isinstance(step, str) or step.startswith("@"):
                return
            found = [(t, e) for t in sorted(self.schema.subtypes(base))
                     for e in (self.schema.lookup(t, step),) if e is not None]
            if not found:
                error = refused(_plain(_invalid(f"{part}: the type {base!r} declares no attribute or role {step!r}")),
                                "query.unknown_attribute", field=step)
                error.undeclared = (base, step)         # what is not declared, for the session to explain (D101)
                raise error
            targets = {e["target"] for _, e in found if "target" in e}
            if len(targets) != 1 or len(targets) != len(found):
                return                      # an attribute (or roles to different types): not followed further
            if part != _FROM and index < len(steps) - 1 and not all(single_end(e) for _, e in found):
                owner = base if self.schema.lookup(base, step) is not None else found[0][0]
                raise refused(_plain(_invalid(f"{part}: {many_step_refusal(owner, step)}")), "query.many_step",
                              field=step)
            [base] = targets

    def _traverse(self, origin, roles) -> list:
        """The members ``(stored value, record)`` reached from ``origin`` (a ``cell`` or ``root`` origin, or
        a bare root) through ``roles``, as ``via`` reaches them (format spec, "Traversal"), keeping the
        stored value (the handle) beside the record it designates."""
        if origin[0] == "cell":
            found = self.reader.cell(origin[1])
            if found is not None and not _scopes.in_scope(found, "via"):
                found = None                # an origin out of scope reads as absent (D116)
            current = [] if found is None else [(MutableObject(origin[1]), found)]
            if found is not None:
                reached(None, origin[1], found)
        else:
            current = self._reached(self.reader.members(self.reader.root(origin[1])))
        for role in roles:
            out, seen = [], {}
            for raw, record in current:
                name = role if self.schema is None else \
                    self.schema.current_name(getattr(type(record), "__type_name__", None), role)
                stored = _stored_step(record, name)
                if self.scope is not None and isinstance(stored, (List, Set)):
                    stored, _ = self.scope.end_slice(record, name, stored,
                                                     raw.name if isinstance(raw, MutableObject) else None)
                    stored = None if stored is _scopes.EMPTY else stored
                self._reached((unwrap_entry(raw) for raw in self.reader.members(stored)),
                              record, role, out, seen)
            current = out
        return current

    def _extent(self, type_name: str, how: dict | None = None) -> list:
        """The members ``(handle, record)`` of the extent of ``type_name``: every current entity of the type or of
        a subtype, in cell name order.  Its cells are found by the type family's cell prefixes
        (:func:`~proto_db.semantic.migrations._family`, the family the audits read: a record lives in a cell named
        for its own type or any supertype of it, under reclassification and multiple inheritance), and each is read
        through the reader, which converts it (D78).  Through a transaction the reads are those of the audits of a
        family (D73): the cell names (``CELL_NAMES``, so a concurrent creation or removal of a cell conflicts) and
        every cell of the family (``CELL``, so a concurrent change conflicts)."""
        from .migrations import _family, family_cells
        prefixes, kinds = _family(self.schema.model, type_name)
        served = None
        if self.scope is not None:
            # A scoped extent is served from an index (the inverse of a role key, the scope index of an attribute
            # key), so its cost does not grow with the slices the caller cannot see (D116).
            served, found = self.scope.served(type_name, kinds, prefixes)
            if how is not None:
                how.update(found)
        if served is None:
            names = self.source.mutable_names
            names = names() if callable(names) else names
            served = family_cells(names, prefixes)
        out = []
        for name in served:
            record = self.reader.cell(name)
            if record is None or getattr(type(record), "__type_name__", None) not in kinds:
                continue
            reached(None, name, record)
            if in_period(record) and _scopes.in_scope(record, "extent"):
                out.append((MutableObject(name), record))     # at a query's date, a record outside its period is not
        return out                                            # read (D109); out of scope, neither (D116)

    def _reached(self, raws, holder=None, step=None, out=None, seen=None) -> list:
        """Append to ``out`` each ``(stored value, member)`` of ``raws`` not yet ``seen``, followed (through a role
        bound by lineage, to the member that holds at the date read, D111); with a ``holder``, every member is reported
        as reached through its ``step`` (:func:`~proto_db.semantic.expressions.reached`)."""
        out = [] if out is None else out
        seen = {} if seen is None else seen
        for raw in raws:
            key = _identity(raw)
            if key in seen:
                followed = seen[key]
            else:
                followed = seen[key] = self.reader.follow(raw) if holder is None else \
                    self.reader.follow_role(holder, step, raw)
                if followed is not MISSING and in_period(followed) and self._scope_via(followed):
                    out.append((raw, followed))
            if holder is not None and followed is not MISSING:
                reached(holder, step, followed)
            elif holder is None:
                charged(followed)               # no holder to report it to: charged to the budget alone (D123)
        return out

    def _scope_via(self, member) -> bool:
        """The scope conjunct of a ``via`` step (D116): whether the member it reached is in the session's scope (always,
        unscoped).  One method, so that a test build can drop it from this step alone and see the leak tests fail."""
        return _scopes.in_scope(member, "via")

    def _static_types(self, origin) -> tuple:
        """The roles a ``via`` from a cell crosses, ``[(owner type, role)]``, and its members' type, as the
        catalog declares them (``None`` when not known: a root origin); an extent crosses none and its members are
        of its type (subtypes included)."""
        if self.schema is not None and origin[0] == "extent":
            return [], origin[1]
        if self.schema is None or origin[0] != "via" or origin[1][0] != "cell":
            return [], None
        type_name = origin[1][1].rsplit("#", 1)[0]
        used = []
        for role in origin[2:]:
            element = self.schema.element(type_name, role)
            if element is None or "target" not in element:
                return used, None
            used.append((type_name, role))
            type_name = element["target"]
        return used, type_name

    def _members(self, origin, where) -> tuple:
        """``(members as (stored value, record) pairs, explain, members' type, roles crossed)``."""
        conjuncts = [] if where is None else list(where[1:]) if where[0] == "and" else [where]
        used, member_type = self._static_types(origin)
        source = {"from": copy.deepcopy(origin)}
        if origin[0] == "via":
            elements = _tagged(_FROM, self._traverse, origin[1], origin[2:-1])
            last = origin[-1]
            if len(elements) == 1 and is_atom(elements[0][1]):
                record = elements[0][1]
                collection = _stored_step(record, last)
                if self.schema is None:
                    if isinstance(collection, (List, Set)):
                        return (*self._indexed(collection, None, conjuncts, source, record, last), None, used)
                else:
                    owner_type = getattr(type(record), "__type_name__", None)
                    element = self.schema.element(owner_type, last) if self.schema.has(owner_type) else None
                    if element is not None and "target" in element and not single_end(element):
                        info = self.schema.end_index(owner_type, last)
                        served = None
                        if self.scope is not None and not _unset(collection):
                            raw = elements[0][0]
                            collection, served = self.scope.end_slice(
                                record, last, collection, raw.name if isinstance(raw, MutableObject) else None)
                            collection = None if collection is _scopes.EMPTY else collection
                        return (*self._indexed(None if _unset(collection) else collection, info, conjuncts,
                                               source, record, last, served=served),
                                member_type or info.member_type, used)
            pairs = _tagged(_FROM, self._traverse, origin[1], origin[2:])
        elif origin[0] == "extent":
            how: dict = {}
            pairs = _tagged(_FROM, self._extent, origin[1], how)
            if how:
                source["scope"] = [how]     # how the scoped extent was served (D116)
        else:
            pairs = _tagged(_FROM, self._traverse, origin, ())
        if self.scope is not None and "scope" not in source:
            source["scope"] = [{"served_by": "residual", "step": "via"}]
        kept = _tagged(_WHERE, self._satisfying, [(raw, m) for raw, m in pairs if is_atom(m)], conjuncts)
        return kept, {**source, "plan": None, "indexed": [], "residual": copy.deepcopy(conjuncts)}, member_type, used

    def _row_version(self, raw, member) -> Version:
        return Version(self.session, member, _handle_of(raw), bound=isinstance(raw, dict))

    def _satisfying(self, pairs, conjuncts) -> list:
        """The ``(stored value, member)`` pairs whose member satisfies every conjunct."""
        return [(raw, member) for raw, member in pairs if all(self._holds(c, member) for c in conjuncts)]

    def _holds(self, conjunct, member) -> bool:
        return _truth("where", evaluate(conjunct, member, reader=self.reader), "a conjunct of the where")

    def _indexed(self, collection, info: _EndIndex | None, conjuncts, source, holder=None, step=None,
                 served=None) -> tuple:
        """The members of the stored ``collection`` of the end ``info`` that satisfy ``conjuncts``: what the
        planner can answer exactly goes to it over the collection (its indexes), the rest is a residual.
        With ``info=None`` (no catalog) the collection's stored structure decides: over records, a conjunct
        on one stored attribute plans (evaluation reads stored values only, as the planner does); over
        entries or handles, nothing does.  Deciding that costs one pass over the elements' kinds, made only
        when some conjunct could plan.  ``holder`` is the record whose attribute ``step`` holds the collection:
        while a check of reached members is held (:func:`~proto_db.semantic.expressions.checking_reached`),
        every member of the collection is reported, before the plan runs."""
        planned, candidates, indexed, residual = [], [], [], []
        allowed = None
        if self.scope is not None:          # the scope conjunct of the end's members: a test of each (D116)
            # Served by the per-end index (D150), the collection is the caller's bucket: only its members are tested.
            source = {**source, "scope": [{"served_by": "residual", "step": "via"} if served is None
                                          else {**served, "step": "via"}]}
        if info is None:
            # No catalog says what the collection holds, and no stored metadata does: its elements do.  It
            # plans only when every element is a record (a handle or an entry would be read by the planner
            # as itself, where evaluation follows it to its member); entries are unwrapped either way.
            entries = True
            if collection is not None and collection.count \
                    and any(to_planner(conjunct) is not None for conjunct in conjuncts) \
                    and _tagged(_FROM, _holds_records_only, collection):
                allowed = _ANY_NAME
        elif info.entries:
            entries = True
            if info.key.attribute in self.schema.plannable(info.key.target):
                allowed = frozenset({"key"})
        else:
            entries = False
            if info.records:
                allowed = self.schema.plannable(info.member_type)
        for conjunct in conjuncts:
            candidate = _rewrite(conjunct, info.key.role, info.key.attribute) if info is not None and info.entries \
                else conjunct
            term = to_planner(candidate) if allowed is not None and _reads_only(candidate, allowed) else None
            if term is None:
                residual.append(conjunct)
            else:
                planned.append(term)
                candidates.append(candidate)
                indexed.append(conjunct)
        if collection is None:
            return [], {**source, "plan": None, "indexed": copy.deepcopy(indexed), "residual": copy.deepcopy(residual)}
        kinds = _planned_comparisons(candidates) if refusing() else ()
        if (holder is not None and checking()) or kinds:
            elements = list(collection.elements())          # one walk of the end serves both checks
            if holder is not None and checking():
                # Every member of the end is checked, not only those the plan keeps: whether the check refuses
                # must not depend on what the where selects (no yes/no answer about a member it would refuse).
                _tagged(_FROM, self._reached, [unwrap_entry(element) if entries else element
                                               for element in elements], holder, step)
            if kinds:
                # Under the agent-query rules a comparison across kinds is refused (spec section 11, R283), but the
                # planner answers a planned comparison without the evaluator: it is checked here on every element
                # of the end, by the stored value the planner reads.  Agent queries only.
                checked = elements if self.scope is None else \
                    [e for e in elements if self.scope.holds(unwrap_entry(e) if entries else e, "via")]
                _tagged(_WHERE, _check_planned_kinds, checked, kinds)     # in the slice only (D118)
        query = from_collection(collection)
        if planned:
            query = query.where(planned[0] if len(planned) == 1 else And(*planned))
        plan = query.explain()
        if self.scope is not None:
            plan = _plan_shape(plan)        # its counts and estimates are of every slice the end holds (D118)
        listed = _tagged(_WHERE if planned else _FROM, query.to_list)
        reached = _tagged(_FROM, self._reached, [unwrap_entry(element) if entries else element for element in listed])
        members = _tagged(_WHERE, self._satisfying, reached, residual)
        return members, {**source, "plan": plan, "indexed": copy.deepcopy(indexed), "residual": copy.deepcopy(residual)}

    def _terms(self, used: list, types: list, reads: list) -> list:
        """The catalog elements the query used, with their certification: the roles it crossed and the
        attributes (and the roles of their paths) it read on its members."""
        out, seen = [], set()

        def add(type_name, name):
            element = self.schema.lookup(type_name, name)       # an alias names the element by its current name
            if element is None or (type_name, element["name"]) in seen:
                return element
            name = element["name"]
            seen.add((type_name, name))
            certification = element.get("certification", self.schema.entity(type_name).get("certification"))
            out.append({"type_name": type_name, "name": name, "kind": _kind(element), "certification": certification})
            return element

        for type_name, role in used:
            add(type_name, role)
        paths = []
        for tree in reads:
            stack = [tree]
            while stack:
                node = stack.pop()
                if isinstance(node, list) and node and isinstance(node[0], str):
                    if node[0] == "attr":
                        paths.append(node[1:])
                    elif node[0] != "const":
                        stack.extend(child for child in node[1:] if isinstance(child, list))
        for type_name in types:
            for path in paths:
                owner = type_name
                for step in path:
                    element = add(owner, step) if owner is not None and self.schema.has(owner) else None
                    owner = element.get("target") if element is not None else None
        return out


def _planned_comparisons(candidates) -> tuple:
    """The comparisons of the planned conjuncts ``candidates`` (each a one-step ``attr`` against a ``const``, the
    shape :func:`~proto_db.semantic.expressions.to_planner` plans) whose constant is present and orderable, in
    the order they appear (conjunct by conjunct, left to right, under ``and``, ``or`` and ``not`` alike: the index
    answers every one of them over the whole end), as ``(operator, name, constant, attr_left, constant's rank)``."""
    found, stack = [], list(reversed(candidates))
    while stack:
        node = stack.pop()
        if not (isinstance(node, list) and node and isinstance(node[0], str)):
            continue
        if node[0] in ("==", "!=", "<", "<=", ">", ">="):
            left, right = node[1], node[2]
            attr_left = left[0] == "attr" and right[0] == "const"
            if not (attr_left or (right[0] == "attr" and left[0] == "const")):
                continue
            (name,), value = (left[1:], right[1]) if attr_left else (right[1:], left[1])
            value = canonical(value)
            if value is not MISSING and value is not None and is_orderable(value):
                found.append((node[0], name, value, attr_left, order_key(value)[0]))
        elif node[0] != "const":
            stack.extend(reversed(node[1:]))
    return tuple(found)


def _check_planned_kinds(elements, kinds) -> None:
    """Refuse a planned comparison across kinds (:func:`~proto_db.semantic.expressions.check_kinds`) on any of
    ``elements``, each read as the planner reads it: its stored value, MISSING when absent (no default).  Each
    attribute is read and ranked once per element; on an element, the first mismatching comparison in ``kinds``'
    order is the one the message names."""
    for element in elements:
        ranks: dict = {}
        for op, name, value, attr_left, value_rank in kinds:
            if name not in ranks:
                stored = _stored_step(element, name)
                orderable = stored is not MISSING and stored is not None and is_orderable(stored)
                ranks[name] = (stored, order_key(stored)[0] if orderable else None)
            stored, rank = ranks[name]
            if rank is not None and rank != value_rank:
                check_kinds(op, stored, value) if attr_left else check_kinds(op, value, stored)


def _plan_shape(plan):
    """The explain ``plan`` of a planner query over a stored collection without what it says about the collection's
    content: only its text and boolean fields (the plan's kind, the collection's kind, the index names), its lists of
    text and its children, so a scoped read never learns from a plan how many members the end holds in every slice
    (D118).  Fail closed: a number, an estimate or any other value is left out."""
    if not isinstance(plan, Mapping):
        return None
    out = {}
    for key, value in plan.items():
        if key == "children" and isinstance(value, (list, tuple)):
            out[key] = [_plan_shape(child) for child in value]
        elif value is None or isinstance(value, (str, bool)):
            out[key] = value
        elif isinstance(value, (list, tuple)) and all(isinstance(item, str) for item in value):
            out[key] = list(value)
    return out


def _linked(value, role: str | None) -> list:
    """The handles a stored end value designates: the handle of a ``one`` end (bound or not), the members of a
    collection (entries unwrapped); with ``role``, the value of that role of each relationship atom it holds."""
    if _unset(value):
        return []
    if hasattr(value, "elements") and not isinstance(value, DBObject):
        members = [unwrap_entry(element) for element in value.elements()]
    else:
        members = [value]
    if role is not None:
        members = [_stored_step(member, role) for member in members if isinstance(member, DBObject)]
    return [handle for handle in (_handle_of(member) for member in members) if handle is not None]


def _as_key(value):
    """A maintained key as an entry stores it: ``UNKNOWN`` and ``NO_VALUE`` are no key (``MISSING``; D83)."""
    return MISSING if value is UNKNOWN or value is NO_VALUE else value


def _same_key(old, new) -> bool:
    if old is MISSING or new is MISSING:
        return old is new
    return type(old) is type(new) and values_equal(old, new)


def _rewrite(node, role: str, attribute: str):
    """``node`` with every ``["attr", role, attribute]`` as ``["attr", "key"]`` (preflight F17)."""
    if not isinstance(node, list) or not node or not isinstance(node[0], str):
        return node
    if node[0] == "attr":
        return ["attr", "key"] if node[1:] == [role, attribute] else node
    if node[0] == "const":
        return node
    return [node[0], *(_rewrite(child, role, attribute) for child in node[1:])]


class _AnyName:
    """Every attribute name (a stored collection of records without a catalog: every stored value plans)."""

    def __contains__(self, name) -> bool:
        return True


_ANY_NAME = _AnyName()


#: The values an ``order_by`` puts after every present value, in either direction, in this order (D79, D83).
_LAST = (UNKNOWN, NO_VALUE, MISSING)


def _sort_key(value, descending: bool) -> tuple:
    """The sort key of ``value`` for one pass of an ``order_by`` (the sort is reversed when ``descending``): an
    UNKNOWN, a NO_VALUE and a MISSING value end up last in either direction, in that order (D83)."""
    for index, last in enumerate(_LAST):
        if value is last:
            return (0, -index) if descending else (1, index)
    return (1 if descending else 0, order_key(value))


def _skipped_caveats(tree: Mapping, counts: dict) -> list:
    """The caveats ``{"kind": "skipped_unknown", "skipped": n, "path"}`` of the query ``tree`` (D83): one per
    aggregate term of the tree that skipped ``n > 0`` UNKNOWN values (``counts``, from
    :func:`~proto_db.semantic.expressions.counting_skipped`), ``path`` being the slash path of the term (as the rule
    caveats and the diagnostics name terms): ``/aggregate/1`` for the query's aggregate, ``<path of the
    aggregate node>/2`` for an aggregate inside a ``where``, ``group_by`` or ``order_by`` term.  In the order of
    the tree: ``where``, ``aggregate``, ``group_by``, ``order_by``, each depth first."""
    if not counts:
        return []
    parts = [("/where", tree.get("where"))]
    aggregate = tree.get("aggregate")
    if aggregate and len(aggregate) > 1:
        parts.append(("/aggregate/1", aggregate[1]))
    parts += [(f"/group_by/{i}", term) for i, term in enumerate(tree.get("group_by") or ())]
    parts += [(f"/order_by/{i}/0", term) for i, (term, _) in enumerate(tree.get("order_by") or ())
              if term != "aggregate"]
    remaining, found = dict(counts), []

    def note(node, path: str) -> None:
        skipped = remaining.pop(id(node), 0)
        if skipped:
            found.append({"kind": "skipped_unknown", "skipped": skipped, "path": path})
    for path, term in parts:
        if term is None:
            continue
        if path == "/aggregate/1":
            note(term, path)
        stack = [(term, path)]
        while stack:
            node, here = stack.pop()
            if not isinstance(node, list) or not node or not isinstance(node[0], str) or node[0] == "const":
                continue
            if node[0] in AGGREGATES and node[0] != "count" and len(node) > 2:
                note(node[2], f"{here}/2")
            stack.extend(reversed([(child, f"{here}/{i}") for i, child in enumerate(node[1:], start=1)]))
    return found


def _check_instantiable(schema, type_name: str, entity: Mapping, where: str) -> None:
    """Refuse an entity whose type is ``type_name`` itself when the type is abstract or complete (spec section 11,
    D84): ``ProtoValidationError`` naming the subtypes an entity may be of instead."""
    for field, why in (("abstract", "no entity is of the type itself"),
                       ("complete", "every entity is of one of its subtypes")):
        if entity.get(field):
            below = sorted(name for name in schema.subtypes(type_name) if name != type_name)
            raise _invalid(f"{where}: {type_name!r} is {field}: {why}; an entity is of one of its subtypes "
                           f"{below}")


def _check_not_disjoint(model: Mapping, current: str, type_name: str, where: str) -> None:
    """Refuse a reclassification from ``current`` to ``type_name`` when a type of one's linearization is disjoint with a
    type of the other's (spec section 11, D84): the entity would be, over its history, of two disjoint types."""
    entities = model["entities"]
    targets = set(_compose.linearization(model, type_name))
    for node in _compose.linearization(model, current):
        clash = sorted(set(entities[node].get("disjoint_with", ())) & targets)
        if clash:
            raise _invalid(f"{where}: {node!r} and {clash[0]!r} are disjoint: no entity of one becomes one of the "
                           f"other")


def _check_enumeration(model: Mapping, element: Mapping, value, type_name: str, where: str,
                       cell: str | None = None) -> None:
    """Refuse ``value`` as the value of the field ``element`` of ``type_name`` when the field names an enforced
    enumeration (spec section 11, D84) that does not declare it: ``ProtoConstraintError`` named
    ``<type>.<field>.enumeration``.  Nil clears the field; ``UNKNOWN`` and ``NO_VALUE`` are the opt-in of D83.  An
    enumeration that is not enforced is an operational rule of level ``described``: never checked."""
    name = element.get("enumeration")
    if name is None or value is None or value is UNKNOWN or value is NO_VALUE:
        return
    found = model.get("enumerations", {}).get(name)
    if found is None:       # composition makes it impossible; a catalog that says so is not trusted (fail closed)
        raise ProtoCorruptionError(f"{where}: {type_name}.{element['name']} names the enumeration {name!r}, which the "
                                   f"semantic catalog does not declare")
    if not found.get("enforced"):
        return
    if type(value) is str and value in found["values"]:
        return
    rule = f"{type_name}.{element['name']}.enumeration"
    raise refused(ProtoConstraintError(f"{where}: {value!r} is not a value of the enforced enumeration {name!r} of "
                               f"{type_name}.{element['name']}: {list(found['values'])}",
                               constraint=rule, meaning=found.get("meaning") or f"A value of {name}", entity=cell,
                               values={element["name"]: value}), "rule.values", field=element["name"])


def _check_transition(element: Mapping, old, new, type_name: str, where: str, cell: str) -> None:
    """Refuse the update of the field ``element`` of ``type_name`` from ``old`` (its current value, the default when it
    holds none) to ``new`` when ``old`` is a state of its lifecycle (a declared value; Task 21, D84) and ``new`` is
    not one of the states ``old`` moves to: ``ProtoConstraintError`` named ``<type>.<field>.transitions``.  A state that
    is not a key of the lifecycle is final.  Writing the current value again is no transition; a field without a state
    (nil, unset without a default, ``UNKNOWN``, ``NO_VALUE``) may take any value, as at creation."""
    if type(old) is not str or old not in element.get("values", ()) or (type(new) is str and new == old):
        return
    allowed = element["transitions"].get(old, ())
    if type(new) is str and new in allowed:
        return
    name = element["name"]
    shown = "nil" if new is None else new if type(new) is str else describe_operand(new)
    successors = ", ".join(allowed) if allowed else f"none, {old} is a final state"
    raise refused(ProtoConstraintError(f"{where}: {old} -> {shown} is not a transition of the lifecycle of "
                                       f"{type_name}.{name} "
                               f"(from {old}: {successors})",
                               constraint=f"{type_name}.{name}.transitions",
                               meaning=f"The lifecycle of {type_name}.{name}", entity=cell, values={name: new}),
                  "rule.transition", field=name)


def _without_value(element: Mapping, value, defaults: bool) -> bool:
    """Whether a field holding ``value`` has no value: nil, or absent without a default (when ``defaults``)."""
    return value is None or (value is MISSING and not (defaults and "default" in element))


def _missing_required(type_name: str, missing: list, message: str, cell: str | None = None) -> ProtoConstraintError:
    """The refusal of a write that leaves the required fields ``missing`` of ``type_name`` without a value: like every
    structural rule refused at write (a cardinality, an enforced value type or enumeration), a
    ``ProtoConstraintError``, named after the first missing field's rule ``<type>.<field>.required`` (the one a
    ``tighten`` migration audits), with every missing field ``MISSING`` in its ``values`` (Task 22h)."""
    first = missing[0]
    return refused(ProtoConstraintError(message, constraint=f"{type_name}.{first}.required",
                                meaning=f"Every {type_name} has a {first}", entity=cell,
                                values={name: MISSING for name in missing}), "rule.required", field=first)


def _check_absence(element: Mapping, value, type_name: str, where: str) -> None:
    """Refuse ``UNKNOWN`` or ``NO_VALUE`` as the value of a field that does not declare ``unknown_allowed`` (D83):
    the distinction is opt-in per attribute, so every other field keeps reading ``None`` for absent (E5)."""
    if (value is UNKNOWN or value is NO_VALUE) and not element.get("unknown_allowed"):
        raise _invalid(f"{where}: {element['name']!r} of {type_name!r} does not declare unknown_allowed, so it "
                       f"cannot hold {value!r}")


def _checked_order(clause: str, value) -> None:
    """Refuse a ``group_by`` or ``order_by`` value that no order ranks (a list, a map, NaN); MISSING is ranked."""
    if value is not MISSING and not is_orderable(value):
        raise _operand_error(f"The query's {clause!r} needs values that have an order, not {describe_operand(value)}",
                             value)


def check_query(tree) -> None:
    """Check the shape of a query tree (spec section 11), before anything is read: its keys, a ``from`` that
    is a ``via`` from a root or a cell, a bare root or a type's extent (``["extent", type name]``), a ``where`` and an ``aggregate`` term that are
    expressions of the language, an ``aggregate`` that is ``["count"]`` or ``[op, term]``, ``group_by``, ``order_by`` and ``limit``, a ``select``
    that is a list of attribute paths.  ``ProtoValidationError`` names what is wrong."""
    if not isinstance(tree, Mapping):
        raise _invalid(f"A query is a mapping, not {type(tree).__name__}")
    unknown = sorted(set(tree) - _QUERY_KEYS)
    if unknown:
        raise _invalid(f"A query has the keys {sorted(_QUERY_KEYS)}; unknown keys {unknown}")
    origin = tree.get("from")
    if not isinstance(origin, list) or not origin or origin[0] not in ("via", "root", "extent"):
        raise _invalid(f"A query's 'from' is a via expression, a bare root or a type's extent, not {origin!r}")
    if origin[0] == "extent":
        if len(origin) != 2 or not isinstance(origin[1], str) or not origin[1]:
            raise _invalid(f"A query's 'from' extent is [\"extent\", <type name>], not {origin!r}")
    else:
        check_ast(origin, in_query=True)
    if origin[0] == "via" and origin[1][0] == "self":
        raise _invalid("A query has no current element: its 'from' starts at a root or a cell")
    if tree.get("where") is not None:
        check_ast(tree["where"], in_query=True)
    select = tree.get("select")
    if select is not None and (isinstance(select, str) or not isinstance(select, (list, tuple))
                               or not all(isinstance(n, str) and n and all(n.split(".")) for n in select)):
        raise _invalid(f"A query's 'select' is a list of attribute paths, not {select!r}")
    aggregate = tree.get("aggregate")
    if aggregate is not None:
        if not isinstance(aggregate, list) or not aggregate or aggregate[0] not in AGGREGATES \
                or len(aggregate) != (1 if aggregate[0] == "count" else 2):
            raise _invalid(f"A query's 'aggregate' is ['count'] or [op, term] with op one of sum, min, max, avg, "
                           f"not {aggregate!r}")
        if aggregate[0] != "count":
            check_ast(aggregate[1], in_query=True)
    group_by, order_by, limit = tree.get("group_by"), tree.get("order_by"), tree.get("limit")
    if group_by is not None:
        if aggregate is None:
            raise _invalid("A query's 'group_by' needs an 'aggregate': it gives one row per group")
        if not isinstance(group_by, list) or not group_by:
            raise _invalid(f"A query's 'group_by' is a non-empty list of terms, not {group_by!r}")
        for term in group_by:
            check_ast(term, in_query=True)
    if order_by is not None:
        if not isinstance(order_by, list) or not order_by or not all(
                isinstance(item, list) and len(item) == 2 and item[1] in ("asc", "desc") for item in order_by):
            raise _invalid(f"A query's 'order_by' is a non-empty list of [term, 'asc' | 'desc'] items, not "
                           f"{order_by!r}")
        for term, _ in order_by:
            if term == "aggregate":
                if group_by is None:
                    raise _invalid("An 'order_by' term 'aggregate' needs a 'group_by'")
                continue
            check_ast(term, in_query=True)
            if group_by is not None and term not in group_by:
                raise _invalid(f"A grouped query's 'order_by' terms are its group terms or 'aggregate', not {term!r}")
        if aggregate is not None and group_by is None:
            raise _invalid("An 'order_by' with an 'aggregate' needs a 'group_by': an aggregate alone is one row")
    if limit is not None and (type(limit) is not int or limit < 1):
        raise _invalid(f"A query's 'limit' is an int of at least 1, not {limit!r}")
    of_type = tree.get("of_type")
    if of_type is not None and (not isinstance(of_type, str) or not of_type):
        raise _invalid(f"A query's 'of_type' is a type name, not {of_type!r}")
    if "valid_at" in tree and not isinstance(tree["valid_at"], datetime.date):
        raise _invalid(f"A query's 'valid_at' is the instant it reads the world at: a date or a datetime, of the kind "
                       f"of the periods it reads (an agent gives it as ISO 8601 text), not "
                       f"{describe_operand(tree['valid_at'])}")
    if "since" in tree:
        since = tree["since"]
        if not (isinstance(since, str) and since) and not (type(since) is int and since >= 0):
            raise _invalid(f"A query's 'since' is the version a series started at: the 'ref' of a version an answer "
                           f"gave (a base64 string) or a version number from history (an int of at least 0), not "
                           f"{since!r}")


def query_stored(snapshot, tree, *, with_members: bool = False, selection=None) -> dict:
    """Run the query ``tree`` with the session's engine over the stored structure of ``snapshot`` alone:
    no catalog (no defaults, ``of_type`` is the stored type, no terms), the stored collections' indexes
    where their structure allows (see :meth:`Operations._indexed`), and no reserved root.  The agent
    interface's raw mode (:mod:`proto_db.agent.operations`)."""
    return Operations(None, snapshot, None, reader=StoredReader(snapshot)).query(tree, with_members=with_members,
                                                                                 selection=selection)


def _holds_records_only(collection) -> bool:
    """Whether every element of the stored ``collection`` is a record, neither an identity handle nor an entry
    (raw planning, :meth:`Operations._indexed`): one pass over its elements."""
    return all(is_atom(element) and unwrap_entry(element) is element for element in collection.elements())


def _reads_only(node, names) -> bool:
    """Whether every ``attr`` of ``node`` is one step naming one of ``names``."""
    stack = [node]
    while stack:
        item = stack.pop()
        if isinstance(item, list) and item and isinstance(item[0], str):
            if item[0] == "attr":
                if len(item) != 2 or item[1] not in names:
                    return False
            elif item[0] != "const":
                stack.extend(item[1:])
    return True
