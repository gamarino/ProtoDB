"""The kind of an expression's value, read from the kinds the composed catalog declares (Task 22g; D89, D90).

The expression language (R264) defines ``+``, ``-``, ``*``, ``/`` and the ``sum`` and ``avg`` aggregates over int and
decimal operands only, and ``and``, ``or`` and ``not`` over booleans; any other operand raises when it is read.  The catalog declares the kind of every stored field (``value_type``), so
for most terms the kind of the value is known before anything is read:

- :func:`term_kind` gives the kind a term evaluates to (``"int"``, ``"decimal"``, ``"bool"``, a value kind of the
  catalog) or ``None`` when the catalog does not say.  A ``sum`` has the kind of its term, an ``avg`` and a ``/`` are
  decimal, a ``count`` is an int.  The query engine uses it so that an aggregate answers in its term's kind even over
  no member (a decimal sum over nothing is the decimal 0, D89), and a computed attribute in its expression's kind.
- :func:`check_expressions` refuses, at install, an expression of the model that can never be evaluated: an
  arithmetic or aggregate operand of a declared kind the operator does not take (a ``float`` field divided, a ``str``
  summed), a boolean operator over a value that is not a boolean (D90).  Before, such an expression installed and
  then failed on every read.  A comparison of two kinds that are never equal is not refused: D28 defines it (false),
  and a derived field may rely on that total function.

- :func:`query_refusals` judges a query tree the same way before it is run (Task 22h, D93), and also refuses a
  comparison of two terms whose declared kinds are never equal or ordered (a date with a text): D28 makes it false
  for every value, which a query of a person's or an agent's question never means.  Every query over the catalog (a
  program's and the agent's) refuses such a query before anything is read, whatever is stored, and ``check_query``
  reports it (``wrong_kind``).

Only what the catalog declares is judged: a term whose kind is not known (an untyped field, a root origin, a step
past a field) is never refused, and evaluation keeps its own checks.  Engine code over catalog records: nothing is
evaluated and nothing is read (P-C).
"""
from __future__ import annotations

import uuid
from collections.abc import Collection, Mapping
from datetime import date, datetime, time, timedelta
from decimal import Decimal

from ..errors import ProtoValidationError
from .expressions import AGGREGATES, ARITHMETIC, COMPARISONS, PREDICATES

__all__ = ["term_kind", "check_expression", "check_expressions", "in_kind", "query_refusals", "period_refusal"]

#: The kinds arithmetic, ``sum`` and ``avg`` take (R264).
NUMBERS = frozenset({"int", "decimal"})
def _constant_kind(value):
    if isinstance(value, bool):
        return "bool"
    if isinstance(value, int):
        return "int"
    for kind, sample in (("decimal", Decimal), ("float", float), ("str", str), ("bytes", bytes),
                         ("datetime", datetime), ("date", date), ("time", time), ("timedelta", timedelta),
                         ("uuid", uuid.UUID)):
        if isinstance(value, sample):
            return kind
    return None


class _IllKinded(Exception):
    """Internal: the expression applies an operator to a declared kind it does not take; ``repair`` says what to
    write instead."""

    def __init__(self, message: str, repair: str):
        super().__init__(message)
        self.repair = repair


#: What to write instead, by the operator family the refusal is about.
_NUMBER_REPAIR = ("the expression language computes over int and decimal values only (a float has no exact "
                  "arithmetic): declare the fields it computes with as decimal (a Decimal field) or int, or compute "
                  "the value in Python where a float is wanted")
_BOOLEAN_REPAIR = "make a boolean of the value first, with a comparison (for instance 'x != 0' or 'x == \"yes\"')"


_PERIOD_REPAIR = ("apply 'valid_at' to the records of a type that declares a period (__validity__ = Validity(...)), "
                  "or leave it out")


class _Kinds:
    """The kind of the terms of expressions over the composed ``entities``.  With ``strict``, an operator applied to
    a declared kind it does not take raises :class:`_IllKinded` naming them; otherwise its kind is ``None``.  With
    ``periods``, a ``valid_at`` (D109) on records whose type declares no period, or at an instant of another kind
    than the period's, raises :class:`_IllKinded` whatever ``strict`` is."""

    def __init__(self, entities: Mapping, strict: bool, periods: bool = False):
        self.entities = entities
        self.strict = strict
        self.periods = periods or strict
        self._active: set = set()

    def _element(self, type_name, step):
        entity = self.entities.get(type_name) if type_name is not None else None
        if entity is None or not isinstance(step, str):
            return None
        return next((e for key in ("attributes", "roles") for e in entity.get(key, ()) if e.get("name") == step),
                    None)

    def _refuse(self, message: str, repair: str):
        if self.strict:
            raise _IllKinded(message, repair)
        return None

    def _path(self, type_name, steps):
        """``(owner type, element)`` the ``attr`` path ``steps`` reads on ``type_name``, or ``(None, None)``."""
        for step in steps[:-1]:
            element = self._element(type_name, step)
            if element is None or element.get("target") not in self.entities:
                return None, None
            type_name = element["target"]
        return type_name, self._element(type_name, steps[-1]) if steps else None

    def element_kind(self, type_name, element):
        """The kind of the value of the element ``element`` of ``type_name``: its ``value_type``, or the kind of its
        expression; ``None`` when not known (a role, an untyped field, an expression being read)."""
        if "expression" in element:
            key = (type_name, element["name"])
            if key in self._active:
                return None
            self._active.add(key)
            strict, self.strict = self.strict, False     # an element read is judged where it is declared, not here
            try:
                return self.of(element["expression"]["ast"], type_name)
            finally:
                self.strict = strict
                self._active.discard(key)
        if "target" in element:
            return None
        return element.get("value_type")

    def _members_type(self, over, type_name):
        """The type of the members an aggregate's ``over`` (a role name or a ``via`` from ``self``) reaches."""
        steps = [over] if isinstance(over, str) else \
            list(over[2:]) if isinstance(over, list) and over[:2] == ["via", ["self"]] else None
        if steps is None:
            return None
        for step in steps:
            element = self._element(type_name, step)
            if element is None or element.get("target") not in self.entities:
                return None
            type_name = element["target"]
        return type_name

    def _number(self, op: str, kind, what: str):
        if kind is not None and kind not in NUMBERS:
            return self._refuse(f"operator {op!r} takes int and decimal operands only, and {what} is a {kind}",
                                _NUMBER_REPAIR)
        return kind

    def of(self, node, type_name):
        """The kind of the term ``node`` evaluated on an entity of ``type_name`` (``None``: not known)."""
        if not (isinstance(node, list) and node and isinstance(node[0], str)):
            return None
        op, args = node[0], node[1:]
        if op == "const":
            return _constant_kind(args[0]) if args else None
        if op == "attr":
            owner, element = self._path(type_name, list(args))
            return None if element is None else self.element_kind(owner, element)
        if op in ARITHMETIC:
            kinds = [self._number(op, self.of(arg, type_name), _what(arg)) for arg in args]
            if op == "/":
                return "decimal"
            if None in kinds:
                return None
            return "int" if all(kind == "int" for kind in kinds) else "decimal"
        if op in COMPARISONS:
            # D28: a comparison of two values of different kinds is false, a total function a derived field may
            # rely on; it is not refused here (the agent's own comparisons are refused at the agent boundary).
            for arg in args:
                self.of(arg, type_name)
            return "bool"
        if op in ("and", "or", "not"):
            for arg in args:
                kind = self.of(arg, type_name)
                if kind is not None and kind != "bool":
                    self._refuse(f"operator {op!r} takes booleans, and {_what(arg)} is a {kind}", _BOOLEAN_REPAIR)
            return "bool"
        if op in PREDICATES or op == "in":
            for arg in args:
                self.of(arg, type_name)
            return "bool"
        if op == "valid_at":
            instant = self.of(args[0], type_name) if args else None
            if self.periods and type_name is not None and type_name in self.entities:
                period = self.entities[type_name].get("validity")
                if not period:
                    raise _IllKinded(f"operator 'valid_at' reads the period of the record, and {type_name!r} has no "
                                     f"period", _PERIOD_REPAIR)
                if instant is not None and instant != period["kind"]:
                    raise _IllKinded(f"operator 'valid_at' reads the period of {type_name!r}, which is of "
                                     f"{period['kind']}s, at a {_shown(instant)}",
                                     f"give the instant as a {period['kind']}")
            return "bool"
        if op in AGGREGATES and args:
            members = self._members_type(args[0], type_name)
            if op == "count":
                for arg in args[1:]:
                    self.of(arg, members)
                return "int"
            term = self.of(args[1], members) if len(args) > 1 else None
            for arg in args[2:]:
                self.of(arg, members)
            if op in ("sum", "avg"):
                term = self._number(op, term, _what(args[1]) if len(args) > 1 else "its term")
                return "decimal" if op == "avg" else term
            return term
        return None


def period_refusal(entities: Mapping, type_name, ast):
    """The refusal (a message with its repair) of the operator ``valid_at`` (D109) in the term ``ast`` over records of
    ``type_name``: on records whose type declares no period, or at an instant of another kind than the period's;
    ``None`` when there is none or the catalog does not say.  Static: nothing is read."""
    try:
        _Kinds(entities, False, periods=True).of(ast, type_name)
    except _IllKinded as error:
        return f"{error}: {error.repair}"
    except (TypeError, KeyError, IndexError, AttributeError):
        return None
    return None


def _what(node) -> str:
    """How a message names the term ``node``: an attribute by its path, a constant by its kind, anything else as a
    term (never a value: a constant may be anything the module wrote)."""
    if isinstance(node, list) and node and node[0] == "attr":
        return repr(".".join(str(step) for step in node[1:]))
    if isinstance(node, list) and node and node[0] == "const":
        return "a constant"
    return "a term"


def term_kind(entities: Mapping, type_name, node):
    """The kind of the value of the term ``node`` on an entity of ``type_name`` in the composed ``entities``:
    ``"int"``, ``"decimal"``, ``"bool"`` or another value kind of the catalog, ``None`` when the catalog does not
    say.  Never raises."""
    try:
        return _Kinds(entities, False).of(node, type_name)
    except (TypeError, KeyError, IndexError, AttributeError):
        return None


def in_kind(value, kind):
    """``value`` given in the numeric ``kind`` it is declared to have: an int (never a bool) of a ``decimal`` term
    is the same number as a decimal (a sum over no member, or over ints an earlier writer stored); anything else is
    ``value`` itself."""
    if kind == "decimal" and type(value) is int:
        return Decimal(value)
    return value


def check_expression(entities: Mapping, type_name: str, name: str, ast, *, rule: bool = False) -> None:
    """Refuse (``ProtoValidationError``) the expression ``ast`` of the element ``name`` of ``type_name`` (a computed
    attribute, an aggregate or a defined concept; a rule with ``rule``) when it applies an operator to a declared kind
    of the composed ``entities`` it does not take: the message names the element, why, and what to write instead."""
    try:
        _Kinds(entities, True).of(ast, type_name)
    except _IllKinded as error:
        what = "rule" if rule else "computed attribute"
        raise ProtoValidationError(
            f"The {what} {type_name}.{name} cannot be evaluated over the kinds the model declares: {error}.  "
            f"Instead, {error.repair}") from None


def check_expressions(entities: Mapping, modules: Collection[str]) -> None:
    """Refuse (``ProtoValidationError``) an expression of the composed ``entities`` that one of ``modules`` declares
    (in its ``provenance``) and that applies an operator to a declared kind it does not take: a computed attribute,
    an aggregate or a rule that can never be evaluated, or never be true.  The message names the type, the element
    and why, and what to write instead."""
    for type_name, entity in sorted(entities.items()):
        for key in ("attributes", "constraints"):
            for element in entity.get(key, ()):
                if "expression" in element and "inherited_from" not in element \
                        and set(element.get("provenance", ())) & set(modules):
                    check_expression(entities, type_name, element["name"], element["expression"]["ast"],
                                     rule=key == "constraints")


# -- queries (Task 22h, D93) --------------------------------------------------------------------------------------

#: The D28 type rank of the values of each declared kind, by the name a refusal gives it: values of two of them are
#: never equal or ordered.  (A datetime with a time zone and one without are two ranks; the catalog declares one
#: ``datetime`` kind for both, so they are not told apart here and evaluation keeps its own check.)
_RANKS = {"int": "number", "decimal": "number", "float": "number", "bool": "boolean", "str": "text",
          "bytes": "bytes", "date": "date", "time": "time", "datetime": "datetime", "timedelta": "duration",
          "uuid": "uuid"}

#: How the agent's JSON spells a constant of a kind JSON has no literal for (``operations.from_json``).
_SPELLED = {"date": '{"date": "YYYY-MM-DD"}', "datetime": '{"datetime": "YYYY-MM-DDTHH:MM:SS"}',
            "time": '{"time": "HH:MM:SS"}', "decimal": '{"decimal": "10.50"}', "bytes": '{"bytes": base64}'}


def _shown(kind) -> str:
    """The name a refusal gives the kind ``kind``: its rank's (a ``str`` is a text), a float by its own name."""
    return "float" if kind == "float" else _RANKS.get(kind, kind)


def _const(node) -> bool:
    return isinstance(node, list) and bool(node) and node[0] == "const"


class _Judge:
    """One walk of :func:`query_refusals`: the refusals found so far, with the kinds of the composed ``entities``."""

    def __init__(self, entities: Mapping):
        self.kinds = _Kinds(entities, False)
        self.found: list = []

    def subject(self, node, type_name):
        """``(owner type, element)`` of the catalog element the term ``node`` reads, by which a refusal is reported:
        an attribute's, an aggregate's term's (or its role's), an arithmetic operand's; ``None`` for a constant."""
        if not (isinstance(node, list) and node and isinstance(node[0], str)):
            return None
        op, args = node[0], node[1:]
        if op == "attr" and args:
            owner, element = self.kinds._path(type_name, list(args))
            return None if element is None else (owner, element)
        if op in AGGREGATES and args:
            if len(args) > 1:
                found = self.subject(args[1], self.kinds._members_type(args[0], type_name))
                if found is not None:
                    return found
            element = self.kinds._element(type_name, args[0]) if isinstance(args[0], str) else None
            return None if element is None else (type_name, element)
        if op in ARITHMETIC:
            return next((found for found in (self.subject(arg, type_name) for arg in args) if found), None)
        return None

    def refuse(self, path: str, node, type_name, why: str, repair: str) -> None:
        subject = self.subject(node, type_name)
        if subject is not None:         # only a kind the catalog declares is judged
            self.found.append((path, why, repair, subject))

    def number(self, path: str, op: str, term, type_name) -> None:
        kind = self.kinds.of(term, type_name)
        if kind is not None and kind not in NUMBERS:
            self.refuse(path, term, type_name, f"operator {op!r} takes int and decimal operands only, and "
                        f"{_what(term)} is a {_shown(kind)}", "compute over int and decimal terms only")

    def compare(self, path: str, op: str, left, right, type_name) -> None:
        kinds = self.kinds.of(left, type_name), self.kinds.of(right, type_name)
        ranks = [_RANKS.get(kind) for kind in kinds]
        if None in ranks or ranks[0] == ranks[1]:
            return
        why = (f"operator {op!r} compares {_what(left)}, a {ranks[0]}, with {_what(right)}, a {ranks[1]}: values of "
               f"different kinds are never equal or ordered, so the comparison is false for every value")
        if _const(left) != _const(right):
            kind = kinds[1] if _const(left) else kinds[0]
            spelled = f" (in JSON, {_SPELLED[kind]})" if kind in _SPELLED else ""
            repair = f"write the constant as a {_shown(kind)}{spelled}"
        else:
            repair = "compare terms of one kind"
        # reported by the element of the side that reads one (the left's when both do)
        self.refuse(path, left if self.subject(left, type_name) is not None else right, type_name, why, repair)

    def among(self, path: str, term, constants, type_name) -> None:
        """An ``in`` of ``term`` among a list of ``constants``: refused when a constant's kind is of another rank than
        the term's declared kind (it never equals any value of the term; nil keeps its meaning)."""
        kind = self.kinds.of(term, type_name)
        rank = _RANKS.get(kind)
        if rank is None:
            return
        others = sorted({_RANKS.get(_constant_kind(value)) for value in constants} - {None, rank})
        if others:
            spelled = f" (in JSON, {_SPELLED[kind]})" if kind in _SPELLED else ""
            self.refuse(path, term, type_name,
                        f"operator 'in' looks for {_what(term)}, a {rank}, in a list of constants that holds a "
                        f"{' and a '.join(others)}: values of different kinds are never equal, so those constants "
                        f"never match", f"write the list's constants as a {_shown(kind)}{spelled}")

    def visit(self, node, type_name, path: str) -> None:
        if not (isinstance(node, list) and node and isinstance(node[0], str)) or node[0] in ("const", "attr"):
            return
        op, args = node[0], node[1:]
        if op in COMPARISONS and len(args) == 2:
            self.compare(path, op, args[0], args[1], type_name)
        elif op in ARITHMETIC:
            for arg in args:
                self.number(path, op, arg, type_name)
        elif op == "in" and len(args) == 2 and _const(args[1]) and len(args[1]) > 1 \
                and isinstance(args[1][1], (list, tuple)):
            self.among(path, args[0], args[1][1], type_name)
        elif op in ("and", "or", "not"):
            for arg in args:
                kind = self.kinds.of(arg, type_name)
                if kind is not None and kind != "bool":
                    self.refuse(path, arg, type_name, f"operator {op!r} takes booleans, and {_what(arg)} is a "
                                f"{_shown(kind)}", _BOOLEAN_REPAIR)
        if op in AGGREGATES and args:
            members = self.kinds._members_type(args[0], type_name)
            if op in ("sum", "avg") and len(args) > 1:
                self.number(path, op, args[1], members)
            for index, arg in enumerate(args[1:], start=2):
                self.visit(arg, members, f"{path}/{index}")
        elif op not in ("via", "root", "cell", "extent"):
            for index, arg in enumerate(args, start=1):
                self.visit(arg, type_name, f"{path}/{index}")


def query_refusals(entities: Mapping, type_name, tree: Mapping) -> list:
    """``[(path, why, repair, (owner type, element))]``: each operator of the query ``tree``, over members of
    ``type_name`` in the composed ``entities``, applied to declared kinds it cannot take: a comparison of two kinds
    whose values are never equal or ordered (a date with a text: false for every value by D28), arithmetic, ``sum`` or
    ``avg`` over a kind other than int and decimal, ``and``, ``or`` or ``not`` over a value that is not a boolean, an
    ``in`` whose list of constants holds a kind of another rank than its term's.  ``path`` is the slash path of the operator in the tree (``"/where/2"``; ``"/aggregate"`` for the query's own
    aggregate), ``why`` names the operator, the terms (an attribute by its path, a constant by its kind, never its
    value) and their kinds, ``repair`` what to write instead, and the element is the catalog element the refused
    term reads.  Only kinds the catalog declares are judged (a term of an unknown kind, or one that reads no
    catalog element, such as two constants, is left to evaluation).  Static: nothing is read (P-C).  The tree is
    well formed (checked before); the judge raises nothing on one."""
    judge = _Judge(entities)
    # The tree is checked for shape before (entities.check_query): a fault here propagates, never taken for an
    # acceptance (Task 22h review).
    if tree.get("where") is not None:
        judge.visit(tree["where"], type_name, "/where")
    aggregate = tree.get("aggregate")
    if aggregate and len(aggregate) > 1:
        if aggregate[0] in ("sum", "avg"):
            judge.number("/aggregate", aggregate[0], aggregate[1], type_name)
        judge.visit(aggregate[1], type_name, "/aggregate/1")
    for index, term in enumerate(tree.get("group_by") or ()):
        judge.visit(term, type_name, f"/group_by/{index}")
    for index, entry in enumerate(tree.get("order_by") or ()):
        if isinstance(entry, (list, tuple)) and entry and entry[0] != "aggregate":
            judge.visit(entry[0], type_name, f"/order_by/{index}/0")
    return judge.found
