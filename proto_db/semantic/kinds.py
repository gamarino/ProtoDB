"""The kind of an expression's value, read from the kinds the composed catalog declares (Task 22g; D89, D90).

The expression language (R264) defines ``+``, ``-``, ``*``, ``/`` and the ``sum`` and ``avg`` aggregates over int and
decimal operands only; ``and``, ``or`` and ``not`` over booleans; and a comparison of two values of different kinds
(D28 type ranks) is false for every value.  The catalog declares the kind of every stored field (``value_type``), so
for most terms the kind of the value is known before anything is read:

- :func:`term_kind` gives the kind a term evaluates to (``"int"``, ``"decimal"``, ``"bool"``, a value kind of the
  catalog) or ``None`` when the catalog does not say.  A ``sum`` has the kind of its term, an ``avg`` and a ``/`` are
  decimal, a ``count`` is an int.  The query engine uses it so that an aggregate answers in its term's kind even over
  no member (a decimal sum over nothing is the decimal 0, D89), and a computed attribute in its expression's kind.
- :func:`check_expressions` refuses, at install, an expression of the model that can never be evaluated or can never
  be true: an arithmetic or aggregate operand of a declared kind the operator does not take (a ``float`` field
  divided, a ``str`` summed), a boolean operator over a value that is not a boolean, a comparison of two declared
  kinds that are never equal or ordered (D90).  Before, such an expression installed and then failed on every read,
  or held false of every entity.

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
from ..values import order_key
from .expressions import AGGREGATES, ARITHMETIC, COMPARISONS, PREDICATES

__all__ = ["term_kind", "check_expressions", "in_kind"]

#: The kinds arithmetic, ``sum`` and ``avg`` take (R264).
NUMBERS = frozenset({"int", "decimal"})
#: A value of each orderable kind, whose D28 rank decides whether two kinds can ever be equal or ordered.
_SAMPLES = {"int": 0, "decimal": Decimal(0), "float": 0.0, "str": "", "bool": False, "bytes": b"",
            "date": date(2000, 1, 1), "datetime": datetime(2000, 1, 1), "time": time(), "timedelta": timedelta(),
            "uuid": uuid.UUID(int=0)}


def _rank(kind):
    sample = _SAMPLES.get(kind)
    return None if sample is None else order_key(sample)[0]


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
_COMPARISON_REPAIR = ("compare values of one kind: a field with a constant of the field's own kind, or two fields of "
                      "one kind")
_BOOLEAN_REPAIR = "make a boolean of the value first, with a comparison (for instance 'x != 0' or 'x == \"yes\"')"


class _Kinds:
    """The kind of the terms of expressions over the composed ``entities``.  With ``strict``, an operator applied to
    a declared kind it does not take raises :class:`_IllKinded` naming them; otherwise its kind is ``None``."""

    def __init__(self, entities: Mapping, strict: bool):
        self.entities = entities
        self.strict = strict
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
            try:
                return self.of(element["expression"]["ast"], type_name)
            finally:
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
            left, right = (self.of(arg, type_name) for arg in args[:2])
            if left is not None and right is not None and _rank(left) is not None and _rank(right) is not None \
                    and _rank(left) != _rank(right):
                self._refuse(f"{_what(args[0])} is a {left} and {_what(args[1])} a {right}: values of these kinds "
                             f"are never equal or ordered, so {op!r} is false for every entity", _COMPARISON_REPAIR)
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


def check_expressions(entities: Mapping, modules: Collection[str]) -> None:
    """Refuse (``ProtoValidationError``) an expression of the composed ``entities`` that one of ``modules`` declares
    (in its ``provenance``) and that applies an operator to a declared kind it does not take: a computed attribute,
    an aggregate or a rule that can never be evaluated, or never be true.  The message names the type, the element
    and why, and what to write instead."""
    kinds = _Kinds(entities, True)
    for type_name, entity in sorted(entities.items()):
        for key in ("attributes", "constraints"):
            for element in entity.get(key, ()):
                if "expression" not in element or "inherited_from" in element \
                        or not set(element.get("provenance", ())) & set(modules):
                    continue
                try:
                    kinds.of(element["expression"]["ast"], type_name)
                except _IllKinded as error:
                    what = "rule" if key == "constraints" else "computed attribute"
                    raise ProtoValidationError(
                        f"The {what} {type_name}.{element['name']} cannot be evaluated over the kinds the model "
                        f"declares: {error}.  Instead, {error.repair}") from None
