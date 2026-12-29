"""The declarations of the semantic model in Python (spec sections 4, 6 and 10; the brief's blocks 1, 2,
4, 6, 7 and 8): descriptors, constraints and intents.

A descriptor is declared in a class body and named by ``__set_name__``::

    number = Field(int, required=True, label="Number", meaning="Sequential per company")
    total = Aggregate(over="lines", sum="amount", maintained=True, unit="currency:order")
    customer = Relation("acme.sales.Customer", cardinality="many-to-one", inverse="orders")

Each one is checked when it is created (``ProtoValidationError`` naming the offending argument) and
gives two things:

- :meth:`element`, its contribution to the catalog: the neutral item of an Attribute or a Role
  (``docs/source/format-spec.rst``, "Semantic catalog (format 6)") with the fields it states, none at
  its default;
- :meth:`resolve`, what resolution answers for an instance that does not hold the attribute (the
  registry calls it; :mod:`proto_db.resolution`).  A stored value is an own attribute and is found
  first, without calling it.

The semantic keyword arguments (``**semantic``) are ``meaning``, ``label`` (a ``str``, stored as
``{"und": text}``, or a dict from language tag to text, R267), ``help`` (likewise), ``group``,
``order``, ``synonyms``, ``examples``, ``caveats``, ``sensitivity`` (``public``, ``internal``,
``personal`` or ``secret``; ``internal`` when not stated), ``certification`` (a ``str``, for instance
:func:`Certified`), ``deprecated`` and ``ext`` (a map kept as written).  Any other key is
``ProtoValidationError``.

A text expression (``Computed("quantity * price")``, ``where="state != 'cancelled'"``,
``requires="state == 'open'"``) is parsed into the neutral tree (R277), which is what is stored; a
``Computed`` over a callable is a Python-only convenience, catalogued with ``languages: ["python"]``
and no expression (R276).
"""
from __future__ import annotations

import contextvars
import copy
import datetime
import hashlib
import inspect
import types
import uuid
from collections.abc import Mapping
from decimal import Decimal

import msgpack

from .. import resolution
from ..catalog.model import CARDINALITY_FORMS, ON_DELETE, RULE_LEVELS, SENSITIVITIES, VALUE_KINDS, cardinality_bounds
from ..core import codec
from ..core.atom import TYPE_NAME_PATTERN
from ..errors import ProtoValidationError
from ..purity import check_not_holding_root
from ..values import MISSING, NO_VALUE, UNKNOWN, MutableObject, canonical, is_atom
from .expressions import Reader, check_ast, dependencies, evaluate, parse, total_rules

__all__ = ["Field", "Enum", "Computed", "Aggregate", "Relation", "RelationTo", "Role", "Invariant", "intent",
           "Certified", "Validity", "SENSITIVITIES", "AGENT_MODES", "RUNS_AS"]

# SENSITIVITIES (``internal`` when not stated) and ON_DELETE (catalogued only: the MVP deletes no entity;
# ``restrict`` when not stated) are the catalog model's enumerations, so a reader refuses a stored value outside them.
#: The values of ``binding``: ``identity`` (the cell given), ``version`` (the field version current when linked) and
#: ``lineage`` (the member of the target's lineage whose period holds at the date read, D111).
BINDINGS = frozenset({"identity", "version", "lineage"})
#: The relation spellings (spec section 5): the end at the declaring entity, then the end at the target.
PAIR_CARDINALITIES = types.MappingProxyType({"many-to-one": ("one", "many"), "one-to-many": ("many", "one"),
                                             "one-to-one": ("one", "one"), "many-to-many": ("many", "many")})
#: The end spellings of format 6; an end may also be a bound, ``n..m`` or ``n..*`` (D84,
#: :func:`~proto_db.catalog.model.cardinality_bounds`).
END_CARDINALITIES = frozenset({"one", "many", "0..1", "1..*"})
#: The separator of a pair spelling: ``<inverse end>-to-<this end>`` (``many-to-one``, ``many-to-2..5``).
PAIR_SEPARATOR = "-to-"


def end_cardinality(where: str, value) -> str:
    """``value`` when it is an end spelling (one of :data:`END_CARDINALITIES` or a bound), else
    ``ProtoValidationError``."""
    if cardinality_bounds(value) is None:
        raise _invalid(where, f"{value!r} is not an end cardinality: {CARDINALITY_FORMS}")
    return value


def collection_cardinality(where: str, value) -> str:
    """``value`` when it is the cardinality of an end that holds a collection (its upper bound is not 1)."""
    end_cardinality(where, value)
    if cardinality_bounds(value)[1] == 1:
        raise _invalid(where, f"{value!r} holds one target; this end holds a collection ('many', '1..*' or a bound)")
    return value


def pair_cardinalities(value):
    """``(this end, the inverse end)`` of a pair spelling ``<inverse>-to-<this>`` whose two parts are end spellings
    (``one-to-many`` is ``("many", "one")``, ``many-to-2..5`` is ``("2..5", "many")``), else ``None``."""
    if not isinstance(value, str) or value.count(PAIR_SEPARATOR) != 1:
        return None
    other, this = value.split(PAIR_SEPARATOR)
    if cardinality_bounds(other) is None or cardinality_bounds(this) is None:
        return None
    return this, other

#: The Python types a ``Field`` takes, and the value kind each one is catalogued as (R268).
VALUE_TYPES = types.MappingProxyType({
    bool: "bool", int: "int", Decimal: "decimal", str: "str", bytes: "bytes", float: "float",
    datetime.date: "date", datetime.time: "time", datetime.datetime: "datetime", datetime.timedelta: "timedelta",
    uuid.UUID: "uuid", list: "list", tuple: "tuple", dict: "map"})

_SEMANTIC_KEYS = ("meaning", "label", "help", "group", "order", "synonyms", "examples", "caveats", "sensitivity",
                  "certification", "deprecated", "ext")


def _invalid(where: str, detail: str) -> ProtoValidationError:
    return ProtoValidationError(f"{where}: {detail}")


def _text(where: str, value) -> str:
    if type(value) is not str or not value:
        raise _invalid(where, f"a non-empty str, not {value!r}")
    return value


def _exact_str(value):
    """``value`` with a ``str`` subclass instance (a ``StrEnum`` member, say) replaced by the exact
    ``str`` it holds, so that a declaration stores plain data only (composition reads plain data
    under the space root, P-C); any other value unchanged.  ``str.__str__`` reads the characters,
    never the subclass's own ``__str__``."""
    if isinstance(value, str) and type(value) is not str:
        return str.__str__(value)
    return value


def _names(where: str, value) -> list:
    if isinstance(value, str) or not isinstance(value, (list, tuple)):
        raise _invalid(where, f"a list of names, not {value!r}")
    out = [_text(f"{where}[{i}]", name) for i, name in enumerate(value)]
    if len(set(out)) != len(out):
        raise _invalid(where, f"{out} names one item twice")
    return out


def language_map(where: str, value) -> dict:
    """A ``label`` or ``help``: a plain ``str`` declares ``{"und": text}`` (R267); a dict declares its
    languages explicitly."""
    if type(value) is str:
        return {"und": _text(where, value)}
    if isinstance(value, Mapping) and value:
        return {_text(f"{where} (a language tag)", tag): _text(f"{where}[{tag!r}]", text)
                for tag, text in value.items()}
    raise _invalid(where, f"a str or a dict from language tag to text, not {value!r}")


def _canonical(where: str, value):
    if value is UNKNOWN or value is NO_VALUE:
        raise _invalid(where, f"a catalogued value is never {value!r}: a writer stores it in a field that declares "
                              f"unknown_allowed")
    try:
        value = canonical(value)
    except ProtoValidationError as e:
        raise _invalid(where, str(e)) from e
    if _holds_atom(value):
        raise _invalid(where, "a catalogued value holds no atoms or identity handles")
    return value


def _holds_atom(value) -> bool:
    stack = [value]
    while stack:
        item = stack.pop()
        if is_atom(item) or isinstance(item, MutableObject):
            return True
        if isinstance(item, (tuple, list)):
            stack.extend(item)
        elif isinstance(item, dict):
            stack.extend(item.keys())
            stack.extend(item.values())
    return False


def semantic_fields(where: str, semantic: Mapping) -> dict:
    """The catalog fields of the ``**semantic`` keywords ``semantic``, checked, without those at their
    default; an unknown key is ``ProtoValidationError``."""
    unknown = sorted(key for key in semantic if key not in _SEMANTIC_KEYS)
    if unknown:
        raise _invalid(where, f"unknown semantic keywords {unknown}; they are {list(_SEMANTIC_KEYS)}")
    out = {}
    for key in _SEMANTIC_KEYS:
        if key not in semantic:
            continue
        value, here = _exact_str(semantic[key]), f"{where}, {key}"
        if key in ("meaning", "group", "caveats", "certification"):
            out[key] = _text(here, value)
        elif key in ("label", "help"):
            out[key] = language_map(here, value)
        elif key == "order":
            if type(value) is not int:
                raise _invalid(here, f"an int, not {value!r}")
            out[key] = value
        elif key == "synonyms":
            if value:
                out[key] = _names(here, value)
        elif key == "examples":
            if isinstance(value, (str, bytes)) or not isinstance(value, (list, tuple)):
                raise _invalid(here, f"a list of values, not {value!r}")
            if value:
                out[key] = [_canonical(f"{here}[{i}]", v) for i, v in enumerate(value)]
        elif key == "sensitivity":
            if value not in SENSITIVITIES:
                raise _invalid(here, f"{value!r} is not one of {sorted(SENSITIVITIES)}")
            if value != "internal":
                out[key] = value
        elif key == "deprecated":
            if type(value) is not bool:
                raise _invalid(here, f"a bool, not {value!r}")
            if value:
                out[key] = True
        else:                                   # ext
            if not isinstance(value, Mapping) or any(type(k) is not str for k in value):
                raise _invalid(here, f"a dict from str to a value, not {value!r}")
            if value:
                out[key] = {k: _canonical(f"{here}[{k!r}]", v) for k, v in value.items()}
    return out


def Certified(by: str, on: str) -> str:
    """The ``certification`` of a meaning certified by ``by`` on the date ``on``: the text
    ``"certified by <by> on <on>"`` (the catalog's ``certification`` is a ``str``)."""
    return f"certified by {_text('Certified, by', by)} on {_text('Certified, on', on)}"


def expression_tree(where: str, expression, *, allow_callable: bool = False):
    """The neutral tree of ``expression``: a text is parsed (R277), a tree is checked; a callable is
    returned as is when ``allow_callable``.  Anything else is ``ProtoValidationError``."""
    if isinstance(expression, str):
        try:
            return parse(expression)
        except ProtoValidationError as e:
            raise _invalid(where, str(e)) from e
    if isinstance(expression, list):
        try:
            check_ast(expression)
        except ProtoValidationError as e:
            raise _invalid(where, str(e)) from e
        return copy.deepcopy(expression)
    if allow_callable and callable(expression):
        return expression
    raise _invalid(where, f"an expression text or tree{', or a callable' if allow_callable else ''}, "
                          f"not {expression!r}")


# -- the evaluation reader of descriptors ------------------------------------------------------------

#: The (element oid or id, attribute) pairs a computed is being evaluated for in this context: a
#: computed that reads itself, directly or through others, is refused instead of recursing.
_EVALUATING: contextvars.ContextVar = contextvars.ContextVar("proto_db_semantic_evaluating", default=frozenset())


class RegistryReader(Reader):
    """What a descriptor's evaluation reads beyond the element (spec section 7, preflight F15): for an
    attribute the element does not hold, the first declaration along its chain that gives a value -- an
    object parent's attribute, an rc4 data default, a ``Field`` default, a computed attribute's value --
    else MISSING; and cells through the element's transaction or the running reader.  It reads the
    descriptors' raw values (:meth:`_Descriptor.value`), never the user-facing read, which answers
    ``None`` for MISSING.  Inside a semantic operation, a name a migration moved (an alias, an attribute stored
    under another key) reads its stored value first, and a retired name is refused (decision D78)."""

    def __init__(self, source=None):
        self._source = source

    def cell(self, name: str):
        source = self._source if self._source is not None else resolution.current_reader()
        if source is None or not hasattr(source, "get_mutable"):
            return super().cell(name)
        return source.get_mutable(name)

    def default(self, element, name: str):
        found = resolution.migrated_read(element, name)     # a name a migration moved, in a semantic operation
        if found is not resolution.UNMOVED:
            return found
        for kind, value in resolution.definitions(element, name):
            if kind in ("own", "data"):
                return value                # an object parent's attribute; an rc4 data default
            if kind != "descriptor":
                return MISSING              # a method is behaviour, not a value an expression reads
            found = value.value(element)
            if found is resolution.UNDECLARED:
                continue                    # a Field without a default: the lookup goes on
            return found
        return MISSING


def _reader_for(receiver) -> RegistryReader:
    """The reader of a computed attribute of ``receiver``: its transaction's cells."""
    context = getattr(receiver, "context", None)
    return RegistryReader(context if hasattr(context, "get_mutable") else None)


# -- descriptors -------------------------------------------------------------------------------------

class _Descriptor:
    """The common part of the semantic descriptors: a name given by ``__set_name__`` and the checked
    semantic fields."""

    __proto_descriptor__ = True

    def __init__(self, semantic: Mapping):
        self.name = None
        self._semantic = semantic_fields(self._where(), semantic)

    def _where(self) -> str:
        return f"{type(self).__name__}" + (f" {self.name!r}" if getattr(self, "name", None) else "")

    def __set_name__(self, owner, name):
        if self.name is not None and self.name != name:
            raise ProtoValidationError(f"{type(self).__name__} {self.name!r} is declared again as {name!r}; "
                                       f"declare one descriptor per attribute")
        self.name = name

    def element(self, name: str | None = None) -> dict:
        """The catalog item this descriptor contributes, with the fields it states (none at its
        default), named ``name`` (default: the name ``__set_name__`` gave)."""
        name = name or self.name
        if not name:
            raise ProtoValidationError(f"{type(self).__name__} has no name: declare it in a class body")
        return {"name": name, **self._fields(), **self._semantic}

    def _fields(self) -> dict:
        raise NotImplementedError

    def value(self, receiver):
        """The declared value of the attribute for ``receiver``, which does not hold it, as expressions
        read it: MISSING when there is none, :data:`resolution.UNDECLARED` when this declaration states
        nothing and the lookup goes on along the chain."""
        raise NotImplementedError

    def resolve(self, receiver):
        """What the user-facing read answers for ``receiver``, which does not hold the attribute:
        :meth:`value`, with ``None`` for MISSING."""
        found = self.value(receiver)
        return None if found is MISSING else found

    def __repr__(self) -> str:
        return f"<{type(self).__name__} {self.name!r}>"


class Enum:
    """``Enum(*values, name=None, enforced=False, meaning=None)``: a ``str`` field whose values are the enumeration
    ``values`` (R268).  Unnamed, the field catalogues its values and they are not enforced (the MVP's declaration,
    written as before).  Named (a dotted name, like a type's: ``erp.OrderState``), it declares the named
    enumeration of spec section 11 (an ``Enumeration`` record, D84) that every field declaring the same name shares:
    ``enforced=True`` makes it a structural rule (a write of another value is refused), and otherwise it is an
    operational rule of level ``described``.  An enforced enumeration is named: the rule is stated once, in one
    place."""

    __slots__ = ("values", "name", "enforced", "meaning")

    def __init__(self, *values: str, name: str | None = None, enforced: bool = False, meaning: str | None = None):
        if not values:
            raise ProtoValidationError("Enum needs at least one value")
        self.values = tuple(_names("Enum", list(values)))
        if type(enforced) is not bool:
            raise _invalid("Enum, enforced", f"a bool, not {enforced!r}")
        name = _exact_str(name)
        if name is not None and (type(name) is not str or not TYPE_NAME_PATTERN.match(name)):
            raise _invalid("Enum, name", f"a dotted name, like a type's ('erp.OrderState'), not {name!r}")
        if enforced and name is None:
            raise _invalid("Enum", "an enforced enumeration is named (name='module.Name'): its rule is stated once, "
                                   "in one place, for every field that uses it")
        if meaning is not None and name is None:
            raise _invalid("Enum, meaning", "the meaning of an enumeration belongs to a named one")
        self.name, self.enforced = name, enforced
        self.meaning = None if meaning is None else _text("Enum, meaning", _exact_str(meaning))

    def item(self) -> dict | None:
        """The ``Enumeration`` item of a named enumeration (``None`` for an unnamed one)."""
        if self.name is None:
            return None
        out = {"name": self.name, "values": list(self.values)}
        if self.enforced:
            out["enforced"] = True
        if self.meaning is not None:
            out["meaning"] = self.meaning
        return out

    def __repr__(self) -> str:
        return f"Enum{self.values!r}" if self.name is None else f"Enum({self.name!r}, {list(self.values)!r})"


def _lifecycle(where: str, transitions, values) -> dict:
    """The lifecycle ``transitions`` of a field whose declared values are ``values`` (``None`` without an ``Enum``),
    checked (:func:`proto_db.catalog.model.transitions_problem`) and in the order of the values: the states, then each
    state's transitions."""
    from ..catalog.model import transitions_problem
    if isinstance(transitions, Mapping):
        given = {_exact_str(state): (list(successors) if isinstance(successors, (list, tuple)) else successors)
                 for state, successors in transitions.items()}
        given = {state: ([_exact_str(v) for v in successors] if type(successors) is list else successors)
                 for state, successors in given.items()}
    else:
        given = transitions
    problem = transitions_problem(given, values)
    if problem is not None:
        raise _invalid(where, problem)
    rank = {value: i for i, value in enumerate(values)}
    return {state: sorted(given[state], key=rank.__getitem__) for state in sorted(given, key=rank.__getitem__)}


def value_kind(where: str, value_type) -> str:
    """The catalog's ``value_type`` of a Python type (R268)."""
    found = VALUE_TYPES.get(value_type) if isinstance(value_type, type) else None
    if found is None:
        raise _invalid(where, f"value_type is one of {[t.__name__ for t in VALUE_TYPES]} or Enum(...), not "
                              f"{value_type!r}")
    return found


class Field(_Descriptor):
    """A stored attribute: ``Field(value_type, *, required=False, default=MISSING, unit=None,
    indexed=False, unknown_allowed=False, transitions=None, **semantic)``.  An instance that does not hold it
    resolves to its ``default``, or, when this declaration states none, to the previous declaration's (``None`` when no
    declaration states one, R150).  ``unknown_allowed=True`` (D83) lets a writer store ``UNKNOWN`` and
    ``NO_VALUE`` in it, read back as themselves; it is structural (a later module cannot change it) and stated
    only when true.  ``transitions`` (Task 21, D84) declares the field's lifecycle: a mapping from a state (a value of
    its ``Enum``) to the states an update may move it to; a value that is not a key is final.  An update from a state to
    another value outside its transitions is ``ProtoConstraintError``; a creation may set any declared value.  It is
    stored with the states and their transitions in the order of the values, so one lifecycle has one spelling, and
    it is structural."""

    def __init__(self, value_type, *, required: bool = False, default=MISSING, unit: str | None = None,
                 indexed: bool = False, unknown_allowed: bool = False, transitions=None, **semantic):
        super().__init__(semantic)
        where = self._where()
        self.enumeration = None
        if isinstance(value_type, Enum):
            self.value_type, self.values = "str", list(value_type.values)
            self.enumeration = value_type.item()        # plain data: composition reads it under the root (P-C)
        else:
            self.value_type, self.values = value_kind(where, value_type), None
        for flag, value in (("required", required), ("indexed", indexed), ("unknown_allowed", unknown_allowed)):
            if type(value) is not bool:
                raise _invalid(f"{where}, {flag}", f"a bool, not {value!r}")
        self.required, self.indexed, self.unknown_allowed = required, indexed, unknown_allowed
        self.unit = None if unit is None else _text(f"{where}, unit", unit)
        self.default = MISSING if default is MISSING else _canonical(f"{where}, default", default)
        if self.enumeration is not None and self.enumeration.get("enforced") and self.default is not MISSING \
                and self.default not in self.values:
            raise _invalid(f"{where}, default", f"{self.default!r} is not a value of the enforced enumeration "
                                                f"{self.enumeration['name']!r} {list(self.values)}")
        self.transitions = None if transitions is None else _lifecycle(f"{where}, transitions", transitions,
                                                                        self.values)

    def _fields(self) -> dict:
        out = {"kind": "field", "value_type": self.value_type}
        if self.values:
            out["values"] = list(self.values)
        if self.enumeration is not None:
            out["enumeration"] = self.enumeration["name"]
        if self.transitions is not None:
            out["transitions"] = {state: list(successors) for state, successors in self.transitions.items()}
        if self.required:
            out["required"] = True
        if self.default is not MISSING:
            out["default"] = self.default
        if self.unit is not None:
            out["unit"] = self.unit
        if self.indexed:
            out["indexed"] = True
        if self.unknown_allowed:
            out["unknown_allowed"] = True
        return out

    def value(self, receiver):
        return resolution.UNDECLARED if self.default is MISSING else self.default


#: The kinds of a period's bounds (D109): the value type of its two fields.
PERIOD_KINDS = types.MappingProxyType({"date": datetime.date, "datetime": datetime.datetime})


class Validity:
    """The record period of a type (valid time, D109): ``__validity__ = Validity(start="valid_from", end="valid_to",
    kind="date")`` on an entity class or on the class of an identified relationship (``__identified__ = True``).  The
    period is half-open, ``[start, end)``: ``start`` is required and ``end`` is optional (absent or nil: open, no upper
    bound).  ``kind`` is ``"date"`` or ``"datetime"``, the value type of both fields.  The declaration gives the type
    the two stored fields, unless the class declares them itself with that value type (another declaration is
    refused).  It is a semantic declaration, not an attribute: the catalog states it as the type's ``validity``,
    ``{"start", "end", "kind"}``."""

    __slots__ = ("start", "end", "kind")

    def __init__(self, start: str = "valid_from", end: str = "valid_to", kind: str = "date"):
        start, end, kind = _exact_str(start), _exact_str(end), _exact_str(kind)
        for what, name in (("start", start), ("end", end)):
            if type(name) is not str or not name.isidentifier() or name.startswith("_"):
                raise _invalid(f"Validity, {what}", f"the name of a field (an identifier not starting with '_'), "
                                                    f"not {name!r}")
        if start == end:
            raise _invalid("Validity", f"a period has two different fields, its start and its end, not {start!r} "
                                       f"twice")
        if kind not in PERIOD_KINDS:
            raise _invalid("Validity, kind", f"'date' or 'datetime', not {kind!r}")
        self.start, self.end, self.kind = start, end, kind

    def item(self) -> dict:
        """The catalog's ``validity`` of the type: ``{"start", "end", "kind"}``."""
        return {"start": self.start, "end": self.end, "kind": self.kind}

    def fields(self) -> dict:
        """The two stored fields the declaration gives a type that does not declare them: ``{name: Field}``, the start
        required and the end optional."""
        value_type = PERIOD_KINDS[self.kind]
        out = {self.start: Field(value_type, required=True, meaning="The start of the record's period (valid time): "
                                                                     "the first instant it is true in the world"),
               self.end: Field(value_type, meaning="The end of the record's period (valid time): the first instant it "
                                                   "is no longer true in the world; absent while it holds")}
        for name, field in out.items():
            field.__set_name__(None, name)
        return out

    def __eq__(self, other):
        return isinstance(other, Validity) and self.item() == other.item()

    def __hash__(self):
        return hash((self.start, self.end, self.kind))

    def __repr__(self) -> str:
        return f"Validity(start={self.start!r}, end={self.end!r}, kind={self.kind!r})"


#: The dimensions a scope key is declared under (agent-ready work, W1; D115): the names the whole model shares, so a
#: principal's binding on a dimension applies to every type that declares a key under it.
SCOPE_DIMENSIONS = ("company", "owner")
#: What a record whose scope key is absent (or nil) reads as for a caller bound on its dimension: hidden, unless the
#: type declares ``absent="shared"``.
SCOPE_ABSENT = ("shared",)


def _identifier(where: str, name) -> str:
    name = _exact_str(name)
    if type(name) is not str or not name.isidentifier() or name.startswith("_"):
        raise _invalid(where, f"the name of an attribute or a role (an identifier not starting with '_'), not {name!r}")
    return name


class Scope:
    """Who may read the records of a type (agent-ready work, W1; D115): ``__scope__ = Scope(company="company",
    owner="salesperson")`` names the type's scope keys, one per dimension of :data:`SCOPE_DIMENSIONS`: a stored field
    declared ``indexed=True``, or a ``one`` role with an inverse (the role's inverse serves it).  A caller bound on a
    dimension reads a record only when the record's key value is one its binding holds.

    ``Scope(through="order")`` declares a type whose records belong to a parent (an order line): a required ``one``
    role, whose target's scope governs.  ``Scope(shared=True)`` declares a type every caller whose roles list it may
    read whole (currencies, products).  A type that declares none of these is not readable by a scoped caller (deny by
    default, for scoped callers only).

    ``absent="shared"`` makes a record whose key is absent readable by every bound caller (by default it is hidden).
    ``unique_across_slices=key`` declares that the type's ``key``, which names no scope key, is unique across slices:
    a uniqueness refusal can then say that a record exists in another slice, and ``describe`` lists the key as a known
    disclosure; without it, composition refuses such a key.

    It is a semantic declaration, not an attribute: the catalog states it as the type's ``scope``, ``{"keys":
    {dimension: name}}``, ``{"through": role}`` or ``{"shared": true}``, with ``absent`` and ``unique_across_slices``
    when declared (format 9, feature ``agent_ready``)."""

    __slots__ = ("keys", "through", "shared", "absent", "unique_across_slices")

    def __init__(self, *, through: str | None = None, shared: bool = False, absent: str | None = None,
                 unique_across_slices=(), **keys):
        for dimension in keys:
            if dimension not in SCOPE_DIMENSIONS:
                raise _invalid("Scope", f"a scope key is declared under one of the dimensions {list(SCOPE_DIMENSIONS)}, "
                                        f"not {dimension!r}")
        self.keys = {dimension: _identifier(f"Scope, {dimension}", name) for dimension, name in keys.items()}
        self.through = None if through is None else _identifier("Scope, through", through)
        if type(shared) is not bool:
            raise _invalid("Scope, shared", f"a bool, not {shared!r}")
        self.shared = shared
        if sum((bool(self.keys), self.through is not None, shared)) != 1:
            raise _invalid("Scope", "a scope declares its keys (Scope(company=..., owner=...)), the parent whose scope "
                                    "governs (Scope(through=role)) or that the type is shared (Scope(shared=True)), "
                                    "exactly one of them")
        absent = _exact_str(absent)
        if absent is not None and (absent not in SCOPE_ABSENT or not self.keys):
            raise _invalid("Scope, absent", f"'shared' on a scope with keys (a record without a key value is then "
                                            f"read by every bound caller), not {absent!r}")
        self.absent = absent
        unique = () if unique_across_slices in ((), None) else unique_across_slices
        if isinstance(unique, str):
            unique = (unique,)
        unique = tuple(_names("Scope, unique_across_slices", list(unique))) if unique else ()
        if unique and shared:
            raise _invalid("Scope, unique_across_slices", "a shared type has no slices")
        self.unique_across_slices = unique

    def item(self) -> dict:
        """The catalog's ``scope`` of the type (see the class docstring)."""
        if self.keys:
            out = {"keys": dict(sorted(self.keys.items()))}
        elif self.through is not None:
            out = {"through": self.through}
        else:
            out = {"shared": True}
        if self.absent is not None:
            out["absent"] = self.absent
        if self.unique_across_slices:
            out["unique_across_slices"] = list(self.unique_across_slices)
        return out

    def __eq__(self, other):
        return isinstance(other, Scope) and self.item() == other.item()

    def __hash__(self):
        return hash(repr(self.item()))

    def __repr__(self) -> str:
        return f"Scope({self.item()!r})"


class Computed(_Descriptor):
    """A computed attribute: ``Computed(expression, *, unit=None, **semantic)``.  A text or a tree is
    neutral (stored as the tree, R277); a callable is Python only (R276: catalogued with
    ``languages: ["python"]`` and no expression).  An instance resolves it by evaluating it."""

    def __init__(self, expression, *, unit: str | None = None, **semantic):
        super().__init__(semantic)
        where = self._where()
        found = expression_tree(f"{where}, expression", expression, allow_callable=True)
        self.tree = found if isinstance(found, list) else None
        self.function = None if self.tree is not None else found
        self.unit = None if unit is None else _text(f"{where}, unit", unit)

    def _fields(self) -> dict:
        out = {"kind": "computed"}
        if self.tree is not None:
            out["expression"] = {"ast": self.tree}
        else:
            out["languages"] = ["python"]
        if self.unit is not None:
            out["unit"] = self.unit
        return out

    def value(self, receiver):
        if self.function is not None:
            # User code: never with the space root held (P-C, final review I4).  A neutral tree is
            # evaluated by the engine, and the Python computed attributes it reaches guard themselves.
            check_not_holding_root(f"The computed attribute {self.name!r}")
            return self.function(receiver)
        return _evaluate_guarded(self.tree, receiver, self.name)


def _evaluate_guarded(tree, receiver, name):
    key = (id(receiver), name)
    running = _EVALUATING.get()
    if key in running:
        raise ProtoValidationError(f"The computed attribute {name!r} reads itself, directly or through other "
                                   f"computed attributes")
    token = _EVALUATING.set(running | {key})
    try:
        with total_rules():         # a derived field stays a total function, also during an agent query (R283)
            value = evaluate(tree, receiver, reader=_reader_for(receiver))
    finally:
        _EVALUATING.reset(token)
    return value


class Aggregate(_Descriptor):
    """An aggregate over a role: ``Aggregate(*, over, sum=None, count=False, where=None,
    maintained=False, unit=None, **semantic)``, the tree ``["sum", over, ["attr", sum...], where]`` or
    ``["count", over, where]`` (spec section 7).  ``maintained=True`` catalogues it as a stored
    attribute (``computed_stored``, R272), updated by deltas; its terms must be neutral all the way
    down, which composition checks over the members' declarations."""

    def __init__(self, *, over: str, sum: str | None = None, count: bool = False, where=None,
                 maintained: bool = False, unit: str | None = None, **semantic):
        super().__init__(semantic)
        here = self._where()
        over = _text(f"{here}, over", over)
        if type(count) is not bool or type(maintained) is not bool:
            raise _invalid(here, "count and maintained are bool")
        if (sum is None) == (not count):
            raise _invalid(here, "state exactly one of sum=<attribute> and count=True")
        condition = None if where is None else expression_tree(f"{here}, where", where)
        if sum is not None:
            path = _text(f"{here}, sum", sum).split(".")
            if not all(path):
                raise _invalid(f"{here}, sum", f"{sum!r} is not an attribute path")
            tree = ["sum", over, ["attr", *path]]
        else:
            tree = ["count", over]
        if condition is not None:
            tree.append(condition)
        self.tree = expression_tree(here, tree)
        self.maintained = maintained
        self.unit = None if unit is None else _text(f"{here}, unit", unit)

    def _fields(self) -> dict:
        out = {"kind": "computed_stored" if self.maintained else "computed", "expression": {"ast": self.tree}}
        if self.unit is not None:
            out["unit"] = self.unit
        return out

    def value(self, receiver):
        return _evaluate_guarded(self.tree, receiver, self.name)


class _End(_Descriptor):
    """The common part of the relation descriptors: the role fields."""

    def _role(self, target, inverse, ordered, index_by, binding, on_delete) -> None:
        where = self._where()
        self.target = _type_name(f"{where}, target", target)
        self.inverse = None if inverse is None else _text(f"{where}, inverse", inverse)
        if type(ordered) is not bool:
            raise _invalid(f"{where}, ordered", f"a bool, not {ordered!r}")
        self.ordered = ordered
        if isinstance(index_by, str) or not isinstance(index_by, (list, tuple)):
            raise _invalid(f"{where}, index_by", f"a list of attribute paths, not {index_by!r}")
        self.index_by = _names(f"{where}, index_by", index_by)
        for path in self.index_by:
            if not all(path.split(".")):
                raise _invalid(f"{where}, index_by", f"{path!r} is not an attribute path")
        binding, on_delete = _exact_str(binding), _exact_str(on_delete)
        if binding not in BINDINGS:
            raise _invalid(f"{where}, binding", f"{binding!r} is not one of {sorted(BINDINGS)}")
        self.binding = binding
        if on_delete not in ON_DELETE:
            raise _invalid(f"{where}, on_delete", f"{on_delete!r} is not one of {sorted(ON_DELETE)}")
        self.on_delete = on_delete

    def _fields(self) -> dict:
        out = {"target": self.target}
        if self.inverse is not None:
            out["inverse"] = self.inverse
        out["cardinality"] = self.cardinality
        if self.inverse_cardinality is not None:
            out["inverse_cardinality"] = self.inverse_cardinality
        if self.participant:
            out["participant"] = True
        if self.ordered:
            out["ordered"] = True
        if self.index_by:
            out["index_by"] = list(self.index_by)
        if self.binding != "identity":
            out["binding"] = self.binding
        if self.on_delete != "restrict":                # the default is omitted ("Omission")
            out["on_delete"] = self.on_delete
        return out

    def value(self, receiver):
        # Nothing is linked: a stored role is an own attribute, found before this descriptor.  The
        # session navigates stored roles (Task 6).
        return MISSING


def _type_name(where: str, target) -> str:
    if isinstance(target, type):
        name = target.__dict__.get("__type_name__")
        if getattr(target, "_implicit_parent", None) is None or not isinstance(name, str):
            raise _invalid(where, f"the class {target.__qualname__} is not a semantic class with a declared "
                                  f"__type_name__")
        return _exact_str(name)
    if not isinstance(target, str) or not TYPE_NAME_PATTERN.match(target):
        raise _invalid(where, f"a type name such as 'acme.sales.Order' or a semantic class, not {target!r}")
    return _exact_str(target)       # a str subclass (a StrEnum member) is stored as the str it holds


class Relation(_End):
    """A simple link without data: ``Relation(target, *, cardinality, inverse=None, ordered=False,
    index_by=(), binding="identity", on_delete="restrict", **semantic)`` (``on_delete`` is ``restrict`` when
    not stated).  ``cardinality`` is a relation spelling (``many-to-one``, ``one-to-many``,
    ``one-to-one``, ``many-to-many``), stored as its two ends, or an end spelling (``one``, ``many``,
    ``0..1``, ``1..*``) for a relation without an inverse: the inverse end's cardinality would be
    unknown.  An end may be a bound (D84): ``n..m`` or ``n..*`` alone, or in a pair ``<inverse>-to-<this end>``
    (``many-to-2..5``: this end holds from 2 to 5 targets, each of which may be held by many)."""

    participant = False

    def __init__(self, target: str, *, cardinality: str, inverse: str | None = None, ordered: bool = False,
                 index_by=(), binding: str = "identity", on_delete: str = "restrict", **semantic):
        super().__init__(semantic)
        self._role(target, inverse, ordered, index_by, binding, on_delete)
        where = f"{self._where()}, cardinality"
        cardinality = _exact_str(cardinality)
        pair = PAIR_CARDINALITIES.get(cardinality) if isinstance(cardinality, str) else None
        pair = pair or pair_cardinalities(cardinality)
        if pair is not None:
            self.cardinality, self.inverse_cardinality = pair
        elif cardinality_bounds(cardinality) is not None:
            if self.inverse is not None:
                raise _invalid(where, f"{cardinality!r} gives one end only; a relation with an inverse is declared "
                                      f"with a relation spelling {sorted(PAIR_CARDINALITIES)} or "
                                      f"'<inverse end>-to-<this end>'")
            self.cardinality, self.inverse_cardinality = cardinality, None
        else:
            raise _invalid(where, f"{cardinality!r} is not one of {sorted(PAIR_CARDINALITIES)}, "
                                  f"'<inverse end>-to-<this end>' or an end, {CARDINALITY_FORMS}")


class Role(_End):
    """A role of a relationship (Chen): ``Role(target, *, inverse=None, ordered=False, index_by=(),
    binding="identity", on_delete="restrict", inverse_cardinality="many", **semantic)``.  It is ``one`` at its end;
    its inverse, when named, is an end on the target holding the relationship's atoms, ``many`` unless
    ``inverse_cardinality`` bounds it (``1..*``, ``n..m``, ``n..*``; D84)."""

    participant = True
    cardinality = "one"

    def __init__(self, target: str, *, inverse: str | None = None, ordered: bool = False, index_by=(),
                 binding: str = "identity", on_delete: str = "restrict", inverse_cardinality: str = "many",
                 **semantic):
        super().__init__(semantic)
        self._role(target, inverse, ordered, index_by, binding, on_delete)
        inverse_cardinality = collection_cardinality(f"{self._where()}, inverse_cardinality",
                                                     _exact_str(inverse_cardinality))
        if self.inverse is None and inverse_cardinality != "many":
            raise _invalid(f"{self._where()}, inverse_cardinality", "an inverse end is named (inverse=...) to bound it")
        self.inverse_cardinality = inverse_cardinality if self.inverse is not None else None


class RelationTo(_End):
    """The inverse end of the role ``role`` of the relationship ``target`` (a semantic class or its type
    name), declared on the other entity: ``RelationTo(target, *, role, ordered=False, cardinality="many",
    **semantic)``.  It is a ``many`` end unless ``cardinality`` bounds it (``1..*``, ``n..m``, ``n..*``; D84);
    composition checks that it agrees with the role."""

    participant = False
    cardinality = "many"
    inverse_cardinality = "one"

    def __init__(self, target, *, role: str, ordered: bool = False, cardinality: str = "many", **semantic):
        super().__init__(semantic)
        self._role(target, _text(f"{self._where()}, role", role), ordered, (), "identity", "restrict")
        cardinality = collection_cardinality(f"{self._where()}, cardinality", _exact_str(cardinality))
        if cardinality != "many":
            self.cardinality = cardinality


# -- constraints ---------------------------------------------------------------------------------------

def _refuse_atom(atom):
    raise ProtoValidationError(f"an expression holds no atoms, not a {type(atom).__name__}")


def invariant_name(tree) -> str:
    """The name of an unnamed invariant (R279): ``invariant_`` and the first 8 hex digits of the SHA-256
    of the canonical encoding of its tree (the msgpack bytes of the format's canonical value)."""
    encoded = msgpack.packb(codec.encode_value(canonical(tree), _refuse_atom), use_bin_type=True)
    return "invariant_" + hashlib.sha256(encoded).hexdigest()[:8]


def _examples(where: str, value) -> tuple:
    """``value`` (a sequence of maps from an attribute name to a canonical value) as a tuple of dicts."""
    if isinstance(value, (str, bytes)) or not isinstance(value, (list, tuple)):
        raise _invalid(where, f"a list of maps from an attribute name to a value, not {value!r}")
    out = []
    for position, example in enumerate(value):
        if not isinstance(example, dict) or any(type(name) is not str or not name for name in example):
            raise _invalid(f"{where}[{position}]", f"a map from an attribute name to a value, not {example!r}")
        out.append({name: canonical(item) for name, item in example.items()})
    return tuple(out)


class Invariant:
    """An entity-level constraint: ``Invariant(expression, *, meaning, enforced=True, message="", hint=None,
    name=None, level=None, examples_conforming=(), examples_violating=())``, declared in ``__constraints__``.  Without ``name`` it is named by
    :func:`invariant_name` (R279).  Its scope is inferred where the declaration is composed:
    ``aggregate`` when the expression reads a maintained aggregate, else ``entity``.

    ``enforced=True`` makes it a structural rule, refused at commit; ``enforced=False`` an operational one, whose
    ``level`` (spec section 6.1, D77) is ``described`` (the default: catalogued and verbalized), ``warned``
    (checked on each write of an entity it concerns, a violation reported, never refused) or ``audited`` (as
    ``warned``, and checked over every stored entity by an audit).  A ``level`` with ``enforced=True`` is
    ``ProtoValidationError``: a rule that refuses has no other level.

    ``examples_conforming`` and ``examples_violating`` (D77) are sequences of records, each a map from an attribute
    name to a value, that the rule must accept and must refuse; ``SemanticSession.verify_model`` evaluates them
    without the database and reports the ones that do not behave as stated.  A rule of any kind may carry them.

    ``hint`` (a non-empty str, or ``None``: not declared) is one sentence telling a caller how to recover when the rule
    refuses ("Lower the order, or ask for a higher credit limit"): the refusal shape returns it in place of the generic
    hint of the code ``rule.invariant`` (``proto_db.refusals.refusal``).  It is neutral catalogued data, the ``hint`` of
    the rule's Constraint record (format 9, feature ``agent_ready``); a rule without it is catalogued as before."""

    __slots__ = ("tree", "meaning", "enforced", "message", "hint", "name", "level", "examples_conforming",
                 "examples_violating")

    def __init__(self, expression, *, meaning: str, enforced: bool = True, message: str = "",
                 hint: str | None = None, name: str | None = None, level: str | None = None,
                 examples_conforming=(), examples_violating=()):
        where = "Invariant" + (f" {name!r}" if name else "")
        self.tree = expression_tree(f"{where}, expression", expression)
        self.meaning = _text(f"{where}, meaning", meaning)
        if type(enforced) is not bool:
            raise _invalid(f"{where}, enforced", f"a bool, not {enforced!r}")
        self.enforced = enforced
        if level is not None:
            if type(level) is not str or level not in RULE_LEVELS:
                raise _invalid(f"{where}, level", f"one of {list(RULE_LEVELS)}, not {level!r}")
            if enforced:
                raise _invalid(f"{where}, level", "a level is the level of an operational rule (enforced=False); "
                                                  "an enforced invariant is structural and has no other level")
        self.level = level
        if type(message) is not str:
            raise _invalid(f"{where}, message", f"a str, not {message!r}")
        self.message = message
        self.hint = None if hint is None else _text(f"{where}, hint", hint)
        self.name = invariant_name(self.tree) if name is None else _text(f"{where}, name", name)
        self.examples_conforming = _examples(f"{where}, examples_conforming", examples_conforming)
        self.examples_violating = _examples(f"{where}, examples_violating", examples_violating)

    def element(self, scope: str) -> dict:
        """The Constraint item, with the ``scope`` the composition inferred."""
        out = {"name": self.name, "scope": scope, "expression": {"ast": self.tree}}
        if not self.enforced:
            out["enforced"] = False
        if self.level is not None:
            out["level"] = self.level
        out["meaning"] = self.meaning
        if self.message:
            out["message"] = self.message
        if self.hint is not None:
            out["hint"] = self.hint
        if self.examples_conforming:
            out["examples_conforming"] = [dict(example) for example in self.examples_conforming]
        if self.examples_violating:
            out["examples_violating"] = [dict(example) for example in self.examples_violating]
        return out

    def reads(self) -> frozenset:
        """The attribute and role names the expression reads from its own element."""
        return dependencies(self.tree)

    def __repr__(self) -> str:
        return f"<Invariant {self.name!r}>"


# -- intents ---------------------------------------------------------------------------------------------

#: What an agent may do with an intent (agent-ready work, step 2, W4; D138): ``never`` (the default: only a person or a
#: trusted application applies it), ``propose`` (an agent records a request, ``proto.IntentRequest``, that a person
#: accepts under their own authority) or ``allowed`` (an agent whose roles open it applies it).
AGENT_MODES = ("never", "propose", "allowed")
#: Whose rights an intent's body runs with when a principal applies it (agent-ready work, step 2, M7b; D149):
#: ``caller`` (the default: the body reads in the slice of the principal that applies it) or ``definer`` (the body
#: reads every record, as the module that declares it would).
RUNS_AS = ("caller", "definer")


class IntentSpec:
    """What :func:`intent` declares about a function: its ``meaning``, ``requires`` (a tree or
    ``None``), ``commutes_with``, ``parameters`` (``(name, value_type)`` pairs, ``value_type`` a
    value kind, an entity type name or ``None`` when not declared), ``agent`` (one of :data:`AGENT_MODES`, or
    ``None`` when not stated: ``never``) and ``runs_as`` (one of :data:`RUNS_AS`, or ``None`` when not stated:
    ``caller``)."""

    __slots__ = ("meaning", "requires", "commutes_with", "parameters", "signature", "name", "agent", "runs_as")

    def __init__(self, meaning, requires, commutes_with, parameters, signature, agent=None, runs_as=None):
        #: The definition name, recorded when a class body declares the intent.
        self.name = None
        self.meaning = meaning
        self.requires = requires
        self.commutes_with = commutes_with
        self.parameters = parameters
        self.signature = signature
        self.agent = agent
        self.runs_as = runs_as

    def element(self, name: str) -> dict:
        """The Intent item named ``name``.  ``agent`` is stated only when declared other than the default, ``never``
        (D138): a catalog record omits a field at its default, so ``never`` declared and ``never`` left unsaid are one
        declaration, and an intent closed to agents is catalogued as before.  A later module that restates the intent
        without a mode keeps the composed one.  ``runs_as`` likewise is stated only when ``definer`` (D149): an intent
        that runs in the caller's slice, the default, is catalogued as before."""
        out = {"name": name, "meaning": self.meaning}
        if self.parameters:
            out["parameters"] = [[p, t] for p, t in self.parameters]
        if self.requires is not None:
            out["requires"] = {"ast": self.requires}
        if self.commutes_with:
            out["commutes_with"] = list(self.commutes_with)
        if self.agent not in (None, "never"):
            out["agent"] = self.agent
        if self.runs_as == "definer":
            out["runs_as"] = self.runs_as
        return out


def _signature(fn) -> inspect.Signature:
    """``fn``'s signature with its annotations evaluated (a module with ``from __future__ import
    annotations`` states them as text); an annotation that names what is not defined yet stays text."""
    try:
        return inspect.signature(fn, eval_str=True)
    except NameError:
        pass
    try:
        import annotationlib                                # Python 3.14: deferred annotations
    except ImportError:
        return inspect.signature(fn)
    return inspect.signature(fn, annotation_format=annotationlib.Format.STRING)


def _parameter_type(where: str, value):
    """A parameter's ``value_type`` from an annotation or ``parameters=``: a Python type of a ``Field``,
    a semantic class (its type name), or a ``str`` naming a value kind or an entity type."""
    if value is inspect.Parameter.empty or value is None:
        return None
    if isinstance(value, type):
        if value in VALUE_TYPES:
            return VALUE_TYPES[value]
        return _type_name(where, value)
    if isinstance(value, str) and (value in VALUE_KINDS or TYPE_NAME_PATTERN.match(value)):
        return _exact_str(value)
    raise _invalid(where, f"{value!r} is neither a value kind {sorted(VALUE_KINDS)}, a type of Field, a semantic "
                          f"class nor an entity type name (declare it with parameters=)")


def intent(*, meaning: str, requires=None, commutes_with=(), parameters: Mapping[str, str] | None = None,
           agent: str | None = None, runs_as: str | None = None):
    """Declare the decorated method an intent (spec sections 4 and 9): it returns the same function with
    ``__proto_intent__`` set.  Its parameters are those of its signature after the receiver; their types
    come from ``parameters`` or the annotations (undeclared: ``None``, an explicit unknown).  The
    effects go through :func:`proto_db.semantic.intent_context` (R278); returning a new version of the
    receiver (``self.with_(...)``) updates the target.

    ``agent`` (D138) says what an agent may do with it: ``"never"`` (the default when omitted: only a person or a
    trusted application applies it), ``"propose"`` (an agent records a request a person accepts) or ``"allowed"``
    (an agent whose roles open the intent applies it).  It is catalogued as the Intent record's ``agent`` (format 9,
    feature ``agent_ready``), only when it is not ``never``.

    ``runs_as`` (D149) says whose rights the body runs with when a principal applies the intent: ``"caller"`` (the
    default when omitted: every read of the body, ``get``, navigation and the attributes it evaluates, sees only the
    caller's slice) or ``"definer"`` (the body reads every record, as the module that declares it would; an explicit
    escalation a reviewer sees).  The checks of the commit (invariants, cardinality, keys) and the maintenance of
    aggregates read every record either way.  It is catalogued as the Intent record's ``runs_as`` (format 9, feature
    ``agent_ready``), only when it is ``definer``."""
    meaning = _text("intent, meaning", meaning)
    if agent is not None and (type(agent) is not str or agent not in AGENT_MODES):
        raise _invalid("intent, agent", f"one of {list(AGENT_MODES)}, not {agent!r}")
    if runs_as is not None and (type(runs_as) is not str or runs_as not in RUNS_AS):
        raise _invalid("intent, runs_as", f"one of {list(RUNS_AS)}, not {runs_as!r}")
    tree = None if requires is None else expression_tree("intent, requires", requires)
    commutes = _names("intent, commutes_with", commutes_with)
    if parameters is not None and not isinstance(parameters, Mapping):
        raise _invalid("intent, parameters", f"a mapping from parameter name to value type, not {parameters!r}")

    def decorate(fn):
        where = f"intent {getattr(fn, '__qualname__', fn)!r}"
        if type(fn) is not types.FunctionType:
            raise _invalid(where, f"intent decorates a plain function, not {type(fn).__name__}")
        if fn.__name__ == "<lambda>":
            raise _invalid(where, "a lambda is refused; define a named function")
        signature = _signature(fn)
        listed = list(signature.parameters.values())
        if not listed or listed[0].kind not in (inspect.Parameter.POSITIONAL_ONLY,
                                                inspect.Parameter.POSITIONAL_OR_KEYWORD):
            raise _invalid(where, "an intent takes its receiver (self) first")
        declared = dict(parameters or {})
        pairs = []
        for parameter in listed[1:]:
            if parameter.kind in (inspect.Parameter.VAR_POSITIONAL, inspect.Parameter.VAR_KEYWORD,
                                  inspect.Parameter.POSITIONAL_ONLY):
                raise _invalid(where, f"the parameter {parameter.name!r} is refused: an intent's arguments are "
                                      f"named and logged, so each is a named parameter")
            here = f"{where}, parameter {parameter.name!r}"
            given = declared.pop(parameter.name, inspect.Parameter.empty)
            found = _parameter_type(here, given if given is not inspect.Parameter.empty else parameter.annotation)
            pairs.append((parameter.name, found))
        if declared:
            raise _invalid(where, f"parameters= names {sorted(declared)}, which the signature does not have")
        fn.__proto_intent__ = IntentSpec(meaning, tree, tuple(commutes), tuple(pairs), signature, agent,
                                         runs_as)
        return fn

    return decorate
