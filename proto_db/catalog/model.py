"""The neutral model of a semantic catalog, its records and its canonical form (ruling R258).

The **model** is plain data, the same in every language: ``{"module_set": [str], "modules": {name:
module}, "entities": {type_name: entity}}``, plus ``"ext"`` when the SemanticCatalog record carries one and
``"code_entities"`` (of the form of ``entities``: the composition of the modules alone) when statements in
force make ``entities`` differ from it (decision D76), and ``"enumerations"`` (``{name: Enumeration item}``, the
composition of the modules' named enumerations, D84) when a module declares one.  Every item is a dict whose keys are exactly the field names
of ``docs/source/format-spec.rst``, "Semantic catalog (format 6)", and whose values have the field's
encoding, with lists where a record holds a ``@tup`` and nested items where it holds a ref (an
``expression`` is the item ``{"ast": tree}``).  A field that is not required is omitted when it is not
declared, and the model this module produces omits it at its default too (:func:`from_atoms`).

The type of an item is told from its place and its required fields: ``modules`` holds Module items, a
module's ``extensions`` Extension items, ``entities`` Relationship items (they have ``roles``) and Entity
items; among elements an item with ``kind`` is an Attribute, one with ``target`` a Role, one with
``scope`` a Constraint, and any other an Intent.  The required fields of the types make that unambiguous.
A Role with ``participant`` true is a role of a relationship: it is listed in the Relationship's ``roles``
(never in ``attributes``), and an Extension that declares one states ``"kind": "relationship"`` in its
``entity``, so a reader composing from the modules' contributions builds the same record.

- :func:`check_model` validates a model (``ProtoValidationError`` naming the path of the first invalid
  item);
- :func:`to_atoms` builds its records, writing no field at its default;
- :func:`from_atoms` reads them back into the model (``ProtoCorruptionError`` for malformed records);
- :func:`canonical_form` is the msgpack bytes of the canonical encoding of the expanded model: each item
  a map of its fields without the defaults, every map (the model, items, ``modules``, ``entities``,
  ``code_entities``, ``label``, ``help``, ``entity``, ``transitions`` and ``ext``) sorted by key in code-point order, no
  atoms.  Two implementations
  conform when their canonical forms are equal byte for byte; record bytes are never compared.
"""
from __future__ import annotations

import re

import msgpack

from ..collections.dictionaries import Dictionary
from ..core import codec
from ..core.atom import TYPE_NAME_PATTERN
from ..errors import ProtoCorruptionError, ProtoValidationError
from ..values import NO_VALUE, UNKNOWN
from . import atoms as _a

__all__ = ["check_model", "to_atoms", "from_atoms", "canonical_form", "record_item", "migration_record",
           "check_migration_item", "check_extension_item", "extension_record", "VALUE_KINDS", "RULE_LEVELS",
           "cardinality_bounds", "CARDINALITY_FORMS", "transitions_problem"]

#: The canonical value kinds a ``value_type`` names (ruling R268).
VALUE_KINDS = frozenset({"bool", "int", "decimal", "str", "bytes", "date", "time", "datetime", "timedelta",
                         "uuid", "float", "list", "tuple", "map"})
#: The values of ``sensitivity`` (``internal`` when not stated) and of ``on_delete`` (``restrict`` when not stated).
SENSITIVITIES = frozenset({"public", "internal", "personal", "secret"})
ON_DELETE = frozenset({"restrict", "cascade", "unlink"})
#: The levels of an operational rule, ``Constraint.level`` (spec section 6.1, decision D77), in increasing cost.
RULE_LEVELS = ("described", "warned", "audited")
#: The values of the enumerated text fields: a stored value outside its enumeration is a malformed catalog.
_ENUMERATIONS = {
    "kind": frozenset({"field", "computed", "computed_stored"}),
    "scope": frozenset({"attribute", "entity", "relation", "aggregate"}),
    "binding": frozenset({"identity", "version", "lineage"}),
    "value_type": VALUE_KINDS,
    "sensitivity": SENSITIVITIES,
    "on_delete": ON_DELETE,
    "level": frozenset(RULE_LEVELS),
    "agent": frozenset({"never", "propose", "allowed"}),     # an Intent's (D138)
    "runs_as": frozenset({"caller", "definer"}),              # an Intent's (D149)
}
#: The fields an ``Extension.entity`` map may state, with their value kinds: ``kind`` (``entity`` or
#: ``relationship``, default ``entity``) and Entity fields, each with the encoding of the Entity field.
_ENTITY_MAP_FIELDS = {"kind": _a.TEXT, **{name: _a.Entity._fields[name] for name in (
    "meaning", "label", "help", "synonyms", "key", "supertypes", "certification") + _a.GENERALIZATION_FIELDS},
    "identified": _a.Relationship._fields["identified"], "validity": _a.Entity._fields["validity"],
    "scope": _a.Entity._fields["scope"]}
_TOP_FIELDS = ("module_set", "modules", "entities")
_TOP_OPTIONAL = ("code_entities", "enumerations", "code_enumerations", "ext")
#: The spellings of a cardinality (D84): the four of format 6 (:data:`~proto_db.catalog.atoms.LEGACY_CARDINALITIES`),
#: and the bounds ``n..m`` (integers, ``0 <= n <= m``, ``m >= 2``) and ``n..*`` (``n >= 2``), written without leading
#: zeros.  ``0..1``, ``1..1`` (``one``) and ``1..*`` keep their format-6 spelling, so one bound has one spelling.
CARDINALITY_FORMS = "'one', 'many', '0..1', '1..*', 'n..m' (0 <= n <= m, m >= 2) or 'n..*' (n >= 2)"
_BOUND = re.compile(r"(0|[1-9][0-9]*)\.\.(0|[1-9][0-9]*|\*)")


def cardinality_bounds(cardinality) -> tuple | None:
    """``(lower, upper)`` of the cardinality ``cardinality`` (``upper`` ``None``: unbounded), or ``None`` when it is not
    one of :data:`CARDINALITY_FORMS`: ``one`` is ``(1, 1)``, ``0..1`` ``(0, 1)``, ``many`` ``(0, None)``, ``1..*`` ``(1,
    None)``.  The end holds a single target when ``upper`` is 1, a collection otherwise."""
    legacy = {"one": (1, 1), "0..1": (0, 1), "many": (0, None), "1..*": (1, None)}
    if type(cardinality) is not str:
        return None
    if cardinality in legacy:
        return legacy[cardinality]
    match = _BOUND.fullmatch(cardinality)
    if match is None:
        return None
    lower = int(match.group(1))
    upper = None if match.group(2) == "*" else int(match.group(2))
    if upper is None:
        return (lower, None) if lower >= 2 else None
    return (lower, upper) if lower <= upper and upper >= 2 else None


def _element_types(cls, name: str) -> tuple:
    """The record types an element of the field ``name`` of ``cls`` may be."""
    if cls is _a.Module:
        return (_a.Enumeration,) if name == "enumerations" else (_a.Extension,)
    if cls is _a.Extension:
        return (_a.Attribute, _a.Role, _a.Constraint, _a.Intent)
    if name == "attributes":
        return (_a.Attribute, _a.Role)
    return {"intents": (_a.Intent,), "constraints": (_a.Constraint,), "roles": (_a.Role,)}[name]


def _item_type(item: dict, allowed: tuple):
    """The record type of the element ``item`` (a dict) by its required fields."""
    if "kind" in item:
        found = _a.Attribute
    elif "target" in item:
        found = _a.Role
    elif "scope" in item:
        found = _a.Constraint
    else:
        found = _a.Intent
    return found if found in allowed else None


def _record_type(name: str, item):
    """The record type of the item ``item`` that the field ``name`` of kind ``RECORD`` refers to, by its required
    fields (an Expression has ``ast``, an Entity ``type_name``, a Relationship ``type_name`` and ``roles``, a
    Constraint ``scope``, an Attribute ``kind``, a Role ``target``); ``None`` when it is none the field takes."""
    if type(item) is not dict:
        return None
    if "ast" in item:
        found = _a.Expression
    elif "type_name" in item:
        found = _a.Relationship if "roles" in item else _a.Entity
    elif "scope" in item:
        found = _a.Constraint
    elif "kind" in item:
        found = _a.Attribute
    elif "target" in item:
        found = _a.Role
    else:
        return None
    return found if found in _a.RECORD_TYPES[name] else None


def _short(cls) -> str:
    return cls.__type_name__.rsplit(".", 1)[1]


_NO_DEFAULT = object()


def _is_default(name: str, kind: str, value, cls=None) -> bool:
    """Whether ``value`` of the field ``name`` (of value kind ``kind``) of the record type ``cls`` (an Entity's field
    when ``None``) is that field's default.  An ``Extension.entity`` map is at its default when every field it holds
    is (review I2)."""
    if kind == _a.ENTITY_MAP:
        return all(_is_entity_map_default(key, v) for key, v in value.items())
    if kind in _a.COLLECTION_KINDS:
        return len(value) == 0
    default = _a.field_default((cls or _a.Entity).__type_name__, name, _NO_DEFAULT)
    if default is not _NO_DEFAULT:
        return type(value) is type(default) and value == default
    return False


def _is_entity_map_default(key: str, value) -> bool:
    """Whether ``value`` of the ``Extension.entity`` field ``key`` is that field's default."""
    if key == "kind":
        return value == _a.ENTITY_KIND_DEFAULT
    return _is_default(key, _ENTITY_MAP_FIELDS[key], value)


def _refuse_atom(atom):
    raise ProtoValidationError(f"a catalog value holds no atoms, not a {type(atom).__name__}")


# -- checking -------------------------------------------------------------------------------------

def _invalid(path: str, detail: str) -> ProtoValidationError:
    return ProtoValidationError(f"Invalid catalog model at {path}: {detail}")


def check_model(model) -> None:
    """Validate the neutral model ``model``; ``ProtoValidationError`` names the path of the first invalid
    item (``entities['acme.sales.Order'].attributes[2].cardinality``)."""
    if type(model) is not dict:
        raise _invalid("the model", f"a model is a dict, not a {type(model).__name__}")
    unknown = sorted(str(k) for k in model if k not in _TOP_FIELDS + _TOP_OPTIONAL)
    if unknown:
        raise _invalid("the model", f"unknown keys {unknown}; a model has {list(_TOP_FIELDS + _TOP_OPTIONAL)}")
    if "ext" in model:
        _check_field(_a.SemanticCatalog, "ext", _a.EXT, model["ext"], "ext")
    missing = [k for k in _TOP_FIELDS if k not in model]
    if missing:
        raise _invalid("the model", f"it lacks {missing}")
    module_set = model["module_set"]
    _check_names("module_set", module_set)
    if list(module_set) != sorted(set(module_set)):
        raise _invalid("module_set", "the module names must be distinct and in code-point order")
    _check_dictionary("modules", model["modules"], _a.Module, "name")
    if set(model["modules"]) != set(module_set):
        raise _invalid("modules", f"the modules {sorted(model['modules'])} are not those of module_set "
                                  f"{list(module_set)}")
    for top in ("entities", "code_entities"):
        if top in model:
            _check_entities(top, model[top])
    for top in ("enumerations", "code_enumerations"):
        if top in model:
            _check_dictionary(top, model[top], _a.Enumeration, "name")
    if "code_enumerations" in model and sorted(model["code_enumerations"]) != sorted(model.get("enumerations", {})):
        raise _invalid("code_enumerations", "the code layer names the enumerations of the full composition")
    _check_relationship_extensions(model["modules"], model["entities"])


def _check_entities(top: str, entities) -> None:
    """``entities`` (the field ``top`` of a model) is a dict from type name to Entity or Relationship item."""
    if type(entities) is not dict:
        raise _invalid(top, f"a dict from type name to entity, not a {type(entities).__name__}")
    for key, item in entities.items():
        path = f"{top}[{key!r}]"
        cls = _a.Relationship if type(item) is dict and "roles" in item else _a.Entity
        _check_record(cls, item, path)
        if item["type_name"] != key:
            raise _invalid(path, f"its type_name is {item['type_name']!r}, not its key")


def _check_relationship_extensions(modules: dict, entities: dict) -> None:
    """Every Extension of a relationship type states ``kind`` ``relationship``, an attribute-only one included:
    ``kind`` is structural (format-spec, "Field encodings").  A type is a relationship when its composed entity
    is a Relationship or when some Extension of it states ``kind`` ``relationship``."""
    def kind(extension) -> str:
        return extension.get("entity", {}).get("kind", _a.ENTITY_KIND_DEFAULT)
    relationships = {name for name, item in entities.items() if "roles" in item}
    relationships |= {extension["extends"] for module in modules.values()
                      for extension in module.get("extensions", ()) if kind(extension) == "relationship"}
    for name, module in modules.items():
        for i, extension in enumerate(module.get("extensions", ())):
            if extension["extends"] in relationships and kind(extension) != "relationship":
                raise _invalid(f"modules[{name!r}].extensions[{i}]",
                               f"an Extension of the relationship type {extension['extends']!r} states the entity "
                               f"kind relationship (the kind is structural)")


def _check_dictionary(path: str, value, cls, key_field: str) -> None:
    if type(value) is not dict:
        raise _invalid(path, f"a dict from name to {_short(cls)}, not a {type(value).__name__}")
    for key, item in value.items():
        if type(key) is not str:
            raise _invalid(path, f"the key {key!r} is not a str")
        item_path = f"{path}[{key!r}]"
        _check_record(cls, item, item_path)
        if item[key_field] != key:
            raise _invalid(item_path, f"its {key_field} is {item[key_field]!r}, not its key")


def _check_record(cls, item, path: str) -> None:
    if type(item) is not dict:
        raise _invalid(path, f"a {_short(cls)} is a dict of its fields, not a {type(item).__name__}")
    for name in item:
        if name not in cls._fields:
            raise _invalid(f"{path}.{name}" if type(name) is str else path,
                           f"{name!r} is not a field of {cls.__type_name__}")
    for name in cls._required_fields:
        if name not in item:
            raise _invalid(path, f"a {_short(cls)} requires the field {name!r}")
    for name, kind in cls._fields.items():
        if name in item:
            _check_field(cls, name, kind, item[name], f"{path}.{name}")
    if cls is _a.Attribute and "value_type_enforced" in item and (item.get("kind") != "field"
                                                                   or "value_type" not in item):
        raise _invalid(f"{path}.value_type_enforced", "only a stored field (kind field) with a value type has its "
                                                      "value type enforced")
    if cls is _a.Attribute and "unknown_allowed" in item and item.get("kind") != "field":
        raise _invalid(f"{path}.unknown_allowed", "only a stored field (kind field) may hold UNKNOWN or NO_VALUE")
    if cls is _a.Constraint and "level" in item and item.get("enforced", True) is not False:
        raise _invalid(f"{path}.level", "a level is the level of an operational rule: a Constraint states it only "
                                        "with enforced false")
    if cls is _a.Enumeration:
        if not TYPE_NAME_PATTERN.match(item["name"]):
            raise _invalid(f"{path}.name", f"{item['name']!r} is not a dotted name (an enumeration is named like a type)")
        values = item["values"]
        if not values or len(set(values)) != len(values) or any(not v for v in values):
            raise _invalid(f"{path}.values", "an enumeration has one or more distinct, non-empty values")
    if cls is _a.Attribute and "enumeration" in item:
        if item.get("kind") != "field" or not item.get("values"):
            raise _invalid(f"{path}.enumeration", "a stored field names an enumeration with its values")
        if not TYPE_NAME_PATTERN.match(item["enumeration"]):
            raise _invalid(f"{path}.enumeration", f"{item['enumeration']!r} is not an enumeration name")
    if cls is _a.Attribute and "transitions" in item:
        problem = transitions_problem(item["transitions"], item.get("values") if item.get("kind") == "field" else None)
        if problem is not None:
            raise _invalid(f"{path}.transitions", problem)
    if cls in (_a.Entity, _a.Relationship) or cls is _a.Extension:
        names = item.get("disjoint_with", ()) if cls is not _a.Extension else item.get("entity", {}).get(
            "disjoint_with", ())
        if any(not TYPE_NAME_PATTERN.match(name) for name in names) or len(set(names)) != len(names):
            raise _invalid(f"{path}.disjoint_with", "a list of distinct type names")
    if cls is _a.Extension and item.get("entity", {}).get("kind", _a.ENTITY_KIND_DEFAULT) != "relationship":
        for i, element in enumerate(item.get("elements", ())):
            if "kind" not in element and "target" in element and element.get("participant"):
                raise _invalid(f"{path}.elements[{i}]", "a participant role belongs to an Extension whose "
                                                        "entity kind is relationship")


def transitions_problem(transitions, values) -> str | None:
    """What is wrong with ``transitions``, the lifecycle of a stored field whose declared values are ``values``
    (Task 21, D84), or ``None``: a dict from a state to a list of the states an update may move it to, each a value of
    ``values``, at least one per state and none twice (a state without transitions is final, and is not a key)."""
    if not values:
        return "a lifecycle belongs to a stored field that declares its values (Enum(...))"
    if type(transitions) is not dict or not transitions:
        return "a lifecycle is a non-empty dict from a state to the list of the states an update may move it to"
    for state, successors in transitions.items():
        if type(state) is not str or state not in values:
            return f"the state {state!r} is not a declared value {list(values)}"
        if type(successors) not in (list, tuple):
            return f"the transitions of {state!r} are a list of states, not {successors!r}"
        if not successors:
            return f"{state!r} lists no transition: a final state is one that is not a key of the lifecycle"
        for successor in successors:
            if type(successor) is not str or successor not in values:
                return f"{state!r} moves to {successor!r}, which is not a declared value {list(values)}"
        if len(set(successors)) != len(successors):
            return f"{state!r} lists a state twice"
    return None


def _check_names(path: str, value) -> None:
    if type(value) not in (list, tuple):
        raise _invalid(path, f"a list of str, not a {type(value).__name__}")
    for i, name in enumerate(value):
        if type(name) is not str:
            raise _invalid(f"{path}[{i}]", f"a str, not a {type(name).__name__}")


def _check_text_map(path: str, value) -> None:
    if type(value) is not dict:
        raise _invalid(path, f"a dict from language tag to text, not a {type(value).__name__}")
    for tag, text in value.items():
        if type(tag) is not str or not tag or type(text) is not str:
            raise _invalid(path, f"{tag!r}: {text!r} is not a language tag and its text")


def _check_value(path: str, value) -> None:
    if value is UNKNOWN or value is NO_VALUE:
        raise _invalid(path, f"not a catalog value: {value!r} is written by a writer to a field that declares "
                             f"unknown_allowed, never stated by the model")
    try:
        codec.encode_value(value, _refuse_atom)
    except ProtoValidationError as e:
        raise _invalid(path, f"not a canonical value without atoms: {e}") from e


def _check_value_type(path: str, value) -> None:
    """A parameter's ``value_type``: a value kind, an entity type name, or ``None`` (undeclared)."""
    if value is None:
        return
    if type(value) is not str or not (value in VALUE_KINDS or TYPE_NAME_PATTERN.match(value)):
        raise _invalid(path, f"{value!r} is neither a value kind {sorted(VALUE_KINDS)}, an entity type name "
                             f"nor None (undeclared)")


def _check_field(cls, name: str, kind: str, value, path: str) -> None:
    if kind == _a.TEXT:
        if type(value) is not str:
            raise _invalid(path, f"a str, not a {type(value).__name__}")
        if name in ("cardinality", "inverse_cardinality"):
            if cardinality_bounds(value) is None:
                raise _invalid(path, f"{value!r} is not a cardinality: {CARDINALITY_FORMS}")
            return
        allowed = _ENUMERATIONS.get(name)
        if allowed is not None and value not in allowed:
            raise _invalid(path, f"{value!r} is not one of {sorted(allowed)}")
    elif kind == _a.NAMES:
        _check_names(path, value)
    elif kind == _a.BOOL:
        if type(value) is not bool:
            raise _invalid(path, f"a bool, not a {type(value).__name__}")
    elif kind == _a.INT:
        if type(value) is not int:
            raise _invalid(path, f"an int, not a {type(value).__name__}")
    elif kind == _a.LANGUAGE_MAP:
        _check_text_map(path, value)
    elif kind == _a.VALUE:
        _check_value(path, value)
    elif kind == _a.VALUES:
        if type(value) not in (list, tuple):
            raise _invalid(path, f"a list of values, not a {type(value).__name__}")
        for i, v in enumerate(value):
            _check_value(f"{path}[{i}]", v)
    elif kind == _a.EXT or kind == _a.MAP:
        if type(value) is not dict or any(type(k) is not str for k in value):
            raise _invalid(path, "a dict from str to a value")
        for k, v in value.items():
            _check_value(f"{path}[{k!r}]", v)
    elif kind == _a.MAPS:
        if type(value) not in (list, tuple):
            raise _invalid(path, f"a list of dicts from str to a value, not a {type(value).__name__}")
        for i, one in enumerate(value):
            _check_field(cls, name, _a.MAP, one, f"{path}[{i}]")
    elif kind == _a.TRANSITIONS:
        if type(value) is not dict or any(type(k) is not str for k in value) or any(
                type(v) not in (list, tuple) or any(type(state) is not str for state in v) for v in value.values()):
            raise _invalid(path, "a dict from a state to a list of states (str)")
    elif kind == _a.EXPRESSION:
        _check_record(_a.Expression, value, path)
    elif kind == _a.RECORD:
        found = _record_type(name, value)
        if found is None:
            raise _invalid(path, f"a {' or '.join(_short(c) for c in _a.RECORD_TYPES[name])} item, not {value!r}")
        _check_record(found, value, path)
    elif kind == _a.AST:
        if not isinstance(value, list) or not value or type(value[0]) is not str:      # a list or a FrozenList
            raise _invalid(path, "an expression tree is a list whose first item, the operator, is a str")
        _check_value(path, value)
    elif kind == _a.PARAMETERS:
        if type(value) not in (list, tuple):
            raise _invalid(path, f"a list of (name, value_type) pairs, not a {type(value).__name__}")
        for i, pair in enumerate(value):
            if type(pair) not in (list, tuple) or len(pair) != 2 or type(pair[0]) is not str or not pair[0]:
                raise _invalid(f"{path}[{i}]", f"{pair!r} is not a (name, value_type) pair")
            _check_value_type(f"{path}[{i}]", pair[1])
    elif kind == _a.ENTITY_MAP:
        if type(value) is not dict:
            raise _invalid(path, f"a dict of entity-level fields, not a {type(value).__name__}")
        for key, v in value.items():
            if key not in _ENTITY_MAP_FIELDS:
                raise _invalid(path, f"{key!r} is not an entity-level field; they are {list(_ENTITY_MAP_FIELDS)}")
            if key == "kind":
                if v not in _a.ENTITY_KINDS:
                    raise _invalid(f"{path}[{key!r}]", f"{v!r} is not one of {sorted(_a.ENTITY_KINDS)}")
                continue
            _check_field(_a.Entity, key, _ENTITY_MAP_FIELDS[key], v, f"{path}[{key!r}]")
    elif kind == _a.ELEMENTS:
        if type(value) not in (list, tuple):
            raise _invalid(path, f"a list of items, not a {type(value).__name__}")
        allowed = _element_types(cls, name)
        for i, item in enumerate(value):
            item_path = f"{path}[{i}]"
            if type(item) is not dict:
                raise _invalid(item_path, f"an item is a dict of its fields, not a {type(item).__name__}")
            element = allowed[0] if allowed in ((_a.Extension,), (_a.Enumeration,)) else _item_type(item, allowed)
            if element is None:
                raise _invalid(item_path, f"not one of {[_short(c) for c in allowed]} (an Attribute has kind, "
                                          f"a Role target, a Constraint scope)")
            _check_record(element, item, item_path)
            if element is _a.Intent and item["name"] in _a.RESERVED_INTENT_NAMES:
                raise _invalid(f"{item_path}.name", f"{item['name']!r} is reserved: the intent log names the "
                                                    f"primitive operation {item['name']!r} so")
            if element is _a.Role:
                participant = item.get("participant", False)
                if name == "roles" and participant is not True:
                    raise _invalid(item_path, "a role of a relationship has participant true")
                if name == "attributes" and participant:
                    raise _invalid(item_path, "a participant role is listed in a Relationship's roles, not in "
                                              "attributes")
        if cls is _a.Module and name == "enumerations":
            names = [item["name"] for item in value]
            if names != sorted(set(names)):
                raise _invalid(path, "a module's enumerations are distinct and in code-point order of their names")
        if cls is _a.Relationship and name == "roles" and len(value) < 2:
            raise _invalid(path, "a relationship has two or more roles")
    else:                                   # DICTIONARY and NAME_PAIR are not fields of model items
        raise _invalid(path, f"the field kind {kind!r} has no model form")


# -- the records ----------------------------------------------------------------------------------

def to_atoms(model: dict, context) -> _a.SemanticCatalog:
    """The records of the checked ``model`` (:func:`check_model`), not yet saved, through ``context``:
    a :class:`~proto_db.catalog.atoms.SemanticCatalog` over Dictionaries of the Module and Entity or
    Relationship records.  No field is written at its default; ``code_entities`` only when the model has it."""
    check_model(model)
    modules = Dictionary(context=context)
    for name in sorted(model["modules"]):
        modules = modules.set_at(name, _build(_a.Module, model["modules"][name], context))
    extra = {}
    if "code_entities" in model:
        extra["code_entities"] = _entity_dictionary(model["code_entities"], context)
    for top in ("enumerations", "code_enumerations"):
        if model.get(top):
            enumerations = Dictionary(context=context)
            for name in sorted(model[top]):
                enumerations = enumerations.set_at(name, _build(_a.Enumeration, model[top][name], context))
            extra[top] = enumerations
    if model.get("ext"):
        extra["ext"] = dict(model["ext"])
    return _a.SemanticCatalog(modules=modules, module_set=tuple(model["module_set"]),
                              entities=_entity_dictionary(model["entities"], context), context=context, **extra)


def _entity_dictionary(entities: dict, context) -> Dictionary:
    """A Dictionary from type name to the Entity or Relationship record of each item of ``entities``."""
    out = Dictionary(context=context)
    for name in sorted(entities):
        item = entities[name]
        out = out.set_at(name, _build(_a.Relationship if "roles" in item else _a.Entity, item, context))
    return out


def _build(cls, item: dict, context):
    fields = {}
    for name, kind in cls._fields.items():
        if name not in item:
            continue
        value = item[name]
        if name not in cls._required_fields and _is_default(name, kind, value, cls):
            continue
        fields[name] = _record_value(cls, name, kind, value, context)
    return cls(context=context, **fields)


def _record_value(cls, name: str, kind: str, value, context):
    if kind in (_a.NAMES, _a.VALUES):
        return tuple(value)
    if kind == _a.MAPS:
        return tuple(dict(one) for one in value)
    if kind in (_a.LANGUAGE_MAP, _a.EXT, _a.MAP):
        return dict(value)
    if kind == _a.TRANSITIONS:
        return {state: tuple(value[state]) for state in sorted(value)}
    if kind == _a.PARAMETERS:
        return tuple((pair[0], pair[1]) for pair in value)
    if kind == _a.EXPRESSION:
        return _build(_a.Expression, value, context)
    if kind == _a.RECORD:
        return _build(_record_type(name, value), value, context)
    if kind == _a.ENTITY_MAP:
        return {key: _record_value(_a.Entity, key, _ENTITY_MAP_FIELDS[key], v, context)
                for key, v in value.items() if not _is_entity_map_default(key, v)}
    if kind == _a.ELEMENTS:
        allowed = _element_types(cls, name)
        return tuple(_build(allowed[0] if len(allowed) == 1 else _item_type(item, allowed), item, context)
                     for item in value)
    return value                            # TEXT, BOOL, INT, VALUE, AST


def from_atoms(catalog) -> dict:
    """The neutral model of the stored catalog ``catalog``: its fields, without those at their default,
    and without fields its types do not list (a later revision's, which this one does not interpret).
    A record of the wrong type, a field of the wrong kind, or a model that :func:`check_model` refuses is
    ``ProtoCorruptionError``."""
    if not isinstance(catalog, _a.SemanticCatalog):
        raise ProtoCorruptionError(f"A semantic catalog is a {_a.SemanticCatalog.__type_name__}, not a "
                                   f"{type(catalog).__name__}")
    state = catalog._state()
    model = {"module_set": _read_value(_a.SemanticCatalog, "module_set", _a.NAMES, state["module_set"], "module_set"),
             "modules": _read_dictionary(state["modules"], (_a.Module,), "modules"),
             "entities": _read_dictionary(state["entities"], (_a.Entity, _a.Relationship), "entities")}
    if "code_entities" in state:
        model["code_entities"] = _read_dictionary(state["code_entities"], (_a.Entity, _a.Relationship),
                                                  "code_entities")
    for top in ("enumerations", "code_enumerations"):
        if top in state:
            enumerations = _read_dictionary(state[top], (_a.Enumeration,), top)
            if enumerations:
                model[top] = enumerations
    if "ext" in state:
        ext = _read_value(_a.SemanticCatalog, "ext", _a.EXT, state["ext"], "ext")
        if ext:
            model["ext"] = ext
    try:
        check_model(model)
    except ProtoValidationError as e:
        raise ProtoCorruptionError(f"The stored semantic catalog is malformed: {e}") from e
    return model


def record_item(record, path: str) -> dict:
    """The model item of the stored catalog record ``record`` (an :class:`~proto_db.catalog.atoms.Extension` or a
    :class:`~proto_db.catalog.atoms.Migration`: the records a ``Statement.value`` may hold), read as
    :func:`from_atoms` reads its records; another type, or a malformed record, is ``ProtoCorruptionError`` naming
    ``path``."""
    item = _read(record, (_a.Extension, _a.Migration), path)
    if type(record) is _a.Migration:
        try:
            check_migration_item(item)
        except ProtoValidationError as e:
            raise _malformed(path, str(e)) from e
    return item


def check_migration_item(item) -> None:
    """Check ``item``, the model item of a :class:`~proto_db.catalog.atoms.Migration` (``{"op", "from"?, "to"?,
    "conversion"?, "state", "ext"?}``, each referred record an item of the types its field takes): the structure
    only (what a migration may do to the model is :mod:`proto_db.semantic.migrations`'s).  ``ProtoValidationError``
    names the first problem."""
    _check_record(_a.Migration, item, "migration")
    problem = _a.migration_problem(item)
    if problem is not None:
        raise _invalid("migration", problem)


def migration_record(item, context) -> "_a.Migration":
    """The :class:`~proto_db.catalog.atoms.Migration` of the checked item ``item`` (:func:`check_migration_item`),
    not yet saved, through ``context``, with the records it refers to; no field is written at its default."""
    check_migration_item(item)
    return _build(_a.Migration, item, context)


def check_extension_item(item) -> None:
    """Check ``item``, the model item of an :class:`~proto_db.catalog.atoms.Extension` (``{"module", "extends",
    "entity"?, "elements"?, "ext"?}``, each element an Attribute, Role, Constraint or Intent item): the structure only
    (what a data module may declare is :mod:`proto_db.semantic.statements`'s).  ``ProtoValidationError`` names the
    first problem."""
    _check_record(_a.Extension, item, "extension")


def extension_record(item, context) -> "_a.Extension":
    """The :class:`~proto_db.catalog.atoms.Extension` of the checked item ``item`` (:func:`check_extension_item`), not
    yet saved, through ``context``, with its element records; no field is written at its default."""
    check_extension_item(item)
    return _build(_a.Extension, item, context)


def _malformed(path: str, detail: str) -> ProtoCorruptionError:
    return ProtoCorruptionError(f"Malformed semantic catalog record at {path}: {detail}")


def _read_dictionary(value, types: tuple, path: str) -> dict:
    if not isinstance(value, Dictionary):
        raise _malformed(path, f"a Dictionary, not a {type(value).__name__}")
    out = {}
    for key, record in value.items():
        out[key] = _read(record, types, f"{path}[{key!r}]")
    return out


def _read(record, types: tuple, path: str) -> dict:
    cls = type(record)
    if cls not in types:
        raise _malformed(path, f"a {' or '.join(t.__type_name__ for t in types)}, not a {cls.__name__}")
    state = record._state()
    out = {}
    for name, kind in cls._fields.items():
        if name not in state:
            continue
        value = _read_value(cls, name, kind, state[name], f"{path}.{name}")
        if name not in cls._required_fields and _is_default(name, kind, value, cls):
            continue
        out[name] = value
    return out


def _read_value(cls, name: str, kind: str, value, path: str):
    if kind in (_a.NAMES, _a.VALUES, _a.ELEMENTS, _a.PARAMETERS, _a.MAPS):
        if type(value) is not tuple:
            raise _malformed(path, f"a tuple, not a {type(value).__name__}")
        if kind == _a.MAPS:
            if any(not isinstance(one, dict) for one in value):
                raise _malformed(path, "a tuple of maps")
            return [dict(one) for one in value]
        if kind == _a.ELEMENTS:
            allowed = _element_types(cls, name)
            return [_read(record, allowed, f"{path}[{i}]") for i, record in enumerate(value)]
        if kind == _a.PARAMETERS:
            if any(type(pair) is not tuple for pair in value):
                raise _malformed(path, "a tuple of (name, value_type) tuples")
            return [list(pair) for pair in value]
        return list(value)
    if kind in (_a.LANGUAGE_MAP, _a.EXT, _a.MAP, _a.ENTITY_MAP):
        if not isinstance(value, dict):
            raise _malformed(path, f"a map, not a {type(value).__name__}")
        if kind == _a.ENTITY_MAP:
            out = {}
            for key, v in value.items():
                field_kind = _ENTITY_MAP_FIELDS.get(key)
                if field_kind is None:
                    raise _malformed(path, f"{key!r} is not an entity-level field")
                v = _read_value(_a.Entity, key, field_kind, v, f"{path}[{key!r}]")
                if not _is_entity_map_default(key, v):
                    out[key] = v
            return out
        return dict(value)
    if kind == _a.TRANSITIONS:
        if not isinstance(value, dict) or any(type(v) is not tuple for v in value.values()):
            raise _malformed(path, "a map from a state to a tuple of states")
        return {state: list(successors) for state, successors in value.items()}
    if kind == _a.EXPRESSION:
        return _read(value, (_a.Expression,), path)
    if kind == _a.RECORD:
        return _read(value, _a.RECORD_TYPES[name], path)
    return value                            # TEXT, BOOL, INT, VALUE, AST: checked by check_model


# -- the canonical form ---------------------------------------------------------------------------

def canonical_form(model: dict) -> bytes:
    """The canonical form of the checked ``model`` (ruling R258): the msgpack bytes of the canonical
    encoding of the expanded model, every item a map of its fields without the defaults, every map
    sorted by key in code-point order.  Oids, pointers and the placement of records never enter it."""
    check_model(model)
    expanded = {
        "entities": _expanded_entities(model["entities"]),
        "module_set": tuple(model["module_set"]),
        "modules": {name: _expand(_a.Module, item) for name, item in sorted(model["modules"].items())},
    }
    if "code_entities" in model:
        expanded["code_entities"] = _expanded_entities(model["code_entities"])
    for top in ("enumerations", "code_enumerations"):
        if model.get(top):
            expanded[top] = {name: _expand(_a.Enumeration, item) for name, item in sorted(model[top].items())}
    if model.get("ext"):
        expanded["ext"] = dict(sorted(model["ext"].items()))
    expanded = dict(sorted(expanded.items()))
    return msgpack.packb(codec.encode_value(expanded, _refuse_atom), use_bin_type=True)


def _expanded_entities(entities: dict) -> dict:
    return {name: _expand(_a.Relationship if "roles" in item else _a.Entity, item)
            for name, item in sorted(entities.items())}


def _expand(cls, item: dict) -> dict:
    out = {}
    for name in sorted(item):
        kind = cls._fields[name]
        value = item[name]
        if name not in cls._required_fields and _is_default(name, kind, value, cls):
            continue
        out[name] = _expanded_value(cls, name, kind, value)
    return out


def _expanded_value(cls, name: str, kind: str, value):
    if kind in (_a.NAMES, _a.VALUES):
        return tuple(value)
    if kind == _a.MAPS:
        return tuple(dict(sorted(one.items())) for one in value)
    if kind in (_a.LANGUAGE_MAP, _a.EXT, _a.MAP):
        return dict(sorted(value.items()))
    if kind == _a.TRANSITIONS:
        return {state: tuple(value[state]) for state in sorted(value)}
    if kind == _a.PARAMETERS:
        return tuple((pair[0], pair[1]) for pair in value)
    if kind == _a.EXPRESSION:
        return _expand(_a.Expression, value)
    if kind == _a.RECORD:
        return _expand(_record_type(name, value), value)
    if kind == _a.ENTITY_MAP:
        return {key: _expanded_value(_a.Entity, key, _ENTITY_MAP_FIELDS[key], v)
                for key, v in sorted(value.items()) if not _is_entity_map_default(key, v)}
    if kind == _a.ELEMENTS:
        allowed = _element_types(cls, name)
        return tuple(_expand(allowed[0] if len(allowed) == 1 else _item_type(item, allowed), item)
                     for item in value)
    return value                            # TEXT, BOOL, INT, VALUE, AST
