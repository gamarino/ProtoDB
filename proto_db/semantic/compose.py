"""Composition of the semantic catalog from the modules' contributions (spec sections 4 and 5;
``docs/source/format-spec.rst``, "Composition and the canonical form").

- :func:`module_contributions` gives a registry module's contributions as the neutral Module item of
  the catalog model (:mod:`proto_db.catalog.model`): its semantic extensions, in declaration order,
  each with the entity-level fields and the elements it states;
- :func:`compose_modules` composes the entities from Module items (the stored ones, or the code's):
  this is the normative fold, so the code's composition and a stored catalog's are computed alike;
- :func:`compose` is the model of a registry: its modules' contributions and their composition;
- :func:`describe`, :func:`subtypes`, :func:`is_a` and :func:`index_paths` read a composed model.

The fold (normative)
    Contributions fold in the registry's load order (rulings R253-R255), module by module and, within
    a module, in declaration order.  An element (attribute, role or intent, one namespace; constraints
    a namespace of their own) is placed where it is first defined; a later definition modifies it:
    the fields a module may freely redefine (``label``, ``help``, ``group``, ``order``, ``meaning``,
    ``synonyms``, ``caveats``, ``examples``, ``default``, ``sensitivity``, ``deprecated``,
    ``certification``, ``ext``, the expression of a ``computed`` attribute with its ``languages``, the
    ``level``, ``meaning`` and ``message`` of a constraint, the ``meaning``, ``agent`` and ``runs_as`` of an intent)
    take the newer value; every other field it states is structural and must equal the composed one,
    else ``ProtoValidationError`` naming the module, the type, the element and the field.  A constraint's
    ``enforced`` is structural (spec section 6.1 as amended, D77, amending MVP spec section 5) and always
    stated: an ``Invariant`` declares its enforcement, so a redefinition that omits it states the default,
    ``true``, and one that differs from the composed value is refused like any structural change; it changes
    only through a ``tighten`` or ``relax`` migration.  A field it omits is unchanged; a redefined intent's
    parameter whose type it does not declare keeps the composed type.  ``provenance`` lists the module that defined the element (on a subtype, the module
    whose contribution introduced it on the type chain, which ``inherited_from`` names), then each
    module that modified it, once, in load order (ties by module name), whatever the fold order.  Entity-level
    fields fold alike (``kind``, ``key`` and ``supertypes`` are structural).

Inverses
    A role or relation that names an inverse gets that end on its target, unless the target (or one
    of its supertypes) declares it: the created end is a role of the target with the two cardinalities
    swapped, the same ``ordered``, and the declaring module as provenance.  A declared end must agree
    with the role: target, inverse, both cardinalities and ``ordered``.

Subtypes (R280-R282)
    A type's linearization is the C3 order of its ``supertypes``.  The composed subtype is the fold of
    its linearization from the last node to the first: each node's own fold (its modules' contributions),
    then the subtype's.  An element first defined by another node carries ``inherited_from`` (the type
    that declared it, R281), keeps its provenance and gains the modules that modify it further.  A
    node may not change, in an element an earlier node defined, a structural field (``kind``,
    ``value_type``, ``cardinality``, ``target``, ``binding`` and the rest): ``ProtoValidationError``
    naming R282.  Of the entity-level fields only ``key`` is inherited, and a subtype may not redefine
    it; its ``meaning``, ``label``, ``help``, ``synonyms`` and ``certification`` are its own.

Relationship keys and lifecycles (spec section 11, D84, Task 21)
    A relationship's ``key`` names its roles and stored fields, each once, the first a role with an inverse: the key
    is unique among the atoms of the type that the end of that role (on its target) holds, enforced at commit when
    the relationship is ``key_enforced``.  A Module item that states a relationship's key and carries
    ``keys_enforced`` (the install of this revision writes it, :func:`mark_enforcing`) enforces the key; a Module item
    a catalog stored before keys were enforced does not carry it, so its key stays described (an upgrade never makes
    stored data stricter) until a ``tighten`` promotion or a later module's install, each audited over the stored
    atoms, enforces it.  ``key_enforced`` composes as information added (any enforcing module enforces the key), is
    inherited with the key, and is refused on a type without a relationship key.  ``keys_enforced`` is the install's,
    never the code's: :func:`module_contributions` never states it, and the loading rule compares a stored item
    without it.  An entity's key is rendered in messages and enforced by nothing (R279, F27).  A field's
    ``transitions`` (its lifecycle) is structural, like its ``values``: a later module that restates the field states
    the same one, or adds it where the field had none (a rule on changes, never on stored states).

Relationship identity (D108)
    ``identified`` (``__identified__ = True`` on the class) is an entity-level field of a relationship, stated only
    when true, and structural: its atoms live in cells of their own (``<type name>#<hex>``, as entities) and the ends
    hold their handles.  It is inherited, never redefined: a subtype of an identified relationship is identified, and a
    subtype may not make an unidentified supertype identified (a role, an end or a query typed by the supertype reads
    the subtype's atoms through the supertype's storage).  A type is identified when a type of its linearization
    states it, and then every root of its linearization (a type without supertypes) states it.  It is refused on an
    entity type, whose entities have a cell already.

Valid time (D109)
    ``validity`` (``__validity__ = Validity(...)`` on the class) is an entity-level field, ``{"start", "end",
    "kind"}``: the record period of an entity type or of an identified relationship, half-open ``[start, end)``, over
    two stored fields of the period's kind (``date`` or ``datetime``).  It is structural, inherited and never
    redefined: a type has a period when a type of its linearization states one, every type of the linearization that
    states one states the same, and every root of the linearization states it (a subtype may not give its records a
    period its supertype's records lack: a query typed by the supertype would read them alike).  It is refused on a
    relationship that is not identified (an atom that never changes could never end its period), and when the two
    fields are not stored fields of its kind.

Lineage (D111)
    A role bound by ``lineage`` follows, when it is read, the member of its target's lineage whose period holds at the
    date read.  It is a ``one`` end (``one`` or ``0..1``), and its target has records with an identity (an entity type,
    or an identified relationship) and a period: otherwise nothing of the target ever succeeds anything
    (:func:`_check_lineage`).

Scopes (D115; agent-ready work, W1)
    ``scope`` (``__scope__ = Scope(...)`` on the class) is an entity-level field: the type's scope keys by dimension
    (``{"keys": {"company": "company"}}``), the parent whose scope governs (``{"through": role}``) or ``{"shared":
    true}``, with ``absent`` and ``unique_across_slices`` when declared.  It is structural, inherited and never
    redefined: a type has a scope when a type of its linearization states one, and every type of the linearization
    that states one states the same.  An attribute key is a stored field declared ``indexed``; a role key a ``one``
    end with an inverse, not bound by lineage; a ``through`` role is required (``one``) and the chain of parents ends;
    a type's ``key`` names a scope key unless the scope declares it ``unique_across_slices`` (:func:`_check_scopes`).

Declared value types (Task 22e)
    A Module item that carries ``value_types_enforced`` (the install of this revision writes it when the item states a
    stored field, :func:`mark_enforcing`) enforces the value type of every stored field whose ``provenance`` names it,
    one it declares or one it restates (with or without the value type): a composed field is enforced when any module
    of its ``provenance`` carries the marker (information added, inherited with the field; :func:`value_type_enforced`),
    so the install writes one marker per Module record and none per field; making a stored field enforced this way is
    audited by the install (``migrations.audit_install``).  A data extension that an acceptance of this revision
    marked does the same for the fields it states (``statements._data_layer``).  A
    Module item a catalog stored before value types were enforced does not carry it, so its fields stay described (any
    value is stored) until a ``tighten`` promotion (``{"value_type_enforced": True}``, the one per-field marker, so a
    field is promoted on its own) or a later module's install that states the field, each audited over the stored
    entities, enforces it.  Like ``keys_enforced`` it is the install's, never the code's.  :func:`describe` states ``value_type_enforced`` (true or false) on every stored field,
    and ``values_enforced`` (true or false) on every field with ``values`` (:func:`values_enforced`, Task 22h).

Maintained aggregates
    A ``computed_stored`` attribute's ``sum``/``count`` must read, on the members of its ``over`` role,
    only neutral declarations (fields, roles, computed attributes with an expression, other maintained
    aggregates): a Python-only computed there is ``ProtoValidationError``.  They read only what belongs to the
    member, since only a change of the member moves them (D126): a path through an identity or lineage role, or an
    aggregate or a ``via`` evaluated on the member, is ``ProtoValidationError`` too (a version-bound role is read
    through, since the version it holds never changes).

Generalization and enumerations (spec section 11, D84)
    ``abstract``, ``complete`` and ``disjoint_with`` are entity-level fields of a type's own (never inherited) and
    structural.  ``disjoint_with`` is symmetric after composition: the composed list of a type is, in code-point
    order, every type it names and every type that names it.  A type is never disjoint with itself, a supertype or
    a subtype (no entity could be of the subtype), and no type has two disjoint types in its linearization (its
    entities would be of both): ``ProtoValidationError``.  Every entity has one type, so disjointness is a property
    of the catalog alone, checked here, and of a reclassification (it never moves an entity between disjoint types).

    A module's ``enumerations`` (the named ``Enum`` of its fields, in name order) compose by name, in load order: the
    first module defines one, a later one restates it with the same ``values`` and ``enforced`` (structural; its
    ``meaning`` is free) and joins its ``provenance``.  An enumeration is named like a type and never like one of the
    model's types (one namespace of perennial names, E3); a field that names it holds its ``values``; a default of a
    field of an enforced enumeration is one of its values.
"""
from __future__ import annotations

import copy
import datetime
import types
import uuid
from collections.abc import Mapping
from decimal import Decimal

from ..catalog.atoms import FIELD_DEFAULTS
from ..catalog.model import check_model
from ..errors import ProtoValidationError
from ..registry import DESCRIPTOR, METHOD, Registry, _is_intent, _load_order
from ..resolution import c3_merge
from ..values import MISSING, FrozenDict, FrozenList
from .constraints import check_enforceable, unenforced_reason
from .descriptors import Aggregate, Computed, Field, IntentSpec, Invariant, Relation, RelationTo, Role, _Descriptor

__all__ = ["module_contributions", "compose", "compose_modules", "describe", "subtypes", "is_a", "index_paths",
           "linearization", "describe_enumeration"]

#: The ``Module.version`` the MVP writes (R263).
MODULE_VERSION = "1"

#: Fields any module may redefine (spec section 5); every other stated field is structural.
_FREE = frozenset({"label", "help", "group", "order", "meaning", "synonyms", "caveats", "examples", "default",
                   "sensitivity", "deprecated", "certification", "ext"})
#: Constraint fields that are not structural; ``enforced`` is structural (spec section 6.1 as amended, D77).
_FREE_CONSTRAINT = frozenset({"level", "meaning", "message", "hint", "examples_conforming", "examples_violating",
                              "ext"})
#: Entity-level fields any module may redefine.
_FREE_ENTITY = frozenset({"meaning", "label", "help", "synonyms", "certification"})
#: The Extension.entity keys and the Entity fields they give, in the order of the catalog.
_DUNDER_FIELDS = (("__meaning__", "meaning"), ("__label__", "label"), ("__help__", "help"),
                  ("__synonyms__", "synonyms"), ("__key__", "key"), ("__certification__", "certification"),
                  ("__abstract__", "abstract"), ("__disjoint_with__", "disjoint_with"), ("__complete__", "complete"),
                  ("__identified__", "identified"), ("__validity__", "validity"), ("__scope__", "scope"))
#: The entity-level fields stated only when true or non-empty: their default is "absent" (D84).
_GENERALIZATION = ("abstract", "disjoint_with", "complete")
#: The entity-level fields a module states only when true or non-empty: the generalization, and a relationship's
#: ``identified`` (D108), so a catalog that does not use them is written as before.
_STATED_WHEN_SET = _GENERALIZATION + ("identified",)
#: The fields omitted at their default (format spec, "Omission"): absent means this value.
_DEFAULTS = FIELD_DEFAULTS
#: A field an element does not state and that has no default.
_UNSTATED = object()


def _invalid(detail: str) -> ProtoValidationError:
    return ProtoValidationError(f"Semantic composition: {detail}")


# -- the contributions of a module ------------------------------------------------------------------

def _semantic_extension(extension) -> bool:
    """Whether the registry extension ``extension`` makes a semantic declaration."""
    if extension.semantic:
        return True
    return any(kind == DESCRIPTOR or (kind == METHOD and _is_intent(value))
               for kind, value in extension.definitions.values())


def _relationship_names(registry: Registry) -> frozenset:
    """The registry names some extension of ``registry`` declares as a relationship."""
    return frozenset(e.registry_name for e in registry.extensions if e.semantic.get("kind") == "relationship")


def _visible_modules(registry: Registry, module_name: str) -> frozenset:
    """``module_name`` and every module it depends on, transitively."""
    seen, stack = set(), [module_name]
    while stack:
        name = stack.pop()
        if name not in seen:
            seen.add(name)
            stack.extend(registry.depends_of(name))
    return frozenset(seen)


def _ancestor_names(registry: Registry, registry_name: str) -> frozenset:
    """``registry_name`` and its registry-name ancestors."""
    seen, stack = set(), [registry_name]
    while stack:
        name = stack.pop()
        if name not in seen:
            seen.add(name)
            stack.extend(registry.parents_of(name))
    return frozenset(seen)


def _maintained(registry: Registry, module_name: str, registry_name: str) -> frozenset:
    """The maintained aggregates declared for ``registry_name`` or its ancestors by ``module_name`` or a
    module it depends on: what an invariant of that module may read as an aggregate."""
    modules = _visible_modules(registry, module_name)
    names = _ancestor_names(registry, registry_name)
    return frozenset(name for e in registry.extensions if e.module in modules and e.registry_name in names
                     for name, (kind, value) in e.definitions.items()
                     if kind == DESCRIPTOR and _engine_class(value, (Aggregate,)) is not None
                     and _INSTANCE_DICT.__get__(value).get("maintained") is True)


# -- engine-only reads of declarations (P-C) ------------------------------------------------------------
#
# The composition runs under the space root when a commit merges the semantic catalog
# (``Transaction._merged_semantic_catalog``, R37), and no application code may run there.  A module may
# declare a subclass of a descriptor, of ``Invariant`` or of ``IntentSpec`` that overrides their methods,
# so a declaration is never asked through dispatch: its state is read with the engine class's own
# accessors, checked to be plain data, copied into an instance of the engine class itself, and that
# class's method is called on the copy.  Reading the state uses C-level accessors only (the instance
# dictionary's or the slots' descriptors of the engine class, the type's MRO by identity), never an
# attribute lookup a class or a metaclass of the module could intercept.

#: The engine's concrete descriptor classes, most derived first where they inherit from one another.
_ENGINE_DESCRIPTORS = (Relation, Role, RelationTo, Field, Computed, Aggregate)
#: The instance dictionary of every descriptor (``_Descriptor`` defines no slots).
_INSTANCE_DICT = _Descriptor.__dict__["__dict__"]
_MRO = type.__dict__["__mro__"]
#: The types whose values are plain data: builtins and the engine's own canonical containers (exact types,
#: so no subclass of a module), none of which runs application code when iterated, copied or hashed.  A
#: function is accepted as a value and never called here; a Python ``Computed``'s function may be any
#: callable (:func:`_descriptor_element` carries it apart).
_PLAIN_TYPES = (str, int, float, bool, type(None), bytes, Decimal, datetime.date, datetime.datetime, datetime.time,
                datetime.timedelta, uuid.UUID, list, tuple, dict, set, frozenset, FrozenDict, FrozenList,
                types.FunctionType)


def _engine_class(value, engines: tuple):
    """The engine class among ``engines`` that ``value`` is an instance of (its nearest in the MRO), or
    ``None``.  Identity comparisons over the MRO only."""
    for cls in _MRO.__get__(type(value)):
        for engine in engines:
            if cls is engine:
                return engine
    return None


def _plain(where: str, value):
    """``value`` when it holds plain data only (:data:`_PLAIN_TYPES` and ``MISSING``, at any depth), else
    ``ProtoValidationError``: a declaration holding another object is refused rather than read."""
    stack = [value]
    while stack:
        item = stack.pop()
        if item is MISSING:
            continue
        t = type(item)
        if not any(t is plain for plain in _PLAIN_TYPES):
            raise _invalid(f"{where}: a declaration holds a {t.__qualname__!s} value; only plain data is catalogued")
        if t is dict or t is FrozenDict:
            stack.extend(item.keys())
            stack.extend(item.values())
        elif t is list or t is tuple or t is set or t is frozenset or t is FrozenList:
            stack.extend(item)
    return value


def _plain_copy(where: str, value):
    """A copy of the plain data ``value`` (:func:`_plain`) built by the engine: lists and dicts rebuilt,
    immutable values (the frozen containers included) shared.  It never calls a ``__deepcopy__``: the types it accepts define none."""
    _plain(where, value)

    def copied(item):
        t = type(item)
        if t is dict:
            return {k: copied(v) for k, v in item.items()}
        if t is list:
            return [copied(v) for v in item]
        if t is tuple:
            return tuple(copied(v) for v in item)
        return item
    return copied(value)


def _descriptor_element(value, name: str) -> dict:
    """The catalog item of the descriptor ``value`` declared as ``name``, by its engine class's own
    :meth:`element` over a copy of its state."""
    engine = _engine_class(value, _ENGINE_DESCRIPTORS)
    if engine is None:
        raise _invalid(f"the descriptor {name!r} is of no engine descriptor class")
    state = dict(_INSTANCE_DICT.__get__(value))
    function = None
    if engine is Computed:
        # A Python computed's function is any callable (a function, a partial, a builtin, a bound
        # method, a callable instance: Computed accepts each).  It is carried by identity, never
        # called, copied or looked into here (Computed.element does not read it); ``callable`` reads
        # the type's call slot only.
        function = state.pop("function", None)
        if function is not None and not callable(function):
            raise _invalid(f"the descriptor {name!r}: its function is not callable")
    state = _plain_copy(f"the descriptor {name!r}", state)
    if engine is Computed:
        state["function"] = function
    shadow = object.__new__(engine)
    _INSTANCE_DICT.__get__(shadow).update(state)
    return engine.element(shadow, name)


def _slotted_copy(value, engine, slots: tuple, where: str):
    """An instance of the slotted engine class ``engine`` holding ``value``'s ``slots`` (read through the
    engine class's slot descriptors), each checked to be plain data."""
    if _engine_class(value, (engine,)) is None:
        raise _invalid(f"{where}: not a {engine.__name__}")
    shadow = object.__new__(engine)
    for slot in slots:
        member = engine.__dict__[slot]
        member.__set__(shadow, _plain_copy(f"{where}, {slot}", member.__get__(value, engine)))
    return shadow


_INTENT_SLOTS = ("meaning", "requires", "commutes_with", "parameters", "agent", "runs_as")
_INVARIANT_SLOTS = ("tree", "meaning", "enforced", "message", "hint", "name", "level", "examples_conforming",
                    "examples_violating")


def _intent_element(fn, name: str) -> dict:
    """The Intent item of the intent function ``fn`` declared as ``name``: ``IntentSpec.element`` over an
    engine copy of its spec (read from the function's own dictionary)."""
    spec = types.FunctionType.__dict__["__dict__"].__get__(fn).get("__proto_intent__") \
        if type(fn) is types.FunctionType else None
    return IntentSpec.element(_slotted_copy(spec, IntentSpec, _INTENT_SLOTS, f"the intent {name!r}"), name)


def _extension_item(registry: Registry, extension, relationships: frozenset) -> dict:
    """The catalog Extension item of the registry extension ``extension``; engine code only (see above)."""
    semantic = extension.semantic
    entity = {}
    if extension.registry_name in relationships:
        entity["kind"] = "relationship"
    for dunder, field in _DUNDER_FIELDS:
        if dunder in semantic:
            value = _plain_copy(f"{extension.registry_name!r}.{dunder}", semantic[dunder])
            if field in _STATED_WHEN_SET and not value:
                continue                    # false or empty: the default, never stated (format spec, "Omission")
            entity[field] = list(value) if type(value) is tuple else value
    if semantic.get("supertypes"):
        entity["supertypes"] = list(_plain(f"{extension.registry_name!r} supertypes", semantic["supertypes"]))
    elements = []
    for name, (kind, value) in extension.definitions.items():
        if kind == DESCRIPTOR:
            elements.append(_descriptor_element(value, name))
        elif kind == METHOD and _is_intent(value):
            elements.append(_intent_element(value, name))
    constraints = semantic.get("__constraints__", ())
    if constraints:
        aggregates = _maintained(registry, extension.module, extension.registry_name)
        if type(constraints) is not tuple:
            raise _invalid(f"the constraints of {extension.registry_name!r} are not the checked tuple of Invariant")
        for constraint in constraints:
            shadow = _slotted_copy(constraint, Invariant, _INVARIANT_SLOTS, f"{extension.registry_name!r} constraint")
            scope = "aggregate" if Invariant.reads(shadow) & aggregates else "entity"
            elements.append(Invariant.element(shadow, scope))
    item = {"module": extension.module, "extends": extension.registry_name}
    if entity:
        item["entity"] = entity
    if elements:
        item["elements"] = elements
    return item


def _module_enumerations(module_name: str, extensions) -> list:
    """The Enumeration items the registry extensions ``extensions`` of ``module_name`` declare (the named ``Enum`` of
    their fields), in code-point order of their names; one declared twice in the module must agree.  Engine code:
    each field's state is read through the engine class's instance dictionary and copied as plain data (P-C)."""
    found: dict = {}
    for extension in extensions:
        for name, (kind, value) in extension.definitions.items():
            if kind != DESCRIPTOR or _engine_class(value, (Field,)) is None:
                continue
            item = _INSTANCE_DICT.__get__(value).get("enumeration")
            if item is None:
                continue
            item = _plain_copy(f"the field {name!r}", item)
            known = found.setdefault(item["name"], item)
            if known != item:
                raise _invalid(f"module {module_name!r} declares the enumeration {item['name']!r} twice, as {known!r} "
                               f"and as {item!r}")
    return [found[name] for name in sorted(found)]


def module_contributions(registry: Registry, module_name: str) -> dict:
    """The contributions of the registry module ``module_name`` of ``registry``: its Module item
    (``name``, ``version``, ``depends``, ``extensions``, ``enumerations``), the extensions being its semantic ones, in
    declaration order, and the enumerations the named ``Enum`` of their fields declare (D84), in name order.  A
    module ``registry`` does not contain is ``ProtoValidationError``."""
    if module_name not in registry.key:
        raise _invalid(f"the registry {list(registry.key)} does not contain the module {module_name!r}")
    relationships = _relationship_names(registry)
    own = [e for e in registry.extensions if e.module == module_name and _semantic_extension(e)]
    extensions = [_extension_item(registry, e, relationships) for e in own]
    enumerations = _module_enumerations(module_name, own)
    item = {"name": module_name, "version": MODULE_VERSION}
    depends = list(registry.depends_of(module_name))
    if depends:
        item["depends"] = depends
    if extensions:
        item["extensions"] = extensions
    if enumerations:
        item["enumerations"] = enumerations
    return item


def states_relationship_key(item: Mapping) -> bool:
    """Whether the Module item ``item`` states the key of a relationship (an Extension whose ``entity`` states ``key``
    with ``kind`` ``relationship``)."""
    return any(extension.get("entity", {}).get("kind") == "relationship" and extension.get("entity", {}).get("key")
               for extension in item.get("extensions", ()))


def states_relationship_invariant(item: Mapping, relationships=frozenset()) -> bool:
    """Whether the Module item ``item`` states a structural (enforced) invariant of a relationship: an Extension of a
    relationship (its ``entity`` states ``kind`` ``relationship``, or it extends one of ``relationships``) that declares
    a constraint not declared ``enforced`` false."""
    return any((extension.get("entity", {}).get("kind") == "relationship" or extension["extends"] in relationships)
               and any(_element_type(element) == "constraint" and element.get("enforced", True) is not False
                       for element in extension.get("elements", ()))
               for extension in item.get("extensions", ()))


def _typed_field(element: Mapping) -> bool:
    """Whether the element item ``element`` states a stored field with a value type (Task 22e)."""
    return _element_type(element) == "attribute" and element.get("kind", "field") == "field" \
        and "value_type" in element


def value_type_enforced(model: Mapping, element: Mapping) -> bool:
    """Whether the value type of the composed stored field ``element`` of ``model`` is enforced (Task 22e): a module
    that states it carries ``value_types_enforced`` (any of its ``provenance``: information added, inherited with the
    field), or a ``tighten`` promotion marked the field itself (``value_type_enforced``, a field of a catalog stored
    before value types were enforced).  The install's marker is one per Module record, never one per field."""
    if not _typed_field(element):
        return False
    if element.get("value_type_enforced"):
        return True
    modules = model.get("modules", {})
    return any(modules.get(name, {}).get("value_types_enforced") for name in element.get("provenance", ()))


def values_enforced(model: Mapping, element: Mapping) -> bool:
    """Whether the ``values`` of the composed field ``element`` of ``model`` are enforced (Task 22h): the field names an
    enumeration that is enforced (D84; a write of another value is refused).  The values of an unnamed ``Enum``, and
    of a named enumeration that is not enforced, are described: published, never checked."""
    name = element.get("enumeration")
    return name is not None and model.get("enumerations", {}).get(name, {}).get("enforced", False) is True


def states_typed_field(item: Mapping) -> bool:
    """Whether the Module item ``item`` states a stored field with a value type (Task 22e)."""
    return any(_typed_field(element) for extension in item.get("extensions", ())
               for element in extension.get("elements", ()))


def mark_enforcing(item: dict, relationships=frozenset()) -> dict:
    """The Module item ``item`` as the install of this revision stores it: with ``keys_enforced`` true when it states a
    relationship key, so the keys it states are enforced (Task 21, D84), with ``invariants_enforced`` true when it
    states a structural invariant of a relationship (one of ``relationships``, the relationship types the install
    knows, or one it declares), so the invariants it states are enforced on the atoms (Task 22c), and with
    ``value_types_enforced`` true when it states a stored field, so the value type of every stored field whose
    provenance names the module is enforced (Task 22e); unchanged otherwise (byte for byte).  A Module item a catalog stored before then carries none
    of them: what it states stays described until an audited promotion (an upgrade never makes stored data
    stricter)."""
    if states_relationship_key(item):
        item["keys_enforced"] = True
    if states_relationship_invariant(item, relationships):
        item["invariants_enforced"] = True
    if states_typed_field(item):
        item["value_types_enforced"] = True
    return item


def compose(registry: Registry) -> dict:
    """The catalog model of ``registry`` (the neutral model of :mod:`proto_db.catalog.model`): every
    module's contributions and the entities composed from them.  The writer's composition: an enforced
    invariant this revision cannot enforce is refused (:func:`~proto_db.semantic.constraints.check_enforceable`).
    It composes the code's Module items as declared: an install also marks them (:func:`mark_enforcing`)."""
    model = compose_modules({name: module_contributions(registry, name) for name in registry.key})
    check_enforceable(model["entities"])
    return model


# -- the fold ----------------------------------------------------------------------------------------

def _element_type(item: dict) -> str:
    if "kind" in item:
        return "attribute"
    if "target" in item:
        return "role"
    if "scope" in item:
        return "constraint"
    return "intent"


class _Own:
    """The own fold of one type: its modules' contributions, before inheritance."""

    __slots__ = ("type_name", "entity", "elements", "constraints", "provenance", "first")

    def __init__(self, type_name: str, first: int):
        self.type_name = type_name
        self.entity: dict = {}
        self.elements: dict = {}
        self.constraints: dict = {}
        self.provenance: list = []
        self.first = first


def _where(module: str, type_name: str, element: str | None = None, field: str | None = None) -> str:
    out = f"module {module!r}, type {type_name!r}"
    if element is not None:
        out += f", element {element!r}"
    if field is not None:
        out += f", field {field!r}"
    return out


def _merge(existing: dict, new: dict, *, module: str, type_name: str, subtype: bool, contributors=()) -> None:
    """Fold the definition ``new`` into the composed element ``existing`` (see "The fold")."""
    name = existing["name"]
    kind = _element_type(existing)
    if _element_type(new) != kind:
        raise _refusal(module, type_name, name, "kind", f"it is a {kind} and is redefined as a {_element_type(new)}",
                       subtype)
    free = _FREE_CONSTRAINT if kind == "constraint" else _FREE
    if kind == "constraint" and "enforced" not in new:
        new = {**new, "enforced": _DEFAULTS["enforced"]}     # an Invariant always declares its enforcement
    if kind == "intent":
        # D138: a later module may open an intent to agents; D149: or let it run with its definer's rights
        free = free | {"languages", "agent", "runs_as"}
    computed = kind == "attribute" and existing.get("kind") == "computed"
    if computed and new.get("kind") == "computed" and ("expression" in new or "languages" in new):
        existing.pop("expression", None)
        existing.pop("languages", None)
    for field, value in new.items():
        if field in ("name", "provenance", "inherited_from"):
            continue
        if field in free or (computed and field in ("expression", "languages")):
            existing[field] = copy.deepcopy(value)
            continue
        if field == "parameters" and kind == "intent" and "parameters" in existing:
            existing[field] = _merged_parameters(existing[field], value, module, type_name, name, subtype)
            continue
        current = existing.get(field, _DEFAULTS.get(field, _UNSTATED))
        if current is _UNSTATED:
            existing[field] = copy.deepcopy(value)      # stated for the first time: information added
        elif current != value or type(current) is not type(value):
            raise _refusal(module, type_name, name, field,
                           f"the composed value is {current!r} and the redefinition states {value!r}", subtype)
    provenance = existing.setdefault("provenance", [])
    for contributor in (contributors or [module]):
        if contributor not in provenance:
            provenance.append(contributor)


def _merged_parameters(existing: list, new: list, module, type_name, name, subtype) -> list:
    if [p for p, _ in existing] != [p for p, _ in new]:
        raise _refusal(module, type_name, name, "parameters",
                       f"the composed parameters are {[p for p, _ in existing]} and the redefinition's "
                       f"{[p for p, _ in new]}", subtype)
    out = []
    for (parameter, kind), (_, stated) in zip(existing, new):
        if stated is not None and kind is not None and stated != kind:
            raise _refusal(module, type_name, name, "parameters",
                           f"the parameter {parameter!r} is a {kind!r} and the redefinition states {stated!r}", subtype)
        out.append([parameter, kind if kind is not None else stated])
    return out


def _refusal(module, type_name, element, field, detail, subtype) -> ProtoValidationError:
    if subtype:
        return _invalid(f"{_where(module, type_name, element, field)}: a subtype may not change an inherited "
                        f"element's structure (a role, query, aggregate or invariant typed by the supertype "
                        f"reads and writes the subtype's instances through the supertype's declaration); {detail}")
    return _invalid(f"{_where(module, type_name, element, field)}: a structural field is refused without a "
                    f"declared migration; {detail}")


def _fold_entity_fields(own: _Own, entity: Mapping, module: str) -> None:
    for field, value in entity.items():
        if field in _FREE_ENTITY:
            own.entity[field] = copy.deepcopy(value)
        elif field in own.entity and own.entity[field] != value:
            raise _invalid(f"{_where(module, own.type_name, field=field)}: the composed value is "
                           f"{own.entity[field]!r} and the extension states {value!r} (a structural field)")
        else:
            own.entity[field] = copy.deepcopy(value)


def _own_folds(modules: Mapping, order: tuple) -> dict:
    """The own fold of every type, in the order of its first contribution."""
    owns: dict = {}
    position = 0
    for module in order:
        for extension in modules[module].get("extensions", ()):
            type_name = extension["extends"]
            own = owns.get(type_name)
            if own is None:
                own = owns[type_name] = _Own(type_name, position)
                position += 1
            if module not in own.provenance:
                own.provenance.append(module)
            entity = extension.get("entity", {})
            _fold_entity_fields(own, entity, module)
            if modules[module].get("keys_enforced") and entity.get("kind") == "relationship" and entity.get("key"):
                own.entity["key_enforced"] = True   # information added: any enforcing module enforces the key
            on_atoms = modules[module].get("invariants_enforced") and own.entity.get("kind") == "relationship"
            for item in extension.get("elements", ()):
                target = own.constraints if _element_type(item) == "constraint" else own.elements
                found = target.get(item["name"])
                if found is None:
                    found = target[item["name"]] = {**copy.deepcopy(item), "provenance": [module]}
                else:
                    _merge(found, item, module=module, type_name=type_name, subtype=False)
                if on_atoms and target is own.constraints and found.get("enforced", True) is not False:
                    found["atoms_enforced"] = True  # enforced on the atoms: its module's install marked it (Task 22c)
    for own in owns.values():
        kind = own.entity.get("kind", "entity")
        for name, element in own.elements.items():
            if element.get("participant") and kind != "relationship":
                raise _invalid(f"type {own.type_name!r}, element {name!r}: a participant role belongs to a "
                               f"relationship, and the type's kind is {kind!r}")
    return owns


def _c3(type_name: str, owns: Mapping, cache: dict, path: tuple = ()) -> list:
    """The C3 linearization of ``type_name`` over the declared supertypes (itself first)."""
    found = cache.get(type_name)
    if found is not None:
        return found
    if type_name in path:
        raise _invalid(f"the supertypes of {type_name!r} form a cycle: {' -> '.join(path + (type_name,))}")
    own = owns.get(type_name)
    if own is None:
        raise _invalid(f"{path[-1]!r} declares the supertype {type_name!r}, which no module declares")
    supertypes = list(own.entity.get("supertypes", ()))
    sequences = [list(_c3(s, owns, cache, path + (type_name,))) for s in supertypes] + [supertypes]
    out = [type_name] + c3_merge(sequences, lambda heads: _invalid(
        f"the supertypes of {type_name!r} have no C3 linearization"))
    cache[type_name] = out
    return out


def _create_inverses(owns: dict, lins: Mapping) -> None:
    """Add to each target the inverse ends its roles name and it does not declare (see "Inverses")."""
    for own in sorted(owns.values(), key=lambda o: o.first):
        for element in list(own.elements.values()):
            inverse = element.get("inverse")
            if _element_type(element) != "role" or inverse is None:
                continue
            target = owns.get(element["target"])
            if target is None:
                raise _invalid(f"type {own.type_name!r}, role {element['name']!r}: the target "
                               f"{element['target']!r} is not a declared type")
            if any(inverse in owns[node].elements for node in lins[target.type_name]):
                continue
            if "inverse_cardinality" not in element:
                raise _invalid(f"type {own.type_name!r}, role {element['name']!r}: it names the inverse {inverse!r} "
                               f"without its cardinality, and {target.type_name!r} does not declare it")
            created = {"name": inverse, "target": own.type_name, "inverse": element["name"],
                       "cardinality": element["inverse_cardinality"], "inverse_cardinality": element["cardinality"],
                       "provenance": [element["provenance"][0]]}
            if element.get("ordered"):
                created["ordered"] = True
            target.elements[inverse] = created


def _compose_type(type_name: str, owns: Mapping, lins: Mapping, rank: Mapping) -> dict:
    """The composed entity of ``type_name``: the fold of its linearization, last node first.  Every
    element's provenance lists its contributors in load order (``rank``: module -> position), whatever
    the fold order (format spec, "Composition and the canonical form")."""
    elements: dict = {}
    constraints: dict = {}
    key, key_from, key_enforced = None, None, False
    lin = lins[type_name]
    own = owns[type_name]
    kind = own.entity.get("kind", "entity")
    identified = any(owns[node].entity.get("identified") for node in lin)
    if identified and kind != "relationship":
        raise _invalid(f"type {type_name!r}, field 'identified': it gives the atoms of a relationship a cell of their "
                       f"own, and {type_name!r} is an entity type, whose entities have one already")
    period = _composed_period(type_name, owns, lins, kind, identified)
    scope = _composed_scope(type_name, owns, lins)
    for node in reversed(lin):
        node_own = owns[node]
        node_kind = node_own.entity.get("kind", "entity")
        if node_kind != kind:
            raise _invalid(f"type {type_name!r}: its kind is {kind!r} and its supertype {node!r} is a {node_kind!r}")
        if identified and len(lins[node]) == 1 and not node_own.entity.get("identified"):
            raise _invalid(f"type {type_name!r}, field 'identified': it is identified and its supertype {node!r} is "
                           f"not; a relationship and its subtypes store their atoms alike, so identity is declared "
                           f"on the supertype (__identified__ = True) and inherited")
        if "key" in node_own.entity:
            if key is not None and node_own.entity["key"] != key:
                raise _invalid(f"type {node!r}, field 'key': a subtype inherits the key {key!r} of {key_from!r} and "
                               f"may not redefine it")
            key, key_from = node_own.entity["key"], node
        key_enforced = key_enforced or bool(node_own.entity.get("key_enforced"))
        for target, source in ((elements, node_own.elements), (constraints, node_own.constraints)):
            for name, item in source.items():
                found = target.get(name)
                if found is None:
                    added = copy.deepcopy(item)
                    if node != type_name:
                        added["inherited_from"] = node
                    target[name] = added
                else:
                    # ``found`` came from a node after this one: a subtype redefines an inherited element.
                    _merge(found, item, module=item["provenance"][-1], type_name=node, subtype=True,
                           contributors=item["provenance"])
    for item in list(elements.values()) + list(constraints.values()):
        definer, *modifiers = item["provenance"]
        item["provenance"] = [definer] + sorted(modifiers, key=lambda module: (rank[module], module))
    entity = {"type_name": type_name}
    if own.entity.get("supertypes"):
        entity["supertypes"] = list(own.entity["supertypes"])
    for field in ("meaning", "label", "help", "synonyms"):
        if own.entity.get(field):
            entity[field] = copy.deepcopy(own.entity[field])
    if key:
        entity["key"] = list(key)
    if key_enforced:
        entity["key_enforced"] = True       # inherited with the key; refused without a relationship key
    if identified:
        entity["identified"] = True         # every node of the linearization agrees (D108)
    if period is not None:
        entity["validity"] = dict(period)   # every node of the linearization that states it agrees (D109)
    if scope is not None:
        entity["scope"] = copy.deepcopy(scope)  # every node of the linearization that states it agrees (D115)
    for field in ("abstract", "complete"):
        if own.entity.get(field):
            entity[field] = True            # the type's own: a subtype of an abstract type is concrete
    attributes, roles, intents = [], [], []
    for element in elements.values():
        kind_of = _element_type(element)
        if kind_of == "intent":
            intents.append(_clean(element))
        elif kind_of == "role" and element.get("participant"):
            roles.append(_clean(element))
        else:
            attributes.append(_clean(element))
    if attributes:
        entity["attributes"] = attributes
    if kind == "relationship":
        entity["roles"] = roles
    if intents:
        entity["intents"] = intents
    if constraints:
        entity["constraints"] = [_clean(e) for e in constraints.values()]
    if own.entity.get("certification"):
        entity["certification"] = own.entity["certification"]
    entity["provenance"] = list(own.provenance)
    if period is not None:
        _check_period_fields(type_name, period, attributes)
    return entity


def _composed_scope(type_name: str, owns: Mapping, lins: Mapping):
    """The ``scope`` (D115) of ``type_name``: the one every type of its linearization that states one states, or
    ``None``; inherited, never redefined (see "Scopes")."""
    stated = [(node, owns[node].entity["scope"]) for node in lins[type_name] if owns[node].entity.get("scope")]
    if not stated:
        return None
    first_node, first = stated[0]
    for node, scope in stated[1:]:
        if scope != first:
            raise _invalid(f"type {type_name!r}, field 'scope': {first_node!r} declares {dict(first)!r} and its "
                           f"supertype {node!r} {dict(scope)!r}; a scope is inherited and never redefined (a query "
                           f"typed by the supertype reads the subtype's records)")
    return first


def _check_scopes(entities: Mapping) -> None:
    """Every scope (D115; see "Scopes") names keys a caller's binding can be served from: an attribute key is a
    stored field declared ``indexed=True``; a role key is a ``one`` end with an inverse, bound by identity or by
    version (the inverse serves it); a ``through`` role is a required ``one`` role (cardinality ``one``) and the chain
    of parents ends; a type's ``key`` names a scope key, or the scope declares it ``unique_across_slices``."""
    for type_name, entity in entities.items():
        scope = entity.get("scope")
        if scope is None:
            continue
        where = f"type {type_name!r}, scope"
        names = []
        for dimension, name in (scope.get("keys") or {}).items():
            element = _declared(entity, name)
            here = f"{where}, {dimension}={name!r}"
            if element is None:
                raise _invalid(f"{here}: {type_name!r} declares no attribute or role {name!r}")
            if _element_type(element) == "role":
                if element.get("cardinality") not in ("one", "0..1"):
                    raise _invalid(f"{here}: a role key holds one target, so it is a one end ('one' or '0..1'), not "
                                   f"{element.get('cardinality')!r}")
                if not element.get("inverse"):
                    raise _invalid(f"{here}: a role key is served by the role's inverse from the bound target, and the "
                                   f"role names no inverse; declare one (inverse=...)")
                if element.get("binding") == "lineage":
                    raise _invalid(f"{here}: a role bound by lineage designates another member of its target's lineage "
                                   f"at each date, so its key value is not one record; bind it by identity")
            elif element.get("kind") != "field" or not element.get("indexed"):
                raise _invalid(f"{here}: an attribute key is a stored field declared indexed=True (every scoped read "
                               f"is served from its index), and {name!r} is "
                               f"{'not indexed' if element.get('kind') == 'field' else 'computed'}")
            names.append(name)
        through = scope.get("through")
        if through is not None:
            element = _declared(entity, through)
            here = f"{where}, through={through!r}"
            if element is None or _element_type(element) != "role":
                raise _invalid(f"{here}: {type_name!r} declares no role {through!r}")
            if element.get("cardinality") != "one":
                raise _invalid(f"{here}: the parent whose scope governs is required, so the role's cardinality is "
                               f"'one', not {element.get('cardinality')!r}")
            seen, parent = {type_name}, element["target"]
            while parent in entities and (entities[parent].get("scope") or {}).get("through") is not None:
                if parent in seen:
                    raise _invalid(f"{here}: the parents whose scope governs form a cycle through {parent!r}")
                seen.add(parent)
                parent_role = _declared(entities[parent], entities[parent]["scope"]["through"])
                parent = None if parent_role is None else parent_role.get("target")
            names.append(through)
        key = entity.get("key")
        unique = scope.get("unique_across_slices")
        if unique and list(unique) != list(key or ()):
            raise _invalid(f"{where}, unique_across_slices: it names the type's key {list(key or ())!r}, not "
                           f"{list(unique)!r}")
        if key and names and not set(names) & set(key) and not unique:
            raise _invalid(f"{where}: the key {list(key)!r} names no scope key ({names}), so a uniqueness refusal "
                           f"would say that a record exists in another slice; add a scope key to the key, or declare "
                           f"Scope(..., unique_across_slices={list(key)!r}), which describe states as a known "
                           f"disclosure")


#: The keys of a ``validity`` (D109) and the kinds of its bounds.
_PERIOD_KEYS = frozenset({"start", "end", "kind"})
_PERIOD_KINDS = frozenset({"date", "datetime"})


def _composed_period(type_name: str, owns: Mapping, lins: Mapping, kind: str, identified: bool):
    """The ``validity`` (D109) of ``type_name``: the one every type of its linearization that states one states, or
    ``None``; refused when two disagree, when a root of the linearization states none, when it is malformed, and on a
    relationship that is not identified (see "Valid time")."""
    lin = lins[type_name]
    stated = [(node, owns[node].entity["validity"]) for node in lin if owns[node].entity.get("validity")]
    if not stated:
        return None
    where = f"type {type_name!r}, field 'validity'"
    node, period = stated[0]
    if not isinstance(period, Mapping) or set(period) != _PERIOD_KEYS or period["kind"] not in _PERIOD_KINDS \
            or not all(isinstance(period[key], str) and period[key] for key in ("start", "end")) \
            or period["start"] == period["end"]:
        raise _invalid(f"{where}: a period is {{'start': field, 'end': another field, 'kind': 'date' or "
                       f"'datetime'}}, not {period!r}")
    for other, found in stated[1:]:
        if dict(found) != dict(period):
            raise _invalid(f"{where}: {other!r} states the period {dict(found)!r} and {node!r} states "
                           f"{dict(period)!r}; a period is inherited and never redefined")
    for root in lin:
        if len(lins[root]) == 1 and not owns[root].entity.get("validity"):
            raise _invalid(f"{where}: its records have a period and those of its supertype {root!r} do not; a type "
                           f"and its subtypes have one period, so the period is declared on the supertype "
                           f"(__validity__) and inherited")
    if kind == "relationship" and not identified:
        raise _invalid(f"{where}: an atom of a relationship without identity never changes, so its period could "
                       f"never end; declare the relationship __identified__ = True")
    return period


def _check_period_fields(type_name: str, period: Mapping, attributes: list) -> None:
    """Refuse a period (D109) whose bounds are not stored fields of its kind among the composed ``attributes``."""
    for bound in ("start", "end"):
        name = period[bound]
        element = next((a for a in attributes if a["name"] == name), None)
        if element is None or element.get("kind", "field") != "field" or element.get("value_type") != period["kind"]:
            raise _invalid(f"type {type_name!r}, field 'validity': the {bound} of its period is {name!r}, which must "
                           f"be a stored field of value type {period['kind']!r}")


def _compose_disjointness(entities: dict, owns: Mapping, lins: Mapping) -> None:
    """Set each type's ``disjoint_with``, symmetric (see "Generalization and enumerations"), and refuse a type
    disjoint with itself, a supertype or a subtype, and a type with two disjoint types in its linearization."""
    pairs: dict = {}
    for own in owns.values():
        for other in own.entity.get("disjoint_with", ()):
            where = f"type {own.type_name!r}, disjoint_with {other!r}"
            if other not in owns:
                raise _invalid(f"{where}: no module declares the type {other!r}")
            if other == own.type_name or other in lins[own.type_name] or own.type_name in lins[other]:
                raise _invalid(f"{where}: a type is disjoint with neither itself nor a supertype or a subtype (every "
                               f"entity of the subtype is one of the supertype)")
            pairs.setdefault(own.type_name, set()).add(other)
            pairs.setdefault(other, set()).add(own.type_name)
    for name, others in pairs.items():
        entities[name]["disjoint_with"] = sorted(others)
    for name, lin in lins.items():
        for node in lin:
            clash = sorted(pairs.get(node, set()) & set(lin))
            if clash:
                raise _invalid(f"type {name!r} is a {node!r} and a {clash[0]!r}, which are disjoint: no entity is of "
                               f"two disjoint types")


def _compose_enumerations(modules: Mapping, order: tuple, entities: Mapping) -> dict:
    """The enumerations of the Module items ``modules`` folded in the load order ``order`` (see "Generalization and
    enumerations"), checked against the composed ``entities``."""
    out: dict = {}
    for module in order:
        for item in modules[module].get("enumerations", ()):
            name = item["name"]
            where = f"module {module!r}, enumeration {name!r}"
            if name in entities:
                raise _invalid(f"{where}: the name is a type's; an enumeration is named in the namespace of the types, "
                               f"and a name in the model is never reused")
            found = out.get(name)
            if found is None:
                out[name] = {**copy.deepcopy(item), "provenance": [module]}
                continue
            for field in ("values", "enforced"):
                if found.get(field, False) != item.get(field, False):
                    raise _invalid(f"{where}, field {field!r}: a structural field is refused without a declared "
                                   f"migration; the composed value is {found.get(field, False)!r} and "
                                   f"the module states {item.get(field, False)!r}")
            if "meaning" in item:
                found["meaning"] = item["meaning"]
            if module not in found["provenance"]:
                found["provenance"].append(module)
    for type_name, entity in entities.items():
        for element in entity.get("attributes", ()):
            name = element.get("enumeration")
            if name is None:
                continue
            where = f"type {type_name!r}, field {element['name']!r}"
            found = out.get(name)
            if found is None:
                raise _invalid(f"{where}: it names the enumeration {name!r}, which no module declares")
            if element.get("values") != found["values"]:
                raise _invalid(f"{where}: its values {element.get('values')!r} are not those of the enumeration "
                               f"{name!r} {found['values']!r}")
            if found.get("enforced") and "default" in element and element["default"] not in found["values"]:
                raise _invalid(f"{where}: its default {element['default']!r} is not a value of the enforced "
                               f"enumeration {name!r}")
    return out


def _clean(item: dict) -> dict:
    """``item`` without the fields at their default."""
    out = {}
    for field, value in item.items():
        if field in _DEFAULTS and type(value) is type(_DEFAULTS[field]) and value == _DEFAULTS[field]:
            continue
        if field != "default" and isinstance(value, (list, dict, str)) and not value:
            continue
        out[field] = value
    return out


def _check_agreement(entities: Mapping, owns: Mapping) -> None:
    """Every declared end with an inverse agrees with the end its target holds (see "Inverses")."""
    for own in owns.values():
        for element in own.elements.values():
            inverse = element.get("inverse")
            if _element_type(element) != "role" or inverse is None:
                continue
            where = f"type {own.type_name!r}, role {element['name']!r}"
            target = entities[element["target"]]
            other = next((e for e in target.get("attributes", []) + target.get("roles", []) if e["name"] == inverse),
                         None)
            if other is None or _element_type(other) != "role":
                raise _invalid(f"{where}: its inverse {inverse!r} on {element['target']!r} is not a role")
            pairs = (("target", own.type_name, other.get("target")), ("inverse", element["name"], other.get("inverse")),
                     ("cardinality", element.get("inverse_cardinality"), other.get("cardinality")),
                     ("inverse_cardinality", element.get("cardinality"), other.get("inverse_cardinality")),
                     ("ordered", element.get("ordered", False), other.get("ordered", False)))
            for field, expected, found in pairs:
                if expected is not None and found is not None and expected != found:
                    raise _invalid(f"{where}: the inverse end {element['target']!r}.{inverse} does not agree on "
                                   f"{field} ({found!r}, where this end implies {expected!r})")


def _check_lineage(entities: Mapping) -> None:
    """A role bound by lineage (D111) is a ``one`` end whose target has records with an identity and a period (see
    "Lineage")."""
    for type_name, entity in entities.items():
        for element in entity.get("attributes", []) + entity.get("roles", []):
            if _element_type(element) != "role" or element.get("binding") != "lineage":
                continue
            where = f"type {type_name!r}, role {element['name']!r}, binding 'lineage'"
            target_name = element["target"]
            target = entities.get(target_name, {})
            if element.get("cardinality") not in ("one", "0..1"):
                raise _invalid(f"{where}: a role bound by lineage follows one member of its target's lineage, so it is "
                               f"a one end ('one' or '0..1'), not {element.get('cardinality')!r}; bind a many end by "
                               f"identity")
            if "roles" in target and not target.get("identified"):
                raise _invalid(f"{where}: the atoms of the relationship {target_name!r} have no identity, so none of "
                               f"them succeeds another; declare it __identified__ = True, or bind the role by identity")
            if not target.get("validity"):
                raise _invalid(f"{where}: {target_name!r} has no period, so nothing of it starts or ends in the world "
                               f"and its lineage has one member; declare __validity__ = Validity(...) on it, or bind "
                               f"the role by identity")


def _check_aggregates(entities: Mapping) -> None:
    """Maintained aggregates read only neutral declarations of their members (spec section 10)."""
    for type_name, entity in entities.items():
        elements = {e["name"]: e for e in entity.get("attributes", []) + entity.get("roles", [])}
        for item in entity.get("attributes", []):
            if item.get("kind") != "computed_stored":
                continue
            tree = item["expression"]["ast"]
            where = f"type {type_name!r}, maintained aggregate {item['name']!r}"
            if tree[0] not in ("sum", "count") or not isinstance(tree[1], str):
                raise _invalid(f"{where}: a maintained aggregate is a sum or a count over one of its roles")
            over = elements.get(tree[1])
            if over is None or _element_type(over) != "role":
                raise _invalid(f"{where}: {tree[1]!r} is not a role of {type_name!r}")
            found = _python_only_read(entities, type_name, tree, set())
            if found is not None:
                raise _invalid(f"{where}: its terms are neutral all the way down, and it reads, through "
                               f"{' -> '.join(found[:-1])}, {found[-1]}, a Python-only computed attribute")
            member = over["target"]
            for operand in tree[2:]:
                found = _beyond_member(entities, member, operand, set())
                if found is not None:
                    chain, reason = found
                    reached = f", through {' -> '.join(chain)}," if chain else ""
                    raise _invalid(f"{where}: it is moved only by changes of its members, and it reads{reached} "
                                   f"{reason}; a change there would leave the stored value stale. Keep what "
                                   f"it reads on {member!r} itself, or declare the aggregate maintained=False, "
                                   f"computed at each read")


def _declared(entity: Mapping, name: str):
    return next((e for e in entity.get("attributes", []) + entity.get("roles", []) if e["name"] == name), None)


def _check_relationship_keys(entities: Mapping) -> None:
    """A relationship's key (see "Relationship keys and lifecycles") names its roles and stored fields, each once, the
    first a role with an inverse: the end that holds the atoms among which the key is unique."""
    for type_name, entity in entities.items():
        key = entity.get("key")
        if entity.get("key_enforced") and ("roles" not in entity or not key):
            raise _invalid(f"type {type_name!r}: it states 'key_enforced' without a relationship key")
        if "roles" not in entity or not key:
            continue
        where = f"type {type_name!r}, key {list(key)!r}"
        for name in key:
            if list(key).count(name) > 1:
                raise _invalid(f"{where}: it names {name!r} twice in its key")
            element = _declared(entity, name)
            if element is None:
                raise _invalid(f"{where}: {name!r} is not a role or a field of the relationship")
            if _element_type(element) != "role" and element.get("kind") != "field":
                raise _invalid(f"{where}: {name!r} is computed; a key names the roles and stored fields an atom "
                               f"holds")
        first = _declared(entity, key[0])
        if _element_type(first) != "role" or not first.get("participant"):
            raise _invalid(f"{where}: its first name {key[0]!r} is not a role of the relationship; the key is unique "
                           f"among the atoms the end of its first role holds")
        if not first.get("inverse"):
            raise _invalid(f"{where}: its first role {key[0]!r} names no inverse, so no end holds the atoms the key "
                           f"is unique among")


def _python_only_read(entities: Mapping, type_name: str, tree, seen: set):
    """The path of reads from the tree ``tree`` of an element of ``type_name`` to a Python-only computed
    attribute, through computed attributes and aggregates of any depth and across roles, or ``None``
    (spec section 4: a maintained aggregate reads neutral terms all the way down).  Each element is
    followed once."""
    stack = [(tree, type_name)]
    while stack:
        node, owner = stack.pop()
        op = node[0]
        if op == "attr":
            found = _python_only_path(entities, owner, list(node[1:]), seen)
            if found is not None:
                return found
        elif op in ("sum", "count"):
            over = node[1]
            member = _member_type(entities, owner, [over] if isinstance(over, str) else over)
            if member is not None:
                stack.extend((operand, member) for operand in node[2:])
        elif op not in ("const", "root", "via", "cell", "self"):
            stack.extend((child, owner) for child in node[1:] if isinstance(child, list))
    return None


_AGGREGATE_OPS = frozenset({"sum", "count", "min", "max", "avg"})


def _beyond_member(entities: Mapping, owner: str, tree, seen: set):
    """What the term or ``where`` ``tree`` of a maintained aggregate reads beyond the member it is evaluated on
    (of type ``owner``), as ``(chain, reason)``, or ``None`` (D126).  The member's own fields, roles (their
    handles), maintained aggregates and period are part of it, so a change of any of them is a change of the
    member, which moves the aggregate; so is what a version-bound role holds (a version never changes; rebinding
    the role changes the member).  A path through an identity role, an aggregate or a ``via`` reads other
    entities, whose changes move nothing.  ``chain`` names the computed attributes followed to get there."""
    stack = [(tree, owner, ())]
    while stack:
        node, here, chain = stack.pop()
        op = node[0]
        if op == "attr":
            found = _path_beyond(entities, here, list(node[1:]), seen)
            if found is not None:
                if isinstance(found, tuple):
                    return [*chain, *found[0]], found[1]
                return list(chain), found
        elif op in _AGGREGATE_OPS or op == "via":
            over = node[1] if op in _AGGREGATE_OPS else node
            what = (f"the role {over!r}" if isinstance(over, str) else
                    "via " + ".".join(str(step if isinstance(step, str) else step[0]) for step in over[1:]))
            return list(chain), f"the members of {what} of {here!r} (an aggregate over other entities)"
        else:
            stack.extend((child, here, chain) for child in node[1:] if isinstance(child, list))
    return None


def _path_beyond(entities: Mapping, owner: str, path: list, seen: set):
    """For :func:`_beyond_member`: the reason the path ``path`` read on an element of ``owner`` reads beyond
    it, a ``(chain, reason)`` when the reason is inside a computed attribute it follows, or ``None``."""
    for position, step in enumerate(path):
        element = _declared(entities.get(owner, {}), step)
        if element is None:
            return None
        last = position == len(path) - 1
        if element.get("kind") == "computed" and "expression" in element:
            if not last:
                return f"{'.'.join(path)!r}, a path through the computed attribute {owner!r}.{step}"
            if (owner, step) in seen:
                return None
            seen.add((owner, step))
            found = _beyond_member(entities, owner, element["expression"]["ast"], seen)
            return None if found is None else ([f"{owner!r}.{step}", *found[0]], found[1])
        if "target" not in element or last:
            return None
        if element.get("binding") != "version":
            return (f"{'.'.join(path)!r}, which reads through the role {step!r} of {owner!r} into "
                    f"{element['target']!r}")
        owner = element["target"]           # a version-bound role: the version held never changes
    return None


def _member_type(entities: Mapping, owner: str, over):
    """The type of the members an aggregate of an element of ``owner`` runs over: a role name of
    ``owner`` (``[name]``) or a ``via`` from ``self`` through roles, followed to the last role's
    target; ``None`` when the members' type is not declared here (a ``via`` from a root or a cell:
    no static type, its members' declarations are not known)."""
    if over and over[0] == "via":
        if over[1] != ["self"]:
            return None
        over = over[2:]
    for role_name in over:
        role = _declared(entities.get(owner, {}), role_name)
        if role is None or "target" not in role:
            return None
        owner = role["target"]
    return owner


def _python_only_path(entities: Mapping, owner: str, path: list, seen: set):
    for step in path:
        element = _declared(entities.get(owner, {}), step)
        if element is None:
            return None
        here = f"{owner!r}.{step}"
        if element.get("kind") in ("computed", "computed_stored"):
            if "expression" not in element:
                return [here]
            if (owner, step) in seen:
                return None
            seen.add((owner, step))
            below = _python_only_read(entities, owner, element["expression"]["ast"], seen)
            return None if below is None else [here, *below]
        if "target" not in element:
            return None
        owner = element["target"]           # a role: the next step reads its target
    return None


def compose_modules(modules: Mapping) -> dict:
    """The catalog model of the Module items ``modules`` (module name -> item): the module set, the
    items, and the entities composed in the load order of their ``depends``."""
    names = tuple(sorted(modules))
    for name in names:
        if modules[name].get("name") != name:
            raise _invalid(f"the Module item under {name!r} is named {modules[name].get('name')!r}")
        for dependency in modules[name].get("depends", ()):
            if dependency not in modules:
                raise _invalid(f"module {name!r} depends on {dependency!r}, which is not in the module set")
    order = _load_order(names, {name: tuple(modules[name].get("depends", ())) for name in names})
    owns = _own_folds(modules, order)
    cache: dict = {}
    lins = {name: _c3(name, owns, cache) for name in owns}
    _create_inverses(owns, lins)
    rank = {module: position for position, module in enumerate(order)}
    entities = {name: _compose_type(name, owns, lins, rank) for name in sorted(owns, key=lambda n: owns[n].first)}
    _check_agreement(entities, owns)
    _check_lineage(entities)
    _check_aggregates(entities)
    _check_relationship_keys(entities)
    _check_scopes(entities)
    _compose_disjointness(entities, owns, lins)
    enumerations = _compose_enumerations(modules, order, entities)
    model = {"module_set": list(names), "modules": {name: copy.deepcopy(dict(modules[name])) for name in names},
             "entities": entities}
    if enumerations:
        model["enumerations"] = enumerations
    check_model(model)
    return model


# -- reading a composed model ------------------------------------------------------------------------

def _entity(model: Mapping, type_name: str) -> dict:
    found = model["entities"].get(type_name)
    if found is None:
        raise ProtoValidationError(f"The semantic catalog describes no type {type_name!r}; it describes "
                                   f"{sorted(model['entities'])}")
    return found


def _neutral(value):
    if isinstance(value, Mapping):
        return {k: _neutral(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_neutral(v) for v in value]
    return value


def describe(model: Mapping, type_name: str, *, notes: Mapping | None = None,
             conflicts: list | None = None) -> dict:
    """The composed entity ``type_name`` of ``model`` as neutral data (dicts, lists, strings and canonical
    values): its fields, attributes, roles, intents, constraints, provenance and certification, plus
    ``kind`` (``entity`` or ``relationship``).  An invariant declared enforced that this revision does not
    enforce (a stored catalog written by another writer may hold one) carries ``not_enforced``, the reason
    (:func:`~proto_db.semantic.constraints.unenforced_reason`).  An operational rule at a level a commit checks
    that no commit can check (it reads another entity; only a stored catalog of another writer holds one, D77)
    carries ``not_checked``, the reason (:func:`~proto_db.semantic.rules.unchecked_reason`), and its effective
    level is ``described``.  Every rule states its ``level`` (``structural``, ``audited``, ``warned`` or
    ``described``), the one level source of the verbalization and the reports
    (:func:`~proto_db.semantic.rules.reported_level`).  Each current required field adds its rule, ``<field>.required``
    (``kind`` ``required``, structural; :func:`~proto_db.semantic.rules.required_constraint`), after the declared
    ones: a rule like the others, which ``audit`` audits (D92).

    With ``notes`` (``{subject: {kind: value}}``, the statements in force that do not compose, spec section 4.2),
    the entity gains ``notes``, when there are any (absent means none, so a type without notes is described as
    before them): those about the type itself, and about an element of it or of one of its supertypes (an
    element's value, ``Type.attr=value``, included; an element a conflict keeps out of the composition, such as
    a defined concept, too).  With ``conflicts``
    (``[{"subject", "kind", "statements"}]``, spec section 4.6), it gains ``conflicts``, the ones about the same
    subjects, when there are any.  A retired type is ``ProtoValidationError`` and a retired element is left out
    (decision D78): a current read refuses them like an undeclared name."""
    from .rules import reported_level, required_constraint, unchecked_reason
    composed = _entity(model, type_name)
    if composed.get("retired"):
        raise ProtoValidationError(f"The semantic catalog describes no current type {type_name!r}: it is retired "
                                   f"(a migration retired it; a snapshot of an earlier version still describes it)")
    entity = _neutral(composed)
    entity["kind"] = "relationship" if "roles" in entity else "entity"
    for field in ("attributes", "roles"):
        if field in entity:
            entity[field] = [element for element in entity[field] if not element.get("retired")]
    for described, element in zip(entity.get("attributes", ()), [e for e in composed.get("attributes", ())
                                                                  if not e.get("retired")]):
        if _typed_field(element):           # every stored field says whether its value type is enforced (Task 22e)
            described["value_type_enforced"] = value_type_enforced(model, element)
        if "values" in element:             # and a field with values whether they are (Task 22h)
            described["values_enforced"] = values_enforced(model, element)
    for described, constraint in zip(entity.get("constraints", ()), composed.get("constraints", ())):
        described.pop("atoms_enforced", None)   # an enforcement marker (Task 22c): the level says what it means
        reason = unenforced_reason(composed, constraint)
        if reason is not None:
            described["not_enforced"] = reason
        unchecked = unchecked_reason(composed, constraint)
        if unchecked is not None:
            described["not_checked"] = unchecked
        described["level"] = reported_level(composed, constraint)     # every rule's, structural included (Task 22d)
    required = [required_constraint(type_name, element) for element in composed.get("attributes", ())
                if element.get("kind", "field") == "field" and element.get("required") and not element.get("retired")]
    if required:                            # a required field is a rule like the others, auditable (D92)
        entity["constraints"] = [*entity.get("constraints", ()), *(_neutral(rule) for rule in required)]
    if notes is None and not conflicts:
        return entity
    lin = linearization(model, type_name)

    def about(subject: str) -> bool:
        path = subject.partition("=")[0]
        if path == type_name:
            return True
        owner, dot, _ = path.rpartition(".")
        return bool(dot) and owner in lin and path not in model["entities"]
    found_notes = {subject: _neutral(kinds) for subject, kinds in (notes or {}).items() if about(subject)}
    if found_notes:
        entity["notes"] = found_notes
    found = [_neutral(conflict) for conflict in conflicts or () if about(conflict["subject"])]
    if found:
        entity["conflicts"] = found
    return entity


def describe_enumeration(model: Mapping, name: str) -> dict:
    """The named enumeration ``name`` of ``model`` as neutral data (spec section 11, D84): ``name``, ``values``,
    ``enforced``, ``meaning`` when it has one, ``level`` (``structural`` when enforced: a write of another value is
    refused; else ``described``: an operational rule published, never checked) and ``fields``, the current fields
    that name it (``Type.field`` where each is declared, in code-point order).  ``ProtoValidationError`` when the
    model has no enumeration of that name."""
    found = model.get("enumerations", {}).get(name)
    if found is None:
        raise ProtoValidationError(f"The semantic catalog has no enumeration {name!r}; it has "
                                   f"{sorted(model.get('enumerations', {}))}")
    enforced = found.get("enforced", False) is True
    out = {"name": name, "values": list(found["values"]), "enforced": enforced}
    if "meaning" in found:
        out["meaning"] = found["meaning"]
    out["level"] = "structural" if enforced else "described"
    out["fields"] = sorted(f"{type_name}.{element['name']}" for type_name, entity in model["entities"].items()
                           if not entity.get("retired") for element in entity.get("attributes", ())
                           if element.get("enumeration") == name and "inherited_from" not in element
                           and not element.get("retired"))
    return out


def linearization(model: Mapping, type_name: str) -> list:
    """``type_name`` and its supertypes in C3 order: the order resolution walks their chains, and the
    reverse of the order composition folds them."""
    _entity(model, type_name)
    owns = {}
    for name, entity in model["entities"].items():
        own = owns[name] = _Own(name, 0)
        if entity.get("supertypes"):
            own.entity["supertypes"] = list(entity["supertypes"])
    return list(_c3(type_name, owns, {}))


def subtypes(model: Mapping, type_name: str) -> frozenset:
    """``type_name`` and every type whose supertypes reach it (the reflexive, transitive closure)."""
    _entity(model, type_name)
    children: dict = {}
    for name, entity in model["entities"].items():
        for supertype in entity.get("supertypes", ()):
            children.setdefault(supertype, []).append(name)
    seen, stack = set(), [type_name]
    while stack:
        name = stack.pop()
        if name not in seen:
            seen.add(name)
            stack.extend(children.get(name, ()))
    return frozenset(seen)


def is_a(model: Mapping, type_name: str, supertype: str) -> bool:
    """Whether ``type_name`` is ``supertype`` or one of its subtypes (substitutability, R280)."""
    return type_name in subtypes(model, supertype)


def index_paths(model: Mapping, type_name: str, role: str) -> list:
    """The indexes of the role ``role`` of ``type_name`` (R262): for each ``index_by`` path,
    ``{"path", "index", "maintained_key"}``.  The index is ``by_<path>`` (dots as ``_``); a path whose
    first step is an identity role of the member is a **maintained key** (the end collection holds
    ``{member, key}`` entries indexed on ``key``), any other path an index of the member's own
    attributes."""
    entity = _entity(model, type_name)
    found = next((e for e in entity.get("attributes", []) + entity.get("roles", []) if e["name"] == role), None)
    if found is None or _element_type(found) != "role":
        raise ProtoValidationError(f"{type_name!r} has no role {role!r}")
    own = {e["name"]: e for e in entity.get("attributes", []) + entity.get("roles", [])}
    out = []
    for path in found.get("index_by", ()):
        first = own.get(path.split(".")[0])
        through_role = (first is not None and _element_type(first) == "role" and "." in path
                        and first.get("binding", "identity") == "identity")
        out.append({"path": path, "index": "by_" + path.replace(".", "_"), "maintained_key": through_role})
    return out
