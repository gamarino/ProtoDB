"""Declared migrations (phase 5; evolving semantic model spec section 7; decision D78).

A migration is a statement of kind ``migration`` (:mod:`proto_db.semantic.statements`) whose value is a
:class:`~proto_db.catalog.atoms.Migration` record: ``op``, ``from`` and ``to`` (the element before and after, as
catalog records), ``conversion`` (an expression whose current element is the stored record) and ``state``
(``declared``, ``backfilling``, ``complete``).  Declaring one rewrites nothing.  Accepted, it composes into the
catalog (engine code under the root lock, no expression evaluated): ``rename`` renames the element and appends the
old name to its ``aliases``, ``change_type`` sets its ``value_type``, ``retire`` sets ``retired``.

Conversion by shape (spec section 7.3 as amended)
    An entity version does not carry the version that wrote it, so a migration applies to a stored record exactly
    when the record is in the migration's ``from`` shape (:func:`applies`): for a ``rename`` of ``a`` to ``b``, the
    record holds ``a``; for a ``change_type`` from the kind X to Y, the record's value of the attribute has kind X.
    ``retire``, ``relax``, ``tighten`` and ``reclassify`` convert no record.  :func:`convert` folds the migrations of
    the record's type, in the order they were accepted, over the record: a pure function of the stored record, the
    migration records and (for ``promote_note``, a later phase) the entity's stored notes at the record's version.
    Every semantic write converts first, so a converted record is never in a ``from`` shape again, and a conversion
    is idempotent: a converted record converts to itself (the same object).  E3 makes the rule sound: a name is
    never reused, so a record that holds an old name holds it from before the rename.

What a migration may change (:func:`check_declarable`)
    The element is named by its current name on the type that declares it, is not retired, and is not read by the
    catalog's own declarations (an expression, a key, an index path, an inverse, a role target or a supertype names
    it, by name, on any type): those are code, and a statement never changes what code reads.  A ``rename`` takes a
    stored field or a role that is not a relationship's participant, to a name free on the type, its supertypes and
    its subtypes (never an alias or a retired name: :func:`check_free_name`, E3).  A ``change_type`` takes a stored
    field without a default or an enumeration, to another value kind, and requires a conversion.  A ``retire``
    takes an attribute, a role or a type.  A conversion reads the stored record only: single-step attribute reads,
    constants and the language's operators, no role, cell, root or aggregate.  The other operations are designed
    and built by later phases (``ProtoNotSupportedError``).

The conversion is user-level code in the expression language: it never runs with the space root held
(``ProtoUnexpectedError``, P-C).
"""
from __future__ import annotations

import copy
from collections.abc import Mapping, Sequence

from ..catalog.atoms import MIGRATION_OPS, MIGRATION_STATES
from ..catalog.model import VALUE_KINDS
from ..errors import ProtoNotSupportedError, ProtoValidationError
from ..purity import check_not_holding_root
from ..values import MISSING
from .descriptors import VALUE_TYPES
from .expressions import AGGREGATES, Reader, check_ast, evaluate, total_rules

__all__ = ["MIGRATION_OPS", "MIGRATION_STATES", "BUILT_OPS", "ConversionReader", "applies", "convert",
           "aliases_of", "value_kind", "declared", "check_declarable", "check_free_name", "names_read",
           "is_retired", "reused_names", "subject_type", "type_migrations"]

#: The operations this revision declares and composes; the others are designed (spec section 7.1) and built by
#: later phases.
BUILT_OPS = ("rename", "change_type", "retire")
#: The operations that convert a stored record (the others convert none).
_CONVERTING = frozenset({"rename", "change_type"})
_NO_CONVERSION = frozenset({"retire", "relax", "tighten", "reclassify"})
#: The fields of a composed element that describe its composition, not the element: a migration's ``from`` and
#: ``to`` leave them out.
_COMPOSITION_FIELDS = ("provenance", "inherited_from")
#: The expression operators a conversion may not use: they read beyond the stored record.
_BEYOND_THE_RECORD = frozenset({"via", "root", "cell"}) | AGGREGATES


def _invalid(detail: str) -> ProtoValidationError:
    return ProtoValidationError(f"Invalid migration: {detail}")


# -- conversion -------------------------------------------------------------------------------------------------

class ConversionReader(Reader):
    """What a conversion reads beyond the stored record: nothing.  No cell, no root (``ProtoUserError``) and no
    catalogued default (an absent attribute is ``MISSING``): the result depends on the stored record alone.  The
    phase of notes (spec section 10.2) extends it with the entity's stored notes at the record's version."""


def value_kind(value) -> str | None:
    """The value kind (a ``value_type`` of the catalog, R268) of the canonical value ``value``; ``None`` for nil,
    ``UNKNOWN``, ``NO_VALUE``, a reference or anything else that is not a value of a kind."""
    if type(value) is bool:
        return "bool"
    for cls in type(value).__mro__:
        found = VALUE_TYPES.get(cls)
        if found is not None:
            return found
    return None


def _own(record, name: str):
    """The own stored value of ``name`` in ``record``, or ``MISSING``."""
    return record._own_probe(name) if record.has_defined_attr(name) else MISSING


def applies(migration: Mapping, record, reader: Reader) -> bool:
    """Whether the migration ``migration`` (the item of a Migration record) applies to the stored record
    ``record``: whether the record is in the migration's ``from`` shape (see the module docstring).  ``reader``
    reads at the stored record's version (notes, for ``promote_note``; a later phase); the other operations read
    the record alone."""
    op = migration["op"]
    if op in _NO_CONVERSION:
        return False
    if op == "rename":
        return record.has_defined_attr(migration["from"]["name"])
    if op == "change_type":
        name = migration["from"]["name"]
        return record.has_defined_attr(name) and value_kind(_own(record, name)) == migration["from"]["value_type"]
    raise ProtoNotSupportedError(f"The conversion of a {op!r} migration is built by a later phase")


def convert(record, migrations: Sequence[Mapping], reader: Reader):
    """``record`` (a stored ``DBObject``) as the migrations ``migrations`` (the items of the Migration records of the
    record's type and its supertypes, in the order they were accepted) describe it: each that applies
    (:func:`applies`) converts it in turn.  The same record when none applies.  Pure: it reads the stored record,
    the migration records and what ``reader`` gives at the record's version, nothing else.  Refused with the space
    root held (P-C): a conversion evaluates an expression."""
    check_not_holding_root("A migration's conversion")
    current = record
    for migration in migrations:
        if applies(migration, current, reader):
            current = _converted(migration, current, reader)
    return current


def _converted(migration: Mapping, record, reader: Reader):
    """The record ``record`` (in ``migration``'s ``from`` shape) after ``migration``: a new, unsaved version of the
    same class with the same parents."""
    old = migration["from"]["name"]
    value = _own(record, old)
    conversion = migration.get("conversion")
    if conversion is not None:
        with total_rules():
            value = evaluate(conversion["ast"], record, reader=reader)
        if value is MISSING:
            raise ProtoValidationError(f"The conversion of the {migration['op']!r} migration of {old!r} gives no "
                                       f"value for a {type(record).__type_name__!r} record")
    state = record._state()
    legacy = record._take_legacy(state)
    if migration["op"] == "rename":
        del state[old]
        state[migration["to"]["name"]] = value
    else:
        state[old] = value
    new = type(record)._from_state(state, record.context)._carry(legacy)
    parents = record._persisted_parents()
    if parents:
        object.__setattr__(new, "_parents", parents)
    return new


# -- the model --------------------------------------------------------------------------------------------------

def is_retired(item: Mapping) -> bool:
    """Whether the composed element or entity ``item`` is retired (hidden from current reads, its name kept)."""
    return item.get("retired", False) is True


def aliases_of(model: Mapping, type_name: str) -> dict:
    """The aliases of the attributes and roles of ``type_name`` in the composed catalog ``model``, each mapped to the
    element's current name: the names ``rename`` migrations left (spec section 7.2).  ``{}`` for a type the model
    does not describe."""
    entity = model["entities"].get(type_name, {})
    return {alias: element["name"] for element in [*entity.get("attributes", ()), *entity.get("roles", ())]
            for alias in element.get("aliases", ())}


def subject_type(entities: Mapping, subject: str) -> str | None:
    """The type a migration's ``subject`` is about: the type itself, or the type of ``Type.name`` (by its current
    name, an alias or a retired name); ``None`` when the model has neither."""
    if subject in entities:
        return subject
    type_name, dot, name = subject.rpartition(".")
    entity = entities.get(type_name) if dot else None
    if entity is None:
        return None
    for field in ("attributes", "roles", "intents", "constraints"):
        if any(e["name"] == name or name in e.get("aliases", ()) for e in entity.get(field, ())):
            return type_name
    return None


def type_migrations(model: Mapping, items, type_name: str) -> list:
    """The migrations (Migration items) that convert a stored record of ``type_name``, from the statement items
    ``items`` over the composed catalog ``model`` (the composition of those statements): the ``migration``
    statements that apply (:func:`~proto_db.semantic.statements.applicable`), in composition order, about the type,
    a supertype or an element of one.  What :func:`convert` takes."""
    from .compose import linearization
    from .statements import applicable
    entities = model["entities"]
    if type_name not in entities:
        return []
    related = set(linearization(model, type_name))
    return [item["value"] for item in applicable(items)[0]
            if item["kind"] == "migration" and subject_type(entities, item["subject"]) in related]


def _tree_names(tree, out: set) -> None:
    """Add to ``out`` every attribute or role name the expression ``tree`` reads, on any element."""
    stack = [tree]
    while stack:
        node = stack.pop()
        if not isinstance(node, (list, tuple)) or not node or not isinstance(node[0], str):
            continue
        op = node[0]
        if op in ("const", "root", "cell", "self"):
            continue
        if op == "attr":
            out.update(step for step in node[1:] if isinstance(step, str))
        elif op == "via":
            stack.append(node[1])
            out.update(step for step in node[2:] if isinstance(step, str))
        elif op in AGGREGATES and len(node) > 1:
            if isinstance(node[1], str):
                out.add(node[1])
            else:
                stack.append(node[1])
            stack.extend(node[2:])
        else:
            stack.extend(node[1:])


def names_read(model: Mapping) -> tuple:
    """``(element names, type names)`` the catalog's own declarations read, on any type (a conservative over
    approximation, by name): what every expression (computed attributes, aggregates, rules, an intent's
    ``requires``) reads, the entities' keys, the ends' ``index_by`` paths and ``inverse`` names; the role targets
    and the supertypes."""
    names: set = set()
    types: set = set()
    for entity in model["entities"].values():
        names.update(entity.get("key", ()))
        types.update(entity.get("supertypes", ()))
        for field in ("attributes", "roles", "intents", "constraints"):
            for element in entity.get(field, ()):
                for key in ("expression", "requires"):
                    if key in element:
                        _tree_names(element[key]["ast"], names)
                if "target" in element:
                    types.add(element["target"])
                    if element.get("inverse"):
                        names.add(element["inverse"])
                    for path in element.get("index_by", ()):
                        names.update(path.split("."))
    return frozenset(names), frozenset(types)


def _related(model: Mapping, type_name: str) -> list:
    """``type_name``, its supertypes and its subtypes: the types whose elements share a namespace with its."""
    from .compose import linearization, subtypes
    return sorted(set(linearization(model, type_name)) | set(subtypes(model, type_name)))


def check_free_name(model: Mapping, type_name: str, name: str) -> None:
    """Refuse (``ProtoValidationError``) ``name`` as a new element name of ``type_name``: a name that an element of the
    type, of a supertype or of a subtype keeps as an alias or holds retired is **perennial** (E3: never reused), and
    a name an element holds is **taken**."""
    entities = model["entities"]
    related = _related(model, type_name)
    for owner in related:
        entity = entities[owner]
        for field in ("attributes", "roles", "intents", "constraints"):
            for element in entity.get(field, ()):
                if name in element.get("aliases", ()):
                    raise _invalid(f"the name {name!r} is perennial: {owner}.{element['name']} keeps it as an alias "
                                   f"(renamed); a name in the model is never reused (E3)")
                if element["name"] == name and is_retired(element):
                    raise _invalid(f"the name {name!r} is perennial: {owner}.{name} is retired; a name in the model "
                                   f"is never reused (E3)")
    for owner in related:
        entity = entities[owner]
        for field in ("attributes", "roles", "intents", "constraints"):
            if any(element["name"] == name for element in entity.get(field, ())):
                raise _invalid(f"the name {name!r} is taken by {owner}.{name}")


def reused_names(stored_entities: Mapping, modules: Mapping) -> None:
    """Refuse (``ProtoValidationError``) a module of ``modules`` (module name -> Module item, the modules an install
    adds) that extends a retired type, or declares an element named like an alias or a retired element of the type
    it extends in ``stored_entities`` (the stored composition, statements in force included): E3, a name in the
    model is never reused."""
    for module_name, module in sorted(modules.items()):
        for extension in module.get("extensions", ()):
            entity = stored_entities.get(extension["extends"])
            if entity is None:
                continue
            where = f"the module {module_name!r} extends {extension['extends']!r}"
            if is_retired(entity):
                raise _invalid(f"{where}, which is retired; its name is perennial (E3)")
            taken = {}
            for field in ("attributes", "roles", "intents", "constraints"):
                for element in entity.get(field, ()):
                    for alias in element.get("aliases", ()):
                        taken[alias] = f"an alias of {element['name']!r} (renamed)"
                    if is_retired(element):
                        taken[element["name"]] = "retired"
            for element in extension.get("elements", ()):
                if element["name"] in taken:
                    raise _invalid(f"{where} with an element {element['name']!r}: the name is perennial, "
                                   f"{taken[element['name']]}; a name in the model is never reused (E3)")


# -- declaring --------------------------------------------------------------------------------------------------

def _element(entities: Mapping, subject: str):
    """``(type name, collection, element)`` of the subject ``Type.name`` by its current name (an attribute or a role),
    ``(type name, None, entity)`` for a type; ``None`` when the model has no such element."""
    if subject in entities:
        return subject, None, entities[subject]
    type_name, dot, name = subject.rpartition(".")
    entity = entities.get(type_name) if dot else None
    if entity is None:
        return None
    for field in ("attributes", "roles"):
        for element in entity.get(field, ()):
            if element["name"] == name:
                return type_name, field, element
    return None


def _item(element: Mapping) -> dict:
    """The catalog item a migration states for the composed ``element``: the element without what describes its
    composition (:data:`_COMPOSITION_FIELDS`)."""
    return {key: copy.deepcopy(value) for key, value in element.items() if key not in _COMPOSITION_FIELDS}


def _expected_to(op: str, before: dict, to: Mapping | None) -> dict:
    """The element after ``op`` with the change ``to`` (as :func:`declared` takes it) over ``before``."""
    if op == "rename":
        return {**before, "name": to["name"], "aliases": [*before.get("aliases", ()), before["name"]]}
    if op == "change_type":
        return {**before, "value_type": to["value_type"]}
    return {**before, "retired": True}


def _check_conversion(conversion) -> None:
    """A conversion is an expression item ``{"ast": tree}`` that reads the stored record only."""
    if not isinstance(conversion, Mapping) or set(conversion) != {"ast"}:
        raise _invalid(f"a conversion is an expression, not {conversion!r}")
    tree = conversion["ast"]
    try:
        check_ast(tree)
    except (ProtoValidationError, ProtoNotSupportedError) as error:
        raise _invalid(f"the conversion is not an expression of the model's language: {error}") from None
    stack = [tree]
    while stack:
        node = stack.pop()
        if not isinstance(node, (list, tuple)) or not node or not isinstance(node[0], str) or node[0] == "const":
            continue
        if node[0] in _BEYOND_THE_RECORD or (node[0] == "attr" and len(node) != 2):
            raise _invalid(f"a conversion reads the stored record only (an attribute of it, by one name), not "
                           f"{node[0]!r} {list(node[1:2])}: its result must depend on the stored record alone")
        stack.extend(node[1:])


def declared(model: Mapping, op: str, subject: str, *, to: Mapping | None = None, conversion=None) -> dict:
    """The value of a ``migration`` statement that declares ``op`` on ``subject`` in the composed catalog ``model``:
    the item of a Migration record ``{"op", "from", "to", "conversion"?, "state": "declared"}``.  ``to`` states the
    change: ``{"name": new name}`` for a ``rename``, ``{"value_type": kind}`` for a ``change_type``, nothing for a
    ``retire``; ``conversion`` is an expression tree (or its text form).  Checked (:func:`check_declarable`)."""
    if op not in MIGRATION_OPS:
        raise _invalid(f"op is {op!r}, not one of {list(MIGRATION_OPS)}")
    if op not in BUILT_OPS:
        raise ProtoNotSupportedError(f"A {op!r} migration is designed (spec section 7.1) and built by a later phase; "
                                     f"this revision declares {list(BUILT_OPS)}")
    found = _element(model["entities"], subject) if isinstance(subject, str) else None
    if found is None:
        raise _invalid(f"the subject {subject!r} is not a type or an attribute or a role of the model, by its current "
                       f"name")
    type_name, collection, element = found
    before = {"type_name": type_name} if collection is None else _item(element)
    expected = {"name"} if op == "rename" else {"value_type"} if op == "change_type" else set()
    if (to is None and expected) or (to is not None and (not isinstance(to, Mapping) or set(to) != expected)):
        raise _invalid(f"a {op!r} migration states {sorted(expected) or 'no change'} in 'to', not {to!r}")
    item = {"op": op, "from": before, "to": _expected_to(op, before, to), "state": "declared"}
    if conversion is not None:
        if isinstance(conversion, str):
            from .expressions import parse
            conversion = parse(conversion)
        from .statements import plain
        item["conversion"] = {"ast": plain(conversion)}
    check_declarable(model, subject, item)
    return item


def check_declarable(model: Mapping, subject: str, item: Mapping) -> None:
    """Check the migration ``item`` (a Migration item in state ``declared``) about ``subject`` against the composed
    catalog ``model``: what a migration may change (see the module docstring), and that ``from`` is the element as
    the model holds it now and ``to`` the change ``op`` makes.  ``ProtoValidationError`` names the first problem;
    an operation a later phase builds is ``ProtoNotSupportedError``."""
    op = item["op"]
    if op not in BUILT_OPS:
        raise ProtoNotSupportedError(f"A {op!r} migration is designed (spec section 7.1) and built by a later phase; "
                                     f"this revision declares {list(BUILT_OPS)}")
    entities = model["entities"]
    found = _element(entities, subject)
    if found is None:
        raise _invalid(f"the subject {subject!r} is not a type or an attribute or a role of the model, by its current "
                       f"name (an alias or a retired name names no element a migration can change)")
    type_name, collection, element = found
    if is_retired(element) or is_retired(entities[type_name]):
        raise _invalid(f"{subject!r} is retired")
    if collection is not None and "inherited_from" in element:
        raise _invalid(f"{subject!r} is inherited from {element['inherited_from']!r}; a migration names the element "
                       f"where it is declared")
    before = {"type_name": type_name} if collection is None else _item(element)
    if item.get("from") != before:
        raise _invalid(f"its 'from' is not {subject!r} as the model holds it now; the element changed since the "
                       f"migration was declared, so it is declared again")
    names, types = names_read(model)
    name = type_name if collection is None else element["name"]
    if (collection is None and name in types) or (collection is not None and name in names):
        raise _invalid(f"{subject!r} is read by the catalog's own declarations (an expression, a key, an index, an "
                       f"inverse, a role target or a supertype names {name!r}): they are code, and a migration never "
                       f"changes what code reads")
    if op in ("rename", "change_type"):
        if collection is None:
            raise _invalid(f"a {op!r} migration changes an attribute or a role, not the type {subject!r}")
        stored = element.get("kind", "field") == "field" if collection == "attributes" else \
            "target" in element and not element.get("participant")
        if op == "change_type" and "target" in element:
            stored = False
        if not stored:
            what = "a stored field" if op == "change_type" else "a stored field or a role that is not a participant"
            raise _invalid(f"a {op!r} migration changes {what}; {subject!r} is not one")
    to = item.get("to")
    if op == "rename":
        new = to.get("name") if isinstance(to, Mapping) else None
        if type(new) is not str or not new.isidentifier() or new.startswith("_"):
            raise _invalid(f"a rename names the new name, an identifier, not {new!r}")
        check_free_name(model, type_name, new)
    elif op == "change_type":
        value_type = to.get("value_type") if isinstance(to, Mapping) else None
        if value_type not in VALUE_KINDS or value_type == element.get("value_type"):
            raise _invalid(f"a change of type names another value kind, one of {sorted(VALUE_KINDS)}, not "
                           f"{value_type!r}")
        if "default" in element or element.get("values"):
            raise _invalid(f"{subject!r} declares a default or an enumeration of the old kind; a change of type takes "
                           f"a field without them")
        if "conversion" not in item:
            raise _invalid("a change of type states its conversion: how an old value becomes a new one")
    elif "conversion" in item:
        raise _invalid("a retirement converts nothing; it states no conversion")
    if item.get("to") != _expected_to(op, before, to if op != "retire" else None):
        raise _invalid(f"its 'to' is not {subject!r} after the {op!r}")
    if "conversion" in item:
        _check_conversion(item["conversion"])
    if item.get("state") != "declared":
        raise _invalid(f"a migration is declared in the state 'declared', not {item.get('state')!r}")
