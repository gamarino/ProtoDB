"""Declared migrations (phase 5; evolving semantic model spec section 7; decision D78).

A migration is a statement of kind ``migration`` (:mod:`proto_db.semantic.statements`) whose value is a
:class:`~proto_db.catalog.atoms.Migration` record: ``op``, ``from`` and ``to`` (the element before and after, as
catalog records), ``conversion`` (an expression whose current element is the stored record) and ``state``
(``declared``, ``backfilling``, ``complete``).  Declaring one rewrites nothing.  Accepted, it composes into the
catalog (engine code under the root lock, no expression evaluated): ``rename`` renames the element and appends the
old name to its ``aliases``, ``change_type`` sets its ``value_type`` and gives it a new storage key, ``retire`` sets
``retired`` and gives it the storage key ``name~retired``.

Storage keys and conversion by shape (spec section 7.3 as amended)
    An element is stored in a record under its **storage key**: its name, unless a migration moved it (the field
    ``storage``).  A ``rename`` of an element stored under its name moves it to the new name (unless a persisted
    index files records by that name: :func:`filed_names`; then the key stays, as for an element already stored
    under another key); a ``change_type`` moves it to a fresh key, ``name~k`` for the k-th change of type of that name; a ``retire`` moves it to
    ``name~retired``.  A storage key is never reused (E3 applied to storage keys: a name belongs to one element in
    the history of a type family, a key that stays is an alias, and a moved key holds ``~``, which no declared name
    does), so **the key a record holds tells which migrations it has been through**.  A migration applies to a stored record exactly when the record
    holds the migration's ``from`` key and the ``to`` key differs (:func:`applies`); converting moves the value to
    the ``to`` key, through the conversion for a change of type, whose result must be of the new kind.
    :func:`convert` folds the migrations of the record's type, in the order they were accepted, over the record: a
    pure function of the stored record, the migration records and (for ``promote_note``, a later phase) the entity's
    stored notes at the record's version.  A converted record holds only current keys, so a conversion is
    idempotent (a converted record converts to itself, the same object), and a change of type back to an earlier
    kind is unambiguous: a value written after it is under a key no earlier migration moves.

Names that keep resolving
    An alias (a name a rename left) and a moved storage key resolve everywhere a semantic read names an element: the
    catalog's expressions and keys (the session's readers and the registry's reader), index paths (an end files by
    the storage key), inverses (composition renames them) and the attribute access of Python code that runs inside
    a semantic operation (a Python computed attribute, an invariant, an intent: a record that misses a name consults
    the operation's migrated-names hook, :func:`proto_db.resolution.reading_migrated`, before its parents).  A
    retired name read that way is ``ProtoValidationError`` naming the migration, never an absent value (R150 is
    untouched: a name no migration moved is absent as before).  Python code that reads a record it did not get
    from the session (a raw ``get_mutable``) reads it unconverted.

What a migration may change (:func:`check_declarable`)
    The element is named by its current name on the type that declares it and is not retired.  A ``rename`` takes a
    stored field or a role that is not a relationship's participant, to a name free on the type, its supertypes and
    its subtypes (never an alias or a retired name: :func:`check_free_name`, E3).  A ``change_type`` takes a stored
    field without a default or an enumeration that no persisted index files records by, to another value kind, and
    requires a conversion, which reads the attribute it converts and constants only.  A ``retire`` takes an attribute, a role or a type that the catalog's
    own declarations do not read (an expression, a key, an index path, an inverse, a role target or a supertype
    naming it would read a retired name).  The other operations are designed and built by later phases
    (``ProtoNotSupportedError``).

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
           "aliases_of", "value_kind", "storage_key", "declared", "check_declarable", "check_free_name", "names_read",
           "filed_names", "is_retired", "reused_names", "subject_type", "type_migrations"]

#: The operations this revision declares and composes; the others are designed (spec section 7.1) and built by
#: later phases.
BUILT_OPS = ("rename", "change_type", "retire")
#: The operations that move no storage key, so convert no record.
_NO_CONVERSION = frozenset({"relax", "tighten", "reclassify"})
#: The fields of a composed element that describe its composition, not the element: a migration's ``from`` and
#: ``to`` leave them out.
_COMPOSITION_FIELDS = ("provenance", "inherited_from")
#: The expression operators a conversion may not use: they read beyond the stored record.
_BEYOND_THE_RECORD = frozenset({"via", "root", "cell", "self"}) | AGGREGATES
#: The separator of a storage key a migration allocates: never in a declared name (an identifier).
KEY_SEPARATOR = "~"


def _invalid(detail: str) -> ProtoValidationError:
    return ProtoValidationError(f"Invalid migration: {detail}")


# -- conversion -------------------------------------------------------------------------------------------------

def storage_key(element: Mapping) -> str | None:
    """The key a record stores the element ``element`` (a composed element or a migration's ``from``/``to``) under:
    its ``storage``, else its name; ``None`` for a type."""
    return element.get("storage", element.get("name"))


def _next_key(element: Mapping) -> str:
    """The fresh storage key a ``change_type`` of ``element`` moves it to: ``name~k``, k one more than the k of its
    current key when that key is ``name~k``, else 1.  Never a key the type family used: the name has had no other
    element (E3), and k only grows."""
    name, current = element["name"], element.get("storage", "")
    prefix = name + KEY_SEPARATOR
    suffix = current[len(prefix):] if current.startswith(prefix) else ""
    return f"{prefix}{int(suffix) + 1 if suffix.isdigit() else 1}"


class ConversionReader(Reader):
    """What a conversion reads beyond the stored record: nothing.  No cell, no root (``ProtoUserError``) and no
    catalogued default (an absent attribute is ``MISSING``): the result depends on the stored record alone.  While a
    conversion runs, the attribute it converts is read under its ``from`` key (:func:`convert` binds it).  The
    phase of notes (spec section 10.2) extends it with the entity's stored notes at the record's version."""

    def __init__(self, moved: tuple | None = None):
        self._moved = moved             # (name, key) of the attribute being converted, or None

    def moving(self, name: str, key: str) -> "ConversionReader":
        """This reader while the attribute ``name``, stored under ``key``, is converted (a new reader: one may be
        shared by threads)."""
        return type(self)((name, key))

    def _held(self, element, name: str):
        moved = self._moved
        return _own(element, moved[1]) if moved is not None and name == moved[0] else MISSING

    def default(self, element, name: str):
        return self._held(element, name)

    def absent(self, element, name: str):
        return self._held(element, name)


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
    ``record``: whether the record holds the migration's ``from`` storage key and the migration moves it (see the
    module docstring).  ``reader`` reads at the stored record's version (notes, for ``promote_note``; a later
    phase); the other operations read the record alone."""
    op = migration["op"]
    if op in _NO_CONVERSION:
        return False
    if op not in BUILT_OPS:
        raise ProtoNotSupportedError(f"The conversion of a {op!r} migration is built by a later phase")
    old, new = storage_key(migration["from"]), storage_key(migration["to"])
    return old is not None and old != new and record.has_defined_attr(old)


def convert(record, migrations: Sequence[Mapping], reader: Reader):
    """``record`` (a stored ``DBObject``) as the migrations ``migrations`` (the items of the Migration records of the
    record's type and its supertypes, in the order they were accepted) describe it: each that applies
    (:func:`applies`) converts it in turn.  The same record when none applies.  Pure: it reads the stored record,
    the migration records and what ``reader`` gives at the record's version, nothing else.  Refused with the space
    root held (P-C): a conversion evaluates an expression.  A conversion whose result is not of the new kind (nor
    nil) is ``ProtoValidationError``: it is never stored or returned."""
    check_not_holding_root("A migration's conversion")
    current = record
    for migration in migrations:
        if applies(migration, current, reader):
            current = _converted(migration, current, reader)
    return current


def _converted(migration: Mapping, record, reader: Reader):
    """The record ``record`` (holding ``migration``'s ``from`` key) after ``migration``: a new, unsaved version of the
    same class with the same parents."""
    name, old, new = migration["from"]["name"], storage_key(migration["from"]), storage_key(migration["to"])
    value = _own(record, old)
    conversion = migration.get("conversion")
    if conversion is not None:
        if isinstance(reader, ConversionReader) and old != name:
            reader = reader.moving(name, old)
        with total_rules():
            value = evaluate(conversion["ast"], record, reader=reader)
        kind = migration["to"].get("value_type")
        if value is MISSING or (value is not None and value_kind(value) != kind):
            raise ProtoValidationError(
                f"The conversion of the {migration['op']!r} migration of {name!r} gives "
                f"{'no value' if value is MISSING else 'a value of the kind ' + repr(value_kind(value))}, not a "
                f"{kind!r}, for a {type(record).__type_name__!r} record: a converted value is of the new kind")
    state = record._state()
    legacy = record._take_legacy(state)
    del state[old]
    state[new] = value
    converted = type(record)._from_state(state, record.context)._carry(legacy)
    parents = record._persisted_parents()
    if parents:
        object.__setattr__(converted, "_parents", parents)
    return converted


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


def filed_names(model: Mapping, *, keys: bool = False) -> frozenset:
    """The attribute names a persisted index files records by, on any type (by name, an over approximation): the
    one-step ``index_by`` paths, and with ``keys`` also the attribute of a two-step maintained key
    (``role.attribute``)."""
    out = set()
    for entity in model["entities"].values():
        for element in entity.get("roles", ()):
            for path in element.get("index_by", ()):
                steps = path.split(".")
                if len(steps) == 1 or keys:
                    out.add(steps[-1])
    return frozenset(out)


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


def reused_names(stored_entities: Mapping, modules: Mapping, model: Mapping) -> None:
    """Refuse (``ProtoValidationError``) a module of ``modules`` (module name -> Module item, the modules an install
    adds) that reuses a name a migration made perennial (E3: a name in the model is never reused): that extends or
    declares a retired type, or declares an element named like an alias or a retired element of ``stored_entities``
    (the stored composition, statements in force included) on a type that shares a namespace with it in ``model``
    (the code composition the install writes): the type itself, its supertypes and its subtypes.  So a new subtype,
    an extension of a supertype and an extension of a stored type are all checked.  Every path that adds elements
    to the catalog calls it (a data module of a later phase included)."""
    from .compose import linearization, subtypes
    for module_name, module in sorted(modules.items()):
        for extension in module.get("extensions", ()):
            type_name = extension["extends"]
            where = f"the module {module_name!r} extends {type_name!r}"
            stored = stored_entities.get(type_name)
            if stored is not None and is_retired(stored):
                raise _invalid(f"{where}, which is retired; its name is perennial (E3)")
            related = [type_name]
            if type_name in model["entities"]:
                related = sorted(set(linearization(model, type_name)) | set(subtypes(model, type_name)))
            taken = {}
            for owner in related:
                for field in ("attributes", "roles", "intents", "constraints"):
                    for element in stored_entities.get(owner, {}).get(field, ()):
                        for alias in element.get("aliases", ()):
                            taken.setdefault(alias, f"an alias of {owner}.{element['name']} (renamed)")
                        if is_retired(element):
                            taken.setdefault(element["name"], f"{owner}.{element['name']} is retired")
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


def _expected_to(model: Mapping, op: str, before: dict, to: Mapping | None) -> dict:
    """The element after ``op`` with the change ``to`` (as :func:`declared` takes it) over ``before``, with its
    storage key (see the module docstring): a rename moves the element to its new name unless it already has a
    storage key or a persisted index files records by its key (:func:`filed_names`), which then stays; a change of
    type moves it to a fresh key; a retirement to ``name~retired``.  A type's retirement moves nothing."""
    if "name" not in before:
        return {**before, "retired": True}
    if op == "rename":
        after = {**before, "name": to["name"], "aliases": [*before.get("aliases", ()), before["name"]]}
        if "storage" not in before and "target" not in before and before["name"] in filed_names(model):
            after["storage"] = before["name"]
        return after
    if op == "change_type":
        return {**before, "value_type": to["value_type"], "storage": _next_key(before)}
    return {**before, "retired": True, "storage": before["name"] + KEY_SEPARATOR + "retired"}


def _check_conversion(conversion, name: str) -> None:
    """A conversion is an expression item ``{"ast": tree}`` that reads the attribute ``name`` it converts and
    constants only: no other attribute (whose storage key a later migration may move), role, cell, root or
    aggregate."""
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
        if node[0] in _BEYOND_THE_RECORD or (node[0] == "attr" and list(node) != ["attr", name]):
            raise _invalid(f"a conversion reads the attribute it converts ({name!r}) and constants only, not "
                           f"{node[0]!r} {list(node[1:2])}: its result depends on the stored value alone")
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
    item = {"op": op, "from": before, "to": _expected_to(model, op, before, to), "state": "declared"}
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
    name = type_name if collection is None else element["name"]
    if op == "retire":
        names, types = names_read(model)
        if (collection is None and name in types) or (collection is not None and name in names):
            raise _invalid(f"{subject!r} is read by the catalog's own declarations (an expression, a key, an index "
                           f"path, an inverse, a role target or a supertype names {name!r}): a retired name is never "
                           f"read, so they would read nothing")
    elif op == "change_type" and name in filed_names(model, keys=True):
        raise _invalid(f"{subject!r} files records in a persisted index (an index path or a maintained key reads "
                       f"it): its stored entries hold values of the old kind, and re-filing them is not built by "
                       f"this revision")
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
    if item.get("to") != _expected_to(model, op, before, to if op != "retire" else None):
        raise _invalid(f"its 'to' is not {subject!r} after the {op!r}")
    if "conversion" in item:
        _check_conversion(item["conversion"], element["name"])
    if item.get("state") != "declared":
        raise _invalid(f"a migration is declared in the state 'declared', not {item.get('state')!r}")
