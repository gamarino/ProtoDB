"""Notes: values under names a type does not declare, in a separate namespace (phase 6; evolving semantic model spec
section 10.2; decision D82).

An entity may carry a value under a name its type does not declare, as a **note**: written only through
:meth:`SemanticSession.note <proto_db.semantic.session.SemanticSession.note>` (``version.note(name, value)``), read
through :meth:`SemanticSession.notes <proto_db.semantic.session.SemanticSession.notes>` (``version.notes()``).  A plain
write of an undeclared name keeps being refused, and reading ``version.name`` for a note's name keeps returning
``None``, as for any absent attribute (E5): a note is never an attribute in disguise.

Storage
    The root ``__semanticNotes`` (:data:`~proto_db.catalog.atoms.NOTES_ROOT`) is a ``Dictionary`` from an entity's
    cell name to a ``Dictionary`` from note name to canonical value.  Never the entity's record (a note changes no
    record, so no reader of fields sees it) and never a catalog record's ``ext`` (kept, never interpreted).  The unit
    of a note read or write is the entity's key in that root: notes of two entities never conflict, two writes of
    notes of one entity do.  A note write also holds the catalog as a precondition (R37): it was checked against a
    catalog in which its name is free, so a concurrent declaration of that name conflicts it.

Names (:func:`check_name`)
    A note name is an identifier that does not start with ``_``.  A name the type declares (an attribute, a role, an
    intent or a constraint, its own or inherited) is refused with "write the field"; so is, through the hook every
    name-introducing path calls (:func:`proto_db.semantic.migrations.check_free_name`, E3), a name a subtype declares
    and a name a migration made perennial (an alias, a retired name) on the type, a supertype or a subtype.  So a
    note never shadows an element, and a note can always become a field of its name by a ``promote_note`` migration.

Values (:func:`checked_value`)
    A canonical value; ``None`` removes the note.  Not an entity handle: a link is a role, which the model declares.

Usage (:func:`usage`)
    Counts, for each type, the entities that carry each note name: the evidence that a note deserves a field.

Promotion
    A ``promote_note`` migration (:mod:`proto_db.semantic.migrations`) of the stored field ``Type.name`` converts on
    read a record that lacks the field while its entity carries the note ``name``: the field takes the note's value,
    through the migration's conversion when it states one (it reads the note under the field's name).  The note stays
    (notes are history too).
"""
from __future__ import annotations

from collections.abc import Mapping

from ..errors import ProtoValidationError
from ..values import MutableObject, canonical
from . import compose as _compose
from . import migrations as _migrations

__all__ = ["check_name", "checked_value", "usage"]


def _invalid(detail: str) -> ProtoValidationError:
    return ProtoValidationError(f"Invalid note: {detail}")


def check_name(model: Mapping, type_name: str, name) -> None:
    """Refuse (``ProtoValidationError``) ``name`` as the name of a note of an entity of ``type_name`` in the composed
    catalog ``model`` (see "Names" in the module docstring)."""
    if type(name) is not str or not name.isidentifier() or name.startswith("_"):
        raise _invalid(f"a note name is an identifier that does not start with '_', not {name!r}")
    entity = model["entities"][type_name]
    for field in ("attributes", "roles", "intents", "constraints"):
        for element in entity.get(field, ()):
            if element["name"] == name and not _migrations.is_retired(element):
                raise _invalid(f"{type_name!r} declares {name!r}; write the field, not a note")
    try:
        _migrations.check_free_name(model, type_name, name)
    except ProtoValidationError as error:
        detail = str(error).split(": ", 1)[-1]
        raise _invalid(f"{name!r} is not free on {type_name!r}: {detail}") from None


def checked_value(value):
    """``value`` as a note stores it: its canonical form, or ``None`` (the note is removed).  An entity handle, at any
    depth, is ``ProtoValidationError`` (a link is a role the model declares); so is a value that is not canonical."""
    if value is None:
        return None
    from .entities import Version
    if isinstance(value, Version):
        value = value.entity
    out = canonical(value)
    stack = [out]
    while stack:
        item = stack.pop()
        if isinstance(item, MutableObject):
            raise _invalid("a note holds a value, not a link to an entity: a link is a role, which the model declares")
        if isinstance(item, Mapping):
            stack.extend(item.keys())
            stack.extend(item.values())
        elif isinstance(item, (list, tuple, set, frozenset)):
            stack.extend(item)
    return out


def usage(model: Mapping, table_items, type_of, type_name: str | None = None) -> dict:
    """``{type: {note name: number of entities that carry it}}`` over ``table_items`` (``(cell name, {note name:
    value})`` pairs), each entity counted under the type ``type_of(cell name)`` gives (``None``: the cell does not
    exist, and it is not counted).  With ``type_name``, only the entities of that type and its subtypes.  Types and
    names in code-point order."""
    if type_name is not None and type_name not in model["entities"]:
        raise ProtoValidationError(f"The semantic catalog describes no type {type_name!r}")
    wanted = None if type_name is None else frozenset(_compose.subtypes(model, type_name))
    counts: dict = {}
    for cell, notes in table_items:
        if not notes:
            continue
        found = type_of(cell)
        if found is None or (wanted is not None and found not in wanted):
            continue
        names = counts.setdefault(found, {})
        for name in notes:
            names[name] = names.get(name, 0) + 1
    return {found: dict(sorted(names.items())) for found, names in sorted(counts.items())}
