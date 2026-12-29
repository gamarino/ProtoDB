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
    pure function of the stored record, the migration records and (for ``promote_note``) the entity's stored notes
    at the record's version.  A converted record holds only current keys, so a conversion is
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

Structural operations (Task 16)
    ``relax`` loosens a structural field of an attribute, a role or a constraint (``required`` false, a wider
    cardinality of the same storage, ``enforced`` false with a ``level``); it converts no record.
    ``attribute_to_role`` turns a text field that holds cell names into an optional ``0..1`` role (no inverse) of a target type:
    the field is retired (its name stays perennial, E3) and a record that holds it converts by its conversion, whose
    result is a cell name (or a handle) of the target type or a subtype, else ``ProtoValidationError``.
    ``relation_to_relationship`` turns a ``many`` end of handles (no inverse) into the end of a relationship whose
    holder role gets the end as its inverse: a record whose end holds handles (the ``from`` shape; after the migration
    an end holds atoms only) reads each member as a **transient** relationship atom (the holder role is the entity's
    handle, the member role the old member, the fields the constants of the conversion), stored by the first write
    of the entity or by a backfill.

Promotion of a note (Task 19; D82)
    ``promote_note`` of the stored field ``Type.name`` (declared before, by code or by a data module) changes no
    element: its ``from`` and ``to`` are the field.  It applies to a stored record that lacks the field's storage key
    while its entity carries the note ``name`` (spec section 7.3 as amended: the notes are read at the version the
    record is read at, through the reader), and converts it by giving the field the note's value, through the
    conversion when one is stated (it reads the note under the field's name, and constants), whose result must be of
    the field's kind.  The note stays (notes are history too); a backfill writes the field.

Backfill, dry run and completion (spec sections 7.4 and 7.5)
    :func:`backfill` rewrites the converted records as ordinary commits in batches (:func:`backfill_batch`): a batch
    picks, in cell-name order, the records of the migration's type still in its ``from`` shape (:func:`pending`) from
    an unrecorded snapshot of the transaction's base, then reads each through the transaction (a CELL precondition,
    D73) and writes its conversion; a concurrent change of a rewritten entity conflicts the batch, which retries
    against the new value.  The batch's state change (to ``backfilling``, or to ``complete`` when it converted the
    last ones) is a replacement of an accepted statement, so the acceptance policy evaluates it.  A migration is moved
    to ``complete`` only by a transaction that read every cell of its type family (the cell names too) and found no
    record still to convert (:meth:`~proto_db.semantic.session.SemanticSession.replace` refuses it otherwise).
    "Nothing left" is a claim about the current version only: history is never rewritten (P1), an earlier version
    keeps its old records and converts them on read whatever the migration's state, because conversion is by shape.
    :func:`dry_run` evaluates a migration (proposed or in force) over a snapshot: it writes nothing and records no
    precondition.

What a migration may change (:func:`check_declarable`)
    The element is named by its current name on the type that declares it and is not retired.  A ``rename`` takes a
    stored field or a role that is not a relationship's participant, to a name free on the type, its supertypes and
    its subtypes (never an alias or a retired name: :func:`check_free_name`, E3).  A ``change_type`` takes a stored
    field without a default or an enumeration that no persisted index files records by, to another value kind, and
    requires a conversion, which reads the attribute it converts and constants only.  A ``retire`` takes an attribute, a role or a type that the catalog's
    own declarations do not read (an expression, a key, an index path, an inverse, a role target or a supertype
    naming it would read a retired name).  ``relax``, ``tighten``, ``attribute_to_role`` and
    ``relation_to_relationship`` are checked as their sections say.  A ``promote_note`` takes a stored field without a
    default, an enumeration or an index filing records by it.  A reclassification is a data write of one entity
    (:meth:`~proto_db.semantic.session.SemanticSession.reclassify`), not a statement (``ProtoNotSupportedError``).

Promotion (spec section 6.4; Task 17)
    ``tighten`` is the inverse of a ``relax``: an operational rule becomes structural (``enforced``, no ``level``) or
    a stored field ``required``.  It converts no record; what it needs is that every stored entity already satisfies
    the tighter element.  So the acceptance of a ``tighten`` runs the promotion audit in the accepting transaction
    (:func:`check_promotable`) and is refused while it finds a violator or, for a rule, an exception in force;
    :func:`promote` is the proposal, the audit and the acceptance in one transaction.  The audit evaluates over the
    snapshot of the version the transaction read, outside every lock, and reads the cell names and every cell of the
    type family through the transaction, so a write committed before the acceptance conflicts it (and its retry
    audits again); a semantic write committed after it holds ``__semanticCatalog`` as a precondition, which the
    acceptance rewrote, so it conflicts and its retry meets the structural rule; the accepting transaction's own
    writes are checked at its commit (:func:`check_tightened`).  No window, under any schedule (P5).

The conversion is user-level code in the expression language: it never runs with the space root held
(``ProtoUnexpectedError``, P-C).
"""
from __future__ import annotations

import copy
from collections.abc import Callable, Mapping, Sequence
from decimal import Decimal
from typing import NamedTuple

from ..catalog.atoms import LEGACY_CARDINALITIES, MIGRATION_OPS, MIGRATION_STATES
from ..catalog.model import VALUE_KINDS, cardinality_bounds
from ..errors import ProtoNotSupportedError, ProtoValidationError
from ..refusals import refused
from ..purity import check_not_holding_root
from ..values import MISSING, NO_VALUE, UNKNOWN, MutableObject, canonical
from .descriptors import VALUE_TYPES
from .expressions import AGGREGATES, Reader, check_ast, evaluate, total_rules

__all__ = ["MIGRATION_OPS", "MIGRATION_STATES", "BUILT_OPS", "ConversionReader", "applies", "convert",
           "aliases_of", "value_kind", "storage_key", "declared", "check_declarable", "check_free_name", "names_read",
           "filed_names", "is_retired", "reused_names", "concept_names", "subject_type", "type_migrations", "pending",
           "in_force_migration", "family_cells", "family_records", "conversion_impact", "left_to_convert", "backfill", "backfill_batch",
           "dry_run", "conversion_failures", "check_promotable", "promote", "check_tightened"]

#: The operations this revision declares and composes (a ``reclassify`` is a data write, not a statement).
BUILT_OPS = ("rename", "change_type", "retire", "relax", "tighten", "attribute_to_role", "relation_to_relationship",
             "promote_note")
#: The cardinalities a ``relax`` may widen to, from each: the same storage (a handle or a collection), fewer
#: requirements.
_WIDER = {"one": ("0..1",), "1..*": ("many",)}
#: The levels of an operational rule (D77) a ``relax`` of an enforced constraint names.
_LEVELS = ("described", "warned", "audited")
#: The pseudo-operator of a ``relation_to_relationship`` conversion: ``["atom", [name, tree], ...]``, the
#: relationship atom's roles and fields, each a constant or (the member role) ``["self"]``, the old member.
ATOM = "atom"
#: The operations whose subject may be a constraint (``Type.constraint``).
_ON_CONSTRAINTS = frozenset({"relax", "tighten"})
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
    conversion runs, the attribute it converts is read under its ``from`` key (:func:`convert` binds it).

    ``notes()``, where given, is the entity's notes at the version the record is read at (``{name: value}``; spec
    section 7.3 as amended): what a ``promote_note`` reads (D82).  Through a transaction the read records the entity's
    key in ``__semanticNotes``, so a concurrent note write of the entity conflicts the reading commit.  Without it (a
    record read with no identity: a relationship atom) no note is read, and a ``promote_note`` never applies.

    ``entity`` is the identity of the record being converted (its cell's handle), where the reader knows it: a
    ``relation_to_relationship`` gives it to the holder role of each transient atom (the record's location, not its
    content).  ``model`` is the composed catalog, where known: an ``attribute_to_role`` accepts a target cell of a
    subtype of the role's target by it (without it, of the target itself).  ``exists(cell name)``, where given,
    tells whether a cell exists in the version the conversion reads or writes: an ``attribute_to_role`` whose result
    names a cell that does not exist fails (a migration never creates a dangling link); through a transaction the
    read is a CELL precondition (D73), so a concurrent removal conflicts the write."""

    def __init__(self, moved: tuple | None = None, *, entity: MutableObject | None = None,
                 model: Mapping | None = None, exists: Callable[[str], bool] | None = None,
                 notes: Callable[[], Mapping] | None = None):
        self._moved = moved             # (name, key) of the attribute being converted, or None
        self.entity = entity
        self.model = model
        self.exists = exists            # whether a cell exists in the version read or written, or None
        self.notes = notes              # the entity's notes at the version read, or None

    def moving(self, name: str, key: str) -> "ConversionReader":
        """This reader while the attribute ``name``, stored under ``key``, is converted (a new reader: one may be
        shared by threads)."""
        return type(self)((name, key), entity=self.entity, model=self.model, exists=self.exists, notes=self.notes)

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


#: The sensitivities whose values a refusal never quotes (the agent interface withholds them, spec section 11).
_WITHHELD = frozenset({"personal", "secret"})


def _absent(value) -> bool:
    """Whether ``value`` is nil, an unset value (MISSING), ``UNKNOWN`` or ``NO_VALUE``: what a value type never refuses
    (whether the field opts in to the last two is D83's check, made apart)."""
    return value is MISSING or value is None or value is UNKNOWN or value is NO_VALUE


def accepts_value(element: Mapping, value) -> bool:
    """The one acceptance predicate of a declared value type (Task 22e, fix round 1): whether a semantic write would
    accept ``value`` in the stored field ``element``, so whether a stored ``value`` conforms.  Absent values
    (:func:`_absent`), a value of the kind ``element["value_type"]`` (:func:`value_kind` of its canonical form), and
    a value a lossless widening takes to it (:func:`stored_form`: an ``int`` in a ``decimal`` field, or in a ``float``
    field that holds it exactly; a ``bool`` is never an ``int``).  Writes, the install, promotion and transaction
    audits, and the commit checks all judge by it.  Engine code: no expression of the model is evaluated."""
    return _absent(value) or stored_form(element, value) is not MISSING


def value_type_refusal(type_name: str, element: Mapping, value, where: str, cell: str | None = None):
    """The ``ProtoConstraintError`` (named ``<type>.<field>.value_type``) of ``value``, not of the value type the
    stored field ``element`` of ``type_name`` enforces (Task 22e).  It names the kind of the value, never the value;
    its ``values`` carry the value for the program only when the field is neither personal nor secret, so a refusal
    reaches no reader of a log or an agent with a withheld value."""
    from ..errors import ProtoConstraintError
    try:
        kind = value_kind(canonical(value))
    except (ProtoValidationError, TypeError, ValueError):
        kind = None
    name, declared = element["name"], element["value_type"]
    given = repr(kind) if kind is not None else f"a {type(value).__name__} (no value kind of the model)"
    withheld = element.get("sensitivity") in _WITHHELD
    return refused(ProtoConstraintError(
        f"{where}: a value of the kind {given} is not a value of the kind {declared!r} that {type_name}.{name} "
        f"declares; its value type is enforced (the structural rule {type_name}.{name}.value_type)",
        constraint=f"{type_name}.{name}.value_type", meaning=f"Every {name} of a {type_name} is a {declared}",
        entity=cell, values={} if withheld else {name: value}), "rule.value_type", field=name)


#: The lossless widenings a write of an enforced value type accepts (Task 22e, controller ruling): an ``int`` into a
#: ``decimal`` field (always exact) or a ``float`` field (exact only within the float's 53-bit significand).  A
#: ``bool`` is never an ``int``; every other kind, and a lossy value, is refused.
_WIDENINGS = {("int", "decimal"): Decimal, ("int", "float"): float}


def stored_form(element: Mapping, value):
    """``value`` as a semantic write stores it in the stored field ``element``: itself when it is of the field's
    kind, its lossless widening (:data:`_WIDENINGS`, stored as the wider value), or MISSING when neither applies."""
    try:
        kind = value_kind(canonical(value))
    except (ProtoValidationError, TypeError, ValueError):
        return MISSING
    declared = element.get("value_type")
    if kind == declared:
        return value
    widen = _WIDENINGS.get((kind, declared))
    if widen is None:
        return MISSING
    try:
        widened = widen(value)
    except OverflowError:                                     # an int beyond every float
        return MISSING
    return widened if int(widened) == value else MISSING      # a float that cannot hold the int exactly is lossy


def check_value_type(model: Mapping, type_name: str, element: Mapping, value, where: str, cell: str | None = None):
    """The value a semantic write stores for ``value`` in the stored field ``element`` of ``type_name``: its
    :func:`stored_form` (itself, or its lossless widening, applied whether the field's value type is enforced or
    described, so stored data converges on the declared kind); else, when the value type is enforced
    (:func:`~proto_db.semantic.compose.value_type_enforced`), a refusal (:func:`value_type_refusal`), and when it is
    described (a catalog stored before value types were enforced, awaiting a promotion), ``value`` as given."""
    from .compose import value_type_enforced
    if _absent(value) or "value_type" not in element:
        return value
    form = stored_form(element, value)
    if form is not MISSING:
        return form
    if value_type_enforced(model, element):
        raise value_type_refusal(type_name, element, value, where, cell)
    return value


def _own(record, name: str):
    """The own stored value of ``name`` in ``record``, or ``MISSING``."""
    return record._own_probe(name) if record.has_defined_attr(name) else MISSING


def applies(migration: Mapping, record, reader: Reader) -> bool:
    """Whether the migration ``migration`` (the item of a Migration record) applies to the stored record
    ``record``: whether the record holds the migration's ``from`` storage key and the migration moves it (see the
    module docstring); for a ``relation_to_relationship``, whether the end holds anything but atoms of the
    relationship (after the migration it holds those only); for a ``promote_note``, whether the entity carries the
    note and the record lacks the field (both read at the record's version: the notes through ``reader``, spec
    section 7.3 as amended).  The other operations read the record alone."""
    op = migration["op"]
    if op in _NO_CONVERSION:
        return False
    if op not in BUILT_OPS:
        raise ProtoNotSupportedError(f"The conversion of a {op!r} migration is built by a later phase")
    if op == "promote_note":
        if record.has_defined_attr(storage_key(migration["to"])):
            return False
        notes = getattr(reader, "notes", None)
        return notes is not None and migration["from"]["name"] in notes()
    old, new = storage_key(migration["from"]), storage_key(migration["to"])
    if op == "relation_to_relationship":
        held = _own(record, old)
        if held is MISSING or held is None or not hasattr(held, "elements"):
            return False
        relationship = migration["to"]["target"]
        return any(getattr(type(member), "__type_name__", None) != relationship for member in held.elements())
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
    op = migration["op"]
    if op == "promote_note":
        return _promoted(migration, record, reader)
    value = _own(record, old)
    conversion = migration.get("conversion")
    if op == "relation_to_relationship":
        value = _as_atoms(migration, value, record, reader)
    elif conversion is not None:
        if isinstance(reader, ConversionReader) and old != name:
            reader = reader.moving(name, old)
        with total_rules():
            value = evaluate(conversion["ast"], record, reader=reader)
        if op == "attribute_to_role":
            value = _role_target(migration, value, record, reader)
        else:
            value = _check_kind(migration, value, record)
    return _with_state(record, old, new, value)


def _check_kind(migration: Mapping, value, record):
    """``value``, the result of ``migration``'s conversion, as a write of the new kind stores it (:func:`stored_form`:
    itself, or its lossless widening, so an ``int`` for a ``decimal`` field becomes the Decimal); refused
    (``ProtoValidationError``) unless it is nil or a value a write would accept (:func:`accepts_value`, the one
    acceptance predicate of a value type, Task 22e): a converted value is never stored or returned otherwise.  No value
    (MISSING), ``UNKNOWN`` and ``NO_VALUE`` are refused, as before: a conversion gives a known value or nil."""
    element = migration["to"]
    kind = element.get("value_type")
    if value is None:
        return value
    if value is MISSING or value is UNKNOWN or value is NO_VALUE or not accepts_value(element, value):
        raise ProtoValidationError(
            f"The conversion of the {migration['op']!r} migration of {migration['from']['name']!r} gives "
            f"{'no value' if value is MISSING else 'a value of the kind ' + repr(value_kind(value))}, not "
            f"a {kind!r}, for a {type(record).__type_name__!r} record: a converted value is of the new kind")
    return stored_form(element, value)


def _with_state(record, old: str | None, new: str, value):
    """A new, unsaved version of ``record`` (same class, same parents) whose ``new`` key holds ``value``, the ``old``
    key removed (``None``: none is)."""
    state = record._state()
    legacy = record._take_legacy(state)
    if old is not None:
        del state[old]
    state[new] = value
    converted = type(record)._from_state(state, record.context)._carry(legacy)
    parents = record._persisted_parents()
    if parents:
        object.__setattr__(converted, "_parents", parents)
    return converted


def _promoted(migration: Mapping, record, reader: Reader):
    """The record ``record`` (lacking the field while its entity carries the note) after the ``promote_note``
    ``migration``: the field holds the note's value, through the conversion when the migration states one, evaluated
    over a view of the record in which the note's value is the field's (so it reads the note under the field's name).
    The result must be of the field's kind (or nil).  The note is not touched (notes are history too)."""
    name, key = migration["to"]["name"], storage_key(migration["to"])
    value = reader.notes()[migration["from"]["name"]]
    conversion = migration.get("conversion")
    if conversion is not None:
        view = _with_state(record, None, key, value)
        if isinstance(reader, ConversionReader) and key != name:
            reader = reader.moving(name, key)
        with total_rules():
            value = evaluate(conversion["ast"], view, reader=reader)
    value = _check_kind(migration, value, record)
    return _with_state(record, None, key, value)


def _role_target(migration: Mapping, value, record, reader: Reader):
    """The value an ``attribute_to_role`` stores for the conversion's result ``value``: nil stays nil, a cell name
    or a handle of the role's target type (or a subtype, when ``reader`` knows the catalog) becomes the handle;
    anything else is ``ProtoValidationError`` (never stored or returned).  The cell's type is its name's prefix
    (R260): nothing is read."""
    if value is None:
        return None
    target = migration["to"]["target"]
    cell = value.name if isinstance(value, MutableObject) else value
    prefix = cell.rpartition("#")[0] if type(cell) is str else None
    allowed = {target}
    model = getattr(reader, "model", None)
    if model is not None and target in model["entities"]:
        from .compose import subtypes
        allowed |= set(subtypes(model, target))
    if prefix not in allowed:
        raise ProtoValidationError(
            f"The conversion of the 'attribute_to_role' migration of {migration['from']['name']!r} gives "
            f"{value!r} for a {type(record).__type_name__!r} record, which is not a cell of {target} or one of "
            f"its subtypes: the role {migration['to']['name']!r} links an entity of that type")
    exists = getattr(reader, "exists", None)
    if exists is not None and not exists(cell):
        raise ProtoValidationError(
            f"The conversion of the 'attribute_to_role' migration of {migration['from']['name']!r} gives the cell "
            f"{cell!r} for a {type(record).__type_name__!r} record, which does not exist in this version: a "
            f"migration never creates a dangling link")
    return MutableObject(cell)


def _relationship_class(type_name: str):
    from ..core.atom import Atom
    from ..errors import ProtoCorruptionError
    try:
        cls = Atom._class_for(type_name)
    except ProtoCorruptionError:
        cls = None
    if cls is None or getattr(cls, "_implicit_parent", None) != type_name:
        raise ProtoNotSupportedError(f"{type_name!r} has no Python class in this process; the atoms a "
                                     f"'relation_to_relationship' migration reads are records of its semantic class")
    return cls


def _as_atoms(migration: Mapping, collection, record, reader: Reader):
    """The end ``collection`` (members: handles) as the ``relation_to_relationship`` ``migration`` reads it: a new
    collection of the same kind whose members are transient relationship atoms (identity-less, unsaved), each with
    the holder role (the entity's handle, when ``reader`` knows it), the member role (the old member) and the fields
    of the conversion (constants).  A member already an atom of the relationship is kept; any other member (an
    embedded record a raw write left) is ``ProtoValidationError``: a role links an entity."""
    cls = _relationship_class(migration["to"]["target"])
    holder = migration["to"]["inverse"]
    parts = [(name, tree) for name, tree in migration["conversion"]["ast"][1:]]
    entity = getattr(reader, "entity", None)
    out = type(collection)(context=collection.context)
    for member in collection.elements():
        if isinstance(member, MutableObject):
            state = {} if entity is None else {holder: entity}
            for name, tree in parts:
                state[name] = member if list(tree) == ["self"] else canonical(tree[1])
            member = cls._from_state(state, record.context)
        elif getattr(type(member), "__type_name__", None) != migration["to"]["target"]:
            raise ProtoValidationError(
                f"The 'relation_to_relationship' migration of {migration['from']['name']!r} reads a member that is "
                f"neither an entity handle nor an atom of {migration['to']['target']!r} (a "
                f"{type(member).__name__}) in a {type(record).__type_name__!r} record: a role links an entity")
        out = out.append_last(member) if hasattr(out, "append_last") else out.add(member)
    return out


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
                                   f"(renamed); a name in the model is never reused")
                if element["name"] == name and is_retired(element):
                    raise _invalid(f"the name {name!r} is perennial: {owner}.{name} is retired; a name in the model "
                                   f"is never reused")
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
                raise _invalid(f"{where}, which is retired; its name is perennial")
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
                                   f"{taken[element['name']]}; a name in the model is never reused")


def concept_names(stored_entities: Mapping, modules: Mapping, model: Mapping) -> None:
    """Refuse (``ProtoValidationError``) a module of ``modules`` (module name -> Module item: the code modules an
    install adds, or the data module of a data extension) that declares an element named like a defined concept in
    force of ``stored_entities`` (the stored composition, statements in force included) on a type that shares a
    namespace with it in ``model``: the type itself, its supertypes and its subtypes, as :func:`reused_names` judges
    a name (final review C1, D103).  The composition lets a declared element win over a defined concept of its name
    (:func:`~proto_db.semantic.statements.compose_statements`), so accepting the module would silently replace the
    accepted definition for every consumer, and make a structural rule reading the name stricter over stored data
    with no audit.  Called where a module or a data extension is added, never on a read: a catalog that already
    holds such a clash (a development build wrote it) keeps opening and composing as it did."""
    from .compose import linearization, subtypes
    from .statements import is_defined_concept
    for module_name, module in sorted(modules.items()):
        for extension in module.get("extensions", ()):
            type_name = extension["extends"]
            related = [type_name]
            if type_name in model["entities"]:
                related = sorted(set(linearization(model, type_name)) | set(subtypes(model, type_name)))
            concepts = {}
            for owner in related:
                for element in stored_entities.get(owner, {}).get("attributes", ()):
                    if is_defined_concept(element):
                        concepts.setdefault(element["name"], (element.get("inherited_from", owner),
                                                              element["provenance"][-1]))
            for element in extension.get("elements", ()):
                if element["name"] in concepts:
                    owner, statement = concepts[element["name"]]
                    raise ProtoValidationError(
                        f"The module {module_name!r} extends {type_name!r} with an element {element['name']!r}, the "
                        f"name of the defined concept {owner}.{element['name']} in force (statement {statement}): "
                        f"the module's element would silently replace the accepted definition for every consumer.  "
                        f"Retract the defined concept (retract({statement!r}, reason=...); propose it again under "
                        f"another name if it is still wanted), or give the module's element another name.")


def reused_enumeration_names(stored_entities: Mapping, model: Mapping) -> None:
    """Refuse (``ProtoValidationError``) an enumeration of ``model`` named like a type of ``stored_entities``, a
    retired one included (E3: one namespace of perennial names; the composition refuses the types it composes)."""
    for name in sorted(model.get("enumerations", {})):
        if name in stored_entities:
            raise _invalid(f"the enumeration {name!r} is named like a type of the stored catalog"
                           f"{' (retired)' if is_retired(stored_entities[name]) else ''}; a name in the model is "
                           f"never reused")


def stricter_on_stored(stored: Mapping, model: Mapping) -> None:
    """Refuse (``ProtoValidationError``) an install whose composition ``model`` makes the model stricter on the data
    a type of the ``stored`` composition may already hold (spec section 11, D84): a stored type made abstract or
    complete, or a stored field given an enforced enumeration: each is a ``tighten`` promotion (:func:`promote`),
    audited over the version it reads.  Catalog-only: no record is read.  A new required field, ``one`` or ``1..*``
    end or bound on a stored type is not refused here: the install audits it over the stored entities
    (:func:`audit_install`)."""
    hint = ("it is stricter on the data the stored type may hold, so it is a 'tighten' promotion "
            "(SemanticSession.promote(subject, reason=..., to=...)), audited over the stored data, never an install")
    enumerations = model.get("enumerations", {})
    stored_enumerations = stored.get("enumerations", {})
    for type_name, before in sorted(stored["entities"].items()):
        after = model["entities"].get(type_name)
        if after is None:
            continue
        for key in ("abstract", "complete"):
            if after.get(key) and not before.get(key):
                raise _invalid(f"the install makes the stored type {type_name!r} {key}: {hint}")
        stored_elements = {element["name"]: element for collection in ("attributes", "roles")
                           for element in before.get(collection, ())}
        for collection in ("attributes", "roles"):
            for element in after.get(collection, ()):
                name = element["name"]
                was = stored_elements.get(name)
                enumeration = element.get("enumeration")
                if enumeration is not None and enumerations.get(enumeration, {}).get("enforced"):
                    old = None if was is None else was.get("enumeration")
                    if was is not None and not (old is not None and stored_enumerations.get(old, {}).get("enforced")):
                        raise _invalid(f"the install gives the stored field {type_name}.{name} the enforced "
                                       f"enumeration {enumeration!r}: {hint}")


def _added_requirements(stored: Mapping, model: Mapping) -> list:
    """``(type name, element, what)`` of each element the composition ``model`` adds to a type of the ``stored``
    composition that every stored entity must already satisfy: a required field without a default, an end of
    cardinality ``one``, or a lower bound of at least one (``1..*``, ``n..m``, ``n..*``), declared on the type itself
    (an inherited copy is audited with the type that declares it, whose family holds the subtypes)."""
    out = []
    for type_name, before in sorted(stored["entities"].items()):
        after = model["entities"].get(type_name)
        if after is None or is_retired(before):
            continue
        known = {element["name"] for collection in ("attributes", "roles") for element in before.get(collection, ())}
        for collection in ("attributes", "roles"):
            for element in after.get(collection, ()):
                if element["name"] in known or "inherited_from" in element or is_retired(element):
                    continue
                if "target" in element:
                    bounds = cardinality_bounds(element.get("cardinality"))
                    if bounds is not None and bounds[0] >= 1:
                        out.append((type_name, element, f"the end {element['name']!r} of cardinality "
                                                        f"{element['cardinality']!r}"))
                elif element.get("kind", "field") == "field" and element.get("required") and "default" not in element:
                    out.append((type_name, element, f"the required field {element['name']!r}"))
    return out


def _holds(element: Mapping, record) -> bool:
    """Whether the stored ``record`` satisfies the requirement of the new ``element`` (:func:`_added_requirements`),
    read from the record's own state (engine code: no expression of the model is evaluated)."""
    from ..collections.lists import List
    from ..collections.sets import Set
    from ..indexing.keyspec import _step as stored_step
    value = stored_step(record, element.get("storage", element["name"]))
    if "target" not in element:
        return value is not MISSING and value is not None
    lower, upper = cardinality_bounds(element["cardinality"])
    if upper == 1:
        return value is not MISSING and value is not None
    count = value.count if isinstance(value, (List, Set)) else 0
    return lower <= count and (upper is None or count <= upper)


def _added_invariants(stored: Mapping, model: Mapping) -> list:
    """``(type name, constraint)`` of each structural (enforced) invariant the composition ``model`` adds to an entity
    type or a relationship of the ``stored`` composition (a relationship's atoms are audited in its owners' ends,
    :func:`_audit_atoms`): one the stored type does not hold as an enforced structural rule (absent, held at another
    level, or a relationship invariant stored before relationship invariants were enforced), declared on the type itself (an inherited copy is audited with the type that declares it, whose family
    holds the subtypes).  An invariant this revision cannot enforce (:func:`~proto_db.semantic.constraints.
    unenforced_reason`) is published, not checked, so it is not audited either."""
    from .constraints import unenforced_reason
    from .rules import effective_level
    out = []
    for type_name, before in sorted(stored["entities"].items()):
        after = model["entities"].get(type_name)
        if after is None or is_retired(before):
            continue
        # A stored rule counts as structural only when it is enforced: a relationship invariant a catalog stored
        # before relationship invariants were enforced (awaiting its audit) is not, so an install that states it
        # again, and so enforces it, audits the stored atoms (as Task 21 audits a key such an install enforces).
        structural = {c["name"] for c in before.get("constraints", ())
                      if effective_level(c) == "structural" and unenforced_reason(before, c) is None}
        for constraint in after.get("constraints", ()):
            if "inherited_from" in constraint or constraint["name"] in structural \
                    or effective_level(constraint) != "structural" or unenforced_reason(after, constraint) is not None:
                continue
            out.append((type_name, constraint))
    return out


def _added_value_types(stored: Mapping, model: Mapping) -> list:
    """``(type name, field)`` of each stored field whose value type the composition ``model`` enforces
    (``value_type_enforced``) on a type of the ``stored`` composition where it was not enforced (Task 22e): a field the
    install adds, or one a catalog stored before value types were enforced that a module of this revision restates;
    declared on the type itself (an inherited copy is audited with the type that declares it, whose family holds the
    subtypes).  A value type is structural, so a stored one never changes through an install; only its enforcement
    does."""
    out = []
    for type_name, before in sorted(stored["entities"].items()):
        after = model["entities"].get(type_name)
        if after is None or is_retired(before):
            continue
        from .compose import value_type_enforced
        enforced = {e["name"] for e in before.get("attributes", ()) if value_type_enforced(stored, e)}
        for element in after.get("attributes", ()):
            if value_type_enforced(model, element) and "inherited_from" not in element and not is_retired(element) \
                    and element["name"] not in enforced:
                out.append((type_name, element))
    return out


def check_installed(transaction, model: Mapping, touched: Mapping, reader=None) -> None:
    """At commit (:func:`proto_db.semantic.constraints.check_commit`): the entities ``touched`` (handle -> the record
    the commit writes) of a type to which this transaction's installs add a requirement (:func:`_added_requirements`
    of the snapshot's stored catalog and the transaction's composition ``model``) must satisfy it.  The install's
    audit (:func:`audit_install`) read the version the transaction started from, so it did not see the transaction's
    own writes; this check does, as :func:`check_tightened` does for a promotion, so a required field, a ``one`` or
    ``1..*`` end, a bound, a structural invariant (:func:`_added_invariants`) and an enforced value type
    (:func:`_added_value_types`, Task 22e) added by an install all bind the transaction's own entities alike.  ``reader`` evaluates an invariant (the caller sets up the reading).
    ``ProtoConstraintError`` named ``Type.element.required``, ``Type.element.cardinality`` or ``Type.constraint``.
    An entity written after the install was checked by its operation against the catalog with the invariant; one
    written before it is checked here, every operand counted as changed.  A relationship's atoms are not cells: the
    atoms the transaction adds are checked against every enforced invariant of the catalog it commits, the ones its
    installs add included, by :func:`proto_db.semantic.constraints.check_relationship_invariants`."""
    from ..errors import ProtoConstraintError
    from .compose import subtypes
    if not transaction.installs_pending():
        return
    from .store import read_stored
    stored = read_stored(transaction._objects)[0]
    if stored is None:
        return
    for type_name, element, what in _added_requirements(stored, model):
        kinds = subtypes(model, type_name) | {type_name}
        for handle, record in touched.items():
            if getattr(type(record), "__type_name__", None) not in kinds or _holds(element, record):
                continue
            rule = "cardinality" if "target" in element else "required"
            raise refused(ProtoConstraintError(
                f"The {type(record).__type_name__} {handle.name} does not satisfy {what}, which this transaction's "
                f"install adds to {type_name!r}", constraint=f"{type_name}.{element['name']}.{rule}",
                meaning=f"Every {type_name} satisfies {what}", entity=handle.name, values={element["name"]: MISSING}),
                "rule.cardinality" if rule == "cardinality" else "rule.required", field=element["name"])
    for type_name, element in _added_value_types(stored, model):
        kinds = subtypes(model, type_name) | {type_name}
        for handle, record in touched.items():
            value = _stored_value(element, record)
            if getattr(type(record), "__type_name__", None) in kinds and not accepts_value(element, value):
                raise value_type_refusal(type(record).__type_name__, element, value,
                                         "The commit of this transaction's install", handle.name)
    added = _added_invariants(stored, model)
    if not added:
        return
    from .constraints import check_invariant
    entities = model["entities"]
    for type_name, constraint in added:
        kinds = subtypes(model, type_name) | {type_name}
        for handle, record in touched.items():
            record_type = getattr(type(record), "__type_name__", None)
            if record_type in kinds:
                check_invariant(model, record_type, entities[record_type], constraint, handle, record, reader)


def _changed_identity(stored: Mapping, model: Mapping) -> list:
    """The current relationships of the ``stored`` composition whose ``identified`` (D108) the composition ``model``
    changes, in name order."""
    from .constraints import atoms_in_ends
    out = []
    for type_name, before in sorted(stored["entities"].items()):
        after = model["entities"].get(type_name)
        if after is None or is_retired(before) or "roles" not in before:
            continue
        if bool(before.get("identified")) != bool(after.get("identified")):
            out.append((type_name, atoms_in_ends(before)))
    return out


def _changed_periods(stored: Mapping, model: Mapping) -> list:
    """The current types of the ``stored`` composition whose record period (``validity``, D109) the composition
    ``model`` changes (gives, removes or redefines), in name order."""
    out = []
    for type_name, before in sorted(stored["entities"].items()):
        after = model["entities"].get(type_name)
        if after is None or is_retired(before):
            continue
        if dict(before.get("validity") or {}) != dict(after.get("validity") or {}):
            out.append(type_name)
    return out


def _audit_periods(stored: Mapping, found: list, families: dict, snapshot) -> None:
    """Refuse an install that changes the period of a stored type (``found``, of :func:`_changed_periods`) while
    ``snapshot`` stores one record of it: its stored records would have to be given (or lose) a period, a migration
    this revision does not build.  The cells read go to ``families``, read through the transaction by the caller (P5).
    Engine code only."""
    for type_name in found:
        if type_name not in families:
            families[type_name] = family_records(stored, type_name, snapshot)
        count = len(families[type_name][1])
        if count:
            raise ProtoValidationError(
                f"The install changes the period (valid time) of the stored type {type_name!r}, and {count} record"
                f"{' of it is' if count == 1 else 's of it are'} stored: each stored record would need a period, and "
                f"this revision has no migration that gives one.  Declare the period on a new type, or keep the type "
                f"as it is stored")


def _audit_identity(stored: Mapping, found: list, families: dict, snapshot) -> None:
    """Refuse an install that changes whether a stored relationship is identified (``found``, of
    :func:`_changed_identity`) while ``snapshot`` stores one atom of it: its atoms would have to move between the ends
    and cells of their own, a migration this revision does not build.  The cells read go to ``families``, for the caller
    to read through the transaction: an atom related concurrently conflicts the install (P5).  Engine code only."""
    from .constraints import _end_atoms
    from .rules import atom_owner
    for relationship, in_ends in found:
        kinds = _family(stored, relationship)[1]
        if in_ends:
            owner = atom_owner(stored, relationship)
            if owner is None:
                continue                    # no end holds its atoms: none is stored where a read reaches it
            if owner[0] not in families:
                families[owner[0]] = family_records(stored, owner[0], snapshot)
            count = sum(1 for _, record in families[owner[0]][1] for atom in _end_atoms(record, owner[1])
                        if getattr(type(atom), "__type_name__", None) in kinds)
        else:
            if relationship not in families:
                families[relationship] = family_records(stored, relationship, snapshot)
            count = len(families[relationship][1])
        if count:
            now = "no longer identified" if not in_ends else "identified"
            raise ProtoValidationError(
                f"The install makes the stored relationship {relationship!r} {now}, and {count} atom"
                f"{' of it is' if count == 1 else 's of it are'} stored: an identified relationship keeps each atom in "
                f"a cell of its own and the ends hold its handle, so the stored atoms would have to move, and this "
                f"revision has no migration that moves them.  Remove the stored atoms first "
                f"(SemanticSession.unrelate), then install; or keep the relationship as it is stored")


def _added_keys(stored: Mapping, model: Mapping) -> list:
    """``(relationship, key, owner type, end)`` of each key the composition ``model`` enforces (``key_enforced``) on a
    relationship of the ``stored`` composition whose key was not enforced (Task 21, D84): a new key, or a key a catalog
    stored before keys were enforced that a module of this revision restates.  The owner type is the target of the
    key's first role, whose end ``end`` holds the atoms among which the key is unique.  A key is structural, so a
    stored one never changes; only its enforcement does."""
    out = []
    for type_name, before in sorted(stored["entities"].items()):
        after = model["entities"].get(type_name)
        if after is None or "roles" not in after or not after.get("key_enforced") or before.get("key_enforced") \
                or is_retired(before):
            continue
        key = list(after["key"])
        role = next(r for r in after["roles"] if r["name"] == key[0])
        out.append((type_name, key, role["target"], role["inverse"]))
    return out


def _check_key_storage(model: Mapping, relationship: str, key: list, what: str) -> None:
    """Refuse enforcing the key ``key`` of ``relationship`` over fields a change of type moved
    (:func:`_moved_key_parts`); ``what`` opens the message."""
    moved = _moved_key_parts(model, relationship, key)
    if moved:
        raise _invalid(f"{what} {relationship!r} the key {key}, whose fields {moved} a change of type moved: their "
                       f"stored values are of two kinds, and a key over them is not built by this revision")


def _moved_key_parts(model: Mapping, relationship: str, key: list) -> list:
    """The fields of ``key`` (of ``relationship`` in ``model``) that a change of type moved to another storage key:
    their stored values are of two kinds, which no key compares."""
    entity = model["entities"][relationship]
    return [e["name"] for e in entity.get("attributes", ())
            if e["name"] in key and KEY_SEPARATOR in e.get("storage", "")
            and not e.get("storage", "").endswith("~retired")]


def _audit_keys(transaction, stored: Mapping, model: Mapping, found: list, families: dict, snapshot) -> None:
    """The install audit of the keys ``found`` (:func:`_added_keys`) over ``snapshot``, the version the transaction read
    (the families it reads go to ``families``, for the caller to read through the transaction): refused
    while an owner's end holds two atoms with one value of a key.  Each owner record is converted as the session reads
    it (a migration's shape included) and the key is read as the commit check reads it
    (:func:`proto_db.semantic.constraints.key_counts`): engine code, no user expression."""
    if not found:
        return              # no key to audit: no session over a stored catalog the code may not hold yet
    from .constraints import key_violators
    from .rules import _unrecorded
    from .session import SemanticSession
    session = _unrecorded(SemanticSession(transaction))
    operations = session._operations()
    for relationship, key, owner, end in found:
        _check_key_storage(model, relationship, key, "The install gives the stored relationship")
        if owner not in families:
            families[owner] = family_records(stored, owner, snapshot)
        names, records = families[owner]
        violators = key_violators(model, relationship, key, operations, records)
        if violators:
            raise ProtoValidationError(
                f"The install gives the stored relationship {relationship!r} the key ({', '.join(key)}), which "
                f"{len(violators)} stored entit{'y does' if len(violators) == 1 else 'ies do'} not satisfy (first: "
                f"{violators[0]}, whose end {end!r} holds two atoms with one value of the key): nothing stricter "
                f"takes effect over stored data without an audit.  Remove the duplicates first, then install")


def _new_aggregates_read(stored: Mapping, model: Mapping, type_name: str, constraint: Mapping) -> list:
    """The maintained aggregates (``computed_stored``) that the invariant ``constraint`` of ``type_name`` reads,
    directly or through a computed attribute, and that the composition ``model`` adds to the stored type: no stored
    entity holds a value of one yet (its first write stores it), so the install audit cannot evaluate the invariant."""
    from .constraints import _operands
    entity = model["entities"][type_name]
    known = {element["name"] for collection in ("attributes", "roles")
             for element in stored["entities"][type_name].get(collection, ())}
    read = _operands(entity, constraint["expression"]["ast"])
    return sorted(element["name"] for element in entity.get("attributes", ())
                  if element.get("kind") == "computed_stored" and element["name"] not in known
                  and element["name"] in read)


def _audit_atoms(stored: Mapping, model: Mapping, relationship: str, constraint: Mapping, families: dict, snapshot,
                 operations) -> None:
    """The install audit of the structural invariant ``constraint`` added to the stored ``relationship`` (Task 22c fix
    round 2): its atoms live in the ends of its roles' targets, so the stored entities of the family of the target of
    its first role with an inverse (the owners, :func:`~proto_db.semantic.rules.atom_owner`) are read (into
    ``families``, whose cells the caller reads through the transaction: a concurrent ``relate`` writes an owner, so it
    conflicts the install, P5), and every atom their end holds is evaluated once, outside every lock
    (:func:`~proto_db.semantic.rules.atom_tally`, through the guarded
    :func:`~proto_db.semantic.rules.evaluate_rule`).  Refused while one does not satisfy it."""
    from .rules import atom_owner, atom_tally, rule_name
    found = atom_owner(model, relationship)
    if found is None:
        return                              # no end holds its atoms: none is stored where a read reaches it
    owner, end = found
    if owner not in families:
        families[owner] = family_records(stored, owner, snapshot)
    rule = rule_name(relationship, constraint)
    _, violators = atom_tally(constraint, end, families[owner][1], operations,
                              what=f"The install audit of the invariant {rule!r}")
    if violators:
        count = len(violators)
        meaning = f" ({constraint['meaning']})" if constraint.get("meaning") else ""
        raise ProtoValidationError(
            f"The install adds to the stored relationship {relationship!r} the structural invariant "
            f"{constraint['name']!r}{meaning}, which {count} stored atom{' does' if count == 1 else 's do'} not satisfy "
            f"(first: an atom the end {end['name']!r} of {violators[0]} holds): nothing stricter takes effect over "
            f"stored data without an audit.  An atom never changes, so remove the violating atoms first "
            f"(SemanticSession.unrelate), then install")


def _audit_invariants(transaction, stored: Mapping, model: Mapping, found: list, families: dict, snapshot) -> None:
    """The install audit of the structural invariants ``found`` (:func:`_added_invariants`) over ``snapshot``, the
    version the transaction read (the families it reads go to ``families``, for the caller to read through the
    transaction): refused while a stored entity of the type family does not satisfy one.  An invariant is an
    expression of the model, user code: it is evaluated here, outside every lock, through the one guarded entry point
    of a rule's evaluation (:func:`~proto_db.semantic.rules.evaluate_rule`, which refuses to run under the space root;
    P-C), with the reader of a session over the snapshot whose catalog is the composition ``model`` (so a default or a
    computed attribute the same install adds reads as it will after the commit), on each record as that session
    reads it.  A non-boolean result counts as a violation: an entity not shown to satisfy the rule.  An invariant over a
    maintained aggregate the same install adds is refused over a type with stored entities without being evaluated
    (:func:`_new_aggregates_read`): they hold no value of it yet, and computing it here would read the members' cells,
    which the family's preconditions do not cover; the way there is the operational rule and a promotion."""
    if not found:
        return
    from .entities import CompositionReader, Operations, Schema
    from .rules import _unrecorded, evaluate_rule, rule_name
    from .session import SemanticSession
    session = _unrecorded(SemanticSession(transaction))
    schema = Schema(model, session._closed_aliases(), session._retirements())
    operations = Operations(session, session._source, schema)
    operations.reader = CompositionReader(session._source, schema, operations._convert)
    from .constraints import atoms_in_ends
    for type_name, constraint in found:
        if atoms_in_ends(model["entities"][type_name]):     # an identified relationship's atoms are cells (D108)
            _audit_atoms(stored, model, type_name, constraint, families, snapshot, operations)
            continue
        if type_name not in families:
            families[type_name] = family_records(stored, type_name, snapshot)
        _, records = families[type_name]
        rule = rule_name(type_name, constraint)
        unstored = _new_aggregates_read(stored, model, type_name, constraint)
        if unstored and records:
            count = len(records)
            raise ProtoValidationError(
                f"The install adds to the stored type {type_name!r} the structural invariant {constraint['name']!r}, "
                f"which reads the maintained aggregate{'s' if len(unstored) > 1 else ''} "
                f"{', '.join(map(repr, unstored))} that the same install adds: {count} stored "
                f"entit{'y holds' if count == 1 else 'ies hold'} no value of it yet, so the invariant cannot be "
                f"audited over them at install, and nothing stricter takes effect over stored data without an audit.  "
                f"Install the aggregate with the invariant as an operational rule (Invariant(..., "
                f"enforced=False, level 'warned' or 'audited')), then make it structural with "
                f"SemanticSession.promote({rule!r}, reason=...), whose audit reads the aggregate over the stored "
                f"entities")
        what = f"The install audit of the invariant {rule!r}"
        with operations.reading():
            violators = [cell for cell, record in records
                         if not evaluate_rule(constraint, record, operations.reader, what=what)]
        if violators:
            count = len(violators)
            meaning = f" ({constraint['meaning']})" if constraint.get("meaning") else ""
            raise ProtoValidationError(
                f"The install adds to the stored type {type_name!r} the structural invariant {constraint['name']!r}"
                f"{meaning}, which {count} stored entit{'y does' if count == 1 else 'ies do'} not satisfy (first: "
                f"{violators[0]}): nothing stricter takes effect over stored data without an audit.  Install "
                f"it as an operational rule first (Invariant(..., enforced=False, level 'warned' or 'audited')), give "
                f"the stored entities conforming values, then make it structural with "
                f"SemanticSession.promote({rule!r}, reason=...)")


def audit_install(transaction, stored: Mapping | None, model: Mapping | None) -> None:
    """At ``install_module`` call time, outside every lock: refuse (``ProtoValidationError``) an install whose
    composition ``model`` adds to a type of the ``stored`` catalog a requirement some stored entity of the type family
    does not satisfy (:func:`_added_requirements`: nothing stricter takes effect over stored data without an audit,
    D84).  The entities are read from a snapshot of the version ``transaction`` read (no precondition while
    evaluating), then the family's cell names and cells are read through ``transaction`` (D73 preconditions), so a
    write that lands before its commit conflicts it.  A type without stored entities is unaffected.  A key given to a
    stored relationship (Task 21) is audited alike over the owners whose end holds its atoms (:func:`_audit_keys`);
    the commit checks the transaction's own atoms, as it checks every key (no ``check_installed`` part is needed).
    A structural invariant added to a stored type (Task 22c) is evaluated alike over the family's stored entities
    (:func:`_audit_invariants`: the one part that evaluates user code, still outside every lock, P-C), and the commit
    checks the transaction's own entities against it (:func:`check_installed`).  So is a value type the install
    enforces on a stored field (Task 22e, :func:`_added_value_types`: engine code, the stored value's kind).  An
    install that changes whether a stored relationship is identified (D108) is refused while one atom of it is stored
    (:func:`_audit_identity`), and one that changes the period of a stored type (D109) while one record of it is
    (:func:`_audit_periods`)."""
    if stored is None or model is None:
        return
    found = _added_requirements(stored, model)
    keys = _added_keys(stored, model)
    invariants = _added_invariants(stored, model)
    typed = _added_value_types(stored, model)
    identity = _changed_identity(stored, model)
    periods = _changed_periods(stored, model)
    if not found and not keys and not invariants and not typed and not identity and not periods:
        return
    from .rules import _read_through
    snapshot = transaction.database.snapshot_at(transaction.snapshot_ref)
    families: dict = {}
    _audit_identity(stored, identity, families, snapshot)
    _audit_periods(stored, periods, families, snapshot)
    _audit_keys(transaction, stored, model, keys, families, snapshot)
    for type_name, element, what in found:
        if type_name not in families:
            families[type_name] = family_records(stored, type_name, snapshot)
        names, records = families[type_name]
        violators = [cell for cell, record in records if not _holds(element, record)]
        if violators:
            raise ProtoValidationError(
                f"The install adds to the stored type {type_name!r} {what}, which {len(violators)} stored entit"
                f"{'y does' if len(violators) == 1 else 'ies do'} not satisfy (first: {violators[0]}): nothing "
                f"stricter takes effect over stored data without an audit.  Declare it optional first "
                f"(a field not required, an end '0..1' or 'many'), give the stored entities their values, then make "
                f"it stricter with SemanticSession.promote(subject, reason=..., to=...)")
    for type_name, element in typed:
        if type_name not in families:
            families[type_name] = family_records(stored, type_name, snapshot)
        _, records = families[type_name]
        violators = [cell for cell, record in records if not accepts_value(element, _stored_value(element, record))]
        if violators:
            count = len(violators)
            raise ProtoValidationError(
                f"The install enforces on the stored type {type_name!r} the value type of its field "
                f"{element['name']!r}, {element['value_type']!r}, which {count} stored entit"
                f"{'y does' if count == 1 else 'ies do'} not hold (first: {violators[0]}, whose value is of another "
                f"kind): nothing stricter takes effect over stored data without an audit.  First "
                f"{_rewrite(element)}, then install")
    _audit_invariants(transaction, stored, model, invariants, families, snapshot)
    for names, _ in families.values():
        _read_through(transaction, names)


# -- declaring --------------------------------------------------------------------------------------------------

def _element(entities: Mapping, subject: str, *, constraints: bool = False):
    """``(type name, collection, element)`` of the subject ``Type.name`` by its current name (an attribute or a role,
    and with ``constraints`` a constraint), ``(type name, None, entity)`` for a type; ``None`` when the model has no
    such element."""
    if subject in entities:
        return subject, None, entities[subject]
    type_name, dot, name = subject.rpartition(".")
    entity = entities.get(type_name) if dot else None
    if entity is None:
        return None
    for field in ("attributes", "roles", "constraints") if constraints else ("attributes", "roles"):
        for element in entity.get(field, ()):
            if element["name"] == name:
                return type_name, field, element
    return None


def _item(element: Mapping) -> dict:
    """The catalog item a migration states for the composed ``element``: the element without what describes its
    composition (:data:`_COMPOSITION_FIELDS`)."""
    return {key: copy.deepcopy(value) for key, value in element.items() if key not in _COMPOSITION_FIELDS}


#: The change (``to`` as :func:`declared` takes it) each operation states.
_CHANGE_KEYS = {"rename": ({"name"},), "change_type": ({"value_type"},), "retire": (set(),),
                "relax": ({"required"}, {"cardinality"}, {"enforced", "level"}),
                "tighten": ({"enforced"}, {"required"}, {"abstract"}, {"complete"}, {"cardinality"}, {"key_enforced"},
                            {"value_type_enforced"}),
                "attribute_to_role": ({"name", "target"},),
                "relation_to_relationship": ({"relationship", "role", "member"},), "promote_note": (set(),)}


def _expected_to(model: Mapping, op: str, before: dict, to: Mapping | None, *, on_atoms: bool = False) -> dict:
    """The element after ``op`` with the change ``to`` (as :func:`declared` takes it) over ``before``, with its
    storage key (see the module docstring): a rename moves the element to its new name unless it already has a
    storage key or a persisted index files records by its key (:func:`filed_names`), which then stays; a change of
    type moves it to a fresh key; a retirement to ``name~retired``.  A type's retirement moves nothing.  A
    ``relax`` states the looser element; an ``attribute_to_role`` the new role (stored under its name); a
    ``relation_to_relationship`` the end as the relationship's (its target the relationship, its inverse the holder
    role).  A ``tighten`` of a type states it ``abstract`` or ``complete`` (of a relationship, ``key_enforced``: its
    key enforced, Task 21); of an end, its narrower bound (D84); of a rule, the structural rule, which ``on_atoms`` (a
    rule of a relationship) states enforced on the atoms (``atoms_enforced``, Task 22c)."""
    if op == "tighten" and to is not None and ({"abstract", "complete", "cardinality", "key_enforced",
                                                "value_type_enforced"} & set(to)):
        return {**before, **dict(to)}
    if "name" not in before:
        return {**before, "retired": True}
    if op == "promote_note":
        return dict(before)             # the field is unchanged; the notes' values move into it
    if op == "rename":
        after = {**before, "name": to["name"], "aliases": [*before.get("aliases", ()), before["name"]]}
        if "storage" not in before and "target" not in before and before["name"] in filed_names(model):
            after["storage"] = before["name"]
        return after
    if op == "change_type":
        return {**before, "value_type": to["value_type"], "storage": _next_key(before)}
    if op == "relax":
        after = dict(before)
        if "required" in to:
            after.pop("required", None)
        else:
            after.update(to)
        return after
    if op == "tighten":
        if "required" in to:
            return {**before, "required": True}
        after = {key: value for key, value in before.items() if key not in ("enforced", "level")}   # enforced
        if on_atoms:
            after["atoms_enforced"] = True      # a relationship's rule, enforced on its atoms (Task 22c)
        return after
    if op == "attribute_to_role":
        return {"name": to["name"], "target": to["target"], "cardinality": "0..1", "inverse_cardinality": "many"}
    if op == "relation_to_relationship":
        return {**before, "target": to["relationship"], "inverse": to["role"], "inverse_cardinality": "one"}
    return {**before, "retired": True, "storage": before["name"] + KEY_SEPARATOR + "retired"}


def _on_atoms(model: Mapping, found: tuple) -> bool:
    """Whether ``found`` (``(type name, collection, element)``) is a rule of a relationship: a ``tighten`` of it
    enforces it on the atoms (Task 22c)."""
    return found[1] == "constraints" and "roles" in model["entities"][found[0]]


def _change_of(op: str, item: Mapping) -> dict | None:
    """The change (``to`` as :func:`declared` takes it) the Migration item ``item`` states, read back from its
    ``from``, ``to`` and ``conversion``; ``None`` when they state none of the operation's."""
    before, after = item.get("from"), item.get("to")
    if not isinstance(before, Mapping) or not isinstance(after, Mapping):
        return None
    if op == "rename":
        return {"name": after.get("name")}
    if op == "change_type":
        return {"value_type": after.get("value_type")}
    if op in ("retire", "promote_note"):
        return None
    if op == "relax":
        if before.get("required") and "required" not in after:
            return {"required": False}
        if after.get("cardinality") != before.get("cardinality"):
            return {"cardinality": after.get("cardinality")}
        return {"enforced": after.get("enforced"), "level": after.get("level")}
    if op == "tighten":
        for key in ("abstract", "complete", "key_enforced", "value_type_enforced"):
            if after.get(key) is True and not before.get(key):
                return {key: True}
        if "target" in after and after.get("cardinality") != before.get("cardinality"):
            return {"cardinality": after.get("cardinality")}
        if after.get("required") and not before.get("required"):
            return {"required": True}
        return {"enforced": after.get("enforced", True)}
    if op == "attribute_to_role":
        return {"name": after.get("name"), "target": after.get("target")}
    tree = (item.get("conversion") or {}).get("ast")
    member = next((part[0] for part in (tree or ())[1:] if isinstance(part, (list, tuple)) and len(part) == 2
                   and list(part[1]) == ["self"]), None)
    return {"relationship": after.get("target"), "role": after.get("inverse"), "member": member}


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


def _atom_conversion(fields: Mapping, member: str):
    """The conversion item of a ``relation_to_relationship`` stating ``fields`` (field name -> expression tree of
    the relationship atom) and the member role ``member``: ``{"ast": ["atom", [member, ["self"]], [field, tree],
    ...]}``, fields in name order."""
    from .statements import plain
    if not isinstance(fields, Mapping) or any(type(name) is not str for name in fields):
        raise _invalid(f"the conversion of a relation_to_relationship is a map from a field of the relationship to "
                       f"an expression, not {fields!r}")
    parts = [[member, ["self"]]] + [[name, plain(fields[name])] for name in sorted(fields)]
    return {"ast": [ATOM, *parts]}


def declared(model: Mapping, op: str, subject: str, *, to: Mapping | None = None, conversion=None) -> dict:
    """The value of a ``migration`` statement that declares ``op`` on ``subject`` in the composed catalog ``model``:
    the item of a Migration record ``{"op", "from", "to", "conversion"?, "state": "declared"}``.  ``to`` states the
    change: ``{"name": new name}`` for a ``rename``, ``{"value_type": kind}`` for a ``change_type``, nothing for a
    ``retire``; for a ``relax`` ``{"required": False}``, ``{"cardinality": wider}`` or ``{"enforced": False,
    "level": level}``; for an ``attribute_to_role`` ``{"name": role, "target": type}``; for a
    ``relation_to_relationship`` ``{"relationship": type, "role": holder role, "member": member role}``.
    ``conversion`` is an expression tree (or its text form); for a ``relation_to_relationship`` a map from each
    field of the relationship to a constant expression.  Checked (:func:`check_declarable`)."""
    if op not in MIGRATION_OPS:
        raise _invalid(f"op is {op!r}, not one of {list(MIGRATION_OPS)}")
    _check_built(op)
    found = _element(model["entities"], subject, constraints=op in _ON_CONSTRAINTS) if isinstance(subject, str) \
        else None
    if found is None:
        raise _invalid(f"the subject {subject!r} is not a type or an attribute or a role of the model, by its current "
                       f"name")
    type_name, collection, element = found
    before = {"type_name": type_name} if collection is None else _item(element)
    if (to is None and _CHANGE_KEYS[op] != (set(),)) or (to is not None and (
            not isinstance(to, Mapping) or set(to) not in _CHANGE_KEYS[op])):
        raise _invalid(f"a {op!r} migration states {' or '.join(str(sorted(k)) for k in _CHANGE_KEYS[op])} in "
                       f"'to', not {to!r}")
    if op == "tighten" and any(value is not True for key, value in to.items() if key != "cardinality"):
        raise _invalid(f"a tighten states a tighter element: 'enforced', 'required', 'abstract', 'complete', "
                       f"'key_enforced' or 'value_type_enforced' true, or a narrower 'cardinality', not {to!r}")
    from .compose import value_type_enforced
    if op == "tighten" and to == {"value_type_enforced": True} and value_type_enforced(model, element):
        raise _invalid(f"a tighten states a tighter element: {subject!r} has its value type enforced already")
    item = {"op": op, "from": before, "to": _expected_to(model, op, before, to, on_atoms=_on_atoms(model, found)),
            "state": "declared"}
    if op == "relation_to_relationship":
        item["conversion"] = _atom_conversion({} if conversion is None else conversion, to["member"])
    elif conversion is not None:
        if isinstance(conversion, str):
            from .expressions import parse
            conversion = parse(conversion)
        from .statements import plain
        item["conversion"] = {"ast": plain(conversion)}
    check_declarable(model, subject, item)
    return item


def _check_built(op: str) -> None:
    if op == "reclassify":
        raise ProtoNotSupportedError("A reclassification changes the type of one entity, a data write: "
                                     "SemanticSession.reclassify(handle, type_name)")
    if op not in BUILT_OPS:
        raise ProtoNotSupportedError(f"A {op!r} migration is designed and built by a later phase; "
                                     f"this revision declares {list(BUILT_OPS)}")


def check_declarable(model: Mapping, subject: str, item: Mapping) -> None:
    """Check the migration ``item`` (a Migration item in state ``declared``) about ``subject`` against the composed
    catalog ``model``: what a migration may change (see the module docstring), and that ``from`` is the element as
    the model holds it now and ``to`` the change ``op`` makes.  ``ProtoValidationError`` names the first problem;
    an operation a later phase builds is ``ProtoNotSupportedError``."""
    op = item["op"]
    _check_built(op)
    entities = model["entities"]
    found = _element(entities, subject, constraints=op in _ON_CONSTRAINTS)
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
    if collection is None and op not in ("retire", "tighten"):
        raise _invalid(f"a {op!r} migration changes an attribute, a role or a constraint, not the type {subject!r}")
    change = _change_of(op, item)
    if op in ("retire", "attribute_to_role", "relation_to_relationship"):
        names, types = names_read(model)
        if (collection is None and name in types) or (collection is not None and name in names):
            raise _invalid(f"{subject!r} is read by the catalog's own declarations (an expression, a key, an index "
                           f"path, an inverse, a role target or a supertype names {name!r}): after the {op!r} the "
                           f"name holds no value of its kind, so they would read nothing")
    if op == "change_type" and collection == "attributes" and name in entities[type_name].get("key", ()) \
            and "roles" in entities[type_name]:
        raise _invalid(f"{subject!r} is a part of the key of the relationship {type_name!r}: a conversion may give two "
                       f"atoms of one owner one value, and the key would no longer be unique")
    if op == "change_type" and name in filed_names(model, keys=True):
        raise _invalid(f"{subject!r} files records in a persisted index (an index path or a maintained key reads "
                       f"it): its stored entries hold values of the old kind, and re-filing them is not built by "
                       f"this revision")
    if op in ("rename", "change_type"):
        stored = element.get("kind", "field") == "field" if collection == "attributes" else \
            "target" in element and not element.get("participant")
        if op == "change_type" and "target" in element:
            stored = False
        if collection == "constraints" or not stored:
            what = "a stored field" if op == "change_type" else "a stored field or a role that is not a participant"
            raise _invalid(f"a {op!r} migration changes {what}; {subject!r} is not one")
    if op == "rename":
        new = change.get("name")
        if type(new) is not str or not new.isidentifier() or new.startswith("_"):
            raise _invalid(f"a rename names the new name, an identifier, not {new!r}")
        check_free_name(model, type_name, new)
    elif op == "change_type":
        value_type = change.get("value_type")
        if value_type not in VALUE_KINDS or value_type == element.get("value_type"):
            raise _invalid(f"a change of type names another value kind, one of {sorted(VALUE_KINDS)}, not "
                           f"{value_type!r}")
        if "default" in element or element.get("values"):
            raise _invalid(f"{subject!r} declares a default or an enumeration of the old kind; a change of type takes "
                           f"a field without them")
        if "conversion" not in item:
            raise _invalid("a change of type states its conversion: how an old value becomes a new one")
    elif op == "retire":
        if collection == "constraints":
            raise _invalid(f"a retirement takes an attribute, a role or a type, not the constraint {subject!r}")
        if "conversion" in item:
            raise _invalid("a retirement converts nothing; it states no conversion")
    elif op in ("relax", "tighten"):
        if op == "relax":
            _check_relax(subject, collection, element, change)
        else:
            _check_tighten(subject, collection, element, change, entities[type_name], model)
        if "conversion" in item:
            raise _invalid(f"a {op} converts nothing; it states no conversion")
    elif op == "attribute_to_role":
        _check_attribute_to_role(model, subject, type_name, collection, element, change, item)
    elif op == "promote_note":
        _check_promote_note(model, subject, collection, element)
    else:
        _check_relation_to_relationship(model, subject, type_name, collection, element, change, item)
    if item.get("to") != _expected_to(model, op, before, change, on_atoms=_on_atoms(model, found)):
        raise _invalid(f"its 'to' is not {subject!r} after the {op!r}")
    if "conversion" in item and op in ("change_type", "attribute_to_role", "promote_note"):
        _check_conversion(item["conversion"], element["name"])
    if item.get("state") != "declared":
        raise _invalid(f"a migration is declared in the state 'declared', not {item.get('state')!r}")


def _check_relax(subject: str, collection: str, element: Mapping, change: Mapping) -> None:
    """A ``relax`` only loosens: ``required`` of a required field or role to false, the cardinality of an end to a
    wider one of the same storage, or an enforced constraint to an operational one at a level."""
    looser = "a relax states a looser element"
    if "required" in change:
        if change["required"] is not False or not element.get("required") or collection == "constraints":
            raise _invalid(f"{looser}: 'required' false of a required attribute or role; {subject!r} is not "
                           f"required, or {change['required']!r} is not false")
    elif "cardinality" in change:
        if "target" not in element or change["cardinality"] not in _WIDER.get(element.get("cardinality"), ()):
            raise _invalid(f"{looser}: a wider cardinality of an end with the same storage "
                           f"({', '.join(f'{a} -> {b[0]}' for a, b in _WIDER.items())}), not "
                           f"{element.get('cardinality')!r} -> {change['cardinality']!r}")
    else:
        if collection != "constraints" or element.get("enforced", True) is False:
            raise _invalid(f"{looser}: 'enforced' false of an enforced constraint; {subject!r} is not one")
        if change.get("enforced") is not False or change.get("level") not in _LEVELS:
            raise _invalid(f"{looser}: 'enforced' false with a level, one of {list(_LEVELS)}, not {change!r}")


def _check_tighten(subject: str, collection: str, element: Mapping, change: Mapping, entity: Mapping,
                   model: Mapping) -> None:
    """A ``tighten`` only tightens, and only what the engine can then enforce: ``enforced`` true of an operational
    rule whose expression reads its entity's own attributes (the restriction of enforced invariants,
    :func:`proto_db.semantic.constraints.unenforced_reason`), or ``required`` true of a stored field that is not
    required, ``abstract`` or ``complete`` true of a type that is not, or a narrower bound of an end that holds a
    collection (its lower bound no lower, its upper bound no higher; D84), or ``enforced`` true of a field that names a
    described enumeration (an operational rule, spec section 6.4: the enumeration becomes structural for every field
    that names it; each one's default is one of its values).  Whether the stored entities already satisfy it is the
    acceptance's audit (:func:`check_promotable`)."""
    from .constraints import awaiting_audit, unenforced_reason
    tighter = "a tighten states a tighter element"
    if collection is None:
        key = next(iter(change)) if len(change) == 1 else None
        if key == "key_enforced":
            if change[key] is not True or "roles" not in element or not element.get("key") or element.get(key):
                raise _invalid(f"{tighter}: 'key_enforced' true of a relationship whose key is not enforced; "
                               f"{subject!r} has no key, or its key is enforced already")
            _check_key_storage(model, subject, list(element["key"]), "A promotion enforces on")
            return
        if key not in ("abstract", "complete") or change[key] is not True or element.get(key):
            raise _invalid(f"{tighter}: 'abstract' or 'complete' true of a type that is not; {subject!r} is, or "
                           f"{change!r} is not that")
        return
    if "value_type_enforced" in change:
        from .compose import _typed_field
        if change != {"value_type_enforced": True} or collection != "attributes" or not _typed_field(element):
            raise _invalid(f"{tighter}: 'value_type_enforced' true of a stored field with a value type; {subject!r} "
                           f"is not one, or {change!r} is not that")
        from .compose import value_type_enforced
        if value_type_enforced(model, element):
            raise _invalid(f"{tighter}: {subject!r} has its value type enforced already")
        return
    if "cardinality" in change:
        before = cardinality_bounds(element.get("cardinality")) if "target" in element else None
        after = cardinality_bounds(change["cardinality"])
        narrower = (before is not None and after is not None and before[1] != 1 and after[1] != 1
                    and after != before and after[0] >= before[0]
                    and (before[1] is None or (after[1] is not None and after[1] <= before[1])))
        if not narrower or element.get("participant"):
            raise _invalid(f"{tighter}: a narrower bound of an end that holds a collection (its lower bound no lower, "
                           f"its upper bound no higher); {subject!r} is {element.get('cardinality')!r}, not wider than "
                           f"{change['cardinality']!r}")
        return
    if "enforced" in change and collection == "attributes" and "enumeration" in element:
        name = element["enumeration"]
        found = model.get("enumerations", {}).get(name)
        if change != {"enforced": True} or found is None or found.get("enforced"):
            raise _invalid(f"{tighter}: 'enforced' true of a field that names a described enumeration; {subject!r} "
                           f"names {name!r}, which is enforced already, or {change!r} is not that")
        for owner, field in enumeration_fields(model, name):
            default = field.get("default")
            if "default" in field and default not in found["values"]:
                raise _invalid(f"{owner}.{field['name']} names {name!r} with the default {default!r}, which is not "
                               f"one of its values {found['values']}: the enumeration cannot become structural")
        return
    if "required" in change:
        if change["required"] is not True or collection != "attributes" or "target" in element \
                or element.get("kind", "field") != "field" or element.get("required"):
            raise _invalid(f"{tighter}: 'required' true of a stored field that is not required; {subject!r} is not "
                           f"one, or {change['required']!r} is not true")
        return
    operational = element.get("enforced", True) is False or awaiting_audit(entity, element)
    if collection != "constraints" or not operational or change.get("enforced") is not True:
        raise _invalid(f"{tighter}: 'enforced' true of an operational rule (or of a relationship invariant a catalog "
                       f"stored before relationship invariants were enforced); {subject!r} is not one, or "
                       f"{change.get('enforced')!r} is not true")
    reason = unenforced_reason(entity, {**element, "enforced": True, "atoms_enforced": True})
    if reason is not None:
        raise _invalid(f"{subject!r} cannot become structural: {reason}")


def _check_attribute_to_role(model: Mapping, subject: str, type_name: str, collection: str, element: Mapping,
                             change: Mapping, item: Mapping) -> None:
    """An ``attribute_to_role`` takes a stored text field without a default, that no persisted index files records
    by, to an optional ``0..1`` role named by a free identifier whose target is an entity type (not a relationship) of the
    model; its conversion reads the field and constants only and gives a cell name."""
    entities = model["entities"]
    if collection != "attributes" or element.get("kind", "field") != "field" or "target" in element \
            or element.get("value_type") != "str" or "default" in element or element.get("values"):
        raise _invalid(f"an 'attribute_to_role' migration takes a stored text field (holding cell names) without a "
                       f"default or an enumeration; {subject!r} is not one")
    if element["name"] in filed_names(model, keys=True):
        raise _invalid(f"{subject!r} files records in a persisted index; re-filing them is not built")
    new, target = change.get("name"), change.get("target")
    if type(new) is not str or not new.isidentifier() or new.startswith("_"):
        raise _invalid(f"an 'attribute_to_role' names the role, an identifier, not {new!r}")
    check_free_name(model, type_name, new)
    found = entities.get(target) if type(target) is str else None
    if found is None or "roles" in found or is_retired(found):
        raise _invalid(f"the target of the role is a current entity type of the model (not a relationship), not "
                       f"{target!r}")
    if "conversion" not in item:
        raise _invalid("an 'attribute_to_role' states its conversion: how the stored text becomes a cell name of the "
                       "target")


def _check_promote_note(model: Mapping, subject: str, collection: str, element: Mapping) -> None:
    """A ``promote_note`` takes a stored field (D82) without a default or an enumeration (a record that lacks the field
    would read its default, and a note's value is not checked against the values), that no persisted index files
    records by (a record converted on read is filed under no key): the note of the field's name moves into it."""
    if collection != "attributes" or element.get("kind", "field") != "field" or "target" in element \
            or "default" in element or element.get("values"):
        raise _invalid(f"a 'promote_note' migration promotes a note to a stored field without a default or an "
                       f"enumeration; {subject!r} is not one")
    if element["name"] in filed_names(model, keys=True):
        raise _invalid(f"{subject!r} files records in a persisted index; a value converted on read is filed under no "
                       f"key")


def _check_relation_to_relationship(model: Mapping, subject: str, type_name: str, collection: str,
                                    element: Mapping, change: Mapping, item: Mapping) -> None:
    """A ``relation_to_relationship`` takes a ``many`` end of handles bound by identity, without an inverse or an
    index, to a current relationship of two roles: ``role`` (the holder: no inverse yet, its target the subject's
    type or a supertype) and ``member`` (its target the end's target or a supertype), both bound by identity and
    unindexed.  The relationship maintains no aggregate.  The conversion states each field of the relationship as a
    constant of the field's kind (every required one), and nothing else: an atom read on a stored record depends on
    that record alone."""
    from .compose import subtypes
    entities = model["entities"]
    if collection != "attributes" or "target" not in element or element.get("cardinality") not in ("many", "1..*") \
            or element.get("inverse") or element.get("index_by") or element.get("binding", "identity") != "identity":
        raise _invalid(f"a 'relation_to_relationship' migration takes a many end of entities without an inverse or "
                       f"an index; {subject!r} is not one")
    relationship = entities.get(change.get("relationship")) if type(change.get("relationship")) is str else None
    if relationship is None or "roles" not in relationship or is_retired(relationship):
        raise _invalid(f"the relationship is a current relationship type of the model, not "
                       f"{change.get('relationship')!r}")
    if relationship.get("identified"):
        raise _invalid(f"the relationship {change['relationship']!r} is identified: its atoms live in cells of their "
                       f"own and the ends hold their handles, and this conversion builds atoms inside the ends of the "
                       f"stored records; migrate to a relationship that is not identified")
    roles = {role["name"]: role for role in relationship["roles"]}
    holder, member = roles.get(change.get("role")), roles.get(change.get("member"))
    if len(roles) != 2 or holder is None or member is None or holder is member:
        raise _invalid(f"the relationship {change['relationship']!r} has two roles, and 'role' and 'member' name them "
                       f"({sorted(roles)}), not {change.get('role')!r} and {change.get('member')!r}")
    if holder.get("inverse") or type_name not in subtypes(model, holder["target"]):
        raise _invalid(f"the holder role {holder['name']!r} has no inverse yet and its target is {type_name!r} or a "
                       f"supertype of it")
    if element["target"] not in subtypes(model, member["target"]):
        raise _invalid(f"the member role {member['name']!r} targets {element['target']!r} or a supertype of it")
    for role in (holder, member):
        if role.get("index_by") or role.get("binding", "identity") != "identity":
            raise _invalid(f"the role {role['name']!r} is indexed or bound by version; the atoms a migration reads "
                           f"are bound by identity and filed by no index")
    fields = {a["name"]: a for a in relationship.get("attributes", ())}
    if any(a.get("kind") == "computed_stored" for a in fields.values()):
        raise _invalid(f"the relationship {change['relationship']!r} maintains an aggregate; its atoms never change")
    tree = (item.get("conversion") or {}).get("ast")
    if not isinstance(tree, (list, tuple)) or not tree or tree[0] != ATOM:
        raise _invalid("the conversion of a relation_to_relationship is a map from field to expression")
    stated = {}
    for part in tree[1:]:
        name, expression = part
        if name == member["name"]:
            continue
        element_of = fields.get(name)
        if element_of is None or element_of.get("kind", "field") != "field":
            raise _invalid(f"the conversion states {name!r}, which is not a stored field of "
                           f"{change['relationship']!r}")
        if not isinstance(expression, (list, tuple)) or len(expression) != 2 or expression[0] != "const":
            raise _invalid(f"the conversion of {name!r} reads constants only, not {list(expression)!r}: an atom "
                           f"read on a stored record depends on that record alone")
        value = expression[1]
        if value is not None and value_kind(value) != element_of.get("value_type"):
            raise _invalid(f"the conversion of {name!r} gives a value of the kind {value_kind(value)!r}, not a "
                           f"{element_of.get('value_type')!r}")
        stated[name] = value
    missing = [n for n, a in fields.items() if a.get("required") and a.get("kind", "field") == "field"
               and n not in stated]
    if missing:
        raise _invalid(f"the conversion states every required field of {change['relationship']!r}; {missing} are "
                       f"missing")


# -- backfill, completion and dry run (spec sections 7.4 and 7.5) ---------------------------------------------------

def _same_migration(one: Mapping, other: Mapping) -> bool:
    """Whether the Migration items ``one`` and ``other`` are one migration in two states."""
    return {k: v for k, v in one.items() if k != "state"} == {k: v for k, v in other.items() if k != "state"}


def pending(record, found: Sequence[Mapping], target: Mapping, reader: Reader) -> bool:
    """Whether the migration ``target`` still converts the stored record ``record``: whether it applies at its turn
    when ``found`` (the migrations of the record's type in composition order, ``target`` among them) convert the
    record.  Pure, as :func:`convert`; a conversion that fails on the way raises."""
    current = record
    for migration in found:
        if _same_migration(migration, target):
            return applies(migration, current, reader)
        if applies(migration, current, reader):
            current = _converted(migration, current, reader)
    return False


def in_force_migration(items: Sequence[Mapping], statement_id: str, *, proposed: bool = False) -> dict:
    """The ``migration`` statement item at the end of the chain that starts at ``statement_id`` among ``items``
    (stored statement items): the statement in force that the replacements of the migration lead to, or with
    ``proposed`` an open proposal.  ``ProtoValidationError`` when there is none."""
    successor = {item["supersedes"]: item for item in items if item.get("supersedes")}
    found = next((item for item in items if item["id"] == statement_id), None)
    if found is None or found["kind"] != "migration":
        raise _invalid(f"there is no migration statement {statement_id!r}")
    while found["id"] in successor and successor[found["id"]]["status"] == "accepted":
        found = successor[found["id"]]
    if found["id"] in successor or found["status"] not in (("accepted", "proposed") if proposed else ("accepted",)):
        state = "closed" if found["id"] in successor else found["status"]
        raise _invalid(f"the migration {statement_id!r} is not in force{' nor proposed' if proposed else ''} (it is "
                       f"{state})")
    return found


def _family(model: Mapping, type_name: str) -> tuple:
    """``(cell prefixes, record types)`` of the migration's type ``type_name``: the record types are the type and
    its subtypes, and a record of one of them lives in a cell named for its own type or any supertype of it (R260;
    a reclassification moves a record down from its cell's type), so the prefixes are every supertype of every
    record type, under multiple inheritance too (``S(T, U)`` in a cell of ``U``)."""
    from .compose import linearization, subtypes
    kinds = frozenset(subtypes(model, type_name)) | {type_name}
    prefixes = set()
    for kind in kinds:
        prefixes.update(linearization(model, kind))
    return tuple(sorted(prefixes)), kinds


def family_cells(names, prefixes: Sequence[str]):
    """The cell names of ``names`` (sorted) whose type prefix is one of ``prefixes``, in name order."""
    wanted = frozenset(prefixes)
    for name in names:
        if name.rpartition("#")[0] in wanted:
            yield name


def _snapshot_names(snapshot, prefixes: Sequence[str], after: str | None = None):
    """The cells of ``snapshot`` of the type prefixes ``prefixes`` strictly after ``after`` (all with ``None``), in
    name order, lazily and without a precondition: one cursor per prefix, merged, so a scan that stops early reads no
    more names than it consumes."""
    import heapq

    def of(prefix):
        start = prefix + "#"
        for name in snapshot.iter_mutable_names(after=max(start, after) if after is not None else start):
            if not name.startswith(start):
                return
            yield name
    return heapq.merge(*(of(prefix) for prefix in prefixes))


def family_records(model: Mapping, type_name: str, snapshot) -> tuple:
    """``(names, records)`` of the type family of ``type_name`` in ``snapshot`` (a ``Snapshot``), read without a
    precondition: ``names`` every cell, in name order, whose type prefix is a supertype of the type or of one of its
    subtypes (:func:`_family`), and ``records`` the ``(name, record)`` pairs among them whose record is of the type
    or a subtype.  Where every entity of a type is, under reclassification and multiple inheritance.  Each record
    read is charged to the evaluation budget of the call, when there is one (D123, D147): an audit's scan is work the
    budget bounds, as every member an evaluation reaches."""
    from .expressions import charged
    prefixes, kinds = _family(model, type_name)
    names = list(_snapshot_names(snapshot, prefixes))
    records = []
    for name in names:
        record = snapshot.get_mutable(name)
        if getattr(type(record), "__type_name__", None) in kinds:
            charged(record)
            records.append((name, record))
    return names, records


def left_to_convert(session, item: Mapping, names, read, *, limit: int | None = None) -> list:
    """The cells among ``names`` whose record (``read(name)``) the migration statement ``item`` still converts
    (:func:`pending`), through ``session``'s catalog and migrations; at most ``limit`` of them."""
    model = session._verified()
    type_name = subject_type(model["entities"], item["subject"])
    if type_name is None:
        return []
    prefixes, kinds = _family(model, type_name)
    target = item["value"]
    out = []
    for name in family_cells(names, prefixes):
        record = read(name)
        record_type = getattr(type(record), "__type_name__", None)
        if record is None or record_type not in kinds:
            continue
        found = session._migrations(record_type, model)
        if not any(_same_migration(m, target) for m in found):
            found = [*found, target]
        if pending(record, found, target, session._conversion_reader(MutableObject(name))):
            out.append(name)
            if limit is not None and len(out) >= limit:
                break
    return out


def check_nothing_left(session, item: Mapping) -> None:
    """Refuse (``ProtoValidationError``) moving the migration statement ``item`` to ``complete`` while a record of
    the transaction's view still holds its ``from`` shape.  It reads every cell of the type family through the
    transaction (the cell names and each cell record a precondition, D73), so a concurrent creation or change makes
    the completion conflict and retry.  Only the current version counts: earlier versions keep their old records
    and convert them on read (P1)."""
    tr = session._transaction()
    left = left_to_convert(session, item, tr.mutable_names(), tr.get_mutable)
    if left:
        raise _invalid(f"the migration {item['id']} is not complete: {len(left)} record(s) still hold its 'from' "
                       f"shape (first: {left[0]!r}); backfill them first (migrations.backfill)")


def _snapshot_of(db, as_of=None):
    """A read-only snapshot of ``db``: of the version ``as_of`` names, or of the current one."""
    if as_of is not None:
        return db.snapshot_at(as_of)
    tr = db.new_transaction()
    try:
        ref = tr.snapshot_ref
    finally:
        tr.abort()
    return db.snapshot_at(ref)


def backfill_batch(tr, statement_id: str, *, batch: int = 100, after: str | None = None) -> tuple:
    """One batch of :func:`backfill` in the transaction ``tr``: rewrite up to ``batch`` records still in the ``from``
    shape of the migration whose chain starts at ``statement_id``, in cell-name order after the cell ``after`` (the
    cursor of the calling backfill; ``None`` from the start), each read through ``tr`` (a CELL precondition) and
    written converted; then advance the migration's state by a replacement: ``backfilling`` while records are left,
    ``complete`` when none is left after the cursor and a scan of the whole family through ``tr`` (the completion
    check, :func:`check_nothing_left`) finds none before it either.  Returns ``(converted, state, cursor)``: the
    cursor is the last cell the batch rewrote (``None`` when the next batch starts over).  A migration already
    ``complete`` is left as it is: ``(0, "complete", None)``."""
    from .session import semantic
    s = semantic(tr)
    stored, own = s._statement_items()
    item = in_force_migration(stored + own, statement_id)
    state = item["value"]["state"]
    if state == "complete":
        return 0, "complete", None
    snapshot = tr._database.snapshot_at(tr.snapshot_ref)       # the transaction's base, read unrecorded
    model = s._verified()
    type_name = subject_type(model["entities"], item["subject"])
    names = () if type_name is None else _snapshot_names(snapshot, _family(model, type_name)[0], after)
    chosen = left_to_convert(s, item, names, snapshot.get_mutable, limit=batch + 1)
    operations = s._operations()
    for name in chosen[:batch]:
        operations.rewrite(MutableObject(name))
    cursor = chosen[batch - 1] if len(chosen) > batch else (chosen[-1] if chosen else after)
    new = "backfilling"
    if len(chosen) <= batch and (after is None or not left_to_convert(s, item, tr.mutable_names(), tr.get_mutable)):
        new = "complete"
    elif len(chosen) <= batch:
        cursor = None                   # records before the cursor need converting again (a late raw write)
    if new != state:
        s.replace(item["id"], {**item["value"], "state": new},
                  reason="backfill: every record is converted" if new == "complete" else "backfill started")
    return min(len(chosen), batch), new, cursor


def backfill(db, statement_id: str, *, attribution: Mapping[str, str], batch: int = 100,
             on_batch: Callable[[int], None] | None = None, _before_commit: Callable[[], None] | None = None) -> dict:
    """Rewrite the records the migration whose chain starts at ``statement_id`` still converts, as ordinary commits
    of up to ``batch`` records each (:func:`backfill_batch`, one ``db.run`` each, attributed with ``attribution``:
    the state changes are replacements of an accepted statement, which the acceptance policy evaluates), until none
    is left and the migration is ``complete``.  Each batch resumes after the last cell the previous one rewrote (a
    cursor held by this call only), so a backfill reads each record of the family once, plus the completing
    transaction's scan of the whole family.  ``on_batch(converted)`` is called after each committed batch;
    ``_before_commit`` (tests only) inside each batch's transaction just before it commits.  Resumable from any
    point (a new call starts from the first cell and recomputes what remains) and idempotent (a converted record
    converts to itself; a ``complete`` migration writes nothing).  Returns ``{"converted": this call's count,
    "remaining": 0, "state": "complete"}``.  Completing reads every cell of the family, so under a steady stream of
    writes to the type the completing batch conflicts and retries like any commit that reads them (``db.run``'s
    retries bound it)."""
    if type(batch) is not int or batch < 1:
        raise _invalid(f"a backfill batch is a positive int, not {batch!r}")
    from .session import semantic
    current = semantic(_snapshot_of(db))
    if in_force_migration(current._statement_items()[0], statement_id)["value"]["state"] == "complete":
        return {"converted": 0, "remaining": 0, "state": "complete"}
    cursor = None

    def run(tr):
        result = backfill_batch(tr, statement_id, batch=batch, after=cursor)
        if _before_commit is not None:
            _before_commit()
        return result

    total = 0
    while True:
        converted, state, cursor = db.run(run, attribution=attribution)
        total += converted
        if on_batch is not None:
            on_batch(converted)
        if state == "complete":
            return {"converted": total, "remaining": 0, "state": state}


def _shown(value):
    """``value`` as a dry run's sample shows it: a handle by its cell name, a collection by its members, a record by
    its fields; a plain value as it is."""
    from ..core.dbobject import DBObject
    if isinstance(value, MutableObject):
        return value.name
    if isinstance(value, DBObject):
        return {"type": getattr(type(value), "__type_name__", type(value).__name__),
                **{k: _shown(v) for k, v in value._state().items()}}
    if hasattr(value, "elements") and callable(value.elements):
        return [_shown(member) for member in value.elements()]
    return value


def _difference(before, after) -> dict:
    """``{"before", "after"}``: the stored keys whose values the conversion changed, before and after it."""
    from ..values import values_equal
    old, new = before._state(), after._state()
    changed = lambda one, other: {k: _shown(v) for k, v in one.items()       # noqa: E731
                                  if k not in other or not (v is other[k] or _equal(values_equal, v, other[k]))}
    return {"before": changed(old, new), "after": changed(new, old)}


def _equal(values_equal, one, other) -> bool:
    try:
        return values_equal(one, other)
    except (TypeError, ValueError, ProtoValidationError):      # kinds that do not compare: different
        return False


def dry_run(db, statement_id: str, *, as_of=None, sample: int = 20) -> dict:
    """Evaluate the migration whose chain starts at ``statement_id`` (proposed or in force; the statement as the
    current version holds it) over a snapshot of the version ``as_of`` names (the current one by default):
    ``{"version", "converted", "failures": [{"cell", "error"}], "sample": [{"cell", "before", "after"}]}``, the
    records it would convert, those whose conversion fails and up to ``sample`` conversions (the stored keys that
    change, before and after).  It writes nothing and records no precondition (a snapshot, as a diagnostic does).
    Not part of the agent interface: the sample shows stored values unscreened."""
    from .session import semantic
    item = in_force_migration(semantic(_snapshot_of(db))._statement_items()[0], statement_id, proposed=True)
    snapshot = _snapshot_of(db, as_of)
    s = semantic(snapshot)
    model = s._verified()
    type_name = subject_type(model["entities"], item["subject"])
    if type_name is None:
        raise _invalid(f"the subject {item['subject']!r} of {statement_id!r} is not in the model of the version "
                       f"dry-run")
    prefixes, kinds = _family(model, type_name)
    target = item["value"]
    converted, failures, shown = 0, [], []
    for name in _snapshot_names(snapshot, prefixes):
        record = snapshot.get_mutable(name)
        record_type = getattr(type(record), "__type_name__", None)
        if record is None or record_type not in kinds:
            continue
        found = s._migrations(record_type, model)
        if not any(_same_migration(m, target) for m in found):
            found = [*found, target]
        reader = s._conversion_reader(MutableObject(name))
        try:
            if not pending(record, found, target, reader):
                continue
            after = convert(record, found, reader)
        except (ProtoValidationError, ProtoNotSupportedError) as error:
            failures.append({"cell": name, "error": str(error)})
            continue
        converted += 1
        if len(shown) < sample:
            shown.append({"cell": name, **_difference(record, after)})
    return {"version": snapshot.version, "converted": converted, "failures": failures, "sample": shown}


# -- promotion (spec section 6.4; Task 17) -------------------------------------------------------------------------

def _required_tree(name: str) -> list:
    """The predicate "the entity holds ``name``" (:func:`proto_db.semantic.rules.required_tree`, the one predicate)."""
    from .rules import required_tree
    return required_tree(name)


def enumeration_fields(model: Mapping, name: str) -> list:
    """``(type name, field item)`` of every current field that declares (not inherits) the enumeration ``name``, in
    code-point order of the type name; an audit of a type covers its subtypes, which hold the inherited copies."""
    return [(type_name, element) for type_name, entity in sorted(model["entities"].items())
            if not is_retired(entity) for element in entity.get("attributes", ())
            if element.get("enumeration") == name and "inherited_from" not in element and not is_retired(element)]


def member_tree(name: str, values) -> list:
    """The predicate "the field ``name`` holds one of ``values``, or nothing, nil, ``UNKNOWN`` or ``NO_VALUE``": what
    an enforced enumeration accepts (D83, D84)."""
    attr = ["attr", name]
    return ["or", ["is_missing", attr], ["==", attr, ["const", None]], ["is_unknown", attr], ["has_no_value", attr],
            ["in", attr, ["const", list(values)]]]


def _bound_tree(name: str, cardinality: str) -> list:
    """The predicate "the end ``name`` holds a number of members within the bound ``cardinality``" (D84)."""
    lower, upper = cardinality_bounds(cardinality)
    tree = [">=", ["count", name], ["const", lower]]
    return tree if upper is None else ["and", tree, ["<=", ["count", name], ["const", upper]]]


def check_promotable(session, subject: str, to: Mapping, model: Mapping) -> dict:
    """The audit of the ``tighten`` of ``subject`` to ``to`` (spec section 6.4) when ``subject`` is not a rule (a rule
    is audited with every other rule the transaction makes stricter, :func:`audit_transaction`): a field made required,
    a type made abstract or complete, an end's narrower bound, an enumeration enforced, a relationship's key enforced.
    The stored entities of the version the transaction read are evaluated through ``model``, the composition the
    transaction will commit, outside every lock (P-C), and the cell names and every cell of the type family are read
    through the transaction, so a write that lands before the commit conflicts it (P5).  ``ProtoValidationError``
    naming the number of violators when it is not zero; else the report."""
    from . import rules
    hint = ""
    found = _element(model["entities"], subject, constraints=True)
    if found is None or found[1] not in ("constraints", "attributes", None):
        raise _invalid(f"a promotion takes an operational rule ('Type.constraint'), a field ('Type.attr'), an end "
                       f"('Type.end') or a type, not {subject!r}")
    type_name, collection, element = found
    if collection is None and to.get("key_enforced"):
        report = rules.audit_key(session, f"{type_name}.key", record=False)
        what = "key of the relationship"
    elif collection is None:
        report = rules.audit_direct(session, subject, type_name, model)
        what = "type"
    elif "cardinality" in to:
        report = rules.audit_expression(session, subject, type_name, _bound_tree(element["name"], to["cardinality"]),
                                        model)
        what = "end"
    elif to == {"value_type_enforced": True}:
        report = _audit_value_type(session, f"{subject}.value_type", type_name, element, model)
        what = "value type of the field"
        hint = f"; {_rewrite(element)}"
    elif collection == "attributes" and to == {"enforced": True} and "enumeration" in element:
        name = element["enumeration"]
        values = model["enumerations"][name]["values"]
        report = None
        for owner, field in enumeration_fields(model, name):
            part = rules.audit_expression(session, f"{owner}.{field['name']}.enumeration", owner,
                                          member_tree(field["name"], values), model)
            report = part if report is None else {
                **report, "checked": report["checked"] + part["checked"],
                "conforming": report["conforming"] + part["conforming"],
                "violators": (report["violators"] + part["violators"])[:rules.REPORT_SAMPLE]}
        report["rule"] = subject
        what = "enumeration of the field"
    else:
        report = rules.audit_expression(session, subject, type_name, _required_tree(element["name"]), model)
        what = "field"
    violators = report["checked"] - report["conforming"]
    if violators:
        raise refused(ProtoValidationError(
            f"The {what} {subject!r} cannot be promoted: at version {report['version']}, {violators} violator(s) "
            f"and 0 exception(s) in force; a promotion needs none of either, so that every stored entity satisfies "
            f"what becomes structural{hint}"), "rule.promotion_refused", rule=subject)
    return report


def _rewrite(element: Mapping) -> str:
    """How a violator of the value type of the stored field ``element`` is repaired (Task 22e): the hint of a
    refusal."""
    return (f"rewrite each violator's {element['name']} as a value of the kind {element['value_type']!r} (or nil) with "
            f"a semantic update (an int a write widens into a decimal or float field already conforms)")


def _stored_value(element: Mapping, record):
    """The value the stored ``record`` holds for the field ``element``, under its storage key (D78), or MISSING; read
    from the record's own state (engine code)."""
    from ..indexing.keyspec import _step as stored_step
    return stored_step(record, element.get("storage", element["name"]))


def _audit_value_type(session, label: str, type_name: str, element: Mapping, model: Mapping) -> dict:
    """The audit report (named ``label``) of "the field ``element`` holds a value of its value type, or none"
    (:func:`accepts_value`) over every entity of ``type_name`` or a subtype, as
    :func:`~proto_db.semantic.rules.audit_direct` computes one: the records of the snapshot of the version the
    transaction read, read without a precondition and judged by engine code (no expression of the model: nothing to
    keep from under a lock, P-C), then the family's cell names and cells read through the transaction (P5).  The
    audit a promotion of a value type needs (Task 22e).  Nothing is written."""
    from .rules import REPORT_SAMPLE, _read_through, _unrecorded
    snapshot = _unrecorded(session)._source
    names, records = family_records(model, type_name, snapshot)
    violators = [cell for cell, record in records if not accepts_value(element, _stored_value(element, record))]
    _read_through(session._transaction(), names)
    return {"rule": label, "kind": "audit", "version": snapshot.version, "checked": len(records),
            "conforming": len(records) - len(violators), "exempted": 0, "violators": violators[:REPORT_SAMPLE]}


def promote(session, subject: str, *, reason: str, to: Mapping | None = None) -> str:
    """Promote ``subject`` to structural in the transaction of ``session`` (spec section 6.4): an operational rule
    (``Type.constraint``) becomes ``enforced``, a field (``Type.attr``) ``required``; with ``to``, the tighter
    element it states (D84): a type ``{"abstract": True}`` or ``{"complete": True}`` (the audit counts its direct
    entities), an end ``{"cardinality": "n..m"}`` narrower than its bound (the audit counts the entities whose end
    holds a number of members outside it), a relationship ``{"key_enforced": True}`` whose key a catalog stored before
    keys were enforced (Task 21; the audit counts the owners whose end holds two atoms with one value of the key), a
    field ``{"value_type_enforced": True}`` whose value type a catalog stored before value types were enforced
    describes (Task 22e; the audit counts the entities that hold a value of another kind).
    The ``tighten`` is checked as a declaration (:func:`declared`), then a ``proposed`` migration statement and its
    acceptance, which supersedes it, are written at consecutive sequences of the same transaction.  The acceptance
    goes through the statement lifecycle: the acceptance policy evaluates it now (an agent, attributed
    ``on_behalf_of`` someone, cannot promote; it proposes a ``tighten``, and the person who accepts it is audited).
    Nothing is audited here: the promotion audit runs once, at commit, over the stored data and the transaction's
    final composition, with every other change of the transaction (:func:`audit_transaction`; refused with
    ``ProtoValidationError`` naming the violators and exceptions; a rule's report is stored with the commit).  Return
    the id of the accepting statement."""
    reason = session._reason(reason, "A promotion")
    session._writing()
    model = session._verified()
    found = _element(model["entities"], subject, constraints=True) if isinstance(subject, str) else None
    if to is None:
        to = {"enforced": True} if found is not None and found[1] == "constraints" else {"required": True}
    elif not isinstance(to, Mapping):
        raise _invalid(f"to is the tighter element, a map, not {to!r}")
    to = dict(to)
    value = declared(model, "tighten", subject, to=to)
    proposal = session._propose_migration(subject, value, reason=reason)
    return session.accept(proposal, reason=reason)


def _enforced_enumeration(model: Mapping, item: Mapping):
    """The name of the enumeration the accepted ``tighten`` ``item`` enforces, else ``None``."""
    found = _element(model["entities"], item["subject"])
    if found is None or found[1] != "attributes" or "enumeration" not in found[2]:
        return None
    return found[2]["enumeration"] if _change_of("tighten", item["value"]) == {"enforced": True} else None


def _check_members(model: Mapping, name: str, subject: str, touched: Mapping, reader) -> None:
    """Every record of ``touched`` holds a value of the enumeration ``name`` (or none) in each field that names it."""
    from ..errors import ProtoConstraintError
    values = model["enumerations"][name]["values"]
    for handle, record in touched.items():
        entity = model["entities"].get(getattr(type(record), "__type_name__", None))
        for field in () if entity is None else entity.get("attributes", ()):
            if field.get("enumeration") != name or evaluate(member_tree(field["name"], values), record,
                                                                reader=reader) is True:
                continue
            owner = type(record).__type_name__
            raise refused(ProtoConstraintError(
                f"The {owner} {handle.name} holds a {field['name']} that is not a value of {name!r} {values}, which "
                f"this transaction enforces", constraint=f"{owner}.{field['name']}.enumeration",
                meaning=f"A value of {name}", entity=handle.name, values={field["name"]: getattr(record, field["name"], None)}),
                "rule.values", field=field["name"])


def check_tightened(session, touched: Mapping) -> None:
    """At commit (:func:`proto_db.semantic.constraints.check_commit`): the entities ``touched`` (identity handle ->
    the record the commit writes) of the type family of each ``tighten`` this transaction accepts must satisfy it.
    The promotion audit read the version the transaction started from, so it did not see the transaction's own
    writes; a write after the acceptance is checked by its operation against the promoted catalog, and one before it
    is checked here.  ``ProtoConstraintError`` naming the rule (``Type.constraint``) or ``Type.attr.required``."""
    from ..errors import ProtoConstraintError
    from .compose import subtypes
    from .constraints import check_invariant
    _, own = session._statement_items()
    tightened = [item for item in own if item["kind"] == "migration" and item["status"] == "accepted"
                 and item["value"]["op"] == "tighten"]
    if not tightened:
        return
    operations = session._operations()
    model = operations.schema.model
    entities = model["entities"]
    with operations.reading():
        for item in tightened:
            change = item["value"]["to"]
            if item["subject"] in entities:
                type_name, name = item["subject"], None
            else:
                type_name, _, name = item["subject"].rpartition(".")
            enumeration = _enforced_enumeration(model, item)
            if enumeration is not None:
                _check_members(model, enumeration, item["subject"], touched, operations.reader)
                continue
            kinds = subtypes(model, type_name) | {type_name}
            for handle, record in touched.items():
                record_type = getattr(type(record), "__type_name__", None)
                if record_type not in kinds:
                    continue
                entity = entities[record_type]
                if name is None:
                    if change.get("key_enforced"):
                        continue            # the commit's key check counts the atoms this transaction adds
                    if record_type == type_name:
                        key = "abstract" if change.get("abstract") else "complete"
                        raise refused(ProtoConstraintError(
                            f"The {record_type} {handle.name} is of the type itself, which this transaction made "
                            f"{key}", constraint=f"{type_name}.{key}",
                            meaning=f"Every {type_name} is of one of its subtypes", entity=handle.name, values={}),
                            "rule.violated")
                elif change.get("value_type_enforced") and not item["value"]["from"].get("value_type_enforced"):
                    value = _stored_value(change, record)
                    if not accepts_value(change, value):
                        raise value_type_refusal(record_type, change, value,
                                                 "The commit of this transaction's promotion", handle.name)
                elif "target" in change:
                    held = evaluate(_bound_tree(name, change["cardinality"]), record, reader=operations.reader)
                    if held is not True:
                        raise refused(ProtoConstraintError(
                            f"The {record_type} {handle.name} has a number of {name} outside the bound "
                            f"{change['cardinality']} this transaction states",
                            constraint=f"{type_name}.{name}.cardinality",
                            meaning=f"Every {type_name} has {change['cardinality']} {name}", entity=handle.name,
                            values={name: evaluate(["count", name], record, reader=operations.reader)}),
                            "rule.cardinality", field=name)
                elif "required" in change:
                    held = evaluate(_required_tree(name), record, reader=operations.reader)
                    if held is not True:
                        raise refused(ProtoConstraintError(
                            f"The {record_type} {handle.name} has no {name}, which this transaction made required",
                            constraint=f"{item['subject']}.required", meaning=f"Every {type_name} has a {name}",
                            entity=handle.name, values={name: MISSING}), "rule.required", field=name)
                # a rule made structural is checked with every rule the transaction makes stricter (check_reaudited)


# -- statement changes that alter what a structural rule evaluates (Task 22d) -------------------------------------

#: What a rule reads under a name that names no element of its type (a retracted defined concept, say).
_ABSENT = "absent"


def _read_shape(entity: Mapping, tree) -> dict:
    """What the expression ``tree`` of a rule of the composed ``entity`` evaluates through: for each name it reads,
    directly or through a computed attribute (a defined concept, a catalog expression), the expression of the computed
    attribute that name resolves to (by its current name or an alias), ``"stored"`` for any other element, or
    :data:`_ABSENT`.  Two compositions in which a rule has the same shape evaluate it the same way on any record."""
    from .expressions import dependencies
    from .statements import plain
    shape: dict = {}
    pending = list(dependencies(tree))
    while pending:
        name = pending.pop()
        if name in shape:
            continue
        element = next((e for e in list(entity.get("attributes", ())) + list(entity.get("roles", ()))
                        if e["name"] == name or name in e.get("aliases", ())), None)
        if element is None:
            shape[name] = _ABSENT
        elif element.get("kind") == "computed" and "expression" in element:
            shape[name] = plain(element["expression"]["ast"])
            pending.extend(dependencies(element["expression"]["ast"]))
        else:
            shape[name] = "stored"
    return shape


def rules_reaudited(before: Mapping, after: Mapping) -> list:
    """``(type name, constraint, newly)`` of each rule that the composition ``after`` holds structural (enforced and
    enforceable, :func:`~proto_db.semantic.constraints.unenforced_reason`), declared on the type itself, and that is
    stricter over stored data than in the composition ``before``: absent from it, not structural in it (a promotion, an
    install), or evaluating differently on the type or one of its subtypes (:func:`_read_shape`: a statement change,
    such as the acceptance, replacement or retraction of a defined concept, altered a computed attribute it reads).
    ``newly`` is true when ``before`` does not hold the rule structural.  An operational rule is never listed: it
    reports."""
    from .compose import subtypes
    from .constraints import unenforced_reason
    from .rules import effective_level

    def structural(entity, constraint):
        return effective_level(constraint) == "structural" and unenforced_reason(entity, constraint) is None

    out = []
    for type_name, entity in sorted(after["entities"].items()):
        if is_retired(entity):
            continue
        old = before["entities"].get(type_name)
        for constraint in entity.get("constraints", ()):
            if "inherited_from" in constraint or not structural(entity, constraint):
                continue
            previous = None if old is None else next(
                (c for c in old.get("constraints", ()) if c["name"] == constraint["name"]), None)
            if previous is None or not structural(old, previous):
                out.append((type_name, constraint, True))
                continue
            tree = constraint["expression"]["ast"]
            for kind in sorted(subtypes(after, type_name) | {type_name}):
                if kind in before["entities"] and \
                        _read_shape(after["entities"][kind], tree) != _read_shape(before["entities"][kind], tree):
                    out.append((type_name, constraint, False))
                    break
    return out


def audit_transaction(session) -> list:
    """The one audit of what a transaction makes stricter over stored data (spec section 6.4; D77, D84, Task 22d),
    run once, by its commit (:func:`proto_db.semantic.constraints.check_commit`), outside the root lock, when the
    transaction changed the statements in force: so the order of its promotions and statement changes cannot matter,
    since the composition audited is the one the commit installs.  It compares the composition of the version the
    transaction read (``stored``) with the transaction's final composition (``final``):

    * each rule :func:`rules_reaudited` lists (made structural by a ``tighten``, or structural before and now
      evaluating differently because a defined concept it reads changed) is evaluated over the stored entities of its
      type family (a relationship's over the atoms its owners' ends hold) through ``final``; refused
      (``ProtoValidationError``) while one violates it, or, for a rule this transaction makes structural, while an
      exception to it is in force in the version read or in the transaction's view (an entity the audit exempted
      counts as a violator).  A promoted rule's report is stored with the commit (``__semanticReports``);
    * each other ``tighten`` the transaction accepts (a field required, a type abstract or complete, a narrower bound,
      an enforced enumeration or key) is audited by :func:`check_promotable` through ``final``.

    The records are read from a snapshot of the version read, without a precondition, and evaluated outside every lock
    through the guarded :func:`~proto_db.semantic.rules.evaluate_rule` (P-C); then the family's cell names and cells are
    read through the transaction, so a write that lands before the commit conflicts it, and one after it holds
    ``__semanticCatalog`` (R37), which this commit rewrites, so it conflicts and its retry meets ``final`` (P5).

    A value type the final composition enforces on a stored field where the version read did not (a data extension
    accepted by this revision, Task 22e: :func:`_added_value_types`, the install's comparison) is audited alike over
    the family's stored entities with the one acceptance predicate (:func:`accepts_value`; engine code).  Return what
    was audited (:class:`Reaudited`), which the commit then checks on the transaction's own writes
    (:func:`check_reaudited`)."""
    from .constraints import atoms_in_ends
    from .rules import (_read_through, _tally, _unrecorded, atom_owner, atom_tally, composition_operations,
                        exempted, rule_name, REPORT_SAMPLE)
    transaction = session._transaction()
    if not transaction._statements_change:
        return Reaudited([], [])
    unrecorded = _unrecorded(session)
    stored = unrecorded._verified()
    final = session._verified()
    if stored is None or final is None:
        return Reaudited([], [])
    stored_items, own = session._statement_items()
    found = rules_reaudited(stored, final)
    promoted = {rule_name(type_name, constraint) for type_name, constraint, newly in found if newly}
    snapshot = unrecorded._source
    operations = composition_operations(unrecorded, final)
    families: dict = {}
    refusal = None
    for type_name, constraint, _ in found:
        rule = rule_name(type_name, constraint)
        label = f"The audit of {rule!r}"
        if atoms_in_ends(final["entities"][type_name]):     # an identified relationship's atoms are cells (D108)
            owner = atom_owner(final, type_name)
            if owner is not None and owner[0] not in families:
                families[owner[0]] = family_records(final, owner[0], snapshot)
            checked, cells = (0, []) if owner is None else atom_tally(constraint, owner[1], families[owner[0]][1],
                                                                       operations, what=label)
            cells = sorted(set(cells))
            report = {"rule": rule, "kind": "audit", "version": snapshot.version, "checked": checked,
                      "conforming": checked - len(cells), "exempted": 0, "violators": cells[:REPORT_SAMPLE]}
            violators, exceptions = len(cells), 0
        else:
            if type_name not in families:
                families[type_name] = family_records(final, type_name, snapshot)
            exempt = exempted(stored_items, rule) if rule in promoted else frozenset()
            with operations.reading():
                report = _tally(rule, constraint, snapshot.version, families[type_name][1], exempt, operations.reader)
            # An entity the audit exempted was not shown to conform: it counts as a violator for the decision.
            violators = report["checked"] - report["conforming"] + report["exempted"]
            exceptions = len(exempted(stored_items, rule) | exempted(stored_items + own, rule))
        if rule in promoted:
            transaction._add_audit_report(rule, report)
        if (violators or exceptions) and refusal is None:
            refusal = (rule, constraint, report, violators, exceptions)
    promoted_fields = {item["subject"] for item in own
                       if item["kind"] == "migration" and item["status"] == "accepted"
                       and item["value"]["op"] == "tighten" and item["value"]["to"].get("value_type_enforced")}
    typed = [(type_name, element) for type_name, element in _added_value_types(stored, final)
             if f"{type_name}.{element['name']}" not in promoted_fields]      # a promotion: check_promotable's
    typed_refusal = None
    for type_name, element in typed:
        if type_name not in families:
            families[type_name] = family_records(final, type_name, snapshot)
        violators = [cell for cell, record in families[type_name][1]
                     if not accepts_value(element, _stored_value(element, record))]
        if violators and typed_refusal is None:
            typed_refusal = (type_name, element, violators)
    conversion_refusal = None
    for item in own:
        if not _converts_fallibly(item):
            continue
        type_name = subject_type(final["entities"], item["subject"])
        if type_name is None:
            continue
        if type_name not in families:
            families[type_name] = family_records(final, type_name, snapshot)
        failures = conversion_failures(session, item["value"], families[type_name][1], final)
        if failures and conversion_refusal is None:
            conversion_refusal = (item, failures, len(families[type_name][1]))
    for names, _ in families.values():
        _read_through(transaction, names)
    if conversion_refusal is not None:
        item, failures, checked = conversion_refusal
        count = len(failures)
        sample = ", ".join(cell for cell, _ in failures[:5]) + (", ..." if count > 5 else "")
        raise refused(ProtoValidationError(
            f"The {item['value']['op']!r} migration of {item['subject']!r} cannot be accepted: its conversion fails on "
            f"{count} of the {checked} stored record(s) of its type at version {snapshot.version} ({sample}); the "
            f"first fails with: {failures[0][1]}.  An accepted migration is never retracted, and every read of a "
            f"record whose conversion fails is refused, so a conversion is accepted only when it converts every stored "
            f"record.  Declare the migration again with a conversion that handles them (migrations.dry_run lists "
            f"each failure), or first give those records values the conversion accepts"),
            "migration.conversion_failed", rule=item.get("supersedes") or item["id"], field=item["subject"],
            values={"failing": [cell for cell, _ in failures], "failed": count, "records": checked,
                    "version": snapshot.version})
    if typed_refusal is not None and refusal is None:
        type_name, element, violators = typed_refusal
        count = len(violators)
        raise ProtoValidationError(
            f"The statements this transaction changes enforce on the stored type {type_name!r} the value type of its "
            f"field {element['name']!r}, {element['value_type']!r} (a data extension accepted by this revision "
            f"states it), which {count} stored entit{'y does' if count == 1 else 'ies do'} not hold (first: "
            f"{violators[0]}, whose value is of another kind): nothing stricter takes effect over stored data "
            f"without an audit.  First {_rewrite(element)}, then accept it")
    if refusal is not None:
        rule, constraint, report, violators, exceptions = refusal
        meaning = f" ({constraint['meaning']})" if constraint.get("meaning") else ""
        sample = ", ".join(report["violators"][:5]) + (", ..." if violators > 5 else "")
        tightened = set()                   # the rules a promotion of this transaction makes structural
        for item in own:
            if item["kind"] == "migration" and item["status"] == "accepted" and item["value"]["op"] == "tighten":
                located = _element(final["entities"], item["subject"], constraints=True)
                tightened.add(item["subject"] if located is None or located[1] != "constraints"
                              else rule_name(located[0], located[2]))
        if rule in promoted and rule not in tightened:
            # Newly structural, and no promotion of this transaction made it so: an install of this transaction added
            # it, and the statement changes of the same transaction make the stored data break it.
            raise ProtoValidationError(
                f"The structural rule {rule!r}{meaning}, which this transaction adds, does not hold over the stored "
                f"data under the composition the transaction commits: at version {report['version']}, {violators} "
                f"violator(s) ({sample}) and {exceptions} exception(s) in force: nothing stricter takes effect over "
                f"stored data without an audit.  Give those entities conforming values first, or add the rule without "
                f"the statement changes that it does not hold under.")
        if rule in promoted:
            raise refused(ProtoValidationError(
                f"The rule {rule!r} cannot be promoted: at version {report['version']}, {violators} violator(s) and "
                f"{exceptions} exception(s) in force; a promotion needs none of either (an exempted entity counts as a "
                f"violator, and an exception is resolved first, in an earlier committed transaction), so that every "
                f"stored entity satisfies what becomes structural"), "rule.promotion_refused", rule=rule)
        raise ProtoValidationError(
            f"The statements this transaction changes alter what the structural rule {rule!r}{meaning} evaluates, "
            f"which {violators} stored entit{'y does' if violators == 1 else 'ies do'} not satisfy under the new "
            f"composition ({sample}): nothing stricter takes effect over stored data without an audit.  Give those "
            f"entities conforming values first, or relax the rule to an operational level (where it reports)")
    for item in own:
        if item["kind"] == "migration" and item["status"] == "accepted" and item["value"]["op"] == "tighten":
            change = _change_of("tighten", item["value"])
            located = _element(final["entities"], item["subject"], constraints=True)
            if located is not None and located[1] == "constraints":
                continue                    # a rule: audited above, with every rule this transaction makes stricter
            check_promotable(session, item["subject"], change, final)
    return Reaudited([(type_name, constraint) for type_name, constraint, _ in found], typed)


#: The operations whose conversion of a stored record can fail: an expression's result of the wrong kind, a role's
#: target that does not exist, a member that is not a valid atom.  A ``rename`` or a ``retire`` only moves a key.
_FALLIBLE = frozenset({"change_type", "attribute_to_role", "relation_to_relationship", "promote_note"})


def _converts_fallibly(item: Mapping) -> bool:
    """Whether the statement item ``item`` is the first acceptance of a migration whose conversion can fail on a
    stored record (a replacement only moves the state forward, so a migration is audited once, when it starts to
    compose)."""
    return (item["kind"] == "migration" and item["status"] == "accepted" and item["value"]["state"] == "declared"
            and item["value"]["op"] in _FALLIBLE)


def conversion_failures(session, target: Mapping, records, model: Mapping) -> list:
    """``(cell, error)`` of each stored record of ``records`` (``(name, record)`` pairs) whose conversion by the
    migration ``target`` fails, in the order given, under ``model`` and the migrations of ``session``.  The migrations
    before ``target`` in composition order convert the record first; a record one of them already fails to convert is
    not counted against ``target`` (it is refused on read whatever ``target`` states).  What a conversion reads beyond
    the record (a role target's existence, the entity's notes) is read through ``session``'s source, so through a
    transaction it records its precondition."""
    failures = []
    for name, record in records:
        found = session._migrations(type(record).__type_name__, model)
        if not any(_same_migration(m, target) for m in found):
            found = [*found, target]
        reader = session._conversion_reader(MutableObject(name), model)
        current = record
        for migration in found:
            mine = _same_migration(migration, target)
            try:
                if not applies(migration, current, reader):
                    if mine:
                        break
                    continue
                current = _converted(migration, current, reader)
            except (ProtoValidationError, ProtoNotSupportedError) as error:
                if mine:
                    failures.append((name, str(error)))
                break
            if mine:
                break
    return failures


def conversion_impact(session, item: Mapping, *, sample: int = 20) -> dict | None:
    """What accepting the migration statement ``item`` would do to the stored records of the version ``session`` (a
    session over a snapshot) reads, by D106's own audit: ``{"converted", "failed", "failures": [{"cell", "error"}]}``,
    the records it would convert, those whose conversion it would fail on (:func:`conversion_failures`: a record an
    earlier migration already fails to convert is not counted against it) and up to ``sample`` of those, in cell name
    order.  ``None`` when its subject is not in the model of that version.  Every record read is charged to the
    evaluation budget of the call (:func:`family_records`).  Nothing is written and no precondition is recorded."""
    model = session._verified()
    type_name = subject_type(model["entities"], item["subject"])
    if type_name is None:
        return None
    target = item["value"]
    _, records = family_records(model, type_name, session._source)
    failures = conversion_failures(session, target, records, model)
    failed = {name for name, _ in failures}
    converted = 0
    for name, record in records:
        if name in failed:
            continue
        found = session._migrations(type(record).__type_name__, model)
        if not any(_same_migration(m, target) for m in found):
            found = [*found, target]
        try:
            if pending(record, found, target, session._conversion_reader(MutableObject(name), model)):
                converted += 1
        except (ProtoValidationError, ProtoNotSupportedError):
            continue                # an earlier migration fails on it: refused on read whatever this one states
    return {"converted": converted, "failed": len(failures),
            "failures": [{"cell": name, "error": error} for name, error in failures[:sample]]}


def recompute_converted_aggregates(session) -> None:
    """At commit (:func:`proto_db.semantic.constraints.check_commit`, after :func:`audit_transaction`; D128): the
    stored maintained aggregates over the members of a type whose conversion this transaction accepts for the first
    time (:func:`_converts_fallibly`: a ``change_type``, ``attribute_to_role``, ``relation_to_relationship`` or
    ``promote_note``) are recomputed from their members under the final composition, and every owner whose stored
    value differs is written with the recomputed one.

    A maintained aggregate is moved by deltas, each the difference of a member's contribution read through the
    composition of its writer (spec section 10), so a total summed from the old values would otherwise stay what it
    was: a conversion changes every member's contribution at once and writes none of them, and a backfill, which
    converts a record to the value it already read as, moves nothing.  As in the audit, the owners are found in a
    snapshot of the version read, then their cell names and cells, and the members each computation reads, are read
    through the transaction, so a concurrent change of an owner or a member conflicts the commit and the retry
    recomputes (P5); a write after the commit holds ``__semanticCatalog``, which this commit rewrites.  An owner that
    stores no value of the aggregate (one a later module added) already reads as computed, and is left so.  Each
    write is an ordinary write of the owner: the aggregates the owner contributes to move along its inverses."""
    from .compose import subtypes
    from .entities import _number, _stored_step
    from .rules import _read_through, _unrecorded
    transaction = session._transaction()
    if not transaction._statements_change:
        return
    final = session._verified()
    if final is None:
        return
    _, own = session._statement_items()
    entities = final["entities"]
    converted = set()
    for item in own:
        if _converts_fallibly(item):
            type_name = subject_type(entities, item["subject"])
            if type_name is not None:
                converted |= subtypes(final, type_name) | {type_name}
    if not converted:
        return
    owners = {}                         # owner type -> names of its maintained aggregates over a converted member
    for type_name, entity in entities.items():
        for element in entity.get("attributes", ()):
            if element.get("kind") != "computed_stored":
                continue
            over = next((e for e in [*entity.get("attributes", ()), *entity.get("roles", ())]
                         if e.get("name") == element["expression"]["ast"][1]), None)
            target = None if over is None else over.get("target")
            if target is not None and converted & (subtypes(final, target) | {target}):
                owners.setdefault(type_name, set()).add(element["name"])
    if not owners:
        return
    snapshot = _unrecorded(session)._source
    cells, names = {}, set()
    for type_name in owners:
        found_names, records = family_records(final, type_name, snapshot)
        names.update(found_names)
        for name, record in records:
            cells.setdefault(name, type(record).__type_name__)
    _read_through(transaction, sorted(names))
    operations = session._operations()
    with transaction.semantic_operation():
        for name in sorted(cells):
            if transaction.get_mutable(name) is None:
                continue                # removed by this transaction
            handle = MutableObject(name)
            record, type_name = operations.record(handle, "The recomputation of a converted aggregate")
            wanted = owners.get(type_name, ())
            changes = {}
            for aggregate in sorted(wanted):
                tree = operations.schema.element(type_name, aggregate)["expression"]["ast"]
                stored = _stored_step(record, aggregate)
                if stored is MISSING:
                    continue            # absent: it reads as computed from the members
                fresh = _number(tree[0], operations._evaluate(tree, record))
                fresh = 0 if fresh is MISSING else fresh
                if fresh != stored:         # 2000 and Decimal("2000") read alike: in the aggregate's kind
                    changes[aggregate] = fresh
            if changes:
                operations._write(handle, record, record.with_(**changes))


class Reaudited(NamedTuple):
    """What :func:`audit_transaction` audited over the stored data, for the commit to check on the transaction's own
    writes (:func:`check_reaudited`): ``rules`` (``(type name, constraint)``) and ``value_types`` (``(type name,
    field)``: value types the transaction's statement changes enforce, Task 22e)."""
    rules: list
    value_types: list


def check_reaudited(model: Mapping, reaudited: Reaudited, touched: Mapping, reader) -> None:
    """At commit (:func:`proto_db.semantic.constraints.check_commit`): the entities ``touched`` (handle -> the record
    the commit writes) must hold each value type of ``reaudited.value_types`` (:func:`accepts_value`) and satisfy each
    rule of ``reaudited.rules`` (:func:`audit_transaction`'s, ``(type name, constraint)``)
    under the transaction's composition ``model``, every operand counted as changed: the audit read the version the
    transaction started from, so it did not see the transaction's own writes, and a write before a promotion or a
    statement change was checked against the old composition.  ``ProtoConstraintError`` naming the rule.  A
    relationship's atoms the transaction adds are checked against the catalog it commits by
    :func:`proto_db.semantic.constraints.check_relationship_invariants`."""
    from .compose import subtypes
    from .constraints import atoms_in_ends, check_invariant
    entities = model["entities"]
    for type_name, element in reaudited.value_types:
        kinds = subtypes(model, type_name) | {type_name}
        for handle, record in touched.items():
            value = _stored_value(element, record)
            if getattr(type(record), "__type_name__", None) in kinds and not accepts_value(element, value):
                raise value_type_refusal(type(record).__type_name__, element, value,
                                         "The commit of this transaction's statement changes", handle.name)
    for type_name, constraint in reaudited.rules:
        if atoms_in_ends(entities[type_name]):              # an identified relationship's atoms are cells (D108)
            continue
        kinds = subtypes(model, type_name) | {type_name}
        for handle, record in touched.items():
            record_type = getattr(type(record), "__type_name__", None)
            if record_type in kinds:
                check_invariant(model, record_type, entities[record_type], constraint, handle, record, reader)
