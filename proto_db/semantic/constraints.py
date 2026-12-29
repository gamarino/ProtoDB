"""Constraints of the semantic catalog: cardinality and enforced invariants, with errors that name the rule
(spec section 10; rulings R272, R273, R279; Task 9; preflight F27, F28, F29).

What is checked, and when
    - **Cardinality** is checked at commit for every entity the commit touched (F28): a role of cardinality
      ``one`` holds exactly one target (an end absent, or nil after an unlink, violates it), and a ``1..*``
      end holds at least one member.  ``0..1`` and ``many`` hold by construction.  A bound (``n..m``, ``n..*``;
      spec section 11, D84) holds when the end's members number from ``n`` to ``m`` (an absent end has none).  The transaction's
      commit checks the cells its semantic operations wrote, before it leaves the active state and outside
      the root lock, reading them through the transaction (``Transaction.commit``).
    - **Enforced invariants** are checked on every entity whose operands changed, when the operation (a
      primitive or an intent, the outermost one) is applied, on the transaction's view, every value the
      check reads recording its precondition (D73; the intents mode and its replay were removed, R53).
      An invariant declared ``enforced=False`` is an operational rule (decision D77): it never refuses a
      write.  At the levels ``warned`` and ``audited`` the commit evaluates it on the entities it touched and
      records the violations in its commit report (:mod:`proto_db.semantic.rules`); at ``described`` it is
      published for agents only and never checked.
    - An intent's ``requires`` is checked on its target where the intent is applied (spec section 9).
    - An **enforced relationship key** (``key_enforced``; spec section 11, D84, Task 21) is checked at commit, with
      the cardinality, on every entity the commit touched whose end of a keyed relationship's first role the commit
      changed (an end the commit did not change is the stored collection itself, and is not recounted): among the
      atoms that end holds, no atom the commit added has the value of the key of another atom;
      :func:`check_relationship_keys`.  An atom read from storage is never refused, so a duplicate stored by a raw
      write never refuses an unrelated commit.  The owner is read through the transaction (a CELL precondition) and
      written by the commit that relates the atom, so two concurrent atoms of one key conflict.  A key part is a role
      (the target's identity) or a field (its exact token); an atom one of whose parts holds no value (absent, nil,
      ``UNKNOWN``, ``NO_VALUE``) has no key and is never a duplicate.  A key without ``key_enforced`` (one a catalog
      stored before keys were enforced) is described only: never checked, until a ``tighten`` promotion audits the
      stored atoms and enforces it.  The atoms of an **identified** relationship (D108) live in cells and the end holds
      their handles: the key reads each through the transaction (a CELL precondition), an atom whose cell the commit
      writes counts as added, and an atom updated in place whose key changed is checked at the end of its key's first
      role, whose owner the update does not write.
    - An identified relationship's atoms are cells, so they are checked as entities are: their **cardinality** and
      **enforced invariants**, at every operation that writes them (an update included).
    - A **lifecycle** (``transitions`` of a field) is a structural rule on the update itself, refused at the
      operation (:mod:`proto_db.semantic.entities`).
    - A **period** (``validity``, D109) is checked with the enforced invariants, at every operation that writes a
      record of a type with one: its start has a value, and its end, when it has one, is later than its start
      (``ProtoConstraintError`` named ``<type>.validity``; :func:`check_period`).  The key of an identified
      relationship with a period holds per period: two atoms of one key value are a duplicate only when their
      periods overlap (half-open, an open end unbounded), so one product has one price at a time and a new price may
      start where the old one ends (:func:`periods_overlap`).

    A violation raises :class:`~proto_db.errors.ProtoConstraintError`, a ``ProtoValidationError`` that
    ``Database.run`` never retries (R273), and nothing of the operation or the commit it refuses is
    published; in a group-commit round only that commit fails.  Raw writes (``set_mutable`` and its peers)
    keep today's rules: the semantic layer checks what it writes.

Which invariants this revision enforces
    An enforced invariant reads its entity's own attributes only: fields, maintained aggregates, roles (their
    stored value), the ``count`` of a role's members without ``where``, and computed attributes whose
    expressions read the same.  Its operands then change only when its entity's record changes, so checking
    the entities a change touched is complete.  An enforced invariant that reads another entity (a path
    through a role, a ``via``, a ``sum`` or a filtered ``count`` over the members, a root or a cell) or a
    Python-only computed attribute would not be re-checked when that other entity changes.  The refusal is
    the writer's: composing the modules a writer declares or installs refuses it (``ProtoNotSupportedError``,
    :func:`check_enforceable`), and ``enforced=False`` publishes it.  A stored catalog that holds one (written
    by another writer) still opens: the invariant is published but never checked, and ``describe`` says so
    (its ``not_enforced`` names the reason, :func:`unenforced_reason`).

Evaluation and the error
    The invariant's tree is evaluated on the entity's record (spec section 7: the stored value, then the
    catalogued default, else MISSING).  True holds; false and MISSING violate it (an absent operand never
    raises a ``TypeError``); any other result is ``ProtoValidationError`` (the tree is not a predicate).  The
    error carries the constraint's ``name``, its ``meaning``, the cell name of the entity, the ``values`` of
    the attribute paths the tree reads (``MISSING`` for an absent one, never ``None``), and the rendered
    ``message`` (the catalogued one, else a generic one naming the rule).

Message placeholders (R279)
    ``{name}`` renders the entity's attribute ``name``.  ``{entity}``, and the lower-case last component of the
    entity's type name or of any of its supertypes (``{customer}``, ``{order}``), render the entity's
    **key**: its ``key`` attributes' values joined by ``", "``, a key part that is a role rendering its
    target's key, and an entity whose type declares no key its cell name (F27).  For an invariant whose tree
    is an ordering comparison (``<``, ``<=``, ``>``, ``>=``), ``{left}`` and ``{right}`` render its operands and
    ``{excess}`` the left one minus the right one.  These reserved names win over an attribute of the same
    name.  A MISSING operand renders as ``<missing name>``, ``name`` being the attribute path it reads.  A
    decimal renders in plain notation, ``True`` and ``False`` as ``true`` and ``false``, nil as ``nil``, a date
    or a time in ISO 8601.  Any other placeholder is left as written.
"""
from __future__ import annotations

import datetime
import string
from collections.abc import Mapping
from decimal import Decimal

from ..collections.lists import List
from ..collections.sets import Set
from ..errors import ProtoConstraintError, ProtoDBError, ProtoNotSupportedError, ProtoValidationError
from ..refusals import refused
from ..catalog.model import cardinality_bounds
from ..indexing.keyspec import _step as _stored_step
from ..values import MISSING, NO_VALUE, UNKNOWN, MutableObject, exact_token, is_atom
from .expressions import _arithmetic, dependencies, describe_operand, evaluate

__all__ = ["check_constraints", "check_commit", "check_enforceable", "unenforced_reason", "awaiting_audit",
           "requires_error", "atoms_in_ends",
           "check_atom", "check_relationship_invariants", "enforced_invariants", "atom_ends", "added_atoms",
           "check_relationship_keys", "keyed_ends", "key_token", "key_counts", "key_violators", "check_period",
           "period_of", "periods_overlap"]

#: The ordering comparisons, whose operands render as ``{left}``, ``{right}`` and ``{excess}``.
_ORDERING = frozenset({"<", "<=", ">", ">="})
#: How deep a key part that is a role is followed to its target's key.
_KEY_DEPTH = 4
#: The operators an enforced invariant combines its operands with: arithmetic, comparisons, logic and the
#: predicates on what a value is (``is_missing``, ``is_unknown``, ``has_no_value``; D83), which read nothing else.
_COMBINING = frozenset({"+", "-", "*", "==", "!=", "<", "<=", ">", ">=", "and", "or", "not",
                        "is_missing", "is_unknown", "has_no_value"})


# -- checking -------------------------------------------------------------------------------------------------

def check_constraints(model: Mapping, touched: Mapping, reader, *, before: Mapping | None = None,
                      cardinality: bool = True, invariants: bool = True) -> None:
    """Check the entities ``touched`` (identity handle -> its record in the result) against the catalog
    ``model``: the cardinality of every role of each (``cardinality``), and the enforced invariants whose
    operands changed (``invariants``).  ``before`` maps a cell name to its record before the change (``None``
    or no entry: created, every operand changed); without ``before`` every operand counts as changed.
    ``reader`` reads cells and defaults (:class:`~proto_db.semantic.expressions.Reader`), with the running
    resolution reader set by the caller.  A violation raises ``ProtoConstraintError``; anything that is not a
    record of an entity type of ``model`` is skipped."""
    entities = model["entities"]
    for handle, record in touched.items():
        type_name = getattr(type(record), "__type_name__", None)
        entity = entities.get(type_name) if isinstance(type_name, str) else None
        if entity is None or atoms_in_ends(entity) or not is_atom(record):
            continue
        if cardinality:
            _check_cardinality(model, type_name, entity, handle, record, reader)
        if invariants:
            check_period(model, type_name, handle.name, record, reader)
            old = None if before is None else before.get(handle.name)
            _check_invariants(model, type_name, entity, handle, record, old, before is None, reader)


def period_of(entity: Mapping, record, reader=None) -> tuple:
    """``(start, end)`` of the period (``validity``, D109) of ``record``, of the composed type ``entity``: each the
    value its field reads (``MISSING`` or nil when it has none); ``(MISSING, MISSING)`` for a type without a period."""
    period = entity.get("validity")
    if not period:
        return MISSING, MISSING
    return tuple(evaluate(["attr", period[bound]], record, reader=reader) for bound in ("start", "end"))


def _absent(value) -> bool:
    return value is MISSING or value is None or value is UNKNOWN or value is NO_VALUE


def check_period(model: Mapping, type_name: str, cell: str | None, record, reader=None) -> None:
    """Refuse (``ProtoConstraintError`` named ``<type>.validity``) a record of a type with a period (D109) whose start
    has no value, or whose end, when it has one, is not later than its start."""
    entity = model["entities"][type_name]
    period = entity.get("validity")
    if not period:
        return
    start, end = period_of(entity, record, reader)
    names = (period["start"], period["end"])
    meaning = (f"Every {type_name} holds from its {names[0]}, which has a value, until before its {names[1]}, which "
               f"is later or absent (an open period)")
    if _absent(start):
        raise refused(ProtoConstraintError(
            f"The {_short(type_name)} {_key_text(model, record, cell, reader, 0)} has no {names[0]}: a record with a period "
            f"says when it starts holding; give its {names[0]}",
            constraint=f"{type_name}.validity", meaning=meaning, entity=cell, values={names[0]: MISSING}),
            "rule.validity", field=names[0])
    if _absent(end):
        return
    try:
        later = end > start
    except TypeError:
        later = False
    if not later:
        raise refused(ProtoConstraintError(
            f"The {_short(type_name)} {_key_text(model, record, cell, reader, 0)} has a period whose {names[1]} "
            f"({_text_value(end)}) is not later than its {names[0]} ({_text_value(start)}); a period ends later than "
            f"it starts: give a later {names[1]}, or leave it out while the record holds",
            constraint=f"{type_name}.validity", meaning=meaning, entity=cell, values={names[0]: start, names[1]: end}),
            "rule.validity", field=names[1])


def _text_value(value) -> str:
    return value.isoformat() if isinstance(value, (datetime.date, datetime.time)) else str(value)


def periods_overlap(one: tuple, other: tuple) -> bool:
    """Whether the half-open periods ``one`` and ``other`` (each ``(start, end)``, an absent end unbounded) share an
    instant: each starts before the other ends.  A period without a start overlaps nothing (it is refused when
    written)."""
    (start, end), (other_start, other_end) = one, other
    if _absent(start) or _absent(other_start):
        return False
    try:
        return (_absent(other_end) or start < other_end) and (_absent(end) or other_start < end)
    except TypeError:
        return True                         # bounds that do not compare are never taken as disjoint (fail closed)


def atoms_in_ends(entity: Mapping) -> bool:
    """Whether the composed ``entity`` is a relationship whose atoms live inside the ends that hold them (no cell, no
    identity: they never change); ``False`` for an entity type and for an identified relationship (D108), whose atoms
    live in cells of their own and are checked, updated and read as entities are."""
    return "roles" in entity and not entity.get("identified")


def check_invariant(model: Mapping, type_name: str, entity: Mapping, constraint: Mapping, handle, record,
                    reader) -> None:
    """Check the one invariant ``constraint`` of the composed ``entity`` (of ``type_name``) on ``record``, every
    operand counted as changed: ``ProtoConstraintError`` naming it when it does not hold.  ``reader`` as for
    :func:`check_constraints`."""
    _check_invariants(model, type_name, {**entity, "constraints": [constraint]}, handle, record, None, True, reader)


def check_commit(tr) -> list:
    """Called by ``Transaction.commit`` under the transaction's lock while it is still active, outside the root
    lock.  When the transaction changed the statements in force, first the one audit of what it makes stricter over
    the stored data, over its final composition (:func:`proto_db.semantic.migrations.audit_transaction`: its
    promotions and the structural rules its statement changes make evaluate differently, whatever their order; Task
    22d).  Then the cardinality of every entity the transaction's semantic operations wrote, read through the
    transaction (the reads record their preconditions; a violation raises).  Invariants were checked by each
    operation, against the catalog it saw; a rule or a field this transaction promotes is checked here on every
    entity it wrote, since a write before the promotion was checked against the rule still operational
    (:func:`proto_db.semantic.migrations.check_tightened`, D77), and so is every rule the audit covered
    (:func:`proto_db.semantic.migrations.check_reaudited`).  Return the commit's reports: the ``warned`` and
    ``audited`` rules those entities violate (:func:`proto_db.semantic.rules.commit_reports`, without the version),
    which never refuse the commit and record no precondition beyond what the cardinality check reads (D77)."""
    from . import rules
    from .migrations import (audit_transaction, check_installed, check_reaudited, check_tightened,
                             recompute_converted_aggregates)
    from .session import SemanticSession
    reaudited = audit_transaction(SemanticSession(tr))
    recompute_converted_aggregates(SemanticSession(tr))    # D128: its writes are checked below with the others
    names = tr.semantic_touched()
    touched = {}
    for name in names:
        record = tr.get_mutable(name)
        if record is not None:
            touched[MutableObject(name)] = record
    if not touched:
        return []
    session = SemanticSession(tr)
    operations = session._operations()
    operations.check_constraints(touched, None, invariants=False)
    def committed(name: str):
        record = tr.snapshot_mutable(name)
        return None if record is None else operations._convert(record, MutableObject(name))
    with operations.reading():
        converted = {handle: operations._convert(record, handle) for handle, record in touched.items()}
        check_relationship_keys(operations.schema.model, converted, operations.reader, committed)
        check_relationship_invariants(operations.schema.model, converted, operations.reader)
    check_tightened(session, touched)
    with operations.reading():
        check_installed(tr, operations.schema.model, touched, operations.reader)
        check_reaudited(operations.schema.model, reaudited, touched, operations.reader)
    stored, own = session._statement_items()
    with operations.reading():
        return rules.commit_reports(operations.schema.model, {handle.name: record for handle, record in touched.items()},
                                    stored + own, operations.reader)


def _check_cardinality(model, type_name: str, entity: Mapping, handle, record, reader) -> None:
    for element in entity.get("attributes", ()):
        if "target" not in element:
            continue
        cardinality, name = element["cardinality"], element["name"]
        value = _stored_step(record, name)
        if cardinality == "one":
            holds, what = value is not MISSING and value is not None, "exactly one"
        elif cardinality == "1..*":
            holds = isinstance(value, (List, Set)) and value.count > 0
            what = "at least one"
        elif cardinality in ("0..1", "many"):
            continue
        else:
            _check_bound(model, type_name, name, cardinality, handle, record, value, reader)
            continue
        if holds:
            continue
        key = _key_text(model, record, handle.name, reader, 0)
        raise refused(ProtoConstraintError(
            f"The {_short(type_name)} {key} has no {name} (cardinality {cardinality})",
            constraint=f"{type_name}.{name}.cardinality", meaning=f"Every {type_name} has {what} {name}",
            entity=handle.name, values={name: MISSING}), "rule.cardinality", field=name)


def keyed_ends(model: Mapping, type_name: str) -> list:
    """``(end element, relationship type, key)`` of each end of the entity type ``type_name`` (its composed
    ``attributes``, inherited ones included) that holds the atoms of a relationship whose enforced key
    (``key_enforced``) starts with the role the end is the inverse of: the ends where a relationship key is unique
    (Task 21, D84)."""
    entities = model["entities"]
    out = []
    for element in entities.get(type_name, {}).get("attributes", ()):
        relationship = entities.get(element.get("target")) if "target" in element else None
        key = None if relationship is None or "roles" not in relationship or not relationship.get("key_enforced") \
            else relationship.get("key")
        if key and key[0] == element.get("inverse"):
            out.append((element, element["target"], list(key)))
    return out


def key_token(model: Mapping, relationship: str, key: list, atom, reader):
    """The value of the relationship key ``key`` (of ``relationship``) on ``atom``, comparable by equality: per part,
    a role's target cell name or a field's exact token; ``None`` when a part holds no value (absent, nil, ``UNKNOWN``,
    ``NO_VALUE``: the atom has no key)."""
    entity = model["entities"][relationship]
    token = []
    for name in key:
        value = evaluate(["attr", name], atom, reader=reader)
        if value is MISSING or value is None or value is UNKNOWN or value is NO_VALUE:
            return None
        element = _declared(entity, name)
        if element is not None and "target" in element:
            cell = _role_cell(value)
            if cell is None:
                return None
            token.append(("cell", cell))
        else:
            token.append(("value", exact_token(value, _no_atom)))
    return tuple(token)


def _role_cell(value):
    """The cell name of the target a role part of an atom holds: a handle, or a version binding (``{"entity":
    handle, ...}``) by its entity; ``None`` for anything else."""
    handle = value if isinstance(value, MutableObject) else value.get("entity") if isinstance(value, dict) else None
    return handle.name if isinstance(handle, MutableObject) else None


def key_violators(model: Mapping, relationship: str, key: list, operations, records) -> list:
    """The cells of ``records`` (``(cell name, stored record)`` pairs of the owner type family) whose end of the first
    role of ``key`` (of ``relationship``) holds two atoms with one value of the key: each record converted as a reader
    reads it (a migration's shape included) through ``operations`` (a session's operations over a snapshot) and the
    key read as the commit check reads it (:func:`key_counts`).  Engine code: no user expression.  The audit of a key
    an install gives a stored relationship and of a key a promotion enforces."""
    entity = model["entities"][relationship]
    role = next(r for r in entity["roles"] if r["name"] == key[0])
    element = next(e for e in model["entities"][role["target"]].get("attributes", ()) if e["name"] == role["inverse"])
    violators = []
    with operations.reading():
        for cell, record in records:
            converted = operations._convert(record, MutableObject(cell))
            counts = key_counts(model, relationship, key, converted, element, operations.reader)[0]
            if any(count > 1 for count in counts.values()):
                violators.append(cell)
    return violators


def _current_name(entity: Mapping, name: str) -> str:
    """The current name of the element of ``entity`` that ``name`` names, by its name or an alias a rename left
    (D78)."""
    for element in list(entity.get("attributes", ())) + list(entity.get("roles", ())):
        if element["name"] == name or name in element.get("aliases", ()):
            return element["name"]
    return name


def _end_atoms(record, element, reader=None) -> list:
    """The relationship atoms the end ``element`` holds in ``record`` (entries unwrapped); with ``reader``, the atoms of
    an identified relationship too, read from their cells (:func:`_end_members`)."""
    return [atom for _, atom in _end_members(record, element, reader)]


def _end_members(record, element, reader=None) -> list:
    """``(cell name, atom)`` of each relationship atom the end ``element`` holds in ``record`` (entries unwrapped): an
    atom held in the end with ``None``, and, with ``reader``, the atom of an identified relationship (D108) whose
    handle the end holds, read through ``reader`` (converted, a precondition through a transaction) with its cell
    name.  Without ``reader`` a handle is skipped: what the end holds in place is all that is read."""
    from .expressions import unwrap_entry
    value = _stored_step(record, element.get("storage", element["name"]))
    if not isinstance(value, (List, Set)):
        return []
    out = []
    for raw in (unwrap_entry(raw) for raw in value.elements()):
        if isinstance(raw, MutableObject):
            atom = None if reader is None else reader.cell(raw.name)
            if atom is not None and is_atom(atom):
                out.append((raw.name, atom))
        elif is_atom(raw):
            out.append((None, raw))
    return out


def _stored(value) -> bool:
    """Whether ``value`` (an atom or a collection) was read from storage, unchanged: it has a pointer.  What a
    transaction creates or changes is a new value, which has none until its commit writes it."""
    return getattr(value, "atom_pointer", None) is not None


def key_counts(model: Mapping, relationship: str, key: list, record, element, reader) -> tuple:
    """``(counts, samples)`` of the values of the relationship key ``key`` among the atoms the end ``element`` holds in
    ``record``: how many atoms hold each value (:func:`key_token`), and the first atom that holds it."""
    entity = model["entities"][relationship]
    groups, samples = {}, {}
    for atom in _end_atoms(record, element, reader):
        token = key_token(model, relationship, key, atom, reader)
        if token is not None:
            groups.setdefault(token, []).append(atom)
            samples.setdefault(token, atom)
    if not entity.get("validity"):
        return {token: len(atoms) for token, atoms in groups.items()}, samples
    # A key with a period (D109): a value counts as repeated only among atoms whose periods overlap.
    counts = {}
    for token, atoms in groups.items():
        periods = [period_of(entity, atom, reader) for atom in atoms]
        overlapping = [atom for i, atom in enumerate(atoms)
                       if any(periods_overlap(periods[i], periods[j]) for j in range(len(atoms)) if j != i)]
        counts[token] = len(overlapping) or 1
        if overlapping:
            samples[token] = overlapping[0]
    return counts, samples


def check_relationship_keys(model: Mapping, touched: Mapping, reader, committed=None) -> None:
    """Check the enforced relationship keys at the ends of the entities ``touched`` (handle -> the record the commit
    writes, converted; see "What is checked, and when"): an end the commit changed that holds an atom the commit
    added (one not read from storage, or an identified atom whose cell the commit writes) with the value of the key of
    another atom of the end is ``ProtoConstraintError`` named ``<relationship>.key``, naming the key and the owner's
    key.  An end the commit did not change is the stored collection and is not recounted; an atom read from storage is
    never the one refused, so removing one atom of a stored duplicate pair and adding another of that value is
    refused, and a stored duplicate alone refuses nothing.  An identified atom the commit updates in place (D108) does
    not change its owner's end, so the end of its key's first role is counted too when its key value changed from its
    committed record (``committed``: cell name -> that record converted, or ``None``; without it, whenever the commit
    writes the atom).  ``reader`` as for :func:`check_constraints`; it reads the identified atoms an end holds."""
    entities = model["entities"]
    written = {handle.name for handle in touched}
    ends = {}                               # (owner cell, end name) -> (owner record, end element, relationship, key)
    for handle, record in touched.items():
        type_name = getattr(type(record), "__type_name__", None)
        entity = entities.get(type_name) if isinstance(type_name, str) else None
        if entity is None or atoms_in_ends(entity) or not is_atom(record):
            continue
        for element, relationship, key in keyed_ends(model, type_name):
            if _stored(_stored_step(record, element.get("storage", element["name"]))):
                continue                    # the end the version read: nothing added to it
            ends[(handle.name, element["name"])] = (record, element, relationship, key)
        if "roles" in entity:
            found = _rekeyed_owner_end(model, type_name, handle.name, record, reader, committed)
            if found is not None and found[0] not in ends:
                ends[found[0]] = found[1]
    for (cell, _), (record, element, relationship, key) in ends.items():
        relationship_entity = entities[relationship]
        groups = {}                         # key value -> [(atom, added, period)]
        for name, atom in _end_members(record, element, reader):
            token = key_token(model, relationship, key, atom, reader)
            if token is None:
                continue
            added = (name in written) if name is not None else not _stored(atom)
            groups.setdefault(token, []).append((atom, added, period_of(relationship_entity, atom, reader)))
        for token, atoms in groups.items():
            if len(atoms) < 2 or not any(added for _, added, _ in atoms):
                continue
            if not relationship_entity.get("validity"):
                raise _key_violation(model, relationship, key, cell, record, atoms[0][0], len(atoms), reader)
            # A key with a period (D109): refused when an added atom's period overlaps another atom's.
            for atom, added, period in atoms:
                clashing = [other for other in atoms if other[0] is not atom and periods_overlap(period, other[2])]
                if added and clashing:
                    raise _key_violation(model, relationship, key, cell, record, atom, len(clashing) + 1, reader,
                                         period=True)


def _rekeyed_owner_end(model: Mapping, type_name: str, cell: str, atom, reader, committed):
    """For the identified atom ``atom`` (in ``cell``, of the relationship ``type_name``) whose enforced key value
    differs from its committed record's (``committed``, see :func:`check_relationship_keys`): ``((owner cell, end
    name), (owner record, end element, relationship, key))`` of the end of its key's first role, the end among whose
    atoms the key is unique, read through ``reader``; ``None`` when the key did not change, when the relationship has
    no enforced key or when the role holds no owner."""
    entity = model["entities"][type_name]
    key = entity.get("key")
    if not key or not entity.get("key_enforced"):
        return None
    before = None if committed is None else committed(cell)
    if before is None and committed is not None:
        return None                         # a new atom: relate wrote its owner's end, counted with it
    if before is not None and key_token(model, type_name, list(key), before, reader) == \
            key_token(model, type_name, list(key), atom, reader):
        return None
    owner = _role_cell(evaluate(["attr", key[0]], atom, reader=reader))
    record = None if owner is None else reader.cell(owner)
    owner_type = getattr(type(record), "__type_name__", None)
    if record is None or not isinstance(owner_type, str):
        return None
    role = _declared(entity, key[0])
    for element, relationship, found in keyed_ends(model, owner_type):
        if element["name"] == role.get("inverse"):
            return (owner, element["name"]), (record, element, relationship, found)
    return None


def _key_violation(model: Mapping, relationship: str, key: list, cell: str, record, atom, count: int,
                   reader, period: bool = False) -> ProtoConstraintError:
    """The error of ``count`` atoms of ``relationship`` with the value of ``key`` that ``atom`` holds, at the end of the
    owner ``record`` (in ``cell``): the message names the key and the owner's key, never a key value; ``values`` holds
    the repeated value, a role part as its target's cell name."""
    owner = getattr(type(record), "__type_name__", "")
    label = model["entities"].get(owner, {}).get("label") or {}
    shown = (label.get("und") or label.get("en") or _short(owner)).lower()
    entity = model["entities"][relationship]
    current = [_current_name(entity, name) for name in key]          # a renamed part by its name now (D78)
    parts = ", ".join(current)
    values = {}
    for name, now in zip(key, current):
        value = evaluate(["attr", name], atom, reader=reader)
        target = _role_cell(value)
        values[now] = value if target is None else target
    if period:
        bounds = entity["validity"]
        return refused(ProtoConstraintError(
            f"The {shown} {_key_text(model, record, cell, reader, 0)} holds {count} {relationship} with one value of "
            f"the key ({parts}) whose periods overlap; the key of {relationship} is unique at every instant among the "
            f"atoms one {current[0]} holds: end the earlier period where the new one starts (supersede, or update its "
            f"{bounds['end']})",
            constraint=f"{relationship}.key",
            meaning=f"Each {relationship} is unique by ({parts}) within its {current[0]} at every instant of its period",
            entity=cell, values=values), "rule.key")
    return refused(ProtoConstraintError(
        f"The {shown} {_key_text(model, record, cell, reader, 0)} holds {count} {relationship} with one value of the "
        f"key ({parts}); the key of {relationship} is unique among the atoms one {current[0]} holds",
        constraint=f"{relationship}.key", meaning=f"Each {relationship} is unique by ({parts}) within its {current[0]}",
        entity=cell, values=values), "rule.key")


def _check_bound(model, type_name: str, name: str, cardinality: str, handle, record, value, reader) -> None:
    """The bound ``cardinality`` (``n..m`` or ``n..*``, D84) of the end ``name`` on ``record``: the number of members
    of its collection (none when absent) from ``n`` to ``m``, else ``ProtoConstraintError`` naming the end and the
    bounds."""
    lower, upper = cardinality_bounds(cardinality)
    count = value.count if isinstance(value, (List, Set)) else 0
    if lower <= count and (upper is None or count <= upper):
        return
    key = _key_text(model, record, handle.name, reader, 0)
    allowed = f"from {lower} to {upper}" if upper is not None else f"at least {lower}"
    raise refused(ProtoConstraintError(
        f"The {_short(type_name)} {key} has {count} {name}; {type_name}.{name} holds {allowed} (cardinality "
        f"{cardinality})",
        constraint=f"{type_name}.{name}.cardinality", meaning=f"Every {type_name} has {allowed} {name}",
        entity=handle.name, values={name: count}), "rule.cardinality", field=name)


def _check_invariants(model, type_name: str, entity: Mapping, handle, record, old, all_changed: bool,
                      reader) -> None:
    for constraint in entity.get("constraints", ()):
        if constraint.get("enforced", True) is False or unenforced_reason(entity, constraint) is not None:
            continue
        tree = constraint["expression"]["ast"]
        if not all_changed and old is not None and not _changed(_operands(entity, tree), old, record):
            continue
        result = evaluate(tree, record, reader=reader)
        if result is True:
            continue
        if result is not False and result is not MISSING:
            raise ProtoValidationError(f"The invariant {constraint['name']!r} of {type_name!r} gives "
                                       f"{describe_operand(result)}, not a boolean")
        raise _violation(model, type_name, constraint, handle.name, record, reader)


# -- relationship atoms (Task 22c fix round 2) ----------------------------------------------------------------------

def enforced_invariants(entity: Mapping) -> list:
    """The invariants of the composed ``entity`` that this revision enforces: declared enforced and reading only its
    own attributes (:func:`unenforced_reason`)."""
    return [c for c in entity.get("constraints", ())
            if c.get("enforced", True) is not False and unenforced_reason(entity, c) is None]


def check_atom(model: Mapping, relationship: str, atom, cell: str, reader, constraints=None) -> None:
    """Check the enforced invariants of ``relationship`` (or the given ``constraints`` of it) on its ``atom``, every
    operand counted as changed: ``ProtoConstraintError`` naming the rule, whose ``entity`` is ``cell``, the entity whose
    end holds the atom (an atom has no identity of its own).  An atom never changes, so checking it where it is
    created (``relate``) and at the commit that adds it is complete."""
    entity = model["entities"][relationship]
    rules = enforced_invariants(entity) if constraints is None else constraints
    if rules:
        _check_invariants(model, relationship, {**entity, "constraints": rules}, MutableObject(cell), atom, None, True,
                          reader)


def atom_ends(model: Mapping, type_name: str, relationships=None) -> list:
    """``(end element, relationship)`` of each end of the entity type ``type_name`` that holds the atoms of a
    relationship (the inverse end of one of its roles), among ``relationships`` when given."""
    entities = model["entities"]
    out = []
    for element in entities.get(type_name, {}).get("attributes", ()):
        target = element.get("target")
        relationship = entities.get(target) if target is not None else None
        if relationship is None or "roles" not in relationship or (relationships is not None
                                                                   and target not in relationships):
            continue
        if any(role.get("inverse") == element["name"] and role.get("target") for role in relationship["roles"]):
            out.append((element, target))
    return out


def added_atoms(model: Mapping, touched: Mapping, relationships) -> list:
    """``(relationship, atom, owner cell)`` of each atom of one of ``relationships`` that the commit adds (one not read
    from storage) at an end of the entities ``touched`` (handle -> the record the commit writes, converted), each atom
    once.  An end the commit did not change is the stored collection and holds no added atom."""
    out, seen = [], set()
    for handle, record in touched.items():
        type_name = getattr(type(record), "__type_name__", None)
        if not isinstance(type_name, str) or not is_atom(record):
            continue
        for element, relationship in atom_ends(model, type_name, relationships):
            if _stored(_stored_step(record, element.get("storage", element["name"]))):
                continue
            for atom in _end_atoms(record, element):
                if _stored(atom) or id(atom) in seen:
                    continue
                seen.add(id(atom))
                out.append((relationship, atom, handle.name))
    return out


def check_relationship_invariants(model: Mapping, touched: Mapping, reader) -> None:
    """At commit: every atom the commit adds at an end of the entities ``touched`` satisfies the enforced invariants of
    its relationship (:func:`check_atom`).  ``relate`` checked each against the catalog it saw; this covers an atom
    related before an install that adds an invariant in the same transaction, on the catalog the commit stores."""
    ruled = {name for name, entity in model["entities"].items() if "roles" in entity and enforced_invariants(entity)}
    if not ruled:
        return
    for relationship, atom, cell in added_atoms(model, touched, ruled):
        check_atom(model, relationship, atom, cell, reader)


def requires_error(model: Mapping, type_name: str, intent: Mapping, cell: str, record,
                   reader) -> ProtoConstraintError:
    """The error of the intent ``intent``'s ``requires`` found false (or MISSING) on ``record``, the current
    version of the entity in ``cell`` (spec section 9; F26): named ``<type>.<intent>.requires``, with the
    intent's meaning and the values of the paths the requires reads."""
    constraint = f"{type_name}.{intent['name']}.requires"
    meaning = intent.get("meaning")
    values = _values(intent["requires"]["ast"], record, reader)
    return refused(ProtoConstraintError(
        f"The intent {intent['name']!r} does not apply to {cell!r}: {constraint} is false on its current version"
        + (f" ({meaning})" if meaning else ""),
        constraint=constraint, meaning=meaning, entity=cell, values=values), "rule.requires", field=intent["name"])


# -- what an invariant reads ----------------------------------------------------------------------------------

def _declared(entity: Mapping, name: str):
    return next((e for e in list(entity.get("attributes", ())) + list(entity.get("roles", ())) if e["name"] == name),
                None)


def _operands(entity: Mapping, tree) -> set:
    """The stored keys of ``entity`` that ``tree`` reads: its :func:`~proto_db.semantic.expressions.dependencies`, a
    computed attribute among them replaced by the dependencies of its expression, for a tree
    :func:`unenforced_reason` accepts.  An element a migration moved (D78) is read under its current name, its
    aliases and its storage key: a record written before the migration holds an old key and one written after it
    the current one, so every key it may be stored under counts, and a change under any of them re-checks the
    invariant (a rename never lets a write skip it)."""
    names, seen, pending = set(), set(), list(dependencies(tree))
    if entity.get("validity") and _reads_period(tree):
        pending += [entity["validity"]["start"], entity["validity"]["end"]]     # valid_at reads them (D109)
    while pending:
        name = pending.pop()
        if name in seen:
            continue
        seen.add(name)
        element = next((e for e in list(entity.get("attributes", ())) + list(entity.get("roles", ()))
                        if e["name"] == name or name in e.get("aliases", ())), None)
        if element is not None and element.get("kind") == "computed" and "expression" in element:
            pending.extend(dependencies(element["expression"]["ast"]))
            if entity.get("validity") and _reads_period(element["expression"]["ast"]):
                pending += [entity["validity"]["start"], entity["validity"]["end"]]
        elif element is None:
            names.add(name)
        else:
            names.update((name, element["name"], *element.get("aliases", ()), element.get("storage", element["name"])))
    return names


def _reads_period(tree) -> bool:
    """Whether ``tree`` applies ``valid_at`` (D109) to its own record: outside the operands of an aggregate."""
    stack = [tree]
    while stack:
        node = stack.pop()
        if not isinstance(node, list) or not node or not isinstance(node[0], str) or node[0] in ("const", "attr"):
            continue
        if node[0] == "valid_at":
            return True
        if node[0] in ("sum", "count", "min", "max", "avg", "via", "root"):
            continue
        stack.extend(node[1:])
    return False


def _same(one, other) -> bool:
    """Whether two stored values are the same, conservatively: the same object, or equal plain values (exact
    tokens); records and collections other than the same object count as changed."""
    if one is other:
        return True
    if is_atom(one) or is_atom(other) or isinstance(one, (List, Set)) or isinstance(other, (List, Set)):
        return False
    try:
        return exact_token(one, _no_atom) == exact_token(other, _no_atom)
    except (ProtoDBError, TypeError, ValueError):
        return False


def _no_atom(atom):
    raise ProtoValidationError("an atom is compared by identity")


def _changed(names, old, new) -> bool:
    return any(not _same(_stored_step(old, name), _stored_step(new, name)) for name in names)


def _unsupported(entity: Mapping, tree, seen: set):
    """What an enforced invariant's ``tree`` reads beyond its entity's own attributes (see "Which
    invariants this revision enforces"), described, or ``None``."""
    stack = [tree]
    while stack:
        node = stack.pop()
        op = node[0]
        if op == "const":
            continue
        if op == "attr":
            if len(node) > 2:
                return f"the path {'.'.join(node[1:])!r}, through a role, into another entity"
            element = _declared(entity, node[1])
            if element is not None and element.get("kind") == "computed":
                if "expression" not in element:
                    return f"the Python-only computed attribute {node[1]!r}"
                if node[1] not in seen:
                    seen.add(node[1])
                    stack.append(element["expression"]["ast"])
            continue
        if op == "count" and len(node) == 2 and isinstance(node[1], str):
            element = _declared(entity, node[1])
            if element is not None and "target" in element:
                continue
        if op in _COMBINING or op == "valid_at":     # valid_at reads the record's own period (D109)
            stack.extend(node[1:])
            continue
        return f"a {op!r} over other entities or roots"
    return None


def unenforced_reason(entity: Mapping, constraint: Mapping):
    """Why the invariant ``constraint`` of ``entity``, declared enforced, is not enforced in this revision (it
    reads beyond its entity's own attributes: see "Which invariants this revision enforces"), or ``None``
    when it is enforced (or declared ``enforced=False``)."""
    if constraint.get("enforced", True) is False:
        return None
    found = _unsupported(entity, constraint["expression"]["ast"], set())
    if found is not None:
        return (f"an enforced invariant reads only its entity's own attributes in this revision, and it reads "
                f"{found}, whose change would not check it again")
    if awaiting_audit(entity, constraint):
        return ("a structural invariant of a relationship that a catalog stored before relationship invariants were "
                "enforced holds is described, as its stored atoms were never checked against it (an upgrade never "
                "makes stored data stricter); a promotion (SemanticSession.promote) audits the stored atoms and "
                "enforces it")
    return None


def awaiting_audit(entity: Mapping, constraint: Mapping) -> bool:
    """Whether ``constraint``, a structural invariant of the relationship ``entity``, is not enforced on the atoms
    because no install or promotion of this revision marked it (``atoms_enforced``, Task 22c): a Module item a catalog
    stored before relationship invariants were enforced states it.  Described until a promotion audits the atoms."""
    return "roles" in entity and constraint.get("enforced", True) is not False and not constraint.get("atoms_enforced")


def check_enforceable(entities: Mapping) -> None:
    """Refuse an enforced invariant that reads beyond its entity's own attributes (see "Which invariants
    this revision enforces"), and an operational rule a commit checks (``warned``, ``audited``) that does
    (:func:`proto_db.semantic.rules.unchecked_reason`, D77): ``ProtoNotSupportedError`` naming the type, the
    constraint and what it reads.  The writer's refusal: called when a writer composes the modules it declares
    or installs, never when a stored catalog is verified for use.  What this revision reads as described is never
    refused, so a writer opens and extends a catalog it stored: a structural relationship invariant awaiting its audit
    (:func:`awaiting_audit`), and a relationship rule at a checked level (no commit checks the atoms of a
    relationship at a level; a promotion audits them and makes it structural)."""
    from .rules import unchecked_reason
    for type_name, entity in entities.items():
        for constraint in entity.get("constraints", ()):
            reason = unenforced_reason(entity, constraint)
            if reason is not None and not awaiting_audit(entity, constraint):
                raise ProtoNotSupportedError(
                    f"type {type_name!r}, constraint {constraint['name']!r}: {reason}; declare it enforced=False "
                    f"to publish it for agents only")
            reason = unchecked_reason(entity, constraint)
            if reason is not None and not atoms_in_ends(entity):
                raise ProtoNotSupportedError(
                    f"type {type_name!r}, constraint {constraint['name']!r}: {reason}; declare it at the level "
                    f"'described'")


# -- the error and its message --------------------------------------------------------------------------------

def _paths(tree) -> list:
    """The attribute paths ``tree`` reads from its element, in reading order, each once."""
    out, stack = [], [tree]
    while stack:
        node = stack.pop()
        if not isinstance(node, list) or not node:
            continue
        if node[0] == "attr":
            path = ".".join(node[1:])
            if path not in out:
                out.append(path)
        elif node[0] not in ("const", "root", "cell", "self", "via", "sum", "count"):
            stack.extend(reversed(node[1:]))
    return out


def _scalar(value) -> bool:
    return value is MISSING or not (isinstance(value, (MutableObject, List, Set, dict, list, tuple)) or is_atom(value))


def _values(tree, record, reader) -> dict:
    """The values of the attribute paths ``tree`` reads on ``record`` (scalars and MISSING; a role's handle or
    collection is left out)."""
    out = {}
    for path in _paths(tree):
        value = evaluate(["attr", *path.split(".")], record, reader=reader)
        if _scalar(value):
            out[path] = value
    return out


def _missing_name(tree, record, reader) -> str:
    """The name a MISSING operand ``tree`` renders with: the first attribute path it reads that is MISSING on
    ``record``, else the first path it reads (``value`` when it reads none)."""
    paths = _paths(tree)
    for path in paths:
        if evaluate(["attr", *path.split(".")], record, reader=reader) is MISSING:
            return path
    return paths[0] if paths else "value"


def _short(type_name: str) -> str:
    return type_name.rsplit(".", 1)[-1].lower()


def _short_names(model: Mapping, type_name: str) -> list:
    """The lower-case short names of ``type_name`` and of its supertypes, nearest first."""
    out, queue = [], [type_name]
    while queue:
        name = queue.pop(0)
        short = _short(name)
        if short not in out:
            out.append(short)
        queue.extend(model["entities"].get(name, {}).get("supertypes", ()))
    return out


def _key_text(model: Mapping, record, cell: str | None, reader, depth: int) -> str:
    """The entity's key, rendered (see "Message placeholders")."""
    type_name = getattr(type(record), "__type_name__", None)
    entity = model["entities"].get(type_name, {}) if isinstance(type_name, str) else {}
    key = entity.get("key")
    if not key or depth >= _KEY_DEPTH:
        return cell if cell is not None else str(type_name)
    return ", ".join(_text(model, evaluate(["attr", name], record, reader=reader), name, reader, depth + 1)
                     for name in key)


def _text(model: Mapping, value, name: str, reader, depth: int = 0) -> str:
    """A value as a message renders it (see "Message placeholders")."""
    if value is MISSING:
        return f"<missing {name}>"
    if value is None:
        return "nil"
    if value is True or value is False:
        return "true" if value else "false"
    if isinstance(value, Decimal):
        return format(value, "f") if value.is_finite() else str(value)
    if isinstance(value, (datetime.date, datetime.time)):
        return value.isoformat()
    if isinstance(value, MutableObject) or (isinstance(value, dict) and value.keys() == {"entity", "version"}):
        cell = value.name if isinstance(value, MutableObject) else getattr(value["entity"], "name", None)
        try:
            target = reader.follow(value)
        except ProtoDBError:            # the message only: a target that cannot be read is named by its cell
            target = MISSING
        if target is MISSING:
            return cell if cell is not None else f"<missing {name}>"
        return _key_text(model, target, cell, reader, depth)
    if is_atom(value):
        return _key_text(model, value, None, reader, depth)
    if isinstance(value, (List, Set, list, tuple, dict)):
        return describe_operand(value)
    return str(value)


def _violation(model: Mapping, type_name: str, constraint: Mapping, cell: str, record,
               reader) -> ProtoConstraintError:
    tree = constraint["expression"]["ast"]
    values = _values(tree, record, reader)
    text = constraint.get("message") or (f"The invariant {constraint['name']} of {type_name} does not hold on "
                                         f"{{entity}}")
    rendered: dict = {}
    key = [None]

    def entity_key() -> str:
        if key[0] is None:
            key[0] = _key_text(model, record, cell, reader, 0)
        return key[0]
    for short in _short_names(model, type_name):
        rendered[short] = entity_key
    rendered["entity"] = entity_key
    if tree[0] in _ORDERING:
        left_tree, right_tree = tree[1], tree[2]
        left = evaluate(left_tree, record, reader=reader)
        right = evaluate(right_tree, record, reader=reader)
        rendered["left"] = lambda: _text(model, left, _missing_name(left_tree, record, reader), reader)
        rendered["right"] = lambda: _text(model, right, _missing_name(right_tree, record, reader), reader)

        def excess() -> str:
            if left is MISSING:
                return f"<missing {_missing_name(left_tree, record, reader)}>"
            if right is MISSING:
                return f"<missing {_missing_name(right_tree, record, reader)}>"
            try:
                return _text(model, _arithmetic("-", left, right), "excess", reader)
            except ProtoValidationError:
                return "<undefined excess>"
        rendered["excess"] = excess
    entity = model["entities"][type_name]
    names = {e["name"] for e in list(entity.get("attributes", ())) + list(entity.get("roles", ()))}

    def lookup(field: str):
        if field in rendered:
            return rendered[field]()
        if field in names:
            return _text(model, evaluate(["attr", field], record, reader=reader), field, reader)
        return None
    return refused(ProtoConstraintError(_render(text, lookup), constraint=constraint["name"],
                                meaning=constraint.get("meaning"), entity=cell, values=values),
                   "rule.invariant", hint=constraint.get("hint"))


def _render(text: str, lookup) -> str:
    """``text`` with each ``{placeholder}`` that ``lookup`` knows rendered; any other is left as written, and
    a message that is not a valid format string is left whole."""
    try:
        parts = list(string.Formatter().parse(text))
    except ValueError:
        return text
    out = []
    for literal, field, spec, conversion in parts:
        out.append(literal)
        if field is None:
            continue
        found = lookup(field)
        if found is None:
            written = field + (f"!{conversion}" if conversion else "") + (f":{spec}" if spec else "")
            out.append("{" + written + "}")
        else:
            out.append(found)
    return "".join(out)
