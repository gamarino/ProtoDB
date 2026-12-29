"""Scopes: who may see what (agent-ready work, step 1, W1a; decisions D115 to D117).

A caller sees the slices of the data that a key the collections already index separates.  Every check is a
set-membership test on one stored value, and every scoped extent is served from an index the engine already keeps.

The model, in four parts
    1. *Scope keys* (declared, model): a type's ``scope`` (:class:`~proto_db.semantic.descriptors.Scope`; composed by
       :mod:`proto_db.semantic.compose`, "Scopes").
    2. *Bindings* (data): a principal (``proto.Principal``, :mod:`proto_db.modules.proto`) holds, per dimension, the key
       values it is bound to.  A principal with no binding on a dimension is unrestricted on it.
    3. *Coarse access per role* (data): a role (``proto.Role``) lists the types it may read (each with its subtypes).
    4. *Sensitivity* (exists, unchanged).

The one rule
    A record is visible to a caller when its type is readable by one of the caller's roles, and, for every dimension
    the caller is bound on that the type declares, the record's own stored key value is in the caller's binding.  A
    record whose key is absent (or nil) is hidden, unless the type declares ``absent="shared"``.  A type declared
    ``through`` a role asks the same of the parent the role designates; a type declared ``shared`` is read by every
    caller, whatever its roles list (D121: "a type every caller may read").
    A type that declares no scope is not readable by a scoped caller (deny by default, for scoped callers only), and
    the system module's types (``proto.*``) are never readable through a scoped session.  Today's declarations and
    today's bindings govern every read, ``as_of`` included; the value tested is the record's own value in the version
    read.  Nothing else is evaluated.

Where it is applied (:func:`reading_scope`, :func:`in_scope`)
    While a scoped session reads, the rule is an implicit conjunct at every step of a query: the members of an extent,
    of each role a ``via`` crosses (:meth:`proto_db.semantic.entities.Operations._reached`), of the ``via`` and the
    aggregates of an expression, and the target each path step follows; a target out of scope reads as absent.  A
    maintained aggregate is computed by the scoped query, never read as stored (the stored figure counts every slice).
    ``get``, navigation and the notes of an entity read a record out of scope as absent, the same answer as a missing
    one.  What a scoped read answers besides its rows is computed inside the slice too (D118): a plan's ``explain``
    keeps no count or estimate of a stored collection, the check of the members a query reaches sees only those in
    scope (so a refusal never says that a hidden member exists), the statements leave out the rule exceptions that
    name a hidden record and their chains, ``check_answerable`` matches the vocabulary of the types the caller may
    read, and a ``list_entities`` page is served as the scoped extents are.

How an extent is served (:meth:`ScopeView.served`)
    A scoped extent is served from an index, so its cost does not grow with the slices the caller cannot see:

    - a role key, by the role's inverse end on each bound target (the orders of each company the caller is bound to);
    - an attribute key, by the **scope index**: one marker cell per record and key, named
      ``~scope#<dimension>#<digest of the value>#<cell name>`` and holding the record's handle, written by every
      semantic write of a record of a type that declares the key (:func:`markers`), so the records of one value are a
      range of the ordered names of the cells (through a transaction, a range read with its own precondition, D120);
    - a caller not bound on any dimension the type declares, a ``shared`` type and a ``through`` type, by the scan of
      the extent, with the rule as a membership test on each record.

    ``explain`` says which (``"scope"``).

How a ``via`` over a many end is served (D150; :meth:`ScopeView.end_slice`)
    A navigation from one record across a ``many`` end that spans slices (a shared customer's orders, a maintained
    aggregate over them) reads only the caller's slice of the end, from the **per-end scope index**: per holder record,
    end and dimension of the members' scope, one bucket cell per key value, named
    ``~scope-end#<holder cell>#<end>#<dimension>#<digest of the value>`` and holding a collection of the same kind as
    the end with the members of that value (:func:`end_bucket_name`).  A semantic write that changes the end, or a
    member's key (its own, or the parent's its ``through`` chain reaches), moves the member between buckets in the
    same transaction; the commit keeps it as it keeps the scope index (:func:`keep_end_index`).  An end that cannot be
    served so (no inverse, a mixed scope among the member's subtypes, an ordered end the caller reads through more
    than one bucket) is read whole, with the rule as a membership test on each member, as before.  An end whose
    members' key is the end's own inverse (a salesperson's deals) needs no bucket: it is read whole when the holder
    is in the caller's binding and as empty otherwise (:func:`owned_ends`).  ``explain`` says ``"end_index"`` with
    the end, the dimension and the key (``"holder"`` for an owned end).

The enforcement boundary
    The rule holds in a session opened with a principal (``semantic(tr, principal=...)``) and in the agent interface
    that opens one.  Code that opens the storage, or an unscoped session, is trusted and sees everything; nothing is
    refused at commit, and a scope adds no rule to it (E2).

The index keeps itself (D119; :func:`keep_index`)
    The commit of an install that changes the attribute keys builds the index over every stored record and logs, per
    key, how many records have no value (they are hidden from a caller bound on the dimension).  The commit of a
    transaction that wrote cells outside a semantic operation makes their markers match their records
    (:func:`heal_index`).  So no step depends on somebody who knew to run :func:`rebuild_scope_index`; it stays for
    a database whose cells were written by code that opens the storage, which nothing polices.

Principals and credentials
    :func:`resolve_principal` reads a principal's record, its roles and its bindings; :func:`issue_credential` stores a
    new credential (an identifier, the digest of a random secret, an optional expiry) and returns the secret once;
    :func:`authenticate` maps a presented identifier and secret to an :class:`Authenticated` principal, with one refusal
    for an unknown identifier, a wrong secret and an expired credential alike.
"""
from __future__ import annotations

import bisect
import contextlib
import contextvars
import datetime
import hashlib
import hmac
import logging
import secrets
from collections.abc import Mapping
from typing import NamedTuple

import msgpack

from ..core.codec import encode_value
from ..core.dbobject import DBObject
from ..errors import ProtoNotSupportedError, ProtoValidationError
from ..indexing.keyspec import _step as _stored_step
from ..refusals import refused
from ..values import MISSING, MutableObject, is_atom, is_orderable, order_key

__all__ = ["owned_ends", "SYSTEM_PREFIX", "PRINCIPAL_TYPE", "ROLE_TYPE", "CREDENTIAL_TYPE", "MARKER_PREFIX",
           "WITHHELD_SENSITIVITIES", "Authenticated", "Principal", "ScopeView", "ScopedMembers", "resolve_principal",
           "create_role", "create_principal", "issue_credential", "authenticate", "reading_scope", "in_scope",
           "scope_active", "markers", "marker_name", "rebuild_scope_index", "heal_index", "keep_index", "is_system_type",
           "END_PREFIX", "EMPTY", "EndPlan", "end_plans", "end_bucket_name", "rebuild_end_index", "heal_end_index",
           "keep_end_index"]

_LOG = logging.getLogger(__name__)

#: The namespace of the system module ``proto``: its types are never readable through a scoped session.
SYSTEM_PREFIX = "proto."
PRINCIPAL_TYPE, ROLE_TYPE, CREDENTIAL_TYPE = "proto.Principal", "proto.Role", "proto.Credential"
#: The prefix of the scope index's marker cells (see the module docstring).
MARKER_PREFIX = "~scope#"
#: The sensitivities no agent is served (the agent interface's, spec section 11): what ``whoami`` reports withheld.
WITHHELD_SENSITIVITIES = ("personal", "secret")


def is_system_type(type_name) -> bool:
    """Whether ``type_name`` is a type of the system module (``proto.*``)."""
    return isinstance(type_name, str) and type_name.startswith(SYSTEM_PREFIX)


def _refuse(code: str, message: str, **marks) -> ProtoValidationError:
    return refused(ProtoValidationError(message), code, **marks)


# -- binding values and the scope index ------------------------------------------------------------------------------

def _no_child(atom):
    raise ProtoValidationError("A scope key value is a scalar (a str, a number, a date), not a record")


def binding_key(value):
    """What a binding value and a record's key value are compared by: a cell handle (or a version-bound reference) by
    its cell name, any other value by its order key (the equality of stored values, D28)."""
    if isinstance(value, MutableObject):
        return ("cell", value.name)
    if isinstance(value, Mapping) and isinstance(value.get("entity"), MutableObject):
        return ("cell", value["entity"].name)
    return ("value", order_key(value))


def _bindable(value) -> bool:
    """Whether :func:`binding_key` accepts ``value``: a cell handle, a version-bound reference or an orderable value."""
    if isinstance(value, Mapping):
        return isinstance(value.get("entity"), MutableObject)
    return isinstance(value, MutableObject) or is_orderable(value)


def marker_digest(value) -> str:
    """The digest of an attribute key ``value`` in a marker's name: the first 32 hexadecimal digits of the SHA-256 of
    the value's canonical encoding (MessagePack of its wire form, as an attribute value is encoded), so another
    implementation computes the same name."""
    return hashlib.sha256(msgpack.packb(encode_value(value, _no_child), use_bin_type=True)).hexdigest()[:32]


def marker_name(dimension: str, value, cell: str) -> str:
    """The name of the marker cell of the record in ``cell`` whose key on ``dimension`` holds ``value``."""
    return f"{MARKER_PREFIX}{dimension}#{marker_digest(value)}#{cell}"


def _marker_range(dimension: str, value, type_prefix: str) -> str:
    return f"{MARKER_PREFIX}{dimension}#{marker_digest(value)}#{type_prefix}#"


def attribute_keys(entity: Mapping) -> dict:
    """``{dimension: field name}`` of the attribute keys of the composed type ``entity`` (its role keys excluded)."""
    keys = (entity.get("scope") or {}).get("keys")
    if not keys:
        return {}
    roles = {e["name"] for e in entity.get("attributes", []) + entity.get("roles", []) if "target" in e}
    return {dimension: name for dimension, name in keys.items() if name not in roles}


def markers(model: Mapping, record, cell: str) -> frozenset:
    """The names of the marker cells the record ``record`` in ``cell`` has in the scope index: one per attribute key of
    its type whose stored value is present and not nil (none for a type without attribute keys)."""
    entity = model["entities"].get(getattr(type(record), "__type_name__", None))
    if entity is None or not entity.get("scope"):
        return frozenset()
    out = set()
    for dimension, name in attribute_keys(entity).items():
        value = _stored_step(record, name)
        if value is not MISSING and value is not None:
            try:
                out.add(marker_name(dimension, value, cell))
            except ProtoValidationError:
                pass                        # a value the key cannot index: the record is in no marker range
    return frozenset(out)


def write_markers(store, model: Mapping, cell: str, old, new) -> None:
    """Move the markers of the record in ``cell`` from what ``old`` has to what ``new`` has (either ``None``), in the
    transaction ``store``: a creation writes them, a change of a key moves them, a removal removes them."""
    before = frozenset() if old is None else markers(model, old, cell)
    after = frozenset() if new is None else markers(model, new, cell)
    if before == after:
        return
    handle = MutableObject(cell)
    for name in sorted(before - after):
        if store.get_mutable(name) is not None:
            store.remove_mutable(name)
    for name in sorted(after - before):
        if store.get_mutable(name) is None:
            store.new_mutable(name, handle)


def rebuild_scope_index(tr, model: Mapping, *, report: dict | None = None) -> int:
    """Write in the transaction ``tr`` every marker the scope index lacks, and remove every marker no record has, for
    the records of the types of ``model`` (the session's verified catalog) that declare attribute keys.  The commit of
    an install that changes the attribute keys runs it (:func:`keep_index`, D119), so nobody needs to; it stays public
    for a database whose cells were written by code that opens the storage, which nothing polices.  Returns the number
    of marker cells written or removed.  With ``report`` (a dict), the audit of the keys (D119): it gains, per type
    with stored records and per dimension, ``{"records", "absent", "first"}``, the records read, those with no value
    for the key (hidden from every caller bound on the dimension, unless the type declares ``absent="shared"``) and
    the first of them in name order (``None``: none)."""
    from .migrations import _family, family_cells
    names = tr.mutable_names()
    wanted: set = set()
    for type_name, entity in model["entities"].items():
        keys = attribute_keys(entity)
        if not keys:
            continue
        prefixes, kinds = _family(model, type_name)
        for name in family_cells(names, prefixes):
            record = tr.get_mutable(name)
            if record is None or getattr(type(record), "__type_name__", None) != type_name:
                continue                    # each record once, under its own type
            found = markers(model, record, name)
            wanted |= found
            if report is not None:
                for dimension, key in keys.items():
                    entry = report.setdefault(type_name, {}).setdefault(
                        dimension, {"key": key, "records": 0, "absent": 0, "first": None})
                    entry["records"] += 1
                    value = _stored_step(record, key)
                    if value is MISSING or value is None:
                        entry["absent"] += 1
                        entry["first"] = entry["first"] or name
    present = {name for name in names if name.startswith(MARKER_PREFIX)}
    changed = 0
    for name in sorted(present - wanted):
        tr.remove_mutable(name)
        changed += 1
    for name in sorted(wanted - present):
        tr.new_mutable(name, MutableObject(_marker_cell(name)))
        changed += 1
    return changed


def _marker_cell(name: str) -> str:
    """The cell name a marker's name ends with (``~scope#<dimension>#<digest>#<cell name>``)."""
    return name[len(MARKER_PREFIX):].split("#", 2)[2]


def _keyed(model) -> dict:
    """``{type name: {dimension: field name}}`` of the types of ``model`` that declare attribute keys."""
    if not model:
        return {}
    return {name: keys for name, keys in ((name, attribute_keys(entity)) for name, entity in model["entities"].items())
            if keys}


def heal_index(tr, model: Mapping, names) -> int:
    """Make the markers of every cell of ``names`` (cells written outside a semantic operation) match its record in
    the transaction ``tr``: a record cell gets the markers its record has and loses those its base record had and it
    has not; a marker cell is kept only when the record it names has it.  Returns the number of cells written or
    removed (D119)."""
    changed = 0
    for name in names:
        if name.startswith(MARKER_PREFIX):
            cell = _marker_cell(name)
            record = tr.get_mutable(cell)
            wanted = {name} if record is not None and name in markers(model, record, cell) else set()
            stale = {name} - wanted
        else:
            record, base = tr.get_mutable(name), tr.snapshot_mutable(name)
            wanted = set() if record is None else markers(model, record, name)
            stale = (set() if base is None else markers(model, base, name)) - wanted
        for marker in sorted(stale):
            if tr.get_mutable(marker) is not None:
                tr.remove_mutable(marker)
                changed += 1
        for marker in sorted(wanted):
            if tr.get_mutable(marker) is None:
                tr.new_mutable(marker, MutableObject(_marker_cell(marker)))
                changed += 1
    return changed


def keep_index(tr, raw, *, installing: bool) -> None:
    """What the commit of the transaction ``tr`` does to keep the scope index (D119; ``Transaction._keep_scope_index``):
    when it installs modules whose catalog changes the attribute keys of a type, :func:`rebuild_scope_index` over
    every stored record, with the audit of the keys logged as a warning for each key some record has no value for;
    else :func:`heal_index` over ``raw``, the cells it wrote outside a semantic operation.  Nothing when the catalog
    declares no attribute key.  Then the per-end scope index, likewise (:func:`keep_end_index`, D150)."""
    from . import semantic
    from .store import read_stored
    try:
        model = semantic(tr)._verified()
    except ProtoNotSupportedError:
        return                              # no semantic catalog to read: no scope is declared
    keyed = _keyed(model)
    if installing and keyed != _keyed(read_stored(tr._objects)[0]):
        _rebuild_audited(tr, model)
    elif keyed and raw:
        heal_index(tr, model, raw)
    keep_end_index(tr, model, raw, installing=installing)


def _rebuild_audited(tr, model) -> None:
    """The rebuild of the scope index an install that changes the attribute keys runs, with its audit logged."""
    report: dict = {}
    rebuild_scope_index(tr, model, report=report)
    for type_name, dimensions in sorted(report.items()):
        for dimension, entry in sorted(dimensions.items()):
            if entry["absent"]:
                _LOG.warning("The scope key %r of %s (dimension %r): %d of %d stored records have no value, so "
                             "a caller bound on %r does not read them (first: %s); give them a value, or declare "
                             "absent='shared'", entry["key"], type_name, dimension, entry["absent"],
                             entry["records"], dimension, entry["first"])


# -- the per-end scope index (D150) -----------------------------------------------------------------------------------

#: The prefix of the per-end scope index's bucket cells (see :func:`end_bucket_name`).
END_PREFIX = "~scope-end#"
#: A scope key a member cannot be filed by: a parent of its ``through`` chain is absent, or the value is not bindable.
_UNFILED = object()


class EndPlan(NamedTuple):
    """How the per-end scope index files the members of the ``many`` end ``end`` of ``owner`` (D150).

    ``member_type`` and ``kinds`` are the end's target and its subtypes, ``inverse`` the member's role whose value is
    the holder (so a member whose key changes finds the holders it is filed in), ``dims`` ``{dimension: path}``, the
    path from a member to its stored key value (its own key, or, for a ``through`` type, the roles to the parent whose
    key governs, then that key), ``absent_shared`` whether a member with no key value is read by every caller
    (``absent="shared"``), ``chain`` the ``(type, role)`` steps of the ``through`` roles crossed and ``keyed`` the type
    whose keys govern (the member type itself, or the last parent of the chain)."""
    owner: str
    end: str
    member_type: str
    kinds: frozenset
    inverse: str
    ordered: bool
    dims: tuple             # ((dimension, path tuple), ...), in dimension order
    absent_shared: bool
    chain: tuple
    keyed: str


def end_bucket_name(holder: str, end: str, dimension: str, value) -> str:
    """The name of the bucket cell of the per-end scope index (D150) that holds the members of the end ``end`` of the
    record in the cell ``holder`` whose key on ``dimension`` is ``value``: ``~scope-end#<holder cell>#<end>#<dimension>#``
    followed by the 32 hexadecimal digits of :func:`marker_digest` of the value (a cell handle, or a version-bound
    reference, by the handle of its cell; an absent value as nil)."""
    return f"{END_PREFIX}{holder}#{end}#{dimension}#{marker_digest(_end_value(value))}"


def _end_value(value):
    """A key value as the per-end index files it: a cell handle (a version-bound reference by its cell's handle), nil
    for an absent value, any other value as stored."""
    if value is MISSING or value is None:
        return None
    if isinstance(value, MutableObject):
        return MutableObject(value.name)
    if isinstance(value, Mapping) and isinstance(value.get("entity"), MutableObject):
        return MutableObject(value["entity"].name)
    return value


def _end_prefix(holder: str, end: str) -> str:
    return f"{END_PREFIX}{holder}#{end}#"


def parse_end_bucket(name: str):
    """``(holder cell, end, dimension, digest)`` of a bucket cell's name, or ``None`` for another name."""
    if not name.startswith(END_PREFIX):
        return None
    parts = name[len(END_PREFIX):].rsplit("#", 3)
    return tuple(parts) if len(parts) == 4 and all(parts) else None


_PLANS: dict = {}


def end_plans(model: Mapping) -> dict:
    """``{(owner type, end): EndPlan}``: the ``many`` ends of ``model`` whose members the per-end scope index files
    (D150), memoized per catalog.  An end is filed when its members' type declares scope keys, directly or through a
    chain of ``through`` parents, every one of its subtypes declares the same scope, the end has an inverse (the role
    of the member that names the holder) bound by identity, and every ``through`` role crossed has an inverse (where a
    parent finds the members whose key it governs).  An end whose members belong to the holder itself (their
    ``through`` role is the end's inverse) holds no other slice, and a ``shared`` member type no hidden member: neither
    is filed.  A catalog that declares no scope has none, so nothing is written (S5)."""
    if not model:
        return {}
    return _plans_of(model)[0]


def owned_ends(model: Mapping) -> dict:
    """``{(owner type, end): (member kinds, dimensions)}``: the ``many`` ends of ``model`` whose members a scope key
    puts in the holder's own slice on ``dimensions`` (the key is the end's inverse: every one of a salesperson's deals
    has that salesperson as owner).  On such a dimension the caller's slice of the end is the whole end when the
    holder is in its binding and nothing otherwise, so a scoped read needs no bucket (D150)."""
    if not model:
        return {}
    return _plans_of(model)[1]


def _plans_of(model: Mapping) -> tuple:
    memo = _PLANS.get(id(model))
    if memo is not None and memo[0] is model:
        return memo[1]
    found = _compute_end_plans(model)
    if len(_PLANS) > 64:
        _PLANS.clear()
    _PLANS[id(model)] = (model, found)
    return found


def _elements_of(entity: Mapping) -> dict:
    return {e["name"]: e for e in entity.get("attributes", []) + entity.get("roles", []) if not e.get("retired")}


def _compute_end_plans(model: Mapping) -> dict:
    from .compose import subtypes
    entities = model["entities"]
    if not any(entity.get("scope") for entity in entities.values()):
        return {}, {}
    plans, owned = {}, {}
    for owner, entity in sorted(entities.items()):
        if entity.get("retired"):
            continue
        for end, element in sorted(_elements_of(entity).items()):
            if "target" not in element or element.get("cardinality") in ("one", "0..1"):
                continue
            inverse = element.get("inverse")
            target = element["target"]
            if not inverse or target not in entities or element.get("binding", "identity") != "identity":
                continue
            plan = _end_plan(model, owner, end, element, inverse, subtypes)
            if plan is not None:
                plans[(owner, end)] = plan
            mine = _owned_end(model, element, inverse, subtypes)
            if mine is not None:
                owned[(owner, end)] = mine
    return plans, owned


def _owned_end(model, element, inverse, subtypes):
    """``(member kinds, dimensions)`` when a key of the members' own scope is the end's inverse, else ``None``."""
    entities = model["entities"]
    kinds = frozenset(k for k in subtypes(model, element["target"]) if k in entities and not entities[k].get("retired"))
    if not kinds or len({repr(entities[k].get("scope")) for k in kinds}) != 1:
        return None
    scope = entities[element["target"]].get("scope") or {}
    if scope.get("shared") or scope.get("through") is not None:
        return None
    dims = tuple(sorted(dimension for dimension, name in (scope.get("keys") or {}).items() if name == inverse))
    return (kinds, dims) if dims else None


def _end_plan(model, owner, end, element, inverse, subtypes):
    entities = model["entities"]
    target = element["target"]
    kinds = frozenset(k for k in subtypes(model, target) if k in entities and not entities[k].get("retired"))
    if not kinds or len({repr(entities[k].get("scope")) for k in kinds}) != 1:
        return None
    scope = entities[target].get("scope")
    member_inverse = _elements_of(entities[target]).get(inverse)
    if scope is None or scope.get("shared") or member_inverse is None or "target" not in member_inverse:
        return None
    path, chain, current, seen = [], [], target, set()
    while scope is not None and scope.get("through") is not None:
        role = scope["through"]
        if not path and role == inverse:
            return None                     # every member is in the holder's own slice
        step = _elements_of(entities[current]).get(role)
        if step is None or "target" not in step or not step.get("inverse") or current in seen:
            return None
        seen.add(current)
        path.append(role)
        chain.append((current, role))
        current = step["target"]
        if current not in entities:
            return None
        parents = [k for k in subtypes(model, current) if k in entities]
        if len({repr(entities[k].get("scope")) for k in parents}) != 1:
            return None
        scope = entities[current].get("scope")
    if scope is None or scope.get("shared") or not scope.get("keys"):
        return None
    # A dimension whose key is the end's own inverse needs no bucket: the end is served whole or empty (owned_ends).
    dims = tuple((dimension, tuple(path) + (name,)) for dimension, name in sorted(scope["keys"].items())
                 if path or name != inverse)
    if not dims:
        return None
    return EndPlan(owner, end, target, kinds, inverse, bool(element.get("ordered")), dims,
                   scope.get("absent") == "shared", tuple(chain), current)


def end_plan_signature(model) -> tuple:
    """What the stored per-end index depends on in a catalog: its plans and the storage of each filed end (ordered,
    maintained key, indexes).  An install that changes it rebuilds the index (:func:`keep_end_index`)."""
    if not model:
        return ()
    out = []
    for key, plan in sorted(end_plans(model).items()):
        element = _elements_of(model["entities"][plan.owner]).get(plan.end, {})
        inverse = _elements_of(model["entities"][plan.member_type]).get(plan.inverse, {})
        out.append((key, plan.dims, plan.absent_shared, plan.ordered, plan.inverse, plan.chain, plan.keyed,
                    tuple(element.get("index_by", ())), tuple(inverse.get("index_by", ()))))
    return tuple(out)


def _follow_cell(read, value):
    """The record a stored role value designates through ``read`` (a cell name to its record), or ``None``."""
    if isinstance(value, MutableObject):
        return read(value.name)
    if isinstance(value, Mapping) and isinstance(value.get("entity"), MutableObject):
        return value.get("version")
    return None


def end_keys(plan: EndPlan, record, read, *, before: Mapping | None = None) -> dict:
    """``{dimension: key value}`` the per-end index files the member ``record`` by under ``plan`` (:data:`_UNFILED`
    for a dimension it cannot be filed on: a parent of its chain is absent, or its value is no scalar or handle).
    ``read`` maps a cell name to its record; ``before`` maps cell names to the records that stand for them (a key as
    it was before a change)."""
    def follow(value):
        if before is not None:
            handle = value if isinstance(value, MutableObject) else value.get("entity") \
                if isinstance(value, Mapping) else None
            if isinstance(handle, MutableObject) and handle.name in before:
                return before[handle.name]
        return _follow_cell(read, value)
    out = {}
    for dimension, path in plan.dims:
        current = record
        for step in path[:-1]:
            current = follow(_stored_step(current, step))
            if current is None:
                break
        if current is None:
            out[dimension] = _UNFILED
            continue
        value = _end_value(_stored_step(current, path[-1]))
        if value is not None and not _bindable(value):
            out[dimension] = _UNFILED
            continue
        try:
            marker_digest(value)
        except ProtoValidationError:
            out[dimension] = _UNFILED
            continue
        out[dimension] = value
    return out


def plans_for_member(model, type_name) -> list:
    """The plans of ``model`` whose members may be of ``type_name``."""
    return [plan for plan in end_plans(model).values() if type_name in plan.kinds]


def plans_for_owner(model, type_name) -> list:
    """The plans of the ends of ``type_name``."""
    return [plan for (owner, _), plan in sorted(end_plans(model).items()) if owner == type_name]


def through_children(model, type_name) -> list:
    """``[(child type, through role, inverse end on type_name)]``: the types whose scope is ``through`` a role to
    ``type_name`` (or a supertype) and that a plan crosses, so that a change of ``type_name``'s key moves the members
    filed by it."""
    from .compose import linearization
    if type_name not in model["entities"]:
        return []
    supertypes = set(linearization(model, type_name))
    out = set()
    for plan in end_plans(model).values():
        for child, role in plan.chain:
            step = _elements_of(model["entities"][child]).get(role)
            if step is not None and step.get("target") in supertypes:
                out.add((child, role, step["inverse"]))
    return sorted(out)


def holder_handles(value) -> list:
    """The cell handles a member's stored role value names: a handle, a version-bound reference's cell, or the members
    of a collection (a many-to-many inverse), in name order."""
    from .expressions import unwrap_entry
    if value is MISSING or value is None:
        return []
    if isinstance(value, MutableObject):
        return [value]
    if isinstance(value, Mapping):
        return [value["entity"]] if isinstance(value.get("entity"), MutableObject) else []
    if hasattr(value, "elements"):
        out = []
        for element in value.elements():
            out.extend(holder_handles(unwrap_entry(element)))
        return sorted(out, key=lambda h: h.name)
    return []


def _elements_in(collection):
    if collection is MISSING or collection is None or not hasattr(collection, "elements"):
        return []
    return list(collection.elements())


def wanted_buckets(model, plan: EndPlan, holder: str, collection, read) -> dict:
    """``{bucket cell name: [elements in the end's order]}`` that the index holds for the end ``plan`` of the record in
    the cell ``holder`` whose stored collection is ``collection``."""
    from .expressions import unwrap_entry
    out: dict = {}
    for element in _elements_in(collection):
        raw = unwrap_entry(element)
        member = read(raw.name) if isinstance(raw, MutableObject) else _follow_cell(read, raw) \
            if isinstance(raw, Mapping) else raw
        if member is None:
            continue
        for dimension, value in end_keys(plan, member, read).items():
            if value is not _UNFILED:
                out.setdefault(end_bucket_name(holder, plan.end, dimension, value), []).append(element)
    return out


def _element_identity(element):
    """What makes two stored elements of an end one element: the member's identity, and an entry's key."""
    from .expressions import _identity, unwrap_entry
    member = unwrap_entry(element)
    key = element._own.get("key", MISSING) if member is not element else MISSING
    try:
        return _identity(member), order_key(key) if key is not MISSING else None
    except ProtoValidationError:
        return id(element), None


def _same_elements(bucket, elements) -> bool:
    if bucket is None or not hasattr(bucket, "elements"):
        return False
    stored = list(bucket.elements())
    return len(stored) == len(elements) and all(
        a is b or _element_identity(a) == _element_identity(b) for a, b in zip(stored, elements))


def rebuild_end(tr, model, plan: EndPlan, holder: str, record, new_collection) -> int:
    """Make the bucket cells of the end ``plan`` of the record ``record`` in the cell ``holder`` match its stored
    collection, in the transaction ``tr`` (``record`` ``None``: the holder is gone, its buckets are removed).
    ``new_collection(plan)`` gives an empty collection of the end's kind and indexes.  Returns the cells written or
    removed."""
    read = tr.get_mutable
    wanted = {} if record is None else wanted_buckets(model, plan, holder, _stored_step(record, plan.end), read)
    present = list(_names_from(tr, _end_prefix(holder, plan.end)))
    changed = 0
    for name in present:
        parsed = parse_end_bucket(name)
        if parsed is None or parsed[0] != holder or parsed[1] != plan.end:
            continue                        # another holder whose name extends this one's
        if name not in wanted:
            tr.remove_mutable(name)
            changed += 1
    for name, elements in sorted(wanted.items()):
        if _same_elements(tr.get_mutable(name), elements):
            continue
        bucket = new_collection(plan)
        for element in elements:
            bucket = bucket.append_last(element) if plan.ordered else bucket.add(element)
        if tr.get_mutable(name) is None:
            tr.new_mutable(name, bucket)
        else:
            tr.set_mutable(name, bucket)
        changed += 1
    return changed


def _collection_maker(tr, model):
    """``new_collection(plan)``: an empty collection of the kind of the end ``plan`` with the end's indexes, as the
    operations create the end itself."""
    from .entities import Schema

    schema = Schema(model)

    def make(plan):
        from ..indexing.range import RangeIndex
        info = schema.end_index(plan.owner, plan.end)
        collection = tr.new_list() if info.ordered else tr.new_set()
        for name, key in info.indexes:
            collection = collection.add_index(RangeIndex(name, key))
        return collection
    return make


def _holders_of(model, type_name, records, read) -> set:
    """``{(holder cell, owner plan)}``: the filed ends that hold a record of ``type_name`` among ``records`` (its
    versions before and after a write), and, through ``through`` roles, those that hold the members filed by it."""
    out, pending, seen = set(), [(type_name, records)], set()
    while pending:
        kind, versions = pending.pop()
        for plan in plans_for_member(model, kind):
            for version in versions:
                for handle in holder_handles(_stored_step(version, plan.inverse)):
                    holder = read(handle.name)
                    holder_type = getattr(type(holder), "__type_name__", None)
                    found = end_plans(model).get((holder_type, plan.end))
                    if found is not None:
                        out.add((handle.name, found))
        for child, role, end in through_children(model, kind):
            from .expressions import unwrap_entry
            children = []
            for version in versions:
                for element in _elements_in(_stored_step(version, end)):
                    raw = unwrap_entry(element)
                    member = read(raw.name) if isinstance(raw, MutableObject) else raw
                    key = raw.name if isinstance(raw, MutableObject) else id(raw)
                    if member is not None and key not in seen:
                        seen.add(key)
                        children.append(member)
            if children:
                pending.append((child, children))
    return out


def heal_end_index(tr, model, names) -> int:
    """Make the per-end index match every holder a cell of ``names`` (written outside a semantic operation) affects:
    the cell itself as a holder, the holders of its record as a member (before and after the write), those of the
    members whose key it governs through ``through`` roles, and, for a bucket cell, its holder (D150)."""
    plans = end_plans(model)
    if not plans:
        return 0
    read = tr.get_mutable
    affected = set()
    for name in names:
        parsed = parse_end_bucket(name)
        if parsed is not None:
            holder = read(parsed[0])
            plan = plans.get((getattr(type(holder), "__type_name__", None), parsed[1]))
            if plan is not None:
                affected.add((parsed[0], plan))
            elif tr.get_mutable(name) is not None:
                tr.remove_mutable(name)             # a bucket of no filed end
            continue
        if name.startswith("~"):
            continue
        versions = [v for v in (read(name), tr.snapshot_mutable(name)) if v is not None]
        for version in versions:
            for plan in plans_for_owner(model, getattr(type(version), "__type_name__", None)):
                affected.add((name, plan))
            affected |= _holders_of(model, getattr(type(version), "__type_name__", None), [version], read)
    make = _collection_maker(tr, model)
    changed = 0
    for holder, plan in sorted(affected, key=lambda item: (item[0], item[1].end)):
        record = read(holder)
        if record is not None and getattr(type(record), "__type_name__", None) != plan.owner:
            plan = plans.get((getattr(type(record), "__type_name__", None), plan.end), plan)
        changed += rebuild_end(tr, model, plan, holder, record, make)
    return changed


def rebuild_end_index(tr, model: Mapping) -> int:
    """Write in the transaction ``tr`` the whole per-end scope index of ``model`` (D150): the buckets of every filed
    end of every stored holder, and remove every bucket no filed end has.  The commit of an install that changes what
    the index depends on runs it (:func:`keep_end_index`), so nobody needs to; it stays public for a database whose
    cells were written by code that opens the storage, which nothing polices.  Returns the cells written or removed."""
    from .migrations import _family, family_cells
    plans = end_plans(model)
    names = tr.mutable_names()
    make = _collection_maker(tr, model)
    changed, kept = 0, set()
    by_owner: dict = {}
    for plan in plans.values():
        by_owner.setdefault(plan.owner, []).append(plan)
    for owner, owned in sorted(by_owner.items()):
        prefixes, _ = _family(model, owner)
        for name in family_cells(names, prefixes):
            record = tr.get_mutable(name)
            if record is None or getattr(type(record), "__type_name__", None) != owner:
                continue
            for plan in owned:
                changed += rebuild_end(tr, model, plan, name, record, make)
                kept.add((name, plan.end))
    for name in [n for n in names if n.startswith(END_PREFIX)]:
        parsed = parse_end_bucket(name)
        if (parsed is None or (parsed[0], parsed[1]) not in kept) and tr.get_mutable(name) is not None:
            tr.remove_mutable(name)
            changed += 1
    return changed


def keep_end_index(tr, model, raw, *, installing: bool) -> None:
    """What the commit of ``tr`` does to keep the per-end scope index (D150): an install whose catalog changes what
    the index depends on (:func:`end_plan_signature`) rebuilds it over every stored holder; otherwise the holders the
    cells ``raw`` (written outside a semantic operation) affect are made to match.  Nothing in a catalog that files no
    end, nor in one that never did (S5)."""
    from .store import read_stored
    signature = end_plan_signature(model)
    if installing:
        stored = read_stored(tr._objects)[0]
        if signature != end_plan_signature(stored):
            rebuild_end_index(tr, model)
            return
    if signature and raw:
        heal_end_index(tr, model, raw)


# -- principals --------------------------------------------------------------------------------------------------------

class Authenticated(NamedTuple):
    """A principal as :func:`authenticate` gives it: its handle and the identifier of the credential that
    authenticated it (``None`` when a trusted application names the principal by its handle)."""
    principal: MutableObject
    credential: str | None = None


class Principal(NamedTuple):
    """A principal resolved for one session (:func:`resolve_principal`)."""
    handle: MutableObject
    name: str
    kind: str | None
    roles: tuple            # (role name, (readable type names...)) per role, in cell name order
    readable: frozenset     # every type name its roles list
    bindings: Mapping       # dimension -> tuple of the stored values
    keys: Mapping           # dimension -> frozenset of binding keys
    answerable: MutableObject | None
    credential: str | None
    #: Today's scope declarations, ``{type name: scope}``, and the types today's catalog lets the roles read (subtypes
    #: included), when the principal was resolved against today's catalog (:func:`resolve_principal` with ``model``):
    #: they then govern a read of any version, ``as_of`` included.  ``None``: the catalog of the version read governs.
    scopes: Mapping | None = None
    opened: frozenset | None = None
    #: Every intent its roles list (``Type.intent``; D139), and per role, in the order of ``roles``, the intents it
    #: lists.
    intents: frozenset = frozenset()
    role_intents: tuple = ()


def _handles(value) -> list:
    if value is MISSING or value is None:
        return []
    if isinstance(value, MutableObject):
        return [value]
    elements = value.elements() if hasattr(value, "elements") else value
    return sorted((item for item in elements if isinstance(item, MutableObject)), key=lambda h: h.name)


def resolve_principal(source, given, *, model: Mapping | None = None) -> Principal:
    """The principal ``given`` names (a handle, an :class:`Authenticated` or a :class:`Principal`), read from ``source``
    (a transaction, whose read records the principal's and its roles' cells as preconditions, or a snapshot): its name,
    roles, readable types, bindings and the person who answers for it.  A handle that names no ``proto.Principal`` is
    refused (``scope.unknown_principal``).

    With ``model`` (the verified catalog of today's version, ``source`` being that version), the principal carries
    today's scope declarations and the types its roles open in today's catalog, which then govern a session over an
    earlier version too (D116: today's declarations and bindings govern ``as_of`` reads)."""
    if isinstance(given, Principal):
        return given
    credential = None
    if isinstance(given, Authenticated):
        given, credential = given.principal, given.credential
    if not isinstance(given, MutableObject):
        raise _refuse("scope.unknown_principal", f"A principal is given by its handle or by authenticate(...), not "
                                                 f"{type(given).__name__}")
    record = source.get_mutable(given.name)
    if record is None or getattr(type(record), "__type_name__", None) != PRINCIPAL_TYPE:
        raise _refuse("scope.unknown_principal", "The handle given as a principal names no proto.Principal in the "
                                                 "version read")
    roles, readable, role_intents, intents = [], set(), [], set()
    for handle in _handles(_stored_step(record, "roles")):
        role = source.get_mutable(handle.name)
        if role is None:
            continue
        listed = _stored_step(role, "readable")
        listed = tuple(name for name in (() if listed in (MISSING, None) else listed) if isinstance(name, str))
        roles.append((_stored_step(role, "name"), listed))
        readable.update(listed)
        opened = _stored_step(role, "intents")
        opened = tuple(name for name in (() if opened in (MISSING, None) else opened) if isinstance(name, str))
        role_intents.append(opened)
        intents.update(opened)
    stored = _stored_step(record, "bindings")
    bindings, keys = {}, {}
    if isinstance(stored, Mapping):
        for dimension, values in sorted(stored.items()):
            values = tuple(values) if isinstance(values, (list, tuple)) else (values,)
            bindings[dimension] = values
            keys[dimension] = frozenset(binding_key(value) for value in values)
    answerable = _stored_step(record, "answerable")
    kind = _stored_step(record, "kind")
    scopes = opened = None
    if model is not None:
        from .compose import linearization
        scopes = {name: entity["scope"] for name, entity in model["entities"].items() if entity.get("scope")}
        opened = frozenset(name for name in scopes if not is_system_type(name)
                           and (scopes[name].get("shared") or any(n in readable for n in linearization(model, name))))
    return Principal(given, _stored_step(record, "name"), None if kind is MISSING else kind, tuple(roles),
                     frozenset(readable), bindings, keys,
                     answerable if isinstance(answerable, MutableObject) else None, credential, scopes, opened,
                     frozenset(intents), tuple(role_intents))


def create_role(session, name: str, readable, *, intents=()) -> MutableObject:
    """Create, through the unscoped ``session`` over a transaction, the role ``name`` that reads the types
    ``readable`` (type names; each with its subtypes) and applies the intents ``intents`` (``Type.intent``, each
    with the subtypes of ``Type``; D139), and return its handle."""
    fields = {"name": name, "readable": list(readable)}
    if intents:
        fields["intents"] = list(intents)
    return session.create(ROLE_TYPE, **fields)


def create_principal(session, name: str, *, kind: str, roles=(), bindings: Mapping | None = None,
                     answerable=None) -> MutableObject:
    """Create, through the unscoped ``session`` over a transaction, the principal ``name`` of ``kind`` (``person``,
    ``agent`` or ``service``) holding ``roles`` (role handles), bound to ``bindings`` (``{dimension: [values]}``: cell
    handles for a role key, stored values for an attribute key) and answered for by ``answerable`` (a principal
    handle), and return its handle."""
    fields = {"name": name, "kind": kind}
    if bindings:
        fields["bindings"] = {dimension: list(values) if isinstance(values, (list, tuple)) else [values]
                              for dimension, values in bindings.items()}
    if answerable is not None:
        fields["answerable"] = answerable
    handle = session.create(PRINCIPAL_TYPE, **fields)
    for role in roles:
        session.link(handle, "roles", role)
    return handle


def _digest(secret: str) -> str:
    return hashlib.sha256(secret.encode("utf-8")).hexdigest()


def issue_credential(session, principal, *, expires: datetime.datetime | None = None) -> tuple:
    """Store a new credential of ``principal`` (a handle) through the unscoped ``session`` over a transaction, and
    return ``(identifier, secret)``: the secret is a random key of 256 bits, returned once and never stored (the
    credential holds its SHA-256)."""
    identifier = "key-" + secrets.token_hex(8)
    secret = secrets.token_urlsafe(32)
    fields = {"identifier": identifier, "digest": _digest(secret), "principal": principal}
    if expires is not None:
        fields["expires"] = expires
    session.create(CREDENTIAL_TYPE, **fields)
    return identifier, secret


#: The one refusal of a key that does not authenticate (no oracle on which of identifier, secret or expiry failed).
_UNAUTHENTICATED = "The key presented does not authenticate a principal"


def authenticate(source, identifier: str, secret: str, *, now: datetime.datetime | None = None) -> Authenticated:
    """The principal the credential ``identifier`` authenticates when ``secret`` is its secret and it has not expired
    at ``now`` (default: the current UTC time), read from ``source`` (a database, a snapshot or a transaction).
    Refused (``scope.unauthenticated``, one message) otherwise."""
    from ..transactions import Database
    if isinstance(source, Database):
        tr = source.new_transaction()
        try:
            return authenticate(tr, identifier, secret, now=now)
        finally:
            tr.abort()
    if not isinstance(identifier, str) or not isinstance(secret, str) or not identifier or not secret:
        raise _refuse("scope.unauthenticated", _UNAUTHENTICATED)
    from . import semantic
    session = semantic(source)
    if CREDENTIAL_TYPE not in session._verified()["entities"]:
        raise _refuse("scope.unauthenticated", _UNAUTHENTICATED)      # no credential exists: none authenticates
    found = session.query({"from": ["extent", CREDENTIAL_TYPE],
                           "where": ["==", ["attr", "identifier"], ["const", identifier]]}, members=True)["members"]
    now = datetime.datetime.now(datetime.timezone.utc) if now is None else now
    for version in found:
        record = version.record
        if not hmac.compare_digest(str(_stored_step(record, "digest")), _digest(secret)):
            continue
        expires = _stored_step(record, "expires")
        if expires not in (MISSING, None):
            try:
                if expires <= now:
                    continue
            except TypeError:               # a naive expiry against an aware now (or the reverse): read as UTC
                aware = (lambda v: v if v.tzinfo else v.replace(tzinfo=datetime.timezone.utc))
                if aware(expires) <= aware(now):
                    continue
        principal = _stored_step(record, "principal")
        if isinstance(principal, MutableObject):
            return Authenticated(principal, identifier)
    raise _refuse("scope.unauthenticated", _UNAUTHENTICATED)


# -- the rule ---------------------------------------------------------------------------------------------------------

class ScopeView:
    """The scope rule of one principal over one catalog, reading cells through ``source`` (see the module docstring).
    Its answers are memoized per record (records are immutable)."""

    __slots__ = ("principal", "model", "source", "_types", "_memo", "_readable", "_cells")

    def __init__(self, principal: Principal, model: Mapping, source):
        self.principal = principal
        self.model = model
        self.source = source
        self._types: dict = {}
        self._memo: dict = {}
        self._readable: dict = {}
        self._cells: dict = {}

    def note(self, record, name: str) -> None:
        """Note that ``record`` was read from the cell ``name``, so that a ``many`` end read on it later is served by
        the per-end index (:meth:`end_slice`).  A record read from two cells is noted as neither."""
        if record is None or not isinstance(name, str):
            return
        found = self._cells.get(id(record))
        if found is None:
            self._cells[id(record)] = (record, name)
        elif found[0] is not record:
            self._cells[id(record)] = (record, name)
        elif found[1] != name:
            self._cells[id(record)] = (record, None)

    def cell_of(self, record):
        """The cell ``record`` was noted as read from (:meth:`note`), or ``None``."""
        found = self._cells.get(id(record))
        return found[1] if found is not None and found[0] is record else None

    def readable(self, type_name) -> bool:
        """Whether a record of ``type_name`` may be read at all: a catalogued type, not of the system module, that
        declares a scope and that is ``shared`` (every caller reads it, D121) or that a role of the principal lists
        (the type or one of its supertypes)."""
        found = self._readable.get(type_name)
        if found is None:
            entity = self.model["entities"].get(type_name)
            scope = None if entity is None or is_system_type(type_name) else self.scope_of(type_name)
            if scope is None:
                found = False
            elif scope.get("shared"):
                found = True                # a type every caller may read: no role needs to list it (D121)
            elif self.principal.opened is not None:
                found = type_name in self.principal.opened
            else:
                from .compose import linearization
                found = any(name in self.principal.readable for name in linearization(self.model, type_name))
            self._readable[type_name] = found
        return found

    def granted(self, type_name: str, intent: str) -> bool:
        """Whether a role of the principal opens the intent ``intent`` on records of ``type_name``: it lists
        ``T.intent`` for ``type_name`` or one of its supertypes (D139).  Opening an intent never opens the type: the
        target must also be visible (:meth:`visible`)."""
        if not self.principal.intents:
            return False
        from .compose import linearization
        return any(f"{name}.{intent}" in self.principal.intents for name in linearization(self.model, type_name))

    def partial(self, type_name) -> bool:
        """Whether a figure over records of ``type_name`` may count fewer records for this principal than exist (D151):
        the type is not ``shared`` and either no role of the principal reads it, or the scope that governs it (its own
        keys, or those of the parent its ``through`` chain ends at) names a dimension the principal is bound on.  It
        reads the catalog and the principal only, never the data, so it says nothing of what is hidden."""
        seen, current = set(), type_name
        if not self.readable(type_name):
            return True
        while True:
            scope = self.scope_of(current)
            if scope is None or current in seen:
                return True                 # a parent no scoped caller reads: its members are never visible
            if scope.get("shared"):
                return False
            seen.add(current)
            through = scope.get("through")
            if through is None:
                return any(dimension in self.principal.keys for dimension in (scope.get("keys") or {}))
            entity = self.model["entities"].get(current, {})
            role = _elements_of(entity).get(through)
            if role is None or "target" not in role:
                return True
            current = role["target"]

    def scope_of(self, type_name):
        """The scope that governs records of ``type_name``: today's declaration when the principal carries it, else the
        catalog's of the version read (``None``: none)."""
        if self.principal.scopes is not None:
            return self.principal.scopes.get(type_name)
        entity = self.model["entities"].get(type_name)
        return None if entity is None else entity.get("scope")

    def visible(self, record, _depth: int = 0) -> bool:
        """Whether the record ``record`` is visible under the rule."""
        memo = self._memo.get(id(record))
        if memo is not None and memo[0] is record:
            return memo[1]
        found = self._visible(record, _depth)
        self._memo[id(record)] = (record, found)
        return found

    def _visible(self, record, depth: int) -> bool:
        type_name = getattr(type(record), "__type_name__", None)
        if not self.readable(type_name):
            return False
        scope = self.scope_of(type_name)
        if scope.get("shared"):
            return True
        through = scope.get("through")
        if through is not None:
            if depth > 64:
                return False
            parent = self._follow(_stored_step(record, through))
            return parent is not None and self.visible(parent, depth + 1)
        for dimension, name in scope["keys"].items():
            bound = self.principal.keys.get(dimension)
            if bound is None:
                continue                    # not bound on the dimension: unrestricted on it
            value = _stored_step(record, name)
            if value is MISSING or value is None:
                if scope.get("absent") == "shared":
                    continue
                return False
            if not _bindable(value):
                return False                # a value no binding can hold: out of every slice
            if binding_key(value) not in bound:
                return False
        return True

    def _follow(self, value):
        if isinstance(value, MutableObject):
            return self.source.get_mutable(value.name)
        if isinstance(value, Mapping) and isinstance(value.get("entity"), MutableObject):
            return value.get("version")
        return value if is_atom(value) else None

    def holds(self, value, step: str = "path") -> bool:
        """What a query keeps of the member or target ``value`` it reached at ``step`` (:func:`in_scope`): a record of
        the catalog (or any other record) by the rule; a plain value (inside a visible record) always."""
        if isinstance(value, DBObject) or (is_atom(value) and getattr(type(value), "__type_name__", None)
                                           in self.model["entities"]):
            return self.visible(value)
        from ..core.atom import OpaqueAtom
        if isinstance(value, OpaqueAtom):
            return False
        return True

    def visible_cell(self, name: str) -> bool:
        """Whether the cell ``name`` holds a record visible under the rule (``False`` for an absent cell)."""
        record = self.source.get_mutable(name)
        return record is not None and self.visible(record)

    # -- serving an extent ---------------------------------------------------------------------------------------

    def served(self, type_name: str, kinds: frozenset, prefixes: tuple):
        """How the extent of ``type_name`` (its record types ``kinds``, its cell prefixes ``prefixes``) is served for
        this principal: ``(cell names in name order, or None for a scan, explain entry)``.  Only types of ``kinds``
        that are readable count; when none is, the extent is empty."""
        readable = [kind for kind in sorted(kinds) if self.readable(kind)]
        if not readable:
            return [], {"served_by": "none", "reason": "no role of the principal reads the type"}
        scopes = {repr(self.scope_of(kind)) for kind in readable}
        if len(scopes) != 1:
            return None, {"served_by": "scan"}
        scope = self.scope_of(readable[0])
        keys = scope.get("keys") or {}
        bound = [(dimension, name) for dimension, name in sorted(keys.items()) if dimension in self.principal.keys]
        if not bound or scope.get("absent") == "shared":
            return None, {"served_by": "scan"}
        entity = self.model["entities"][readable[0]]
        roles = {e["name"]: e for e in entity.get("attributes", []) + entity.get("roles", []) if "target" in e}
        role_keys = [(d, n) for d, n in bound if n in roles]
        dimension, name = (role_keys or bound)[0]
        names: set = set()
        if name in roles:
            inverse = roles[name]["inverse"]
            for value in self.principal.bindings[dimension]:
                target = self._follow(value)
                if target is None:
                    continue
                from .expressions import unwrap_entry
                end = _stored_step(target, inverse)
                elements = () if end is MISSING or end is None or not hasattr(end, "elements") else end.elements()
                for element in elements:
                    member = unwrap_entry(element)
                    if isinstance(member, MutableObject) and member.name.rpartition("#")[0] in prefixes:
                        names.add(member.name)
            explain = {"served_by": "inverse", "dimension": dimension, "key": name,
                       "index": f"{roles[name]['target']}.{inverse}"}
        else:
            for value in self.principal.bindings[dimension]:
                for prefix in prefixes:
                    try:
                        start = _marker_range(dimension, value, prefix)
                    except ProtoValidationError:
                        continue
                    for marker in _names_from(self.source, start):
                        names.add(marker[len(start) - len(prefix) - 1:])
            explain = {"served_by": "scope_index", "dimension": dimension, "key": name}
        return sorted(names), explain


    # -- serving a many end (D150) ----------------------------------------------------------------------------------

    def _owned_slice(self, type_name: str, end: str, owned: tuple, cell: str, collection):
        """How an end whose members a key puts in the holder's own slice is served (:func:`owned_ends`): for the
        first such dimension the principal is bound on, the whole end when the holder's cell is in the binding,
        ``EMPTY`` otherwise; ``None`` when the principal is bound on none, or today's declarations differ."""
        kinds, dims = owned
        if self.principal.scopes is not None:
            for kind in kinds:
                entity = self.model["entities"].get(kind, {})
                if repr(entity.get("scope")) != repr(self.principal.scopes.get(kind)):
                    return None
        for dimension in dims:
            if dimension not in self.principal.keys:
                continue
            bound = {binding_key(value) for value in self.principal.bindings[dimension] if _bindable(value)}
            explain = {"served_by": "end_index", "end": f"{type_name}.{end}", "dimension": dimension,
                       "key": "holder"}
            return (collection, explain) if ("cell", cell) in bound else (EMPTY, explain)
        return None

    def end_slice(self, holder, end: str, collection, holder_cell: str | None = None):
        """How the ``many`` end ``end`` of the record ``holder`` (read from the cell ``holder_cell``, else the cell it
        was noted as read from), whose stored collection is ``collection``, is served for this principal:
        ``(collection to read, explain entry)``.  The collection is the stored one (``None`` explain: every member
        is tested, D118) unless the per-end scope index serves the end: then the bucket of the caller's key (the
        members of every bound value merged, in the end's order), ``EMPTY`` when it holds none, so that what is read
        does not grow with the members of other slices.  Each member read is still tested by the rule."""
        type_name = getattr(type(holder), "__type_name__", None)
        plan = end_plans(self.model).get((type_name, end))
        owned = owned_ends(self.model).get((type_name, end))
        if plan is None and owned is None:
            return collection, None
        cell = holder_cell if holder_cell is not None else self.cell_of(holder)
        if cell is None:
            return collection, None
        if owned is not None:
            served = self._owned_slice(type_name, end, owned, cell, collection)
            if served is not None:
                return served
        if plan is None:
            return collection, None
        if not any(self.readable(kind) for kind in plan.kinds):
            return EMPTY, {"served_by": "none", "end": f"{type_name}.{end}",
                           "reason": "no role of the principal reads the members' type"}
        if self.principal.scopes is not None:
            # Today's declarations govern; an index built under other declarations (a version read before a scope
            # changed) does not serve.
            for kind in plan.kinds:
                entity = self.model["entities"].get(kind, {})
                if repr(entity.get("scope")) != repr(self.principal.scopes.get(kind)):
                    return collection, None
            for governing in [child for child, _ in plan.chain] + [plan.keyed]:
                entity = self.model["entities"].get(governing, {})
                if repr(entity.get("scope")) != repr(self.principal.scopes.get(governing)):
                    return collection, None
        bound = [(dimension, path) for dimension, path in plan.dims if dimension in self.principal.keys]
        if not bound:
            return collection, None
        dimension, path = bound[0]
        names = []
        for value in self.principal.bindings[dimension]:
            if not _bindable(value):
                continue
            try:
                name = end_bucket_name(cell, end, dimension, value)
            except ProtoValidationError:
                continue
            if name not in names:
                names.append(name)
        if plan.absent_shared:
            absent = end_bucket_name(cell, end, dimension, None)
            if absent not in names:
                names.append(absent)
        buckets = [b for b in (self.source.get_mutable(name) for name in names)
                   if b is not None and hasattr(b, "elements") and b.count]
        explain = {"served_by": "end_index", "end": f"{type_name}.{end}", "dimension": dimension,
                   "key": ".".join(path)}
        if not buckets:
            return EMPTY, explain
        if len(buckets) == 1:
            return buckets[0], explain
        if plan.ordered:
            return collection, None         # several buckets of an ordered end: no merge keeps the end's order
        merged = buckets[0]
        for bucket in buckets[1:]:
            for element in bucket.elements():
                merged = merged.add(element)
        return merged, explain


class _Empty:
    """An end the per-end index serves with no member for the caller (:meth:`ScopeView.end_slice`)."""
    count = 0

    def elements(self):
        return iter(())

    def __repr__(self):
        return "EMPTY"


#: The collection :meth:`ScopeView.end_slice` serves when the caller's bucket holds no member.
EMPTY = _Empty()


def _names_from(source, start: str):
    """The cell names of ``source`` that start with ``start``, in name order: an ordered range of the version's names
    (a snapshot), or of the names a transaction sees, read as a range with its own precondition (D120: a concurrent
    creation or removal of a cell in the range conflicts, one elsewhere does not)."""
    ranged = getattr(source, "mutable_names_with_prefix", None)
    if ranged is not None:
        yield from ranged(start)
        return
    iterate = getattr(source, "iter_mutable_names", None)
    if iterate is not None:
        for name in iterate(after=start[:-1]):
            if name < start:
                continue                    # a name of the range's prefix that sorts before it
            if not name.startswith(start):
                return
            yield name
        return
    names = source.mutable_names()
    position = bisect.bisect_left(names, start)
    while position < len(names) and names[position].startswith(start):
        yield names[position]
        position += 1


class ScopedMembers(tuple):
    """The members of a stored collection a scoped read may see, in the collection's order: what a selected path that
    ends at a ``many`` end answers in a scoped session (D116), so neither the members nor their number say anything of
    the others.  ``kind`` is ``"list"`` or ``"set"``, the kind of the stored collection."""

    def __new__(cls, members, kind: str):
        out = super().__new__(cls, members)
        out.kind = kind
        return out


# -- the rule while a session reads ------------------------------------------------------------------------------------

_SCOPE: contextvars.ContextVar = contextvars.ContextVar("proto_db_semantic_scope", default=None)


@contextlib.contextmanager
def reading_scope(view: ScopeView | None):
    """While the block runs in this context, every member and target a query reads is kept only when ``view`` holds it
    (:func:`in_scope`); ``None`` reads unscoped."""
    token = _SCOPE.set(view)
    try:
        yield view
    finally:
        _SCOPE.reset(token)


def in_scope(value, step: str) -> bool:
    """Whether the read in progress keeps ``value``, reached at ``step`` (``extent``, ``via``, ``path``,
    ``aggregate``); ``True`` outside a scoped read."""
    view = _SCOPE.get()
    return True if view is None else view.holds(value, step)


def scope_active() -> ScopeView | None:
    """The scope of the read in progress, or ``None``."""
    return _SCOPE.get()
