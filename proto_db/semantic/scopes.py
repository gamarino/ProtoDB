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

__all__ = ["SYSTEM_PREFIX", "PRINCIPAL_TYPE", "ROLE_TYPE", "CREDENTIAL_TYPE", "MARKER_PREFIX",
           "WITHHELD_SENSITIVITIES", "Authenticated", "Principal", "ScopeView", "ScopedMembers", "resolve_principal",
           "create_role", "create_principal", "issue_credential", "authenticate", "reading_scope", "in_scope",
           "scope_active", "markers", "marker_name", "rebuild_scope_index", "heal_index", "keep_index", "is_system_type"]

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
    declares no attribute key."""
    from . import semantic
    from .store import read_stored
    try:
        model = semantic(tr)._verified()
    except ProtoNotSupportedError:
        return                              # no semantic catalog to read: no scope is declared
    keyed = _keyed(model)
    if installing and keyed != _keyed(read_stored(tr._objects)[0]):
        report: dict = {}
        rebuild_scope_index(tr, model, report=report)
        for type_name, dimensions in sorted(report.items()):
            for dimension, entry in sorted(dimensions.items()):
                if entry["absent"]:
                    _LOG.warning("The scope key %r of %s (dimension %r): %d of %d stored records have no value, so "
                                 "a caller bound on %r does not read them (first: %s); give them a value, or declare "
                                 "absent='shared'", entry["key"], type_name, dimension, entry["absent"],
                                 entry["records"], dimension, entry["first"])
        return
    if keyed and raw:
        heal_index(tr, model, raw)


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

    __slots__ = ("principal", "model", "source", "_types", "_memo", "_readable")

    def __init__(self, principal: Principal, model: Mapping, source):
        self.principal = principal
        self.model = model
        self.source = source
        self._types: dict = {}
        self._memo: dict = {}
        self._readable: dict = {}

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
