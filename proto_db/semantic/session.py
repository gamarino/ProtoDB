"""The semantic session: the catalog of one database version, read through a transaction or a snapshot
(spec sections 5, 8 and 11; Task 5).

``semantic(source)`` opens a :class:`SemanticSession` over a :class:`~proto_db.transactions.Transaction`
or a :class:`~proto_db.transactions.Snapshot`.  The session reads the ``__semanticCatalog`` of that
source's version directly, never through the read set (as ``installed_modules`` reads the module list),
so reading the catalog never makes a commit conflict.  A transaction's session sees the catalog the
transaction would commit: its own pending installs merged in, as its registry has them.  An as-of
``Snapshot`` (``Database.snapshot_at``) gives that version's catalog, verified against that version's
registry: describing is a photograph of one version (R259).

The catalog is verified on first use (:func:`proto_db.semantic.store.verified_model`): a stored catalog
that is malformed or inconsistent is ``ProtoCorruptionError``; no catalog, or one that does not hold every
installed module, ``ProtoNotSupportedError`` ("no semantic catalog; install a module to add it"); code
that differs from it ``ProtoValidationError`` naming the module and the element (R263).

A session over a snapshot is read-only: every write operation goes through :meth:`SemanticSession._transaction`,
which raises ``ProtoUserError`` for it (preflight F24).

Statements (spec section 4; decisions D74, D76; :mod:`proto_db.semantic.statements`): ``propose``, ``accept``,
``replace``, ``retract`` and ``withdraw`` write statements in the transaction, which its commit stores in
``__semanticStatements`` with their commit order; ``statements`` lists them.  The catalog a transaction's session
sees includes its own pending status changes.  The stored statements are read from the version directly, never
through the read set; the transaction's first statement records the root ``__semanticStatements`` as a
precondition, and its first status change ``__semanticCatalog`` too (spec section 4.5 as amended).

Migrations (phase 5; decision D78; :mod:`proto_db.semantic.migrations`): ``declare_migration`` proposes a
statement of kind ``migration``; accepted, it composes into the catalog.  Every entity read converts the stored
record by the migrations of its type that apply to its shape (:meth:`SemanticSession._converted`), outside every
lock that guards the space root, and every write writes the converted shape.  ``describe`` lists the migrations of
a type under ``migrations``.

Notes (phase 6; decision D82; :mod:`proto_db.semantic.notes`): ``note`` writes a value under a name the entity's type
does not declare, in the root ``__semanticNotes``, never in the record; ``notes`` reads them and ``notes_usage``
counts them by type and name.  A ``promote_note`` migration turns a note into a field.

Every operation writes the transaction's cells through ``get_mutable``, ``set_mutable``, ``new_mutable`` and
``remove_mutable``: the unit is the cell (R3).  While an intent runs, its effects go through
``intent_context()`` (R278): the session's write operations raise ``ProtoUserError`` then, and an intent
invoked on a version runs as part of the running one.
"""
from __future__ import annotations

import base64
import contextlib
import copy
import datetime
import uuid
from collections.abc import Mapping, Sequence

from ..catalog.atoms import (COMMIT_REPORT_ROOT, NOTES_ROOT, REPORTS_ROOT, SEMANTIC_CATALOG_ROOT, STATEMENTS_ROOT,
                             WRITE_REPORTS_ROOT, audit_reports, commit_report_root, commit_report_value,
                             commit_reports, entity_notes, notes_root, notes_value, reports_value,
                             semantic_catalog_value, statements_root, statements_value, write_reports,
                             write_reports_value)
from ..errors import ProtoUserError, ProtoValidationError
from ..values import canonical
from ..refusals import refused
from . import compose as _compose
from . import scopes as _scopes
from . import intents as _intents
from . import migrations as _migrations
from . import notes as _notes
from . import rules as _rules
from . import statements as _statements
from . import classes as _classes
from .classes import _RUNNING
from . import entities as _entities
from . import store as _store
from . import verbalize as _verbalize

__all__ = ["SemanticSession", "semantic"]

#: What a qualified description says of an attribute a qualified defined concept composed (D101).
_NOT_COMPUTED = ("stated under qualifiers, so no query computes this definition: queries read the model without "
                 "qualifiers (describe without qualifiers shows what they compute); retract it and state it again "
                 "without qualifiers.")


#: The statement kinds that change what an element is or means, and so explain a ``definition_changed`` caveat (D105):
#: a definition (its meaning, qualified or not), a defined concept (its expression), a migration (its name, type or
#: structure), a data extension (the elements a data module declares) and a data type (the type and the elements it
#: declares, D110).  Labels, notes and rule levels are not.
DEFINING_KINDS = frozenset({"definition", "defined_concept", "migration", "data_extension", "data_type"})
#: What a statement record did that changed what is in force (:func:`~proto_db.semantic.statements.act`), and so
#: belongs in a ``definition_changed`` caveat: an open proposal and a withdrawn one changed nothing (fix round 1, M2).
TOOK_EFFECT = frozenset({"accepted", "replaced", "retracted"})


def _runs_as(model: Mapping, opened) -> dict:
    """``{Type.intent: "caller" | "definer"}`` for each intent of ``opened`` (``Type.intent`` names a role lists) that
    the catalog ``model`` declares on ``Type`` (D149)."""
    out = {}
    for listed in opened:
        type_name, _, name = listed.rpartition(".")
        for element in model["entities"].get(type_name, {}).get("intents", ()):
            if element["name"] == name:
                out[listed] = _intents.runs_as(element)
    return out


def _scopes_dimensions() -> tuple:
    from .descriptors import SCOPE_DIMENSIONS
    return SCOPE_DIMENSIONS


def _statement_keys(item: Mapping, model: Mapping, since_model: Mapping, by_id: Mapping) -> set:
    """The ``(type, element name)`` the statement record ``item`` is about, in either catalog: its subject
    (``Type.name``; no defining kind takes a ``Type.name=value`` subject) resolved in ``model`` and in ``since_model``;
    for a data extension or a data type (subject a type), each element its value states, or that of the statement it
    closes (a withdrawal or a retraction holds no value)."""
    found: set = set()
    if item["kind"] in _statements.DATA_KINDS:
        value = item["value"]
        if value is None and item["supersedes"] is not None:
            value = (by_id.get(item["supersedes"]) or {}).get("value")
        for element in (value or {}).get("elements", ()):
            if "scope" not in element:
                found.add((item["subject"], element["name"]))
        return found
    path = item["subject"]
    for catalog in (model, since_model):
        resolved = _statements.resolve_subject(catalog["entities"], path)
        if resolved is not None and resolved[1] is not None:
            found.add((resolved[0], resolved[2]))
    type_name, _, name = path.rpartition(".")
    if type_name and name:
        found.add((type_name, name))        # a defined concept retracted since: named by its subject alone
    return found


def semantic(source, *, valid_at=None, principal=None) -> "SemanticSession":
    """The semantic session of ``source``, a ``Transaction`` or a ``Snapshot``; anything else is
    ``ProtoUserError``.  ``valid_at`` (a ``date`` or a ``datetime``; D111) is the session's valid-time date: the
    instant a role bound by lineage is read at, the instant at which navigation of a ``many`` end keeps the members
    whose period holds, and the ``valid_at`` of a query that gives none.  Without it a lineage role reads now, and
    navigation and queries read every period (D109).

    ``principal`` (D116: a ``proto.Principal`` handle, or what :func:`~proto_db.semantic.scopes.authenticate` gave)
    opens a **scoped** session: it reads only what the principal's roles and bindings let it read
    (:mod:`proto_db.semantic.scopes`, "The one rule"), and every write through it is refused (``scope.read_only``).
    Over a transaction, the principal is also the transaction's (W5): its commit records the authenticated principal,
    the person who answers for it and the credential (:meth:`~proto_db.transactions.Transaction.bind_principal`).
    Without a principal the session is unscoped, as before: trusted code sees everything."""
    from ..transactions import Snapshot, Transaction
    if not isinstance(source, (Transaction, Snapshot)):
        raise ProtoUserError(f"A semantic session reads a read snapshot (a Transaction or a Snapshot), not a "
                             f"{type(source).__name__}")
    if valid_at is not None and not isinstance(valid_at, datetime.date):
        raise ProtoValidationError(f"A session's 'valid_at' is the instant it reads the world at: a date or a "
                                   f"datetime, of the kind of the periods it reads, not {type(valid_at).__name__}")
    resolved = None
    if principal is not None:
        resolved = _scopes.resolve_principal(source, principal)
        if isinstance(source, Transaction):
            source.bind_principal(resolved)
    return SemanticSession(source, valid_at, resolved)


def conflicting_concept_reason(conflict: Mapping) -> str:
    """Why a name that conflicting defined concepts define is not declared (D130): the conflict, its statements and
    the ways out."""
    statements = ", ".join(conflict["statements"])
    return (f"it is defined by the defined concepts {statements} of {conflict['subject']!r}, which are in conflict "
            f"(in force at the same specificity, with different expressions), so the model applies neither and declares "
            f"no such attribute until a person resolves it: replace one of them with a reason, or retract one "
            f"(describe lists the conflict under 'conflicts')")


class SemanticSession:
    """The semantic catalog of one database version (see the module docstring).  Open it with
    :func:`semantic`.  Its answers are neutral data (dicts, lists, strings and canonical values)."""

    __slots__ = ("_source", "_model", "_schema", "_migrated", "_conversions", "_valid_at", "_principal", "_scoped")

    def __init__(self, source, valid_at=None, principal=None):
        """Bind the session to ``source`` (use :func:`semantic`), reading the world at ``valid_at`` (D111), as
        ``principal`` (a resolved :class:`~proto_db.semantic.scopes.Principal`, or ``None``: unscoped; D116)."""
        self._source = source
        self._valid_at = valid_at
        self._principal = principal
        self._scoped = None          # (model, ScopeView) of the principal over the verified catalog
        self._model = None          # (stamp, verified model): see _stamp
        self._schema = None         # (verified model, its Schema)
        self._migrated = None       # (verified model, [(type, migration item)] in composition order, per-type memo)
        self._conversions = {}      # (atom pointer, migration ids) -> converted record: one object per version

    # -- the source -------------------------------------------------------------------------------------

    @property
    def valid_at(self):
        """The session's valid-time date (D111; :func:`semantic`), or ``None``."""
        return self._valid_at

    @property
    def principal(self):
        """The principal of a scoped session (a :class:`~proto_db.semantic.scopes.Principal`; D116), or ``None``."""
        return self._principal

    def _scope_view(self, model):
        """The scope rule of the session's principal over the catalog ``model`` (``None`` for an unscoped session)."""
        if self._principal is None:
            return None
        memo = self._scoped
        if memo is None or memo[0] is not model:
            memo = self._scoped = (model, _scopes.ScopeView(self._principal, model, self._source))
        return memo[1]

    def _unscoped_only(self, what: str) -> None:
        """Refuse, in a scoped session, a read that answers about every slice of the data (D116)."""
        if self._principal is not None:
            raise refused(ProtoValidationError(f"{what} reads every slice of the data, and this session reads as a "
                                               f"principal bound to some of them: it is not served in a scoped "
                                               f"session in this release"), "scope.unscoped_only")

    def whoami(self) -> dict:
        """Who a scoped session reads as (D116): ``{"principal": handle, "name", "kind", "answerable": handle or None,
        "credential": identifier or None, "roles": [{"name", "readable": [type names], "intents": [Type.intent] and
        "runs_as": {Type.intent: "caller" | "definer"} (only when the role opens any, D139, D149; an intent the catalog
        does not declare on that type is in no ``runs_as``)}], "readable": [every type its
        roles open, subtypes included, that the catalog declares a scope for], "bindings": {dimension: [values]},
        "unbound": [the dimensions it is unrestricted on], "withheld": [the sensitivities never served to agents]}``.
        The one read of the system module a scoped session makes.  An unscoped session is ``ProtoUserError``."""
        principal = self._principal
        if principal is None:
            raise ProtoUserError("whoami answers who a scoped session reads as; this session has no principal")
        model = self._verified()
        view = self._scope_view(model)
        opened = sorted(name for name in model["entities"] if view.readable(name))
        return {"principal": principal.handle, "name": principal.name, "kind": principal.kind,
                "answerable": principal.answerable, "credential": principal.credential,
                "roles": [{"name": name, "readable": list(listed),
                           **({"intents": list(principal.role_intents[i]),
                               "runs_as": _runs_as(model, principal.role_intents[i])}
                              if i < len(principal.role_intents) and principal.role_intents[i] else {})}
                          for i, (name, listed) in enumerate(principal.roles)],
                "readable": opened, "bindings": {d: list(v) for d, v in principal.bindings.items()},
                "unbound": [d for d in _scopes_dimensions() if d not in principal.bindings],
                "withheld": list(_scopes.WITHHELD_SENSITIVITIES)}

    def _transaction(self):
        """The transaction a write operation writes in; a session over a snapshot is read-only, and so is a scoped
        session (D116: every write through it is refused with ``scope.read_only``), except the intents its roles open
        (:meth:`invoke`, D139), which run outside this path."""
        if self._principal is not None:
            raise refused(ProtoValidationError("A session opened with a principal writes only by applying an intent "
                                               "its roles open (invoke): every other write through it is refused (an "
                                               "agent proposes or applies intents through the agent interface; a "
                                               "trusted application writes through an unscoped session of a "
                                               "transaction opened with the principal)"), "scope.read_only")
        self._writable()
        return self._source

    def _writable(self) -> None:
        """Refuse a write through a session over a snapshot (``ProtoUserError``): it is read-only."""
        from ..transactions import Snapshot
        if isinstance(self._source, Snapshot):
            raise ProtoUserError(f"A semantic session over {self._source!r} is read-only; write in a transaction "
                                 f"(Database.new_transaction)")

    def _store(self):
        """What a write operation writes in: the transaction; a session over a snapshot is read-only
        (:meth:`_transaction`)."""
        return self._transaction()

    def _guard(self):
        """The lock an operation or a read holds (see "Atomicity" in :mod:`proto_db.semantic.entities`): the
        transaction's, none for a snapshot."""
        from ..transactions import Snapshot
        if isinstance(self._source, Snapshot):
            return contextlib.nullcontext()
        return self._source.semantic_operation()

    def _create_at(self, cell: str, type_name: str, **fields):
        """:meth:`create` in the cell ``cell``, a name the caller derives (the system module's idempotency keys and
        decisions, D140, D141: a cell per key, so two writers of one key create one cell and conflict)."""
        self._writing()
        if not isinstance(cell, str) or not cell.startswith(type_name + "#"):
            raise ProtoUserError(f"A cell of {type_name!r} is named {type_name}#<name>, not {cell!r}")
        return self._operations().create(type_name, fields, cell)

    def _new_cell(self, type_name: str) -> str:
        """The name of the cell a creation makes, ``f"{type_name}#{uuid4().hex}"`` (R260)."""
        return f"{type_name}#{uuid.uuid4().hex}"

    def _writing(self) -> None:
        """Refuse a write while an intent runs in this context: its effects go through ``intent_context()``."""
        if _RUNNING.get() is not None:
            raise ProtoUserError("A running intent changes entities through intent_context(), not through "
                                 "the semantic session")
        self._store()

    def _read(self) -> tuple:
        """``(stored model or the model to commit, registry, installed names, memo key, statement items)`` of
        the source's version, read without entering a read set."""
        from ..transactions import Snapshot
        source = self._source
        if isinstance(source, Snapshot):
            listed = source._reader_names()
            stored, catalog_key = _store.read_catalog(
                semantic_catalog_value(source.get_root_object(SEMANTIC_CATALOG_ROOT)))
            items, statements_key = _store.read_statements(statements_root_value(source))
            return stored, source.registry if listed else None, listed, (catalog_key, statements_key), items
        with source._lock:
            source._check_active()
            objects, listed, pending = source._objects, source._installed_names(), source._registry_pending()
            own, changes = list(source._statements_pending), source._statements_change
        registry = source.registry if listed else None
        stored, catalog_key = _store.read_stored(objects)
        items, statements_key = _store.read_statements(statements_root(objects))
        everything = items + _pending_items(own)
        if pending and registry is not None:
            merged = _store.merged_model(stored, registry, everything)
            if merged is not None:
                return merged, registry, listed, None, everything      # this transaction's own, not memoized
        if changes and stored is not None:
            merged = _statements.compose_statements(_store.code_model(stored), everything)
            return merged, registry, listed, None, everything
        return stored, registry, listed, (catalog_key, statements_key), items

    def _stamp(self):
        """What the catalog a session sees depends on besides its version: for a transaction, its own
        installs (a session kept across ``install_module`` sees the new catalog); nothing for a snapshot."""
        from ..transactions import Snapshot
        source = self._source
        if isinstance(source, Snapshot):
            return None
        with source._lock:
            source._check_active()
            return source._installed_names(), source._semantic_pending, len(source._statements_pending)

    def _verified(self) -> dict:
        stamp = self._stamp()
        memo = self._model
        if memo is None or memo[0] != stamp:
            stored, registry, listed, key, items = self._read()
            if key is not None and key[0] is None:
                key = None                  # no stored catalog record: nothing to memoize
            memo = self._model = (stamp, _store.verified_model(stored, registry, listed, key=key, statements=items))
        return memo[1]

    def _operations(self) -> "_entities.Operations":
        """The entity operations over the verified catalog of the session's version."""
        model = self._verified()
        memo = self._schema
        if memo is None or memo[0] is not model:
            _classes.data_classes(model)        # the record classes of the catalog's data types (D110)
            memo = self._schema = (model, _entities.Schema(model, self._closed_aliases(), self._retirements()))
        return _entities.Operations(self, self._source, memo[1])

    # -- migrations (phase 5; :mod:`proto_db.semantic.migrations`) ---------------------------------------------

    def _migration_items(self) -> list:
        """The migration statements in force, in composition order (the place of their first acceptance).  Without
        statements of this transaction's own, the stored root's view, computed once per root (D104)."""
        root, own = self._statements_source()
        if not own:
            return _statements.stored_migrations(root)
        stored = _statements.statement_items(root)
        return [item for item in _statements.applicable(stored + own)[0] if item["kind"] == "migration"]

    def _migrations(self, type_name: str, model: Mapping | None = None) -> list:
        """The migrations (Migration items) that convert a stored record of ``type_name``: those about the type or
        one of its supertypes, or about an element of one, in composition order.  ``[]`` when there are none, the
        common case, so a read without migrations converts nothing.  ``model`` is the verified catalog when the
        caller holds it (the entity operations do), so a read does not verify it again."""
        model = self._verified() if model is None else model
        memo = self._migrated
        if memo is None or memo[0] is not model:
            entities = model["entities"]
            ordered = [(_migrations.subject_type(entities, item["subject"]), item["value"])
                       for item in self._migration_items()]
            memo = self._migrated = (model, ordered, {})
        if not memo[1] or type_name not in model["entities"]:
            return []
        out = memo[2].get(type_name)
        if out is None:
            lin = set(_compose.linearization(model, type_name))
            out = memo[2][type_name] = [value for owner, value in memo[1] if owner in lin]
        return out

    def _closed_aliases(self) -> frozenset:
        """The ``(type, alias)`` pairs whose rename is ``complete``: an alias written no more (D78)."""
        entities = self._verified()["entities"]
        return frozenset((_migrations.subject_type(entities, item["subject"]), item["value"]["from"]["name"])
                         for item in self._migration_items()
                         if item["value"]["op"] == "rename" and item["value"]["state"] == "complete")

    def _retirements(self) -> dict:
        """``(type, name) -> op`` of every element a migration retired (a ``retire``, or the field an
        ``attribute_to_role`` replaced), by the element's name where it was declared: what a refused read names."""
        entities = self._verified()["entities"]
        return {(_migrations.subject_type(entities, item["subject"]), item["value"]["from"]["name"]): item["value"]["op"]
                for item in self._migration_items()
                if item["value"]["op"] in ("retire", "attribute_to_role") and "name" in item["value"]["from"]}

    def _conversion_reader(self, entity=None, model: Mapping | None = None, *,
                           notes: bool = True) -> "_migrations.ConversionReader":
        """What a conversion reads beyond the stored record (:class:`~proto_db.semantic.migrations.ConversionReader`):
        nothing but the record's identity ``entity`` (its cell's handle, when known), the catalog (the subtypes of
        a role's target), whether a cell a converted role names exists in the source's version (through a
        transaction, a CELL precondition) and the entity's notes in the source's version, read by a ``promote_note``
        only (through a transaction, the entity's key in ``__semanticNotes``; D82).  With ``notes`` false (a version a
        role binds: its record carries no version, so the notes of that version cannot be resolved) no note is read,
        and a ``promote_note`` does not apply."""
        source = self._source
        reads = None if entity is None or not notes else (lambda: self._notes_of(entity.name))
        return _migrations.ConversionReader(entity=entity, model=self._verified() if model is None else model,
                                            exists=lambda name: source.get_mutable(name) is not None, notes=reads)

    def _converted(self, record, model: Mapping | None = None, entity=None, *, notes: bool = True):
        """The stored record ``record`` as the migrations of its type describe it
        (:func:`~proto_db.semantic.migrations.convert`); ``record`` itself when none applies.  A saved record converts
        to the same object on every read of the session (its identity and oid are stable); refused with the space
        root held (P-C).  ``entity`` is the record's identity (its cell's handle) when the caller knows it: a
        ``relation_to_relationship`` gives it to the holder role of the atoms it reads.  ``notes`` false converts
        without the entity's notes (a bound version, D82)."""
        type_name = getattr(type(record), "__type_name__", None)
        if type_name is None:
            return record
        found = self._migrations(type_name, model)
        if not found:
            return record
        pointer = getattr(record, "atom_pointer", None)
        key = None if pointer is None else (pointer, id(found), None if entity is None else entity.name, notes)
        if key is not None:
            memo = self._conversions.get(key)
            if memo is not None and memo[0] is found:
                return memo[1]
        converted = _migrations.convert(record, found, self._conversion_reader(entity, model, notes=notes))
        if key is not None:
            self._conversions[key] = (found, converted)
        return converted

    def declare_migration(self, op: str, subject: str, *, to: Mapping | None = None, conversion=None,
                          reason: str | None = None) -> str:
        """Propose a statement of kind ``migration`` (spec section 7; decision D78) that declares ``op`` on
        ``subject`` (``Type.name`` by its current name, or ``Type`` for a ``retire`` of the type), and return its
        id; :meth:`accept` makes it compose.  ``to`` states the change: ``{"name": new name}`` for a ``rename``,
        ``{"value_type": kind}`` for a ``change_type``, nothing for a ``retire``, ``{"enforced": True}`` or
        ``{"required": True}`` for a ``tighten`` (whose acceptance runs the promotion audit; :meth:`promote` proposes
        and accepts in one transaction).  ``conversion`` (an expression
        tree, or its text) states how an old value becomes a new one: required by a ``change_type``; it reads the
        stored record only.  Declaring rewrites nothing.  ``ProtoValidationError`` for what a migration may not
        change (:func:`~proto_db.semantic.migrations.check_declarable`: a name read by the catalog, a name that is
        taken or perennial, E3); ``ProtoNotSupportedError`` for an operation a later phase builds."""
        self._writing()
        value = _migrations.declared(self._verified(), op, subject, to=to, conversion=conversion)
        return self._propose_migration(subject, value, reason=reason)

    def extend(self, type_name: str, *, elements: Sequence[Mapping], entity: Mapping | None = None,
               module: str = "data") -> str:
        """Propose a data extension of ``type_name`` (spec section 10.1; decision D76): a statement of kind
        ``data_extension`` whose value is an Extension record of the data module ``data:<module>`` declaring
        ``elements`` (items of the neutral model: fields and computed attributes, roles, operational rules; an
        ``expression`` may be given as text) and the free entity-level fields ``entity``; return its id.
        :meth:`accept` makes it compose, after the code modules and before every other statement (spec section
        4.3).  A data module declares no behaviour and changes no structural field without a migration
        (``ProtoValidationError``, :func:`~proto_db.semantic.statements.check_statement`), and reuses no name a
        migration made perennial (E3).  A database extended by data opens with the code modules alone: only the code
        layer is verified against the code (spec section 4.4)."""
        self._writing()
        value = _statements.extension_item(type_name, elements, entity=entity, module=module)
        item = {"id": _statements.new_statement_id(), "kind": "data_extension", "subject": type_name, "value": value,
                "status": "proposed"}
        return self._write_statement(item, changes=False)

    def declare_type(self, type_name: str, *, supertypes: Sequence[str] = (), elements: Sequence[Mapping] = (),
                     entity: Mapping | None = None, module: str = "data") -> str:
        """Propose a new entity type as data (decision D110): a statement of kind ``data_type`` about ``type_name``
        (a free type name, such as ``acme.service.Visit``) whose value is the Extension record of the data module
        ``data:<module>`` that declares the type with ``supertypes`` (entity types of the model, code or data),
        ``elements`` (fields, computed attributes by expression, roles and rules, as :meth:`extend` takes them) and
        the descriptive entity-level fields ``entity`` (``meaning``, ``label``, ``help``, ``synonyms``); return its
        id.  :meth:`accept` makes it compose in layer 2, in commit order with the data extensions, after the code
        modules and before every other statement; its records are then created, read, queried, noted and
        reclassified through the session as a code type's, their class built from the catalog.  The type's own
        fields may be required and its own rules enforced (it has no stored records); what it adds to existing
        types follows the data-extension rules (an inverse on an existing type is optional there).  Refused
        (``ProtoValidationError``): a name that is taken or perennial, a supertype that is unknown, retired or a
        relationship, behaviour (an intent), a maintained aggregate, a default.  Never retracted nor replaced: a
        data type is retired by a migration, and extended by :meth:`extend`."""
        self._writing()
        value = _statements.data_type_item(type_name, supertypes=supertypes, elements=elements, entity=entity,
                                           module=module)
        item = {"id": _statements.new_statement_id(), "kind": "data_type", "subject": type_name, "value": value,
                "status": "proposed"}
        return self._write_statement(item, changes=False)

    def _propose_migration(self, subject: str, value: dict, *, reason: str | None) -> str:
        """Write the ``migration`` statement ``proposed`` about ``subject`` whose value is ``value`` (a declared
        Migration item, :func:`~proto_db.semantic.migrations.declared`); return its id."""
        item = {"id": _statements.new_statement_id(), "kind": "migration", "subject": subject, "value": value,
                "status": "proposed"}
        if reason is not None:
            item["reason"] = reason
        return self._write_statement(item, changes=False)

    # -- notes (phase 6; :mod:`proto_db.semantic.notes`; decision D82) ---------------------------------------------

    def _notes_of(self, cell: str) -> dict:
        """The notes of the entity whose cell is ``cell`` in the source's view, ``{name: value}``: a snapshot's, or the
        transaction's with its own pending notes (the read recorded: the entity's key in ``__semanticNotes``)."""
        from ..transactions import Snapshot
        source = self._source
        if isinstance(source, Snapshot):
            return entity_notes(notes_value(source.get_root_object(NOTES_ROOT)), cell)
        return source._semantic_notes(cell)

    def note(self, handle, name: str, value) -> None:
        """Set the note ``name`` of the entity ``handle`` (a handle, or a version of an entity from the session) to
        ``value``, a canonical value; ``None`` removes it (spec section 10.2; decision D82).  A note is stored in the
        root ``__semanticNotes``, never in the entity's record: reading ``version.name`` still returns ``None``, and a
        plain :meth:`update` of the name is still refused.  A name the type declares is ``ProtoValidationError``
        ("write the field"), and so is a name a subtype declares or a migration made perennial (E3), a name that is not
        an identifier, and a link to an entity (:mod:`proto_db.semantic.notes`).  The unit of the write is the
        entity's key in ``__semanticNotes``; the catalog is a precondition of it too."""
        self._writing()
        operations = self._operations()
        with self._guard():
            handle = operations.handle(handle, "note")
            _, type_name = operations.record(handle, f"note({handle.name!r})")
            _notes.check_name(operations.schema.model, type_name, name)
            self._transaction()._add_note(handle.name, name, _notes.checked_value(value))

    def notes(self, handle) -> dict:
        """The notes of the entity ``handle`` (a handle, or a version of an entity from the session) in the session's
        version, ``{name: value}`` (``{}`` when it has none); a transaction's session sees its own notes, and records
        the read.  A copy: changing it changes nothing stored."""
        operations = self._operations()
        with self._guard():
            handle = operations.handle(handle, "notes")
            operations.record(handle, f"notes({handle.name!r})")
            return copy.deepcopy(self._notes_of(handle.name))

    def notes_usage(self, type_name: str | None = None) -> dict:
        """How the notes of the session's version are used: ``{type: {note name: number of entities that carry
        it}}``, each entity under the type of its record; with ``type_name``, the entities of that type and its
        subtypes only (``ProtoValidationError`` for a type the catalog does not describe).  The evidence a
        ``promote_note`` migration acts on; a promoted note is kept (notes are history), so its name keeps being
        counted, and the notes of a cell that no longer exists are not.  A transaction's session reads the version it
        started from, without entering a read set (a report, as :meth:`reports`)."""
        from ..transactions import Snapshot
        self._unscoped_only("The usage of the notes")
        model = self._verified()
        source = self._source
        if isinstance(source, Snapshot):
            table, read = notes_value(source.get_root_object(NOTES_ROOT)), source.get_mutable
        else:
            with source._lock:
                source._check_active()
                objects = source._objects
            table, read = notes_root(objects), source.snapshot_mutable
        items = [] if table is None else [(cell, entity_notes(table, cell)) for cell, _ in table.items()]

        def type_of(cell: str):
            record = read(cell)
            return None if record is None else getattr(type(record), "__type_name__", None)
        return _notes.usage(model, items, type_of, type_name)

    # -- reading ----------------------------------------------------------------------------------------

    def catalog(self) -> dict:
        """The catalog model of the version (``module_set``, ``modules``, ``entities``; the neutral model of
        :mod:`proto_db.catalog.model`), verified on first use (see the module docstring).  A copy: changing
        it changes nothing stored."""
        return copy.deepcopy(self._verified())

    def describe(self, type_name: str, *, qualifiers: Mapping | None = None) -> dict:
        """The composed entity ``type_name`` of the version: its fields, attributes, roles, intents,
        constraints, provenance and certification, plus ``kind`` (``entity`` or ``relationship``), ``migrations``
        when there are any (``[{"id", "op", "state", "from", "to"}]``, the migrations in force about the type, a
        supertype or an element of one, in composition order; decision D78; a retired element or type is not
        described), ``key_level`` for a relationship with a key (``structural`` when it is enforced, ``key_enforced``;
        ``not_enforced`` for a key a catalog stored before keys were enforced, until a promotion audits it; Task 21),
        ``identified`` (true) for a relationship whose atoms live in cells of their own (D108; absent otherwise),
        ``validity`` (``{"start", "end", "kind"}``) for a type whose records have a period (D109; absent otherwise),
        ``reports`` and ``write_reports`` when there are any (constraint name -> the rule's latest audit report,
        :meth:`reports`, and the report of the latest write that violated it since, :meth:`write_reports`; D77, D99)
        and, when there are any, ``notes`` (``{subject: {kind: value}}``: the statements in force about the type and its elements
        whose kinds do not compose, spec section 4.2; absent means none; a hidden label is never shown).  With ``qualifiers`` (a map from ``str``), the
        view of spec section 4.6: the statements whose qualifiers are a subset of those given compose after the
        unqualified ones, most specific last.  Two statements in force of one subject and kind and equal specificity
        (unqualified ones included) that disagree are reported under ``conflicts`` and neither applies
        (:func:`~proto_db.semantic.statements.applicable`).  In a qualified view, an attribute a qualified defined
        concept composed (one stored before such statements were refused) carries ``not_computed``, the plain reason
        no query computes it (D101).  A type the catalog does not describe is ``ProtoValidationError``."""
        model, found = self._view(qualifiers)
        described = _compose.describe(model, type_name, notes=found["notes"], conflicts=found["conflicts"])
        lin = _compose.linearization(model, type_name)
        migrations = [{"id": item["id"], "op": item["value"]["op"], "state": item["value"]["state"],
                       "from": copy.deepcopy(item["value"].get("from")), "to": copy.deepcopy(item["value"].get("to"))}
                      for item in self._migration_items()
                      if _migrations.subject_type(model["entities"], item["subject"]) in lin]
        if migrations:
            described["migrations"] = migrations
        if "roles" in described and described.get("key"):
            # Task 21, D84: an enforced key refuses at commit; one a catalog stored before keys were enforced is
            # described until a promotion audits it.
            described["key_level"] = "structural" if described.get("key_enforced") else "not_enforced"
        scope = described.get("scope")
        if scope is not None and scope.get("unique_across_slices"):
            # A key unique across slices: a uniqueness refusal may say that a record exists in another slice (D115).
            described["known_disclosures"] = [{"kind": "unique_across_slices",
                                               "key": list(scope["unique_across_slices"])}]
        reported = () if self._principal is not None else \
            (("reports", self.reports()), ("write_reports", self.write_reports()))     # every slice: unscoped only
        for key, reports in reported:
            shown = {constraint["name"]: reports[_rules.rule_name(type_name, constraint)]
                     for constraint in described.get("constraints", ())
                     if _rules.rule_name(type_name, constraint) in reports}
            if shown:
                described[key] = shown
        if qualifiers:
            self._mark_not_computed(described)
        return described

    def _mark_not_computed(self, described: dict) -> None:
        """Mark, in the qualified description ``described``, each attribute a qualified defined concept composed
        (one stored before such statements were refused, D101) with ``not_computed``, the plain reason no query
        computes it: queries read the model without qualifiers."""
        stored, own = self._statement_items()
        qualified = _statements.qualified_concepts(stored + own)
        for element in described.get("attributes", ()) if qualified else ():
            if any(origin in qualified for origin in element.get("provenance", ())):
                element["not_computed"] = _NOT_COMPUTED

    def describe_enumeration(self, name: str) -> dict:
        """The named enumeration ``name`` of the version (spec section 11, D84): ``{"name", "values", "enforced",
        "meaning"?, "level", "fields"}``, ``level`` ``structural`` for an enforced enumeration (a write of another value
        is refused) and ``described`` otherwise (published, never checked), ``fields`` the fields that name it
        (:func:`~proto_db.semantic.compose.describe_enumeration`).  What each value means is a ``value_meaning``
        statement about a field's value (``Type.field=value``), described with the field's type.  An unknown name is
        ``ProtoValidationError``."""
        return _compose.describe_enumeration(self._verified(), name)

    def coverage(self, type_name: str) -> dict:
        """How much of ``type_name``'s data has values in the session's version, and the source of each entity's
        current version (:func:`~proto_db.semantic.statements.coverage`, a history walk: a report, never a hot
        path).  The pending writes of a transaction are not counted: the report reads the version it started
        from."""
        from ..transactions import Snapshot
        source = self._source
        at = source if isinstance(source, Snapshot) else source.snapshot_ref
        return _statements.coverage(source._database, type_name, at=at)

    def statement_view(self, qualifiers: Mapping | None = None) -> dict:
        """What the statements in force say in the view ``qualifiers`` (``None``: unqualified), beyond the composed
        catalog: ``{"notes", "conflicts", "hidden_labels"}`` (:func:`~proto_db.semantic.statements.view`), every
        subject included.  ``hidden_labels`` holds texts never shown to an agent: the agent interface uses it to
        match terms only."""
        return self._view(qualifiers)[1]

    def _view(self, qualifiers: Mapping | None = None) -> tuple:
        """``(model, view)``: the catalog model of the view ``qualifiers`` (the verified catalog when there are
        none) and what the statements say in it (:func:`~proto_db.semantic.statements.view`)."""
        model = self._verified()
        stored, own = self._statement_items()
        stored, own = self._in_slice(stored, own)
        if qualifiers is None or (isinstance(qualifiers, Mapping) and not qualifiers):
            return model, _statements.view(stored + own)
        if not isinstance(qualifiers, Mapping) or any(type(key) is not str or not key for key in qualifiers):
            raise ProtoValidationError(f"qualifiers is a map from a non-empty str to a value, not {qualifiers!r}")
        given = {key: canonical(value) for key, value in qualifiers.items()}
        found = _statements.view(stored + own, given, code_model=_store.code_model(model))
        return found.pop("model"), found

    def verbalization(self, type_name: str, *, qualifiers: Mapping | None = None, language: str = "en") -> list:
        """The sentences that say what the roles and rules of ``type_name`` state in the view ``qualifiers``
        (:func:`~proto_db.semantic.verbalize.verbalize`): derived from the composed catalog on every call, never
        stored (spec section 8.4)."""
        return _verbalize.verbalize(self._view(qualifiers)[0], type_name, language=language)

    def verified_queries(self, type_name: str) -> list:
        """The ``verified_query`` statements in force about ``type_name``, in commit order:
        ``[{"id", "question", "tree", "parameters"?}]``, the tree as a plain query tree (spec section 8.3), and
        ``parameters`` (``{name: value kind}``) when it declares any: its tree reads each as ``["param", name]``,
        which :func:`~proto_db.semantic.statements.bind_parameters` binds (Task 22f).  A type the catalog does
        not describe is ``ProtoValidationError``."""
        if type_name not in self._verified()["entities"]:
            raise ProtoValidationError(f"The semantic catalog describes no type {type_name!r}")
        return [_verified_form(item) for item in self._verified_items() if item["subject"] == type_name]

    def verified_query(self, statement_id: str) -> dict | None:
        """The ``verified_query`` statement ``statement_id`` when it is in force, as :meth:`verified_queries` gives
        it plus its ``subject``; ``None`` when there is none (not a statement, not of that kind, or not in force)."""
        return next((dict(_verified_form(item), subject=item["subject"]) for item in self._verified_items()
                     if item["id"] == statement_id), None)

    def commit_report(self) -> list:
        """The commit report of the session's version (decision D77): the reports of the ``warned`` and ``audited``
        rules that the commit which wrote this version violated with its semantic writes, each ``{"rule", "kind":
        "commit", "version", "checked", "conforming", "exempted", "violators"}`` (``violators`` a list of at most
        :data:`~proto_db.semantic.rules.REPORT_SAMPLE` cell names), in rule order; ``[]`` when it violated none.  A
        transaction's session reads the version it started from (its own commit's report is the next version's),
        without entering a read set."""
        from ..transactions import Snapshot
        self._unscoped_only("The commit report")
        source = self._source
        if isinstance(source, Snapshot):
            return commit_reports(commit_report_value(source.get_root_object(COMMIT_REPORT_ROOT)))
        with source._lock:
            source._check_active()
            objects = source._objects
        return commit_reports(commit_report_root(objects))

    def reports(self) -> dict:
        """The latest audit report of each rule in the session's version (decision D77): ``{rule: {"rule", "kind":
        "audit", "version", "checked", "conforming", "exempted", "violators"}}``, ``version`` being the version the
        audit read (a report is about one version and never becomes stale).  A transaction's session reads the version
        it started from, without entering a read set (its own pending audit is the next version's)."""
        self._unscoped_only("The audit reports of the rules")
        return audit_reports(reports_value(self._version_root(REPORTS_ROOT)))

    def write_reports(self) -> dict:
        """What the writes found since each rule's latest audit, in the session's version (decision D99): ``{rule:
        {"rule", "kind": "commit", "version", "checked", "conforming", "exempted", "violators"}}``, the report of the
        latest commit that found a violation of the rule after its latest audit (:meth:`reports`), ``version`` the
        version that commit produced, ``checked`` the entities of the rule's type it wrote.  It outlives the commit
        report (:meth:`commit_report`, which the next commit replaces): a rule a write found violated is never read as
        unreported.  An audit of the rule removes its entry; a rule absent from it has had no violation found by a
        write since its latest audit (or ever, when it has none).  A transaction's session reads the version it started
        from, without entering a read set."""
        self._unscoped_only("The reports of the writes")
        return write_reports(write_reports_value(self._version_root(WRITE_REPORTS_ROOT)))

    def _version_root(self, name: str):
        """The value of the root ``name`` in the session's version (``None``: absent), unchecked: a snapshot's, or the
        version a transaction started from, read without entering its read set (the report roots' one reader)."""
        from ..transactions import Snapshot
        source = self._source
        if isinstance(source, Snapshot):
            return source.get_root_object(name)
        with source._lock:
            source._check_active()
            objects = source._objects
        return objects.get_at(name, None)

    def audit(self, rule: str) -> dict:
        """Audit the operational rule ``rule`` (``Type.constraint``) over every stored entity of its type, in the
        session's transaction, and return its report (:func:`~proto_db.semantic.rules.audit`); the commit stores
        it.  A session over a snapshot is read-only (``ProtoUserError``)."""
        return _rules.audit(self, rule)

    def verify_model(self) -> list:
        """The examples of the catalog's rules that do not behave as the rule states, ``[{"rule", "example",
        "expected": "conforming" | "violating", "got": bool}]`` (:func:`~proto_db.semantic.rules.verify_model`);
        empty when every example does."""
        return _rules.verify_model(self._verified())

    def _verified_items(self) -> list:
        stored, own = self._statement_items()
        return [item for item in _statements.in_force(stored + own) if item["kind"] == "verified_query"]

    def list_entities(self, filter: str | None = None) -> list:
        """The types the catalog describes, by type name: ``{"type_name", "label", "meaning"}`` each
        (``None`` for what the type does not declare).  With ``filter``, only the types whose type name,
        label, synonyms or meaning contain it, case-folded."""
        if filter is not None and not isinstance(filter, str):
            raise ProtoUserError(f"The filter of list_entities is a str or None, not {type(filter).__name__}")
        needle = None if filter is None else filter.casefold()
        out = []
        for type_name, entity in sorted(self._verified()["entities"].items()):
            if _migrations.is_retired(entity):
                continue                # a retired type is not current (D78)
            if needle is not None:
                texts = [type_name, entity.get("meaning", ""), *entity.get("label", {}).values(),
                         *entity.get("synonyms", ())]
                if not any(needle in text.casefold() for text in texts):
                    continue
            label = entity.get("label")
            out.append({"type_name": type_name, "label": None if label is None else dict(label),
                        "meaning": entity.get("meaning")})
        return out

    def version(self) -> dict:
        """The version the session reads: ``{"number": int, "ref": str}``, the ``ref`` being the base64 of
        the version's reference, which ``Database.snapshot_at`` takes once decoded (preflight F23)."""
        from ..transactions import Snapshot
        source = self._source
        if isinstance(source, Snapshot):
            number, ref = source.version, source.ref
        else:
            number, ref = source._db_root.version, source.snapshot_ref
        return {"number": number, "ref": base64.b64encode(ref).decode("ascii")}

    # -- entities and relations (Task 6; :mod:`proto_db.semantic.entities`) ----------------------------------

    def create(self, type_name: str, **fields):
        """Create an entity of ``type_name`` and return its handle (a ``MutableObject``): a cell named
        ``f"{type_name}#{uuid4().hex}"`` (R260) holding a record of the semantic class registered for the
        type (``ProtoNotSupportedError`` when this process has none).  ``fields`` are its fields and its
        ``one`` roles (handles or versions from the session), which are linked.  A missing required field,
        an unknown name, a computed attribute or a ``many`` end is ``ProtoValidationError``; so is a role
        target that is not of the declared type or one of its subtypes (R280)."""
        self._writing()
        return self._operations().create(type_name, fields)

    def get(self, handle) -> "_entities.Version":
        """The current version of the entity ``handle`` (a :class:`~proto_db.semantic.entities.Version`, whose
        ``record`` is the stored ``DBObject``)."""
        return self._operations().get(handle)

    def update(self, handle, **changes) -> None:
        """Change fields of the entity ``handle``.  Its maintained aggregates' owners move by deltas and the
        maintained keys over the changed fields are re-keyed, in this transaction.  A role is changed with
        :meth:`link` and :meth:`unlink`, never here (``ProtoValidationError``).  ``handle`` may name an atom of an
        identified relationship (D108): its fields are rewritten in its cell, checked as an entity's (its invariants,
        its relationship's key at commit), and its roles are never changed (unrelate it and relate a new one)."""
        self._writing()
        self._operations().update(handle, changes)

    def reclassify(self, handle, type_name: str) -> None:
        """Change the type of the entity ``handle`` to ``type_name`` (spec section 7.6; D78): its record is written as
        a record of ``type_name`` with the same fields, in the same cell, so its identity, its history and every link
        to it are kept (in the prototype model, a change of parent).  ``type_name`` is the type the cell is named for
        or one of its subtypes (R260; ``ProtoValidationError`` naming R260 otherwise); a stored value ``type_name``
        does not declare, or a required field it lacks, is ``ProtoValidationError``, and so is an inverse end whose
        other side does not accept ``type_name``.  The invariants of the new type are checked as for any write."""
        self._writing()
        self._operations().reclassify(handle, type_name)

    def link(self, source, role: str, target) -> None:
        """Link ``target`` to the role ``role`` of ``source``: both ends and every maintained aggregate along
        the inverses are updated.  A ``one`` end already linked is refused (unlink it first)."""
        self._writing()
        self._operations().link(source, role, target)

    def unlink(self, source, role: str, target) -> None:
        """Undo :meth:`link`: both ends and the aggregates along the inverses are updated."""
        self._writing()
        self._operations().link(source, role, target, add=False)

    def relate(self, type_name: str, **roles_and_fields) -> "_entities.Version":
        """Create an atom of the relationship ``type_name`` with every role and its fields, and add it to the
        collection at each role's inverse end (one atom, referenced by every end).  A version-bound role
        stores ``{"entity": handle, "version": version}``.  An atom of an identified relationship (D108) is created
        in a cell of its own, each end holds its handle, and the version returned has that handle as its
        ``entity``."""
        self._writing()
        return self._operations().relate(type_name, roles_and_fields)

    def unrelate(self, atom, /, **roles_and_fields) -> None:
        """Undo :meth:`relate`: remove one atom from every end that holds it, and move the aggregates along them.
        ``atom`` is the atom's version (as :meth:`relate` or a read gave it), or the relationship's type name with
        every role and, when needed to tell atoms apart, some of its fields: exactly one atom must match.  An ordinary
        semantic write (the owners it reads are preconditions of the commit, which checks the lower bounds of their
        ends: removing the last line of an order whose ``lines`` are ``1..*`` is refused).  It is the way to remove an
        atom without a raw write, a duplicate under a relationship key or a violator of a rule included.  An atom
        of an identified relationship (D108) is also given by its handle; its cell is removed with it (earlier
        versions keep it), and it is refused while one of the atom's own ends holds something."""
        self._writing()
        self._operations().unrelate(atom, roles_and_fields)

    def supersede(self, atom, at, /, **changes) -> "_entities.Version":
        """Record a change in the world (valid time, D109): the atom ``atom`` of an identified relationship with a
        period (its handle or its version) stops holding at ``at`` and a successor holds from then on.  Its end is
        set to ``at`` and a new atom is related with the same roles, its fields those of the atom updated by
        ``changes`` (fields only: no role, no bound of the period), its start ``at`` and its end the atom's end (open
        when it was).  ``at`` is a value of the period's kind, later than the atom's start and, when its end is
        given, earlier than it.  One operation: both writes or neither, and the commit checks the relationship key
        over both periods.  Returns the successor's version.  A correction (the value was always another) is
        :meth:`update`, which keeps the period; an entity's period is its existence, so an entity is never
        superseded: end it with an update of its end field."""
        self._writing()
        return self._operations().supersede(atom, at, changes)

    def invoke(self, target, intent: str, /, **arguments):
        """Invoke the intent ``intent`` on the entity ``target`` (a handle, or a version from the session) with
        ``arguments`` by parameter name: what calling it on a version does (``order.add_line(product, 2,
        price)``; spec sections 4 and 9).  Its ``requires`` is checked on the target, its implementation runs
        through D62 resolution with ``intent_context()`` bound (R278), and a result that is a new version of
        the receiver updates the target (the target's current version is returned), applied at once.  Called
        while an intent runs, it runs as part of that intent.

        In a session opened with a principal (D139) it is the one write allowed: the target must be a record the
        principal reads, its type must declare the intent, a role of the principal must open it (``proto.Role``'s
        ``intents``), a principal of kind ``agent`` may apply only an intent declared ``agent="allowed"``, and every
        entity the arguments name must be one it reads, and its ``requires`` must hold on what the principal reads; a
        target that does not exist, one out of scope and an intent no role opens are refused alike
        (``intent.unavailable``).  The intent's body then reads in the principal's slice, unless the intent declares
        ``runs_as="definer"`` (D149); its writes and every structural check read all the data, and the commit is made
        as the principal (W5).  See :mod:`proto_db.semantic.intents`."""
        running = _RUNNING.get()
        if running is None:
            if self._principal is not None:
                return _intents.invoke_as(self, target, intent, arguments)
            self._writing()
        elif isinstance(running, _entities.CallerContext) and running.reads.session is self:
            return running.invoke(target, intent, arguments)    # a version of an intent run in the caller's slice
        return self._operations().invoke(target, intent, arguments)

    def navigate(self, source, role: str):
        """The role ``role`` of ``source`` (a handle or a version): a version for a ``one`` end (the bound
        version for ``binding="version"``; for ``binding="lineage"``, the member of the target's lineage whose period
        holds at the session's ``valid_at``, else now, or ``None`` when none does), ``None`` when nothing is linked, or
        the :class:`~proto_db.semantic.entities.Members` of a ``many`` end (members, never entries; with a session
        ``valid_at``, only the members whose period holds then, when they have one: D111)."""
        return self._operations().navigate(source, role)

    def lineage(self, handle) -> list:
        """The lineage of ``handle`` (a handle or a version of a record of a type with a period; D111): every member
        that precedes it or succeeds it through the links ``supersede`` writes, itself included, in the order of
        their periods (then by cell name), each ``{"entity": handle, "start": ..., "end": ... (None when open),
        "predecessors": (handles...), "successors": (handles...)}``.  A record never superseded is a lineage of one."""
        return self._operations().lineage(handle)

    def query(self, tree, *, members: bool = False, selection=None) -> dict:
        """Run the query ``tree`` (spec section 11) on the session's version: ``{"rows", "explain", "version",
        "query", "terms"}``.  The session's single query engine (preflight F18): see
        :mod:`proto_db.semantic.entities`, "The query engine".  With ``members=True``, a query without an
        aggregate also answers ``"members"``, the :class:`~proto_db.semantic.entities.Version` each row reads.
        With ``selection`` (a callable from a member's type name to the paths to select), each row evaluates
        only the paths it gives for that member's type.  An evaluation failure propagates tagged with the part
        of the query it arose in (see :func:`~proto_db.semantic.entities.scrubbed`).  A comparison or a computation
        across the kinds the catalog declares (a date compared with a text) is refused before anything is read, and so
        is a comparison with a value outside a field's enforced ``values``; one outside values that are only described
        runs, and the answer carries the ``undeclared_value`` warning in ``"diagnostics"`` (absent when there is none),
        so a 0 is never silent (:func:`~proto_db.semantic.diagnostics.refuse_before_reading`, the one check of every
        query: Task 22h, D93; Task 22k; D28's "false" stays where no kind is declared).  A ``sum``, ``min``, ``max`` or
        ``avg`` over an attribute with a ``<dimension>:<path>`` unit also carries in ``"diagnostics"`` the
        ``mixed_units`` finding :func:`~proto_db.semantic.diagnostics.diagnose` gives (the same computation,
        :func:`~proto_db.semantic.diagnostics.unit_findings`), its probe read through this session, so the finding
        judges the data the rows read (a transaction's own writes included; the probe's reads enter its read set as
        the query's do): an ``error`` when a group holds more than one unit, a ``warning`` when the unit cannot be
        checked.  Carried, never refused: the query answered as before, and the answer says its number may add
        different units (Task 22m, D102).  A refusal of an attribute that only a stored qualified defined concept of
        the type defines says that no query computes it (D101), and one that conflicting defined concepts define names
        the conflict (D130).  A tree with ``since`` (the version a series started
        at: a ``ref`` an answer gave, or a version number; no later than, and in the history of, the version read)
        carries a ``definition_changed`` caveat for each element it reads whose definition differs between the
        catalog at ``since`` and the catalog it reads, after the rule caveats (issue #8, D105;
        :meth:`_definition_caveats`).

        A tree with ``valid_at`` (a ``date`` or a ``datetime``, of the kind of the periods it reads; D109) reads the
        world at that instant: every record of a type with a period that the query reads (its extent, the members of a
        ``via`` or of an aggregate, the target a path follows, at any depth, through computed attributes and defined
        concepts too) is kept only when its period holds then (``start <= valid_at < end``, an absent end open), and
        a maintained aggregate over such records is computed over those that hold, not read as stored.  Types without
        a period are unaffected, and ``as_of`` composes with it (the database as it stood at a version, about the
        world at an instant).  Without ``valid_at``, a query that reads a type with a period reads every period and
        carries, after the rule caveats, ``{"kind": "valid_time_unrestricted", "type_name"}`` once per such type, in
        name order, then ``{"kind": "valid_time_now", "type_name"}`` once per type it read through a role bound by
        lineage, which resolves at the current date instead (D131; a type read both ways carries both).  A ``valid_at`` of another kind than a period the query reads is refused before reading.  A query
        without ``valid_at`` on a session opened with one takes the session's (the answer's ``query`` states it), and
        a path step through a role bound by lineage reads the member of the lineage that holds at the query's
        ``valid_at``, else now (D111)."""
        return self._query(tree, members=members, selection=selection)

    def _dated(self, tree):
        """``tree`` with the session's ``valid_at`` when it gives none (D111)."""
        if self._valid_at is None or not isinstance(tree, Mapping) or "valid_at" in tree:
            return tree
        return {**tree, "valid_at": self._valid_at}

    def _query(self, tree, *, members: bool = False, selection=None, units: bool = True) -> dict:
        """:meth:`query`; ``units=False`` leaves the unit findings out, for a caller that has them already or drops
        them (the agent's checked mode and the experiment's baseline), so their probe is never paid twice."""
        from .diagnostics import refuse_before_reading, unit_findings
        _entities.check_query(tree)
        tree = self._dated(tree)
        with self._explaining_qualified():
            warnings = refuse_before_reading(self, tree)
            answer = self._operations().query(tree, with_members=members, selection=selection)
        if units:
            warnings += unit_findings(self, tree)
        if warnings:
            answer["diagnostics"] = warnings
        return answer

    def check_declared(self, tree) -> None:
        """Refuse (``ProtoValidationError``) the query ``tree`` as :meth:`query` refuses it before reading anything:
        a tree that is not a query, or one that names what the catalog does not declare (an ``of_type``, a step of
        its ``from`` path, an attribute or a role a term reads), or a ``since`` that is no version in the history of
        the version read (D105), or a ``valid_at`` of another kind than a period it reads, or the operator
        ``valid_at`` on records without a period (D109); nothing is read but the catalog and the history, nothing is
        run.  What the
        agent-facing ``check_query`` refuses beside its diagnostics, so that it refuses what ``query`` refuses."""
        _entities.check_query(tree)
        tree = self._dated(tree)
        with self._explaining_qualified():
            self._operations().check_declared(tree)
        if "since" in tree:
            self._since_version(tree["since"])

    # -- definitions that changed since a version (issue #8, D105) --------------------------------------------------

    def _read_snapshot(self):
        """A read-only snapshot of the version the session reads (the session's own snapshot, or the version its
        transaction started from)."""
        from ..transactions import Snapshot
        source = self._source
        if isinstance(source, Snapshot):
            return source
        return source.database.snapshot_at(source.snapshot_ref)

    def _since_version(self, since):
        """The version a query's ``since`` names, as ``(snapshot, {"number", "ref"})``, or ``None`` when it is the
        version the session reads and the session reads that version's stored catalog (no definition can differ; a
        transaction with pending installs or statement changes compares its own catalog with its base).  ``since`` is the ``ref`` an answer gave or a version
        number (``history``'s); it must name the version read or one before it **in its history**: a later version,
        a ref of another database or one that does not decode, a number past the version read, and anything else are
        ``ProtoValidationError`` (checked by walking back from the version read to it, so the cost grows with how far
        back the series starts, never further)."""
        from ..errors import ProtoReferenceError
        read = self._read_snapshot()
        number = read.version
        database = read.database
        # A transaction whose own installs or statement changes alter the catalog it reads compares that catalog with
        # its base too: the version read is the base, the catalog read is not (fix round 1, I4).
        same = (read, {"number": read.version, "ref": base64.b64encode(read.ref).decode("ascii")}) \
            if self._pending_catalog() else None
        if isinstance(since, str):
            try:
                target = database.snapshot_at(since)
            except ProtoReferenceError as error:
                raise ProtoValidationError(f"A query's 'since' is not the 'ref' of a version of this database: "
                                           f"{error}") from None
            if target.ref == read.ref:
                return same
            wanted = target.version
        elif type(since) is int and since >= 0:
            target, wanted = None, since
        else:
            raise ProtoValidationError(f"A query's 'since' is the 'ref' of a version an answer gave (a base64 string) "
                                       f"or a version number from history (an int of at least 0), not {since!r}")
        if wanted > number:
            raise ProtoValidationError(f"A query's 'since' names version {wanted}, later than the version the query "
                                       f"reads ({number}): a series starts no later than the point it reads")
        if wanted == number and target is None:
            return same
        for entry in database._versions_from(read):
            if entry.version == wanted:
                found = database.snapshot_at(entry)
                if target is not None and found.ref != target.ref:
                    break
                return found, {"number": found.version, "ref": base64.b64encode(found.ref).decode("ascii")}
            if entry.version < wanted:
                break
        raise ProtoValidationError(f"A query's 'since' names a version ({wanted}) that is not in the history of the "
                                   f"version the query reads ({number})")

    def _pending_catalog(self) -> bool:
        """Whether the catalog the session reads is its transaction's own (pending installs or statement status
        changes), not the stored catalog of the version it started from."""
        from ..transactions import Snapshot
        source = self._source
        if isinstance(source, Snapshot):
            return False
        with source._lock:
            source._check_active()
            return bool(source._registry_pending()) or bool(source._statements_change)

    def _definition_caveats(self, model: Mapping, types, tree: Mapping, since) -> list:
        """The ``definition_changed`` caveats of the query ``tree`` over members of ``types``, read through ``model``
        (the catalog of the version the session reads), against the catalog of ``since`` (:meth:`_since_version`):
        one per element the tree reads whose definition differs (:func:`~proto_db.semantic.rules.definition_changes`),
        ``{"kind": "definition_changed", "element", "since", "version", "changed", "paths", "statements"}``, in element
        order.  ``statements`` are the committed statements about the element (its subject, or a data extension that
        states it) of a kind that defines (:data:`DEFINING_KINDS`) that changed what is in force (accepted, replaced or
        retracted, :data:`TOOK_EFFECT`) and whose commit produced a version in ``(since, version read]``, in commit
        order: ``{"id", "kind", "status", "version": {"number"}, "attribution",
        "reason"}``, ``status`` what the record did (:func:`~proto_db.semantic.statements.act`, as ``history`` says it)
        and ``attribution`` who wrote it (:func:`~proto_db.semantic.statements.attributions`).  Empty when a module
        install made the change: no statement explains it.  A version without a catalog (before the first install)
        has no definitions: every element read is ``added``."""
        snapshot, since_version = since
        then = semantic(snapshot)
        since_model = then._verified() if snapshot._reader_names() else {"entities": {}}
        stored, own = self._statement_items()
        then_items = then._statement_items()[0] if snapshot._reader_names() else []
        changes = _rules.definition_changes(
            model, since_model, types, tree,
            _rules.qualified_definitions(model["entities"], stored + own),
            _rules.qualified_definitions(since_model["entities"], then_items))
        if not changes:
            return []
        read = self._read_snapshot()
        version = self.version()
        window = [_statements.statement_view(item) for item in sorted(stored, key=_statements._order)
                  if item["transaction"] is not None and since_version["number"] < item["transaction"] <= read.version
                  and item["kind"] in DEFINING_KINDS]
        by_id = {item["id"]: item for item in stored}
        window = [item for item in window if _statements.act(item, by_id) in TOOK_EFFECT]
        about = {change.element: [item for item in window
                                  if _statement_keys(item, model, since_model, by_id) & change.keys]
                 for change in changes}
        who = _statements.attributions(read.database, read, [item for items in about.values() for item in items])
        return [{"kind": "definition_changed", "element": change.element, "since": dict(since_version),
                 "version": dict(version), "changed": list(change.changed), "paths": list(change.paths),
                 "statements": [{"id": item["id"], "kind": item["kind"], "status": _statements.act(item, by_id),
                                 "version": {"number": item["transaction"]}, "attribution": who[item["id"]],
                                 "reason": item["reason"]} for item in about[change.element]]}
                for change in changes]

    @contextlib.contextmanager
    def _explaining_qualified(self):
        """Re-raise a refusal of an undeclared attribute (marked ``undeclared``, ``(type, name)``, by the query
        engine) that a stored qualified defined concept of that type, a supertype or a subtype defines (one stored
        before such statements were refused, D101) with the reason the query does not see it: queries read the
        model without qualifiers.  The match is on the type and the name the refused term resolves to, never on the
        message; any other refusal propagates as it is."""
        try:
            yield
        except ProtoValidationError as error:
            undeclared = getattr(error, "undeclared", None)
            subject = self._qualified_subject(undeclared)
            conflict = None if subject is not None else self._conflicting_concept(undeclared)
            if subject is None and conflict is None:
                raise
            if subject is not None:
                explained = ProtoValidationError(
                    f"{error}; it is defined only by the defined concept {subject!r} stated under qualifiers, which no "
                    f"query computes: queries read the model without qualifiers (retract it and state it again "
                    f"without qualifiers).")
            else:
                explained = ProtoValidationError(f"{error}; {conflicting_concept_reason(conflict)}.")
            explained.__dict__.update(error.__dict__)        # its marks (semantic_plain, the part it arose in) kept
            if subject is not None:
                explained.qualified_concept = subject
            else:
                explained.conflicting_concept = conflict
            raise explained from None

    def _conflicting_concept(self, undeclared):
        """``{"subject", "statements"}`` of the defined concepts in force that conflict in the unqualified view (the
        one queries read, so the composition applies none of them, spec section 4.6) and define the name of
        ``undeclared`` (``(type, name)``) on that type, one of its supertypes or one of its subtypes; ``None`` when
        no conflict does (D130)."""
        if undeclared is None:
            return None
        base, name = undeclared
        stored, own = self._statement_items()
        model = self._verified()
        if model is None or base not in model["entities"]:
            return None
        related = _compose.subtypes(model, base)
        _, conflicts = _statements.applicable(stored + own)
        for conflict in sorted(conflicts, key=lambda c: c["subject"]):
            owner, _, concept = conflict["subject"].rpartition(".")
            if conflict["kind"] == "defined_concept" and concept == name and owner in model["entities"] and (
                    owner in related or base in _compose.subtypes(model, owner)):
                return {"subject": conflict["subject"], "statements": list(conflict["statements"])}
        return None

    def _qualified_subject(self, undeclared):
        """The subject ``Type.name`` of a qualified defined concept in force that defines the name of ``undeclared``
        (``(type, name)``) on that type, one of its supertypes or one of its subtypes, or ``None``."""
        if undeclared is None:
            return None
        base, name = undeclared
        stored, own = self._statement_items()
        model = self._verified()
        related = _compose.subtypes(model, base)
        for subject in sorted(_statements.qualified_concepts(stored + own).values()):
            owner, _, concept = subject.rpartition(".")
            if concept == name and owner in model["entities"] and (
                    owner in related or base in _compose.subtypes(model, owner)):
                return subject
        return None

    # -- statements (phase 3; :mod:`proto_db.semantic.statements`) -------------------------------------------

    def _statement_items(self) -> tuple:
        """``(stored items, this transaction's pending items)`` of the source's version, read without entering a
        read set; a snapshot has no pending ones."""
        root, own = self._statements_source()
        return _statements.statement_items(root), own

    def _in_slice(self, stored: list, own: list) -> tuple:
        """``(stored, own)`` (the stored and the pending statement items) as a scoped session reads them (D118): without the ``rule_exception`` statements
        that exempt a record out of the principal's scope, and without every statement of their supersession chains
        (a proposal, its acceptance, a replacement, a retraction), so neither an exemption nor its trace says that a
        record of another slice exists.  Unchanged in an unscoped session, and when no exception names a hidden
        record."""
        items = stored + own
        if self._principal is None or not any(item["kind"] == "rule_exception" for item in items):
            return stored, own
        view = self._scope_view(self._verified())
        hidden = set()
        for item in items:
            if item["kind"] != "rule_exception" or item.get("value") is None:
                continue
            value = _statements.plain(item["value"])
            if not (isinstance(value, (list, tuple)) and value and isinstance(value[0], str)
                    and view.visible_cell(value[0])):
                hidden.add(item["id"])
        if not hidden:
            return stored, own
        neighbours: dict = {}
        for item in items:
            if item.get("supersedes") is not None:
                neighbours.setdefault(item["id"], []).append(item["supersedes"])
                neighbours.setdefault(item["supersedes"], []).append(item["id"])
        pending = list(hidden)
        while pending:          # the whole chain of each hidden exemption, each edge followed once
            for other in neighbours.get(pending.pop(), ()):
                if other not in hidden:
                    hidden.add(other)
                    pending.append(other)
        return [item for item in stored if item["id"] not in hidden], [item for item in own if item["id"] not in hidden]

    def _statements_source(self) -> tuple:
        """``(the __semanticStatements value or None, this transaction's pending items)`` of the source's version,
        read without entering a read set; a snapshot has no pending ones."""
        from ..transactions import Snapshot
        source = self._source
        if isinstance(source, Snapshot):
            return statements_root_value(source), []
        with source._lock:
            source._check_active()
            objects, own = source._objects, list(source._statements_pending)
        return statements_root(objects), _pending_items(own)

    def _target(self, statement_id: str, wanted: str) -> dict:
        """The statement ``statement_id`` (stored or pending), which must be an open proposal (``wanted``
        ``"proposed"``) or in force (``"in force"``); ``ProtoValidationError`` otherwise."""
        if not _statements.is_statement_id(statement_id):
            raise ProtoValidationError(f"{statement_id!r} is not a statement id ('stmt#' and 32 hexadecimal digits)")
        stored, own = self._statement_items()
        everything = stored + own
        found = next((item for item in everything if item["id"] == statement_id), None)
        if found is None:
            raise ProtoValidationError(f"There is no statement {statement_id!r}")
        if wanted == "proposed" and (found["status"] != "proposed"
                                     or any(item.get("supersedes") == statement_id for item in everything)):
            state = "closed" if found["status"] == "proposed" else found["status"]
            raise ProtoValidationError(f"The statement {statement_id!r} is not an open proposal (it is {state}); "
                                       f"only a statement still proposed is accepted or withdrawn")
        if wanted == "in force" and statement_id not in {item["id"] for item in _statements.in_force(everything)}:
            raise ProtoValidationError(f"The statement {statement_id!r} is not in force; only an accepted statement "
                                       f"that nothing supersedes is replaced or retracted")
        return found

    def _write_statement(self, item: dict, *, changes: bool, policy: bool = True) -> str:
        """Check ``item`` against the catalog the transaction sees, evaluate the acceptance policy when it changes
        the in-force set (outside every lock), and add it to the transaction; return its id.  What the change makes
        stricter over the stored data is audited once, by the commit, over the transaction's final composition
        (:func:`~proto_db.semantic.migrations.audit_transaction`).  ``policy=False`` leaves the acceptance policy out:
        only an impact report's acceptance, made in a dry run that is never committed, writes so (D144)."""
        tr = self._transaction()
        everything = None
        if item["kind"] in _statements.DATA_KINDS:
            stored, own = self._statement_items()
            everything = stored + own
        _statements.check_statement(self._verified(), item, statements=everything)
        if item["kind"] == "verified_query" and item["status"] in ("proposed", "accepted"):
            _statements.check_verified_reads(self, item["value"])
        if changes and policy:
            _statements.run_accept_policy(tr._database.space.accept_policy, item, tr.attribution)
        tr._add_statement(item, changes=changes)
        return item["id"]

    @staticmethod
    def _reason(reason, what: str) -> str:
        if type(reason) is not str or not reason:
            raise ProtoValidationError(f"{what} states its reason, a non-empty str")
        return reason

    def propose(self, kind: str, subject: str, value, *, qualifiers: Mapping | None = None,
                evidence: Sequence[str] = (), reason: str | None = None) -> str:
        """Write a statement ``proposed`` about ``subject`` (an element path: ``Type``, ``Type.name``,
        ``Type.attr=value`` for a ``value_meaning``, ``module:name`` for a ``verified_query``) of the kind ``kind``
        stating ``value`` (a canonical value of the kind's shape, decision D74's kinds table: a ``definition``
        states a map from language tag to text), scoped by ``qualifiers`` (spec section 4.6), supported by ``evidence``
        (references, each a ``str``), with an optional ``reason``; return its id.  A proposal changes nothing
        anyone reads, so the acceptance policy never sees it and its commit writes only
        ``__semanticStatements``.  ``ProtoValidationError`` for an unknown kind, a subject not in the model or a
        value of the wrong shape (:func:`~proto_db.semantic.statements.check_statement`)."""
        self._writing()
        if isinstance(evidence, (str, bytes)) or not isinstance(evidence, Sequence):
            raise ProtoValidationError("evidence is a sequence of references, each a str")
        if kind == "data_type":     # the agent interface's spelling of declare_type (D110)
            value = _statements.data_type_value(subject, value)
        else:
            value = canonical(value)
        item = {"id": _statements.new_statement_id(), "kind": kind, "subject": subject, "value": value,
                "status": "proposed"}
        if qualifiers:
            if not isinstance(qualifiers, Mapping):
                raise ProtoValidationError(f"qualifiers is a map, not a {type(qualifiers).__name__}")
            item["qualifiers"] = {key: canonical(v) for key, v in qualifiers.items()}
        if evidence:
            item["evidence"] = list(evidence)
        if reason is not None:
            item["reason"] = reason
        return self._write_statement(item, changes=False)

    def accept(self, statement_id: str, *, reason: str | None = None) -> str:
        """Accept the open proposal ``statement_id``: write a statement ``accepted`` with its content that
        supersedes it, and return its id.  It changes the in-force set, so the space's acceptance policy is
        evaluated now (``ProtoValidationError`` "the acceptance policy refuses this statement" when it refuses;
        the default refuses a transaction without attribution or attributed ``on_behalf_of`` someone).  The
        acceptance of a ``tighten`` is a promotion: the commit audits it over the stored data with every other change
        of the transaction (:func:`~proto_db.semantic.migrations.audit_transaction`, spec section 6.4).  The acceptance
        of a ``data_extension`` enforces the value types of the stored fields it states
        (:func:`~proto_db.semantic.statements.mark_data_extension`), audited the same way (Task 22e)."""
        return self._accept(statement_id, reason=reason, policy=True)

    def _accept(self, statement_id: str, *, reason: str | None, policy: bool) -> str:
        """:meth:`accept`; ``policy=False`` leaves the acceptance policy out, for the acceptance an impact report
        evaluates in a dry run that is never committed (:mod:`proto_db.semantic.impact`, D144)."""
        self._writing()
        target = self._target(statement_id, "proposed")
        item = {key: target[key] for key in ("kind", "subject", "value", "qualifiers", "evidence") if key in target}
        if item["kind"] in _statements.DATA_KINDS:
            item["value"] = _statements.mark_data_extension(item["value"])     # its value types enforced (Task 22e)
        item.update({"id": _statements.new_statement_id(), "status": "accepted", "supersedes": statement_id})
        if reason is not None:
            item["reason"] = reason
        return self._write_statement(item, changes=True, policy=policy)

    def promote(self, rule: str, *, reason: str, to: Mapping | None = None) -> str:
        """Promote ``rule`` to structural in this transaction (spec section 6.4; decisions D77, D78): an operational
        rule (``Type.constraint``) becomes enforced, a field (``Type.attr``) required.  A ``tighten`` migration is
        proposed and accepted in this transaction, the acceptance subject to the acceptance policy; its commit runs
        the promotion audit over the stored data of the version the transaction read, through the composition the
        commit installs (so with every other statement change of the transaction, in any order), and is refused
        (``ProtoValidationError`` naming the number of violators and of exceptions in force) unless it finds neither;
        a rule's audit report is stored with the commit (:func:`~proto_db.semantic.migrations.audit_transaction`).
        Return the id of the accepting statement (:func:`~proto_db.semantic.migrations.promote`).  A violating write
        committed meanwhile conflicts the commit, whose retry audits again; a write committed after it conflicts on
        the catalog and its retry meets the structural rule; the transaction's own writes are checked by its commit.  With ``to``, the
        stricter declaration of spec section 11 (D84): a type ``{"abstract": True}`` or ``{"complete": True}``, an end
        ``{"cardinality": "n..m"}`` narrower than its bound, each audited the same way."""
        return _migrations.promote(self, rule, reason=reason, to=to)

    def replace(self, statement_id: str, value, *, reason: str) -> str:
        """Replace the statement in force ``statement_id`` with one ``accepted`` stating ``value`` that supersedes
        it, for ``reason`` (required); return its id.  The acceptance policy is evaluated as for :meth:`accept`.  A
        migration is replaced only to move it to a later state (``backfilling``, ``complete``): ``value`` is the
        migration with its ``state`` changed, nothing else (:func:`_state_change`); to ``complete`` only when no record
        of the transaction's view still holds its ``from`` shape (:func:`~proto_db.semantic.migrations.check_nothing_left`,
        which reads every cell of the type family as a precondition; ``migrations.backfill`` gets there)."""
        self._writing()
        reason = self._reason(reason, "A replacement")
        target = self._target(statement_id, "in force")
        if target["kind"] == "data_extension":
            raise ProtoValidationError(f"The data extension {statement_id!r} is never replaced: what it declared stays "
                                       f"declared; extend the type again, or declare a migration")
        if target["kind"] == "data_type":
            raise ProtoValidationError(f"The data type {statement_id!r} is never replaced: the type and the names it "
                                       f"declared stay declared; extend the type (extend), or declare a migration")
        item = {key: target[key] for key in ("kind", "subject", "qualifiers") if key in target}
        value = _state_change(target, value) if target["kind"] == "migration" else canonical(value)
        if target["kind"] == "migration" and value["state"] == "complete":
            _migrations.check_nothing_left(self, target)
        item.update({"id": _statements.new_statement_id(), "value": value, "status": "accepted",
                     "supersedes": statement_id, "reason": reason})
        return self._write_statement(item, changes=True)

    def retract(self, statement_id: str, *, reason: str) -> str:
        """Retract the statement in force ``statement_id``: write a statement ``retracted`` that supersedes it,
        for ``reason`` (required); return its id.  The composition is then what it was without the retracted
        statement (spec section 4.7).  The acceptance policy is evaluated as for :meth:`accept`.  A migration is
        never retracted (``ProtoValidationError``; E3)."""
        self._writing()
        reason = self._reason(reason, "A retraction")
        target = self._target(statement_id, "in force")
        if target["kind"] == "migration":
            raise ProtoValidationError(f"The migration {statement_id!r} is never retracted: the names it made "
                                       f"perennial stay so, and records already written in its new shape stay "
                                       f"so; declare another migration instead")
        if target["kind"] == "data_extension":
            raise ProtoValidationError(f"The data extension {statement_id!r} is never retracted: the names it "
                                       f"declared are perennial; retire an element with a migration")
        if target["kind"] == "data_type":
            raise ProtoValidationError(f"The data type {statement_id!r} is never retracted: its name and the names it "
                                       f"declared are perennial; retire the type with a migration "
                                       f"(declare_migration(\"retire\", {target['subject']!r}))")
        item = {key: target[key] for key in ("kind", "subject", "qualifiers") if key in target}
        item.update({"id": _statements.new_statement_id(), "status": "retracted", "supersedes": statement_id,
                     "reason": reason})
        if target["kind"] == "defined_concept":
            self._check_undescribed(item)
        return self._write_statement(item, changes=True)

    def _check_undescribed(self, retraction: Mapping) -> None:
        """Refuse (``ProtoValidationError``) the retraction ``retraction`` of a defined concept when it removes the
        element (no defined concept of its subject stays in force: retracting a replacement restores the statement it
        replaced, and the element stays) while a statement in force in the transaction's view describes that element
        (its subject is the element, or a value of it): such a statement is about the element, which would be gone.
        Retracting them first, in this transaction or before, retracts the concept cleanly.  Refused too while a rule
        of the type or a subtype reads the element, directly or through a computed attribute: a rule never reads a
        name that does not exist, so the rule is changed or retracted first."""
        stored, own = self._statement_items()
        path = retraction["subject"]
        after = _statements.in_force(stored + own + [dict(retraction, transaction=None, sequence=len(own))])
        if any(item["kind"] == "defined_concept" and item["subject"] == path for item in after):
            return
        describing = [item["id"] for item in after
                      if item["subject"] == path or item["subject"].startswith(path + "=")]
        if describing:
            raise ProtoValidationError(f"The defined concept {path!r} is retracted only with the statements in force "
                                       f"that describe it: {', '.join(describing)}; retract them first, in this "
                                       f"transaction or before")
        model = self._verified()
        type_name, _, name = path.rpartition(".")
        readers = [_rules.rule_name(owner, constraint)
                   for owner in sorted(_compose.subtypes(model, type_name) | {type_name})
                   for constraint in model["entities"][owner].get("constraints", ())
                   if "inherited_from" not in constraint
                   and name in _migrations._read_shape(model["entities"][owner], constraint["expression"]["ast"])]
        if readers:
            raise ProtoValidationError(f"The defined concept {path!r} is read by the rule{'s' if len(readers) > 1 else ''} "
                                       f"{', '.join(readers)}: a rule never reads a name that does not exist, so change "
                                       f"or retract the rule first")

    def withdraw(self, statement_id: str, *, reason: str) -> str:
        """Close the open proposal ``statement_id`` without accepting it: write a statement ``superseded`` that
        supersedes it, for ``reason`` (required); return its id.  Only a statement still ``proposed`` is
        withdrawn (``ProtoValidationError`` otherwise).  It accepts nothing, so the acceptance policy is not
        evaluated, and its commit writes only ``__semanticStatements``."""
        self._writing()
        reason = self._reason(reason, "A withdrawal")
        target = self._target(statement_id, "proposed")
        item = {key: target[key] for key in ("kind", "subject", "qualifiers") if key in target}
        item.update({"id": _statements.new_statement_id(), "status": "superseded", "supersedes": statement_id,
                     "reason": reason})
        return self._write_statement(item, changes=False)

    def statements(self, *, subject: str | None = None, kind: str | None = None,
                   status: str | None = None) -> list:
        """The statements of the session's version, in commit order, then this transaction's pending ones (with
        ``transaction`` ``None`` and ``sequence`` their position in it): each a dict of every field of the record
        but ``ext`` (an absent field is ``None``, ``qualifiers`` an empty dict, ``evidence`` an empty list).
        ``subject``, ``kind`` and ``status`` keep only the statements with those values."""
        stored, own = self._statement_items()
        stored, own = self._in_slice(stored, own)
        out = []
        for item in sorted(stored, key=_statements._order) + own:
            if ((subject is None or item["subject"] == subject) and (kind is None or item["kind"] == kind)
                    and (status is None or item["status"] == status)):
                out.append(_statements.statement_view(item))
        return out


def _state_change(target: Mapping, value) -> dict:
    """The value of a replacement of the migration ``target``: ``value`` must be the migration with a later
    ``state`` and every other field unchanged (``ProtoValidationError`` otherwise)."""
    from ..catalog.atoms import MIGRATION_STATES
    old = target["value"]
    if not isinstance(value, Mapping) or value.get("state") not in MIGRATION_STATES:
        raise ProtoValidationError(f"A migration is replaced by itself in a later state, one of "
                                   f"{list(MIGRATION_STATES)}, not {value!r}")
    if {key: v for key, v in value.items() if key != "state"} != {key: v for key, v in old.items() if key != "state"}:
        raise ProtoValidationError("A replacement of a migration changes its state only; its operation, 'from', 'to' "
                                   "and conversion stay as declared (declare another migration instead)")
    if MIGRATION_STATES.index(value["state"]) <= MIGRATION_STATES.index(old["state"]):
        raise ProtoValidationError(f"A migration's state only advances ({' -> '.join(MIGRATION_STATES)}); it is "
                                   f"{old['state']!r}, so it cannot become {value['state']!r}")
    return {**copy.deepcopy(dict(old)), "state": value["state"]}


def _verified_form(item: dict) -> dict:
    value = _statements.plain(item["value"])
    out = {"id": item["id"], "question": value["question"], "tree": value["tree"]}
    if value.get("parameters"):
        out["parameters"] = dict(value["parameters"])
    return out


def statements_root_value(snapshot):
    """The checked ``__semanticStatements`` value of ``snapshot`` (``None``: absent)."""
    return statements_value(snapshot.get_root_object(STATEMENTS_ROOT))


def _pending_items(own: list) -> list:
    """The items of a transaction's pending statements: ``transaction`` ``None``, ``sequence`` their position."""
    return [dict(item, transaction=None, sequence=position) for position, item in enumerate(own)]
