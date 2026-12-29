"""ObjectSpace, Database and Transaction: the transactional layer of proto_db 2.0
(spec section 7, decisions D9, D11, D32, D34, D35, amended by D73: the precondition
concurrency model of the 2026-11-24 spec; D33 is superseded).

Layout of a space (D32)
    The storage root points to a :class:`SpaceRoot` atom whose ``databases`` field is a
    :class:`~proto_db.collections.dictionaries.Dictionary` ``name -> DatabaseRoot``.  A
    :class:`DatabaseRoot` holds ``objects`` (a Dictionary ``root name -> value``),
    ``mutables`` (a Dictionary ``mutable name -> value``, the mutable table, D35), its
    ``version`` (0 when the database is created, +1 per commit), ``committed_at`` (an
    aware UTC datetime, never decreasing along the chain) and ``previous``, the
    DatabaseRoot it replaced, which :meth:`Database.history` walks.  Every atom is
    immutable; a commit builds new root atoms and publishes a new storage root.
    ``previous`` is loaded on demand, never kept loaded by its root (Task 8.3l, D53):
    history is on disk, not in memory.

Snapshot isolation and preconditions (spec sections 4-6)
    A transaction reads the storage root once, when it starts, and every read goes to
    that snapshot, its **base**.  What it reads and writes declares preconditions
    (:mod:`proto_db.preconditions`): each unit's value in the base, compared at commit,
    under the root lock, with the current root by exact token (atoms by storage
    pointer, plain values by type and exact payload, so ``1 -> 1.0`` is a change); one
    that no longer holds raises :class:`ProtoConflictError` naming the unit and the
    database, and nothing is published.  A value that changed and came back to the base
    value holds (ABA by value, R7).

    - An **object root** (any value but a Dictionary, HashDictionary, Set, CountedSet,
      RepeatedKeysDictionary or List, R1) is one unit, ``Unit(ROOT, name)`` (R2): reading
      it, writing it (``set_root_object``, also without a prior read) and removing it
      (``remove_root_object``) record its base value, ABSENT included.  Two
      transactions that write the same root, or different attributes of the same
      object, conflict; two creators of the same absent root conflict.
    - A **collection root** read with ``get_root_object`` records
      ``Unit(ROOT_PRESENCE, name)``: still present and of the same class (R12).
    - A **fine-grained** collection root (a Dictionary, HashDictionary, Set, CountedSet,
      RepeatedKeysDictionary or List, or a subclass that overrides none of the listed operations:
      :func:`~proto_db.collections.linking.fine_grained`, N5) is returned as a **linked copy**
      (:mod:`proto_db.collections.linking`, spec section 9): the transaction's own instance,
      with the base collection's fields and pointer and a link to this transaction and root.
      Its versions record what they read (``Unit(KEY, name, key=k)`` for a dictionary's
      ``get_at``/``has``/``in``, ``Unit(ELEMENT, ...)`` for a Set's ``has``/``in``,
      ``Unit(COUNT, ...)`` for a CountedSet's ``has``/``count_of``, ``Unit(RECORDS, ...)`` for a
      RepeatedKeysDictionary's ``get_at``/``get``/``has``, ``Unit(POSITION, ...)`` for a List's
      ``get_at`` of a base position, ``Unit(WHOLE, name)`` for every other read, a negative List
      position included) and what they write (a dictionary's ``set_at``/``remove_at``, a Set's
      ``remove`` and a List's ``set_at`` of a base position record the unit's base value; every
      write adds an intention to the version's ``_changes``; a Set's ``add``, a CountedSet's and
      a RepeatedKeysDictionary's writes and a List's ``append_last``/``extend`` have no
      precondition: they compose, D26, or are appended in commit order; a List's structural
      operations -- ``insert_at``, ``remove_at``, ``append_first``, ``slice`` -- take the whole
      list, R14).  Assigning such a version to the same root with
      ``set_root_object`` publishes its intentions: at commit, after every precondition holds,
      they are reapplied on the current collection, last intention per key or element, composed
      counter transforms for the counters, the List's appends after the concurrent ones (R34).  A version an unlisted operation produced (``rebuilt``,
      ``add_index``, ...) or a root with a WHOLE precondition publishes the transaction's
      value as is, under the whole-collection precondition.  A version derived and not
      assigned publishes nothing; its reads stay recorded (R45).  The link ends with the
      transaction (R47).
    - Every write that replaces a root's value (an object root, a collection that is not
      linked to that root of this transaction (R11, R46), ``remove_root_object``) is compared
      against the base like an object root, ``Unit(ROOT, name)``: no last writer wins.
    - ``root_names()`` records ``Unit(ROOT_NAMES)``: a concurrent creation or removal of a
      root conflicts, a change of a root's value does not.
    - Reading or writing a root this transaction already wrote records nothing more (R9).

    The reserved ``__`` roots (the registry and the semantic catalog) are outside the
    model (R37): a read of one through ``get_root_object`` records the whole root, and
    their writes are the merges described below.

The registry roots (runtime registry)
    ``install_module`` never writes a root directly: at commit, under the root lock, its
    modules and catalog objects are merged add-if-absent into ``__currentModules`` and
    ``__catalog`` as they are in the root current then (:mod:`proto_db.registry`), whatever
    the snapshot held and without recording a precondition, so the merge never makes concurrent
    installs conflict with each other.  (A raw ``commit()`` on a storage whose root lock is not
    global, ``CloudStorage`` across processes, can still lose the root's compare-and-swap like
    any commit, ``ProtoConflictError``; ``Database.run`` retries it.)  No module is imported
    under the root lock: a build that needs one publishes nothing, the commit imports outside
    the lock and runs the lock step again.  The semantic catalog (``__semanticCatalog``,
    :mod:`proto_db.semantic.store`) merges the same way, in the same lock step: the Module items
    it lacks are added for the committed list and its entities recomposed from that list's
    registry, so concurrent installs give the composition of the union; a database none of whose
    modules makes a semantic declaration gets no catalog (its records stay format 4 or 5).  A
    catalog update (``set_catalog_object``) replaces one entry under normal conflict rules.
    Every commit path builds its root here (:meth:`Transaction._build_root`): a commit alone, a
    group-commit round (each build on the root the previous one produced) and a round under the
    cluster lease (each build on the committed base).  Applications cannot write nor remove a
    ``__`` root.

The registry of a database (runtime registry, Task 8)
    A transaction resolves through :attr:`Transaction.registry`: the registry of its snapshot's
    module list (with its own pending installs), built on first need, outside every lock, once
    per list per process.  The space adopts the list its first transaction of each database
    sees, every list its own install commits publish and every list
    :meth:`ObjectSpace.reload_registry` rebuilds; a transaction on an adopted list resolves with
    it, whatever its version, and one on another list (another process installed a module)
    raises the mismatch ``ProtoValidationError`` at its first resolution through the registry,
    until ``reload_registry`` (spec Q2: no automatic rebuild).  The database's binding, which
    loaded objects use outside any block, follows the newest adopted version.  An as-of
    read resolves with its own version's list inside ``with snapshot:`` (:attr:`Snapshot.registry`)
    and never changes the binding.  The resolving code decides the registry,
    never load order or cache state (ruling R201): an object of a transaction resolves with that
    transaction's registry (inside a block of another database whose list differs it raises); an
    object read through the space's shared atom cache belongs to no database and resolves with
    the current reader (``with tr:``, ``Database.run``, ``with snapshot:``), else, when no reader
    of the space is current, with the space's one distinct non-empty module set, else raises
    (:class:`_SpaceRegistries`).  A transaction or reader whose database lists no modules gives no
    registry, never another database's (ruling R236).

Mutable cells (D11, D35)
    The mutable table is a second namespace beside the roots: ``new_mutable``,
    ``get_mutable``, ``set_mutable``, ``remove_mutable`` and ``mutable_names`` mirror
    the root API, in their own namespace: a root and a mutable of the same name are
    unrelated.  They follow the precondition model (:mod:`proto_db.preconditions`, spec
    section 5): the unit is the cell, and every operation on a cell records the cell's
    value in the transaction's base (an exact token, ABSENT included) as a precondition,
    checked against the current mutable table at commit.  So a set, also one without a
    prior read, conflicts with any concurrent change or removal of the cell (no last
    writer wins); a removal conflicts with a concurrent removal; ``new_mutable``
    requires the name to be absent, so two concurrent creators conflict; and
    ``mutable_names`` records the set of cell names.  Different cells never conflict.
    Mutables are never merged: a written value is stored as written, on the current
    table (R35).  A :class:`~proto_db.values.MutableObject` handle names a cell and
    resolves it through a transaction.

Commit protocol (D34 as amended by D73; spec section 8, R64, R65)
    1. No writes: nothing is saved nor published (R23).
    2. Preparation, outside the root lock: one record per unit (R9), the index keys of the
       affected elements and the new indexes (R24, R26), the catch-up of index definitions
       (R69); written values are saved (children first); the storage is append-only, so
       unpublished records are harmless.
    3. Pre-pass, outside the root lock: the last published root R0 is read, every
       precondition is checked against it (a conflict raises without taking the lock), and
       the intentions are reapplied on it; the resulting maps are kept as the candidate.
    4. The root lock is taken with the space's ``lock_timeout``; a timeout raises and
       the commit never proceeds unlocked.
    5. The current root R1 is read.  If it is R0 by pointer, the candidate is used.
       Otherwise the changes R0 -> R1 are validated against the preconditions (delta
       validation, R65; all of them before any intention, R33), or, without a pre-pass,
       every precondition against R1; whether each written root is reapplied or replaced
       is decided once, before the checks.  The written roots and cells are applied on the
       current maps (linked collections' intentions reapplied on their current values, the
       reserved roots merged); new DatabaseRoot and SpaceRoot atoms are built and saved.
    6. ``storage.flush()`` makes the data durable according to the storage's
       durability mode, then ``publish_root(ptr, expected_epoch)`` publishes the root
       by compare-and-swap.  If publishing fails, the outcome may be unknown.  A
       ``ProtoOutcomeUnknownError`` is first resolved by the storage's optional
       ``publish_outcome(ptr, epoch)`` hook (True: committed; False: conflict).  For a
       storage whose root lock excludes every writer (``root_lock_is_global``, e.g. a
       file storage failing after the rename) the root is then read again: if it is
       ours the commit succeeded, if another epoch is visible the commit raises
       ``ProtoConflictError``, otherwise the original error is raised (wrapped in
       ``ProtoUnexpectedError`` if it was not a ``ProtoDBError``); if the root cannot even
       be read back, ``ProtoOutcomeUnknownError`` reports an unknown outcome.  For a
       storage with an in-process root lock (``CloudStorage``), and for every commit under
       a cluster lease, an epoch mismatch proves nothing, so an unresolved outcome raises
       ``ProtoOutcomeUnknownError`` and any other error propagates as it is.
       ``Database.run`` never retries ``ProtoOutcomeUnknownError``: the commit may have
       been applied.
    7. Nothing after a successful publish can fail the commit: releasing the root
       lock is best-effort and a failure there is logged.  On the failure path a lock-release error is
       logged too, so it never masks the original error.

    Before step 2 the commit evaluates what only the commit checks, outside every lock and
    while the transaction is active (``Transaction._evaluate_commit``): the scope index, the
    semantic checks and the commit report, the principal.

Dry run (W3, D134 to D137)
    :meth:`Database.dry_run` runs that evaluation, then steps 2 and 3 on the snapshot, in
    memory, without saving anything (``_prepare_commit(persist=False)``): the saves of steps 2, 3
    and 5 are the only appends before publication, so it appends nothing, publishes nothing
    and never takes the root lock.  Its transaction is never committed.

Thread safety
    :class:`ObjectSpace` and :class:`Database` are shared freely between threads; any
    number of transactions may run concurrently.  A :class:`Transaction` is meant for
    one thread at a time; it is not bound to the thread that created it, and an
    internal lock serializes its operations, so a misuse from several threads sees
    each call happen entirely before or after the others (e.g. a write racing a commit
    either is committed or raises because the transaction has ended).

Persistence context (ruling R3)
    A transaction is the ``PersistenceContext`` of the atoms it creates or loads.
    ``save`` and ``load`` stay usable after the transaction has ended, because the
    immutable atoms it produced may outlive it (lazy loads of a value read in an ended
    transaction, or a later transaction storing a version derived from it).
"""
from __future__ import annotations

import base64
import binascii
import contextlib
import copy
import datetime
import functools
import logging
import random
import sys
import threading
import time
import types
import uuid
import weakref
from _weakref import _remove_dead_weakref
from collections.abc import Mapping
from typing import Any, Callable, Iterator, Optional

from .catalog.atoms import (AUTHENTICATED_FIELDS, COMMIT_REPORT_ROOT, INTENT_LOG_ROOT, NOTES_ROOT, REPORTS_ROOT,
                            SEMANTIC_CATALOG_ROOT, WRITE_REPORTS_ROOT, Attribution, ValidationReport,
                            attribution_problem, entity_notes, notes_value, reports_value, write_reports_value)
from .collections import diff as _diff
from .collections.base import IntentionConflict, _Immutable
from .collections.linking import (NOT_A_UNIT, Link, engine_reads, fine_grained, link_of, linked_copy, lookup_key,
                                  record_persisted, record_whole, unit_key)
from .collections.dictionaries import Dictionary, RepeatedKeysDictionary
from .collections.hash_dictionaries import HashDictionary
from .collections.lists import List
from .collections.sets import CountedSet, Set
from .core.atom import _UNLOADED, Atom, AtomPointer, PersistenceContext
from .core.codec import encode_value
from .core.dbobject import DBObject, MutableObject
from .errors import (ProtoClosedError, ProtoConflictError, ProtoCorruptionError, ProtoDBError, ProtoNotSupportedError,
                     ProtoOutcomeUnknownError, ProtoReferenceError, ProtoTimeoutError, ProtoUnexpectedError,
                     ProtoUserError, ProtoValidationError)
from . import registry as _registry
from .resolution import enter_reader, exit_reader, new_cache, reset_reader, set_reader
from .storage.base import check_lock_timeout
from .storage.cache import BoundedCache
from .query.cache import QUERY_CACHE_BYTES, QueryCache
from .purity import HOLDING_ROOT, check_not_extracting, holding_root
from .indexing.vector_backends import DERIVED
from .query.pager import check_resumed, decode_ref, encode_ref, pager_arguments, portable_pager
from .storage.format import RootRecord, next_root_version
from .cluster.coordinator import REFOUND_TERM_STEP
from .cluster.lease import Permission
from .cluster.rootlog import compare_roots
from .preconditions import (ABSENT, INDEX_CATCH_UP_ROUNDS, ReadLog, Unit, UnitKind, range_holds, range_violated,
                            same_token, token)
from .values import canonical_for, check_text, order_key

__all__ = ["ObjectSpace", "Database", "Transaction", "HistoryEntry", "SpaceRoot", "DatabaseRoot"]

logger = logging.getLogger(__name__)


class _Sentinel:
    """Named marker object."""

    def __init__(self, name: str):
        self._name = name

    def __repr__(self):
        return self._name


_ABSENT = ABSENT                # the token of an absent unit (proto_db.preconditions)
_REMOVED = _Sentinel("REMOVED")

_ACTIVE, _COMMITTING, _COMMITTED, _ABORTED = "active", "committing", "committed", "aborted"


def _utc_now() -> datetime.datetime:
    return datetime.datetime.now(datetime.timezone.utc)


# How _build_root applies a written root (Transaction._write_plan).
_APPLY_REMOVE = _Sentinel("APPLY_REMOVE")
_APPLY_SET = _Sentinel("APPLY_SET")
_APPLY_REAPPLY = _Sentinel("APPLY_REAPPLY")
# The units a fine-grained collection compares through its _unit_token, and how an error names them.
_UNIT_NOUNS = {UnitKind.KEY: "Key", UnitKind.ELEMENT: "Element", UnitKind.COUNT: "The count of element",
               UnitKind.RECORDS: "The records of key", UnitKind.POSITION: "Position"}
_COLLECTION_UNIT_KINDS = frozenset(_UNIT_NOUNS)

#: Marks this thread as holding the space root around the lock region of a standalone round and
#: around every build (``Transaction._holding_root_lock``; :mod:`proto_db.purity`, P-C).
_HOLDING_ROOT = HOLDING_ROOT

#: Test switch (the equivalence of delta and full validation, R65): when true, every delta validation under the space
#: root also runs the full validation against the same current root and raises AssertionError
#: unless both give the same outcome (no conflict, or a conflict on the same unit with the same
#: message).  Never set by the library; ``tests/conftest.py`` sets it from ``PROTO_DB_VERIFY_DELTA``.
_VERIFY_DELTA = False

# The rank of a precondition in the order full validation checks them (R33, R36): the root and
# collection units in recording order, then the ranges, then the cells (``_check_roots`` before
# ``_check_mutables``).  Delta validation reports the violated unit of lowest rank, so both name
# the same unit.
_RANK_ROOTS, _RANK_RANGES, _RANK_CELLS = 0, 1, 2
# Units checked once per changed root, whatever changed inside it.
_ROOT_LEVEL_KINDS = frozenset({UnitKind.ROOT, UnitKind.WHOLE, UnitKind.ROOT_PRESENCE, UnitKind.INDEX_DEFS})
# Units found by key in a changed collection (the key's order key, as the collection looks it up).
_KEYED_KINDS = frozenset({UnitKind.KEY, UnitKind.ELEMENT, UnitKind.COUNT, UnitKind.RECORDS, UnitKind.POSITION,
                          UnitKind.INDEX_GROUP})


class _DeltaPlan:
    """The recorded preconditions of a transaction arranged for delta validation (R65): built in
    the pre-pass, outside the space root, so that under it each changed unit of the diff R0 -> R1
    finds the preconditions it covers by dictionary lookups, in time independent of the read set."""

    __slots__ = ("expected", "rank", "by_root", "root_level", "keyed", "unkeyed", "root_names", "cells",
                 "cell_names", "cell_prefixes", "ranges", "ranges_by_root", "group_indexes", "fine_roots")

    def __init__(self, preconditions: dict, ranges: tuple):
        self.expected = preconditions
        self.rank: dict = {}
        self.by_root: dict = {}         # root -> its units (any kind), in recording order
        self.root_level: dict = {}      # root -> its ROOT, WHOLE, ROOT_PRESENCE and INDEX_DEFS units
        self.keyed: dict = {}           # (kind, root, index, order key) -> units
        self.unkeyed: dict = {}         # root -> keyed-kind units whose key has no order key
        self.root_names: Optional[Unit] = None
        self.cells: dict = {}           # cell name -> Unit(CELL)
        self.cell_names: Optional[Unit] = None
        self.cell_prefixes: list = []   # the CELL_PREFIX units (D120)
        self.ranges: dict = {}          # (root, index) -> [(rank, KeyRange)]
        self.ranges_by_root: dict = {}  # root -> [(rank, KeyRange)]
        self.group_indexes: dict = {}   # root -> {index name}: the indexes whose groups or ranges were read
        self.fine_roots: set = set()    # roots with a keyed unit or a range
        for i, unit in enumerate(preconditions):
            kind = unit.kind
            if kind is UnitKind.CELL:
                self.rank[unit] = (_RANK_CELLS, i)
                self.cells[unit.key] = unit
                continue
            if kind is UnitKind.CELL_NAMES:
                self.rank[unit] = (_RANK_CELLS, i)
                self.cell_names = unit
                continue
            if kind is UnitKind.CELL_PREFIX:
                self.rank[unit] = (_RANK_CELLS, i)
                self.cell_prefixes.append(unit)
                continue
            self.rank[unit] = (_RANK_ROOTS, i)
            if kind is UnitKind.ROOT_NAMES:
                self.root_names = unit
                continue
            root = unit.root
            self.by_root.setdefault(root, []).append(unit)
            if kind in _ROOT_LEVEL_KINDS:
                self.root_level.setdefault(root, []).append(unit)
                continue
            self.fine_roots.add(root)
            if kind is UnitKind.INDEX_GROUP:
                self.group_indexes.setdefault(root, set()).add(unit.index)
            try:
                okey = order_key(lookup_key(unit.key))
            except ProtoValidationError:
                self.unkeyed.setdefault(root, []).append(unit)
                continue
            self.keyed.setdefault((kind, root, unit.index, okey), []).append(unit)
        for j, r in enumerate(ranges):
            entry = ((_RANK_RANGES, j), r)
            self.ranges.setdefault((r.root, r.index), []).append(entry)
            self.ranges_by_root.setdefault(r.root, []).append(entry)
            self.fine_roots.add(r.root)
            if r.index is not None:
                self.group_indexes.setdefault(r.root, set()).add(r.index)


class _Candidate:
    """The pre-pass result (spec section 8 phase 3, R64): the root it was built on (R0, by
    pointer), that root's SpaceRoot and DatabaseRoot, the reapplied maps of objects and mutables
    (saved), the module list the registry merge committed, and the delta plan.  The DatabaseRoot
    and the SpaceRoot are built under the space root (R64); the DatabaseRoot's oid is drawn there,
    after the maps were saved (the record order of a commit is not part of the format)."""

    __slots__ = ("pointer", "space", "db_root", "objects", "mutables", "committed_modules", "plan")

    def __init__(self, pointer, space, db_root, objects, mutables, committed_modules, plan: _DeltaPlan):
        self.pointer = pointer
        self.space = space
        self.db_root = db_root
        self.objects = objects
        self.mutables = mutables
        self.committed_modules = committed_modules
        self.plan = plan
#: The registry's roots (:mod:`proto_db.registry`).
_REGISTRY_ROOTS = frozenset({_registry.MODULES_ROOT, _registry.CATALOG_ROOT})
#: The roots a semantic operation's checks depend on: the module list, the registry catalog and the semantic
#: catalog.  A transaction that wrote through the semantic session reads them (final review I2).
_SEMANTIC_CATALOG_ROOTS = (_registry.MODULES_ROOT, _registry.CATALOG_ROOT, SEMANTIC_CATALOG_ROOT)

#: Lock steps a commit runs at most when each one finds modules to import first (review I-1).  Each
#: retry has strictly more of the merged list imported, so only installs committed concurrently
#: without end reach the bound.
_IMPORT_ROUNDS = 64


class _CatchUp:
    """The catch-up state of one collection root whose only operations in the transaction are
    index definition changes (R69): the committed collection its written version was last
    brought to (the base, then each caught-up R0), that version, and the names of the indexes
    it adds (built over that collection's elements) and removes relative to the base."""

    __slots__ = ("previous", "version", "added", "removed")

    def __init__(self, previous, version, added: tuple, removed: tuple):
        self.previous = previous
        self.version = version
        self.added = added
        self.removed = removed


class _released:
    """Release an ``RLock`` held by this thread (at any depth) for the body, then hold it again
    as before; the same operation ``threading.Condition.wait`` uses."""

    # ``_release_save`` / ``_acquire_restore`` are private to ``RLock``, but ``threading.Condition``
    # binds exactly these two methods of the lock it wraps (``Condition.__init__``) and calls them
    # around every ``wait``: a de facto stable contract, present on the C ``_thread.RLock`` and on
    # ``threading._PyRLock`` (checked on 3.12 to 3.14t, both GIL modes; Task 7 re-review 2).
    __slots__ = ("lock", "saved")

    def __init__(self, lock):
        self.lock = lock
        self.saved = None

    def __enter__(self):
        self.saved = self.lock._release_save()

    def __exit__(self, *exc):
        self.lock._acquire_restore(self.saved)
        return False


def _semantic_store():
    """:mod:`proto_db.semantic.store`, imported on first use (it imports the semantic layer, which
    imports this module)."""
    from .semantic import store
    return store


def _constraints():
    """:mod:`proto_db.semantic.constraints`, imported on first use (the semantic layer imports this module)."""
    from .semantic import constraints
    return constraints


class _SemanticUndo:
    """What the top-level semantic operation in progress changed in its transaction, to undo it when it fails
    (:meth:`Transaction.semantic_operation`): per cell, whether it was written before and its earlier write;
    per field-version slot, its earlier record (``_ABSENT``: none)."""

    __slots__ = ("cells", "versions")

    def __init__(self):
        self.cells: dict = {}
        self.versions: dict = {}


def _check_not_reserved(name: str) -> None:
    """Root names starting with ``__`` are reserved for the format (the runtime registry's roots,
    Task 10.P A1): applications never write nor remove one; the registry writes its own at commit."""
    if name.startswith("__"):
        raise ProtoValidationError(f"Root names starting with '__' are reserved for the format, not {name!r}")


def _check_name(name, what: str = "root") -> str:
    if not isinstance(name, str) or not name:
        raise ProtoValidationError(f"A {what} name must be a non-empty str, not {name!r}")
    try:
        return check_text(name)
    except ProtoValidationError as e:
        raise ProtoValidationError(f"Invalid {what} name {name!r}: {e}") from e


def _names_after(table, after: str | None):
    """The keys of a version's name table (roots or mutables), in order, strictly after ``after`` if given."""
    return table.keys() if after is None else table.keys(after=_check_name(after))


def _names_with_prefix(table, prefix: str) -> tuple:
    """The keys of a version's name table that start with ``prefix``, in order: a range of the ordered keys,
    O(log n + k), never a pass over every name (D120)."""
    out = [prefix] if table.has(prefix) else []
    for name in table.keys(after=prefix):
        if not name.startswith(prefix):
            break
        out.append(name)
    return tuple(out)


def _modules_mapping(mapping) -> Mapping:
    """``modules_mapping`` checked (a mapping of non-empty ``str`` to non-empty ``str``) and frozen."""
    if mapping is None:
        return types.MappingProxyType({})
    if not isinstance(mapping, Mapping):
        raise ProtoValidationError(f"modules_mapping must be a mapping, not {type(mapping).__name__}")
    frozen = dict(mapping)
    for name, path in frozen.items():
        if type(name) is not str or not name or type(path) is not str or not path:
            raise ProtoValidationError(
                f"modules_mapping maps module names to import paths (non-empty str), not {name!r}: {path!r}")
    return types.MappingProxyType(frozen)


def _modules_allowed(allowed) -> Optional[frozenset]:
    """``modules_allowed`` checked (``None``, or a collection of non-empty ``str``) and frozen."""
    if allowed is None:
        return None
    if isinstance(allowed, (str, bytes)) or not hasattr(allowed, "__iter__"):
        raise ProtoValidationError(
            f"modules_allowed must be a collection of module names, not {type(allowed).__name__}")
    frozen = frozenset(allowed)
    if any(type(name) is not str or not name for name in frozen):
        raise ProtoValidationError("modules_allowed must hold module names (non-empty str)")
    return frozen


# -- root atoms -------------------------------------------------------------------------------

class SpaceRoot(_Immutable, Atom):
    """The atom the storage root points to: ``databases`` maps database names to :class:`DatabaseRoot`.

    A root committed in cluster mode (D46) also carries ``cluster_term`` (the term of the
    lease that committed it), ``cluster_epoch`` (its cluster epoch) and ``cluster_previous``
    (the space root it was built on), so every root is self-describing and the persister can
    walk the chain of commits; these read as ``None`` on other roots.
    """

    __type_name__ = "proto_db.transactions.SpaceRoot"
    _required_fields = ("databases",)
    _CLUSTER_FIELDS = ("cluster_term", "cluster_epoch", "cluster_previous")
    _history_links = ("cluster_previous",)

    def __init__(self, *, databases: Dictionary, context: PersistenceContext | None = None,
                 cluster: Optional["_ClusterStamp"] = None, previous: Optional["SpaceRoot"] = None):
        """Create a space root over the ``databases`` dictionary (with the cluster fields of ``cluster``)."""
        super().__init__(context=context)
        object.__setattr__(self, "databases", databases)
        if cluster is not None:
            object.__setattr__(self, "cluster_term", cluster.term)
            object.__setattr__(self, "cluster_epoch", cluster.epoch)
            self._set_link("cluster_previous", previous)

    def _absent_attribute(self, name: str):
        if name in self._CLUSTER_FIELDS:
            return None
        return super()._absent_attribute(name)


class _ClusterStamp:
    """What a commit under the cluster lease adds to the new space root, and its stage timings."""

    __slots__ = ("term", "epoch", "timings")

    def __init__(self, term: int, epoch: int):
        self.term = term
        self.epoch = epoch
        self.timings = {"validation": 0.0, "replay": 0.0, "path_copy": 0.0, "replication": 0.0}


def _ref_bytes(ref):
    """``ref`` as bytes: a ``str`` is the base64 text form of a reference (the ``ref`` of
    ``version()``), decoded strictly; ``ProtoReferenceError`` when it is not base64.  Any other
    value is returned as it is, for :func:`~proto_db.query.pager.decode_ref` to judge."""
    if not isinstance(ref, str):
        return ref
    try:
        return base64.b64decode(ref, validate=True)
    except (binascii.Error, ValueError):
        raise ProtoReferenceError("Malformed snapshot reference: text that is not base64") from None


class DatabaseRoot(_Immutable, Atom):
    """One version of a database: ``objects`` (root name -> value), ``mutables`` (mutable
    name -> value, D35), ``version``, ``committed_at``, the ``previous`` version
    (``None`` for version 0) and ``origin``: 16 random bytes drawn when the database is
    created and carried by every later version, the database's identity across processes
    (D56, R99 I2).  A database created before ``origin`` existed has none (``None``).
    ``attribution`` is the :class:`~proto_db.catalog.Attribution` of the commit that made the
    version, as its writer declared it (D75); a version committed without one, and every version
    written before it existed, has none (``None``: unknown) and its record holds exactly the fields
    above.

    ``previous`` (and ``SpaceRoot.cluster_previous``) is a history link (Task 8.3l, D53): held
    as a pointer and loaded on each read through the root's context, so a root never keeps
    its predecessors loaded."""

    __type_name__ = "proto_db.transactions.DatabaseRoot"
    _required_fields = ("objects", "mutables", "version", "committed_at", "previous")
    _history_links = ("previous",)

    def __init__(self, *, objects: Dictionary, mutables: Dictionary, previous: Optional["DatabaseRoot"],
                 version: int, committed_at: datetime.datetime, origin: bytes | None = None,
                 attribution: Attribution | None = None, context: PersistenceContext | None = None):
        """Create a database version."""
        super().__init__(context=context)
        osa = object.__setattr__
        osa(self, "objects", objects)
        osa(self, "mutables", mutables)
        self._set_link("previous", previous)
        osa(self, "version", version)
        osa(self, "committed_at", committed_at)
        if origin is not None:
            osa(self, "origin", origin)
        if attribution is not None:
            osa(self, "attribution", attribution)

    def _absent_attribute(self, name: str):
        if name in ("origin", "attribution"):
            return None
        if name == "mutables":
            # Written before the mutable table existed (D35); no migration is provided.
            raise ProtoCorruptionError(
                f"DatabaseRoot at {self.atom_pointer} has no mutable table: the database was written "
                f"by a proto_db build too old to record a mutable table, and cannot be opened")
        return super()._absent_attribute(name)


def _attribution_of(root: DatabaseRoot) -> Optional[dict]:
    """The fields of the attribution of the version ``root`` (``None``: unknown, D75).  A value that is
    not an :class:`~proto_db.catalog.Attribution`, or a malformed one, is ``ProtoCorruptionError``."""
    record = root.attribution
    if record is None:
        return None
    if not isinstance(record, Attribution):
        raise ProtoCorruptionError(f"DatabaseRoot at {root.atom_pointer}: its attribution is a "
                                   f"{type(record).__name__}, not a {Attribution.__type_name__}")
    return record.as_dict()


def _checked_attribution(attribution) -> Optional[dict]:
    """A copy of the attribution a caller gives a transaction (``None``: none), checked: a mapping from
    ``agent``, ``on_behalf_of``, ``activity`` and ``source`` to non-empty ``str``, with ``agent``
    (``ProtoValidationError`` otherwise)."""
    if attribution is None:
        return None
    problem = attribution_problem(attribution)
    if problem is not None:
        error = ProtoValidationError(f"Invalid attribution: {problem}")
        if isinstance(attribution, Mapping) and any(name in attribution for name in AUTHENTICATED_FIELDS):
            from .refusals import refused
            refused(error, "attribution.authenticated_field")     # W5, D117: the engine sets them, never a caller
        raise error
    return dict(attribution)


def _authenticated_of(root: DatabaseRoot) -> Optional[dict]:
    """The authenticated attribution of the version ``root`` (W5, D117): ``{"principal", "answerable",
    "credential"}`` (cell names and an identifier, each ``None`` when absent), or ``None`` when its commit was made
    through no principal."""
    record = root.attribution
    return record.authenticated() if isinstance(record, Attribution) else None


class HistoryEntry:
    """One committed version of a database, as listed by :meth:`Database.history`.

    ``version`` and ``committed_at`` are plain attributes; :attr:`root_names`,
    :attr:`mutable_names` and :meth:`get_mutable` load that version's tables on access.
    """

    __slots__ = ("version", "committed_at", "_root", "_database")

    def __init__(self, root: DatabaseRoot, database: str | None = None):
        """Describe the database version ``root`` of the database named ``database``."""
        self.version = root.version
        self.committed_at = root.committed_at
        self._root = root
        self._database = database

    @property
    def root_names(self) -> tuple:
        """Sorted names of the roots present in this version."""
        return tuple(self._root.objects.keys())

    @property
    def mutable_names(self) -> tuple:
        """Sorted names of the mutable cells present in this version."""
        return tuple(self._root.mutables.keys())

    def iter_root_names(self, *, after: str | None = None) -> Iterator[str]:
        """The names of the roots of this version in name (code point) order, lazily; with ``after``, those
        strictly after it (a cursor: never a sort of every name)."""
        return _names_after(self._root.objects, after)

    def iter_mutable_names(self, *, after: str | None = None) -> Iterator[str]:
        """The names of the mutable cells of this version, as :meth:`iter_root_names` gives the roots'."""
        return _names_after(self._root.mutables, after)

    @property
    def attribution(self) -> Optional[dict]:
        """Who made this version, as its commit declared it (D75): the fields ``agent``,
        ``on_behalf_of``, ``activity`` and ``source`` it holds, or ``None`` (unknown: committed
        without one, or before attribution existed).  Declared by the writer, not authenticated."""
        return _attribution_of(self._root)

    @property
    def authenticated(self) -> Optional[dict]:
        """Who made this version, as the engine authenticated it (W5, D117): ``{"principal", "answerable",
        "credential"}`` (the cell of the ``proto.Principal`` the commit was made as, the cell of the principal who
        answered for it as of the commit, the identifier of the credential that authenticated it; ``None`` when
        absent), or ``None`` when the commit was made through no principal.  Beside :attr:`attribution`, which the
        writer declares: the two may disagree, and both are kept."""
        return _authenticated_of(self._root)

    def get_mutable(self, name: str):
        """Value of the mutable cell ``name`` in this version (``None`` if absent).  A value read
        here is an as-of read: inside ``with db.snapshot_at(entry):`` it resolves with this
        version's module list; outside, with the database's current binding (see :class:`Snapshot`)."""
        return self._root.mutables.get_at(_check_name(name, "mutable"))

    @property
    def root(self) -> "DatabaseRoot":
        """The ``DatabaseRoot`` of this version (protected use: :meth:`Database.snapshot_at`)."""
        return self._root

    def __repr__(self):
        return f"HistoryEntry(version={self.version}, committed_at={self.committed_at.isoformat()})"


#: Weak references to ``(roots, catalog)`` of the version :func:`_data_type_classes` last saw with every data type
#: class built (or no catalog): a transaction that starts on the same roots, or on another version with the same
#: catalog object, skips the work.  Weak, so that the shortcut never keeps a version's roots or catalog alive.
_CATALOG_SEEN = (lambda: None, lambda: None)


def _weak(value):
    """A weak reference to ``value``, or a reference that is never alive when it cannot be weakly referenced."""
    try:
        return weakref.ref(value)
    except TypeError:
        return lambda: None


def _data_type_classes(objects) -> None:
    """Build the record classes of the data types the semantic catalog of the version's roots ``objects`` declares
    (D110; :func:`proto_db.semantic.classes.catalog_data_classes`), before any record of the version is decoded: a
    record of such a type then decodes as its class in a process with no code for it.  Only a version that holds a
    semantic catalog imports the semantic layer.  Best effort: a catalog that cannot be read here is reported by the
    semantic session that reads it."""
    global _CATALOG_SEEN
    seen_objects, seen_catalog = _CATALOG_SEEN
    if objects is seen_objects():
        return                  # the roots the last transaction started on, its classes built (the common case)
    catalog = objects.get_at(SEMANTIC_CATALOG_ROOT, None)
    if catalog is None or catalog is seen_catalog():
        _CATALOG_SEEN = (_weak(objects), seen_catalog if catalog is None else _weak(catalog))
        return
    from .semantic.classes import catalog_data_classes
    try:
        if catalog_data_classes(objects):
            _CATALOG_SEEN = (_weak(objects), _weak(catalog))
    except ProtoDBError as e:
        logger.debug("The data type classes of a semantic catalog were not built (%s); the semantic session reports "
                     "it", e)


class Snapshot:
    """A read-only view of one committed version of a database (Task 8.4b, D56).

    Made by :meth:`Database.snapshot_at` from a reference: :attr:`Transaction.snapshot_ref`,
    :attr:`Snapshot.ref`, a :class:`HistoryEntry` or a pager token.  Every version stays
    readable forever (P1, R77a), so a snapshot needs no pinning; a version whose local copy
    was released is read from the object store.  It is not a transaction: it records no
    reads, cannot commit, and every write method raises ``ProtoUserError``.  What a transaction
    reads through a snapshot (of its own :attr:`Transaction.snapshot_ref` included) is outside
    its read set and its serializability guarantee (spec R21): the deliberate escape, the
    analogue of READ COMMITTED.  The values it
    returns are the version's immutable values, shareable with any transaction (P2).
    Thread-safe.

    An as-of read resolves with the registry of the module list current in its version
    (:attr:`registry`, Task 8): inside ``with snapshot:`` the snapshot is the reader of the
    block, so the objects read from it resolve with that registry.  Outside such a block they
    resolve with the database's current binding, as any object of the database does.  A
    snapshot never binds, rebinds or otherwise changes how other code resolves (ruling R196):
    its registry is held by the snapshot only.
    """

    __slots__ = ("_database", "_root", "_registry")

    def __init__(self, database: "Database", root: "DatabaseRoot"):
        """Bind the view (use :meth:`Database.snapshot_at`)."""
        self._database = database
        self._root = root
        self._registry = _ABSENT
        _data_type_classes(root.objects)        # the records of the catalog's data types decode as their class

    @property
    def registry(self) -> Optional[_registry.Registry]:
        """The registry of the module list this version lists (``None`` for none), from the
        process cache and held by this snapshot: as-of reads are never a module-list mismatch
        (spec section 8)."""
        found = self._registry
        if found is _ABSENT:
            names = _registry.listed_modules(self._root.objects)
            found = self._database.space._registries.build(self._database.name, names) if names else None
            self._registry = found
        return found

    # The reader protocol of proto_db.resolution.registry_of (ruling R201).
    @property
    def _reader_space(self) -> "_SpaceRegistries":
        return self._database.space._registries

    @property
    def _reader_database(self) -> str:
        return self._database.name

    def _reader_registry(self):
        return self.registry

    def _reader_names(self) -> tuple:
        return _registry.listed_modules(self._root.objects)

    def __enter__(self):
        """Make this snapshot the reader of the block (see the class docstring)."""
        enter_reader(self)
        return self

    def __exit__(self, exc_type, exc, tb):
        # A block misuse never replaces the body's exception (review M2): raised only when none is.
        try:
            nested = exit_reader(self)
        except ProtoUserError as e:
            if exc_type is None:
                raise
            logger.warning("Ending the reader block of %r: %s", self, e)
            return False
        if not nested and exc_type is None:
            raise _not_nested(self)
        return False

    @property
    def database(self) -> "Database":
        """The database this version belongs to."""
        return self._database

    @property
    def version(self) -> int:
        """The version number (0 at creation, +1 per commit)."""
        return self._root.version

    @property
    def committed_at(self) -> datetime.datetime:
        """When this version was committed (aware UTC)."""
        return self._root.committed_at

    @property
    def attribution(self) -> Optional[dict]:
        """Who made this version, as :attr:`HistoryEntry.attribution` gives it (``None``: unknown)."""
        return _attribution_of(self._root)

    @property
    def authenticated(self) -> Optional[dict]:
        """Who made this version, as :attr:`HistoryEntry.authenticated` gives it (``None``: no principal)."""
        return _authenticated_of(self._root)

    @property
    def ref(self) -> bytes:
        """A reference to this version, valid in any process of the space (bytes)."""
        return encode_ref("snapshot", self._database.name, self._root.atom_pointer, self._root.origin)

    @property
    def root_names(self) -> tuple:
        """Sorted names of the roots present in this version."""
        return tuple(self._root.objects.keys())

    def iter_root_names(self, *, after: str | None = None) -> Iterator[str]:
        """The names of the roots of this version in name (code point) order, lazily; with ``after``, those
        strictly after it (a cursor: never a sort of every name)."""
        return _names_after(self._root.objects, after)

    def get_root_object(self, name: str):
        """Value of root ``name`` in this version (``None`` if absent)."""
        return self._root.objects.get_at(_check_name(name))

    def has_root_object(self, name: str) -> bool:
        """Whether this version lists the root ``name``, also one holding ``None`` (O(log n), no name scan)."""
        return self._root.objects.has(_check_name(name))

    @property
    def mutable_names(self) -> tuple:
        """Sorted names of the mutable cells present in this version."""
        return tuple(self._root.mutables.keys())

    def iter_mutable_names(self, *, after: str | None = None) -> Iterator[str]:
        """The names of the mutable cells of this version, as :meth:`iter_root_names` gives the roots'."""
        return _names_after(self._root.mutables, after)

    def get_mutable(self, name: str):
        """Value of the mutable cell ``name`` in this version (``None`` if absent)."""
        return self._root.mutables.get_at(_check_name(name, "mutable"))

    def has_mutable(self, name: str) -> bool:
        """Whether this version lists the mutable cell ``name``, also one holding ``None`` (O(log n), no name scan)."""
        return self._root.mutables.has(_check_name(name, "mutable"))

    def pager(self, root_name: str, *, where=None, order_by=None, page_size: int):
        """A portable :class:`~proto_db.query.pager.Pager` over the collection at ``root_name`` in
        this version, filtered by ``where`` and ordered by ``order_by`` (``plan_query`` forms;
        paths only); its token resumes it in any process (:meth:`Database.resume_pager`)."""
        collection = self.get_root_object(_check_name(root_name))
        if collection is None:
            raise ProtoValidationError(f"Root {root_name!r} does not exist in version {self.version}")
        return portable_pager(collection, database=self._database.name, origin=self._root.origin,
                              root_ptr=self._root.atom_pointer,
                              root_name=root_name, where=where, order_by=order_by, page_size=page_size,
                              cache=self._database.space.query_cache)

    def _read_only(self, *args, **kwargs):
        raise ProtoUserError(f"A snapshot of {self._database.name!r} (version {self.version}) is read-only; "
                             f"write in a transaction (Database.new_transaction)")

    set_root_object = remove_root_object = new_mutable = set_mutable = remove_mutable = commit = _read_only

    def __repr__(self):
        return f"Snapshot({self._database.name!r}, version={self.version})"


# -- persistence helpers ----------------------------------------------------------------------

#: Written values the preparation's container save skips: they hold no atom (a removal is a sentinel).
_SCALARS = frozenset((int, str, bytes, float, bool, type(None), _Sentinel))


def _own_link(value, transaction) -> Optional[Link]:
    """The link of ``value`` when it is a linked collection of ``transaction`` (whatever the
    transaction's state), else ``None``."""
    try:
        link = value.__dict__.get("_link")
    except AttributeError:
        return None
    return link if link is not None and link.transaction is transaction else None


def _save_atom(context, atom: Atom) -> AtomPointer:
    """Save ``atom`` through ``context`` (adopting it if it has no context); refuse foreign storages."""
    if atom.context is None:
        atom._bind(context)
    owner = atom.context
    if owner is not context and getattr(owner, "storage", None) is not context.storage:
        raise ProtoUserError(f"{atom!r} belongs to another storage; atoms cannot move between spaces")
    return atom._save()


class _SpaceContext:
    """PersistenceContext of space-level work (database creation, history, listing).
    ``_space_registries`` is the space's :class:`_SpaceRegistries` when the context reads values
    an application resolves (history, and snapshots with the atom cache off), else ``None``."""

    def __init__(self, storage, registries: Optional["_SpaceRegistries"] = None):
        self.storage = storage
        self._space_registries = registries

    def save(self, atom: Atom) -> AtomPointer:
        """Persist ``atom`` (children first) and return its pointer."""
        return _save_atom(self, atom)

    def load(self, ptr: AtomPointer, type_name: str) -> Atom:
        """Return a lazy stub of the atom stored at ``ptr``."""
        return Atom._stub(self, ptr, type_name)


def _one(_value) -> int:
    return 1


#: Default number of atoms an :class:`ObjectSpace` keeps decoded for every transaction (R75).
ATOM_CACHE_ENTRIES = 50_000

#: Inline ``str``/``bytes`` an atom may hold and still be cached decoded on save (review 8.3i I1),
#: unless its class sets ``_cache_large_on_save`` (tree nodes, which builds traverse).
SAVED_INLINE_MAX = 4096


class _AtomCache:
    """Decoded atoms shared by every transaction of one space, by pointer (ruling R75, D53).

    Safe without invalidation: a storage instance never changes the content at a pointer
    (records are appended, never rewritten), and a decoded atom is immutable.  An atom
    served here is bound to a space-level context whose ``load`` goes through this cache, so
    the children of a shared atom are shared too.  Thread-safe (:class:`BoundedCache`; loading a
    stub is thread-safe, :meth:`Atom._load`).

    It also receives every atom saved through it or through a transaction that shares it
    (:meth:`_atom_saved`, Task 8.3i), decoded already: the next build on a root this space committed
    finds that root's new atoms without reading or decoding them.

    Residency (Task 8.3m, rulings R102-R104): the bound is on LOADED atoms.  ``_cache`` holds the
    loaded atoms this cache produced, by pointer, at most ``entries`` of them; an atom it evicts
    is unloaded (:meth:`Atom._unload`: back to the stub state, read again on demand), so a loaded
    atom never keeps evicted state reachable.  ``_ident`` maps every pointer to a weak reference
    of the one object served for it while anything holds that object (stub or loaded), so a
    parent's child and a fresh load are the same object.  Only objects produced here (stubs from
    :meth:`load`, decoded twins) carry the mark (``_loaded`` is ``_UNLOADED`` or a generation
    token, see :mod:`proto_db.core.atom`) and are ever admitted or unloaded.
    """

    def __init__(self, storage, entries: int):
        self.storage = storage
        self._cache = BoundedCache(entries, sizeof=_one)
        self._lock = threading.Lock()
        self._ident: dict = {}
        self._forget = functools.partial(_forget_dead, self._ident)
        self._closed = False
        # Linearizations of parents tuples of saved parents loaded through this cache, shared by
        # every transaction of the space (proto_db.resolution).
        self._linearizations = new_cache()
        # The space's registries (set by the ObjectSpace): what resolution falls back on for an
        # atom read through this cache (proto_db.resolution.registry_of).
        self._space_registries: Optional["_SpaceRegistries"] = None
        self.hits = 0
        self.misses = 0
        self.unloads = 0
        self.saved = 0
        self.read_unloads = 0

    def save(self, atom: Atom) -> AtomPointer:
        """Persist ``atom`` (children first) and return its pointer."""
        return _save_atom(self, atom)

    def load(self, ptr: AtomPointer, type_name: str) -> Atom:
        """The shared atom stored at ``ptr``: the object already served for it while anything holds
        it, else a new lazy stub."""
        with self._lock:
            ref = self._ident.get(ptr)
            atom = ref() if ref is not None else None
            hit = atom is not None and type(atom).__type_name__ == type_name
            if hit:
                self.hits += 1
            else:
                self.misses += 1
        if hit:
            self._cache.touch(ptr)
            return atom
        stub = Atom._stub(self, ptr, type_name)
        if atom is not None:
            # Another type for a known pointer (corrupt reference): a one-off stub, never marked,
            # so its load can never be admitted and displace the shared atom (review 8.3m M2).
            return stub
        object.__setattr__(stub, "_loaded", _UNLOADED)     # the mark: same key, no layout change
        with self._lock:
            ref = self._ident.get(ptr)
            other = ref() if ref is not None else None
            if other is not None and type(other).__type_name__ == type_name:
                return other                # another thread served this pointer meanwhile
            if not self._closed:
                self._ident[ptr] = weakref.KeyedRef(stub, self._forget, ptr)
        return stub

    def _admit(self, atom: Atom, loaded: bool = False) -> None:
        """Make the loaded ``atom`` resident; unload what that evicts (no lock held meanwhile).
        ``loaded``: ``atom`` was just loaded by a read (not a saved atom's twin), so what it
        evicted also counts in ``read_unloads`` (the thrash signal, re-review 8.3m N4).  The lock
        is taken only when something was unloaded, as before: a load that fits takes none."""
        if self._closed or not atom._cache_produced():
            return
        unloaded = 0
        for victim in self._cache.put_evicting(atom.atom_pointer, atom):
            if victim._unload():
                unloaded += 1
        if self._closed:
            # Review 8.3m M2: close() ran after the check above.  It sets _closed before clearing
            # the LRU, so a put that landed after the clear sees _closed here and is undone.
            self._cache.invalidate(atom.atom_pointer)
        if unloaded:
            with self._lock:
                self.unloads += unloaded
                if loaded:
                    self.read_unloads += unloaded

    def _atom_loaded(self, atom: Atom) -> None:
        """The :meth:`Atom._load` hook: ``atom`` was just loaded (published by this call)."""
        self._admit(atom, loaded=True)

    def _atom_saved(self, atom: Atom, ptr: AtomPointer, state: dict) -> None:
        """``atom`` was just pushed at ``ptr`` with ``state`` (the :meth:`Atom._save` hook,
        Task 8.3i): cache what a load of ``ptr`` would produce, decoded already
        (:meth:`Atom._decoded_twin`), so the next build on the root that references it neither
        reads nor decodes it.  The live ``atom`` is never cached (its runtime state, a linked
        collection's link and record of intentions for example, is not what a load produces)."""
        cls = type(atom)
        if not cls._cache_on_save or self._closed:
            return
        inline = [0]
        twin = atom._decoded_twin(self, ptr, state, inline)
        if inline[0] > SAVED_INLINE_MAX and not cls._cache_large_on_save:
            # Review 8.3i I1: an entry is one atom of any size (the bound counts atoms, not bytes),
            # so an atom holding large values inline is left to the read path: a parent cached
            # later refers to it as an unloaded stub, and its bytes are read only if something
            # reads it (a write-only ingest retains none of them).
            return
        with self._lock:
            if self._closed:
                return
            self._ident[ptr] = weakref.KeyedRef(twin, self._forget, ptr)
            self.saved += 1
        self._admit(twin)

    def _unload_all(self) -> int:
        """Unload every resident atom (memory pressure, diagnostics); return how many."""
        unloaded = sum(1 for atom in self._cache.drain() if atom._unload())
        with self._lock:
            self.unloads += unloaded
        return unloaded

    def close(self) -> None:
        """Forget every atom (the space is closing), without unloading: an atom the application
        still holds keeps the state it has, and nothing else stays reachable through this cache
        (``atom.context`` is this cache).  Reading what is not loaded then raises
        :class:`~proto_db.errors.ProtoClosedError` (the storage is closed)."""
        with self._lock:
            self._closed = True
            self._ident.clear()
        self._cache.clear()

    def stats(self) -> dict:
        """``hits`` and ``misses`` of :meth:`load`, ``entries`` (loaded atoms resident) and
        ``capacity``, ``loads`` (atoms a read loaded from the storage and admitted), ``saved``
        (decoded twins of saved atoms admitted), ``unloads`` (all of them), ``read_unloads`` (those
        the admission of a load caused: at most one per load) and ``identity_map`` (objects
        served and still alive).  ``read_unloads`` per ``loads`` over an interval is the thrash
        signal (D53 "Sizing")."""
        stats = self._cache.stats()
        with self._lock:
            # loads: the LRU's admissions (counted under its lock) less the saved twins (counted
            # just before their admission, so the difference is transiently low by in-flight saves).
            return {"hits": self.hits, "misses": self.misses, "entries": stats["entries"],
                    "capacity": stats["capacity"], "loads": max(0, stats["admissions"] - self.saved),
                    "saved": self.saved,
                    "unloads": self.unloads, "read_unloads": self.read_unloads,
                    "identity_map": len(self._ident)}


# -- the registry of each database (runtime registry, Task 8) -----------------------------------

def _listed_modules(objects: Dictionary) -> Optional[tuple]:
    """The module names ``objects`` (a version's roots) lists in ``__currentModules``, ``()`` for
    none, or ``None`` when that root is not registry state (reading it for resolution raises
    ``ProtoCorruptionError`` then; recording a transaction's list never does)."""
    try:
        return _registry.listed_modules(objects)
    except ProtoCorruptionError:
        return None


def _listing(error: ProtoDBError, listed: tuple) -> ProtoDBError:
    """``error`` marked with ``listed_modules``, the module list it is about: a mismatch with the list this space is
    bound to, or a list this process cannot load.  ``ObjectSpace.reload_registry`` is what recovers from either, once
    the code is importable; an application that holds no loaded object across its calls (the agent's MCP server)
    may call it on such an error and retry (Task 22h)."""
    error.listed_modules = tuple(listed)
    return error


def _mismatch(database: str, bound: tuple, listed: tuple) -> ProtoValidationError:
    return _listing(ProtoValidationError(
        f"Database {database!r}: registry built for modules {list(bound)} but the database lists "
        f"{list(listed)}; there is no automatic rebuild: call "
        f"ObjectSpace.reload_registry({database!r}) to rebuild it"), listed)


class _Binding:
    """The module list one database is bound to in one space, and its registry once built;
    ``seq`` orders the bindings of a space (the most recent is the highest); ``key`` is the
    ``(label, version)`` of the database version whose list it is (``None`` when unknown): the
    order of the cluster's roots (:func:`proto_db.cluster.rootlog.compare_roots`; label ``0``
    outside cluster mode), in which a later lineage orders after the one it replaced; ``origin``
    is the ``(label, cluster epoch)`` of the space root it came from, in cluster mode (``None``
    otherwise), compared with the node's committed root (see :meth:`_SpaceRegistries.started`)."""

    __slots__ = ("names", "registry", "seq", "key", "origin")

    def __init__(self, names: tuple, registry, seq: int, key: Optional[tuple] = None,
                 origin: Optional[tuple] = None):
        self.names = names
        self.registry = registry
        self.seq = seq
        self.key = key
        self.origin = origin


def _root_order(space: Optional["SpaceRoot"], record, clustered: bool) -> tuple:
    """``(label, origin)`` of the space root ``space`` at ``record``: the label is the term of the
    cluster lease that committed it (as :func:`proto_db.cluster.persister.cluster_fields`) and the
    origin ``(label, cluster epoch)``, in cluster mode.  Outside cluster mode the label is ``0`` for
    every root and there is no origin: a space without a coordinator orders its versions alone (a
    cluster's storage opened locally keeps the labels of its cluster roots, while a local commit
    writes an unlabelled root)."""
    if not clustered or space is None:
        return 0, None
    label = space.cluster_term or 0
    return label, (label, record.epoch if record is not None else 0)


def _committed_origin(coordinator) -> Optional[tuple]:
    """``(label, epoch)`` of the committed root ``coordinator`` knows (in memory), ``None`` when it
    knows none."""
    known, record, label = coordinator.committed_root()[:3]
    if not known:
        return None
    return label, record.epoch if record is not None else 0


def _orders_after(key: Optional[tuple], other: Optional[tuple]) -> bool:
    """Whether the version ``key`` orders after ``other`` (``(label, version)``); an unknown key
    (``None``) orders before every known one."""
    return key is not None and (other is None or key > other)


def _not_nested(reader) -> ProtoUserError:
    return ProtoUserError(f"The block of {reader!r} was not the innermost reader block of this context: reader "
                          f"blocks must nest (it was ended, and the blocks inside it kept)")


def _check_block(space: "_SpaceRegistries", database: str, names: tuple, reader) -> None:
    """``ProtoUserError`` when an object of a transaction of ``database`` (on the list ``names``)
    of ``space`` is resolved inside the block of ``reader`` of another database of the same space
    whose list differs (ruling R201).  A database that lists no modules never differs (review N3):
    it has no registry to disagree with."""
    if reader._reader_space is not space or reader._reader_database == database:
        return
    other = reader._reader_names()
    if names and other and names != other:
        raise ProtoUserError(
            f"An object of database {database!r} resolved inside a block of database "
            f"{reader._reader_database!r}: their module lists differ ({list(names)} and {list(other)}); "
            f"resolve it outside that block or inside a block of {database!r}")


class _SpaceRegistries:
    """The registry of each database of one :class:`ObjectSpace` in this process (Task 8, spec
    section 8, Q2; rulings R191-R203).

    Binding
        The first transaction of a database in the space **binds** it to the module list of its
        snapshot, without importing anything.  The registry of a bound list is built on first
        need (a resolution that reaches a registry name), outside every lock, through the
        process cache of :func:`proto_db.registry.registry_for`, so an unimportable module is
        reported then, never when the database is opened or a plain object is read.  A
        transaction that starts on the bound list keeps that binding for its life.  One whose
        list differs (another process installed a module) raises the mismatch
        ``ProtoValidationError`` at its first resolution through the registry: there is no
        automatic rebuild (spec Q2).

    Adopted lists
        The space keeps, per database, the lists it **adopted**: the list bound at the first
        start, every list an install commit of this space published (or ended with
        ``ProtoOutcomeUnknownError``), and every list :meth:`ObjectSpace.reload_registry` bound.  A
        transaction whose snapshot lists an adopted list never mismatches, whatever its version and
        whatever the order of its snapshot read, its bind and the commits of the space (R82): it
        binds to that list's registry (from the process cache, R257).  A list never adopted is the
        mismatch.  While an install commit is between its publish and its rebind, its list is
        pending (:meth:`committing`) and counts as adopted.  The lists are never pruned: they are
        bounded by the space's installs and reloads, never by its transactions.

    The database's binding
        What a loaded object resolved outside any block uses (:meth:`fallback`).  It moves only
        forward in the order of the database's versions, ``(label, version)`` (the cluster's root
        order, in which a later lineage orders after the one it replaced; label ``0`` for every
        root in a space without a coordinator), so concurrent installs of the space never move it back: a transaction on
        an adopted list of a later version moves it, one on an earlier version gets a binding of
        its own.  An install commit's rebind moves it to the list committed.
        :meth:`ObjectSpace.reload_registry` always rebinds it (see :meth:`reload`), also to a
        version that orders below the bound one: the explicit recovery after a failover beyond
        the failure model.  In cluster mode a binding whose root orders above the node's
        committed root (``force_rejoin()`` on a survivor) is replaced or marked stale by the next
        transaction on an earlier version (see :meth:`started`).  As-of reads (snapshots, history,
        pagers) never bind, rebind or take part in the fallback (ruling R196).

    Who decides (ruling R201)
        The registry is decided by the code doing the resolving, never by load order or cache
        state.  An object of a transaction (created or derived in it, or loaded through it with
        the atom cache off) resolves with that transaction's registry.  A loaded object (read
        through the space's shared atom cache, or a space-level context) belongs to no database:
        it resolves with the current reader (``with tr:``, ``Database.run``, ``with snapshot:``)
        of its space; only when no reader of the space is current, with :meth:`fallback`.  A
        transaction or reader of a database that lists no modules gives no registry (ruling R236):
        it never falls through to another database's list nor to the fallback.

    The fallback (:meth:`fallback`)
        The one distinct non-empty list the space bound (a database that lists no modules is
        ignored; two lists of the same set of modules, installed in different orders, are one,
        ruling R257: they compose the same registry); several lists raise ``ProtoUserError`` (resolve inside a transaction or a
        block of the intended database).

    Thread-safe; ``_lock`` is never held while a registry is built."""

    def __init__(self, mapping: Mapping, allowed: Optional[frozenset]):
        self._mapping = mapping
        self._allowed = allowed
        self._lock = threading.Lock()
        self._bound: dict = {}          # database name -> _Binding
        self._stale: dict = {}          # database name -> a list a transaction saw, unlike the bound one
        self._seq = 0                   # last _Binding.seq given
        self._generation = 0            # +1 on every change; the fallback's memo
        self._memo = (-1, None)
        # database name -> {module names: Registry or the message of a failed build}: the
        # registries of a database reloaded in this space, built fresh for it (ruling R243).
        self._reloaded: dict = {}
        self._adopted: dict = {}        # database name -> {module names}: the adopted lists
        # In cluster mode: () -> the (label, epoch) of the committed root the node knows, or None.
        self.committed_origin: Optional[Callable[[], Optional[tuple]]] = None
        self._pending: dict = {}        # database name -> {module names: count}: install builds in flight

    def build(self, database: str, names: tuple):
        """The registry of ``names`` for ``database``, outside every lock: from the process cache,
        or, once ``database`` was reloaded in this space, from that database's own fresh builds
        (ruling R243: a reload invalidates every registry of the database cached before it, for
        later snapshots and installing transactions too).  A module that cannot be imported is
        reported naming ``database`` too (spec section 7)."""
        with self._lock:
            own = self._reloaded.get(database)
        if own is not None:
            return self._build_reloaded(database, names, own)
        try:
            return _registry.registry_for(names, mapping=self._mapping, allowed=self._allowed)
        except ProtoNotSupportedError as e:
            retry = (f"; ObjectSpace.reload_registry({database!r}) retries it"
                     if getattr(e, "remembered", False) else "")
            raise _listing(ProtoNotSupportedError(
                f"Database {database!r} lists modules this process cannot load: {e}{retry}"), names) from e

    def _build_reloaded(self, database: str, names: tuple, own: dict):
        """:meth:`build` for a reloaded database: one fresh build per list, kept in ``own``; a
        build that fails because a module cannot be loaded is remembered there, as
        :func:`proto_db.registry.registry_for` does (ruling R202), until the next reload."""
        with self._lock:
            found = own.get(names)
        if isinstance(found, str):
            raise _listing(ProtoNotSupportedError(
                f"{found} (this failure is remembered for this module list; ObjectSpace.reload_registry"
                f"({database!r}) retries it)"), names)
        if found is not None:
            return found
        _registry.check_builds_allowed(names)
        try:
            built = self.build_fresh(database, names)
        except ProtoNotSupportedError as e:
            if not _registry.is_transient(e):
                with self._lock:
                    own.setdefault(names, str(e))
            raise
        with self._lock:
            return own.setdefault(names, built)

    def reload(self, database: str, read: Callable[[], tuple]):
        """``ObjectSpace.reload_registry``: ``read()`` gives the module list of the database's current
        version, that version's key and its root's origin; a fresh registry of that list is built, every registry of the
        database cached before is dropped (ruling R243), and the database is rebound to the new one.

        It rebinds whatever the bound version, with one exception that keeps it from moving the
        binding back: when the binding orders after what it read (an install commit of this space
        published and rebound meanwhile), it reads again and reloads that newer list.  Only when the
        current version still orders below the same binding does it rebind to it anyway: that binding
        came from a lineage the database no longer follows (a cluster refounded or forcibly rejoined
        beyond its failure model), and this explicit rebuild is what recovers from it.  The new
        binding is a new object, so a registry built before the reload is never stored in it.  Nothing
        changes when a build fails."""
        names, key, origin = read()
        observed = None             # a binding that ordered after the version read, read again since
        while True:
            registry = self.build_fresh(database, names) if names else None
            with self._lock:
                bound = self._bound.get(database)
                if bound is None or bound is observed or not _orders_after(bound.key, key):
                    self._reloaded[database] = {names: registry} if names else {}
                    self._bind(database, names, registry, key, origin)
                    return registry
                observed = bound
            names, key, origin = read()
            if not _orders_after(observed.key, key):
                observed = None     # the newer version is current now: reload it, no exception


    def build_fresh(self, database: str, names: tuple):
        """A new registry of ``names`` for ``database`` only (``reload_registry``): never published
        in the process cache, so no other database or space changes registry (ruling R200)."""
        try:
            return _registry.Registry.build(names, mapping=self._mapping, allowed=self._allowed)
        except ProtoNotSupportedError as e:
            raise _listing(ProtoNotSupportedError(
                f"Database {database!r} lists modules this process cannot load: {e}"), names) from e

    def _bind(self, database: str, names: tuple, registry, key: Optional[tuple],
              origin: Optional[tuple] = None) -> _Binding:
        """Under ``_lock``: bind ``database`` to ``names`` (a list this space adopts), the list of its
        version ``key`` in the space root ``origin``."""
        self._adopted.setdefault(database, set()).add(names)
        self._seq += 1
        binding = self._bound[database] = _Binding(names, registry, self._seq, key, origin)
        self._stale.pop(database, None)
        self._generation += 1
        return binding

    def started(self, database: str, names: tuple, key: Optional[tuple] = None,
                origin: Optional[tuple] = None) -> Optional[_Binding]:
        """A transaction of ``database`` starts on the list ``names`` of the database's version
        ``key`` (``(label, version)``), in the space root ``origin`` (cluster mode): binds the
        database when it is not bound yet; returns the binding the transaction keeps, else ``None``
        (a mismatch, recorded for the fallback).

        A list this space adopted (see the class docstring), or one an install commit of this space
        is publishing (:meth:`committing`), is never a mismatch, whatever its version and whatever
        the order of that commit's publish, its rebind and this call (R82).  When its version orders
        after the bound one, the database is bound to it; otherwise the transaction gets a binding
        of its own for its list.  Then, in cluster mode, the database's binding is unchanged while
        the node's committed root orders at or after the root the binding came from (always, inside
        the failure model).  Below it (``force_rejoin()`` on a survivor dropped that root), the
        binding is of a lineage the node no longer follows: the database binds to this list when
        the transaction's snapshot is the committed root, and is marked stale otherwise, so a loaded
        object resolved outside any block raises the mismatch until ``reload_registry``.  Never
        imports."""
        binding = self._bound.get(database)
        if binding is not None and binding.names == names:
            return binding
        with self._lock:
            binding = self._bound.get(database)
            if binding is None:
                return self._bind(database, names, None, key, origin)
            if binding.names == names:
                return binding
            if names in self._adopted.get(database, ()) or names in self._pending.get(database, ()):
                if _orders_after(key, binding.key):
                    return self._bind(database, names, None, key, origin)
                committed = self.committed_origin
                if committed is not None and binding.origin is not None:
                    current = committed()       # the coordinator's lock is a leaf: never takes ours
                    if current is not None and current < binding.origin:
                        if origin == current:
                            return self._bind(database, names, None, key, origin)
                        if self._stale.get(database) != names:
                            self._stale[database] = names
                            self._generation += 1
                return _Binding(names, None, 0, key, origin)
            if self._stale.get(database) != names:
                self._stale[database] = names
                self._generation += 1
            return None

    def registry(self, database: str, binding: _Binding):
        """The registry of ``binding`` (``None`` for an empty list), built on first need."""
        found = binding.registry
        if found is not None or not binding.names:
            return found
        built = self.build(database, binding.names)
        with self._lock:
            if binding.registry is None:
                binding.registry = built
                self._generation += 1
            return binding.registry

    def bound_for(self, database: str, names: tuple, key: Optional[tuple] = None,
                  origin: Optional[tuple] = None):
        """The registry of ``database`` for a transaction on the list ``names`` (of the database's
        version ``key``) that kept no binding: the mismatch error when the database is bound to
        another list (see :meth:`started`)."""
        binding = self.started(database, names, key, origin)
        if binding is None:
            raise _mismatch(database, self._bound[database].names, names)
        return self.registry(database, binding)

    def committing(self, database: str, names: tuple) -> None:
        """Under the root lock, before the publish: a commit of this space that installs modules
        builds the list ``names``.  Until the commit ends (:meth:`committed`), a transaction whose
        snapshot lists it (the publish landed, the rebind has not run yet) treats it as adopted.
        Each build is counted on its own, so overlapping commits never replace each other's."""
        with self._lock:
            pending = self._pending.setdefault(database, {})
            pending[names] = pending.get(names, 0) + 1

    def committed(self, database: str, recorded: list, published: Optional[tuple]) -> None:
        """A commit ended: each of the lists it ``recorded`` (one per build, :meth:`committing`) is
        no longer pending, and the one it ``published`` (``None`` for none) is adopted.  A publish of
        unknown outcome passes its build as ``published``: if it landed, the next transaction on its
        list binds to it (the rebind that did not run); if it did not, only a snapshot listing
        exactly those names, a list someone published, ever matches it."""
        with self._lock:
            pending = self._pending.get(database, {})
            for names in recorded:
                count = pending.get(names, 0) - 1
                if count > 0:
                    pending[names] = count
                else:
                    pending.pop(names, None)
            if published is not None:
                self._adopted.setdefault(database, set()).add(published)

    def rebind(self, database: str, names: tuple, registry=None, key: Optional[tuple] = None,
               origin: Optional[tuple] = None) -> bool:
        """After a commit of this space that installed modules: adopt ``names``, the list of the
        database's version ``key``, and bind the database to it (its registry, or ``None`` to build
        it on need) when that version orders after the bound one.  The commits of one space finish
        in any order (each thread rebinds after its own publish), so the binding always ends on the
        newest list, whichever thread rebinds last.  Returns whether it bound.  Never fails."""
        with self._lock:
            self._adopted.setdefault(database, set()).add(names)
            bound = self._bound.get(database)
            if bound is not None and not _orders_after(key, bound.key):
                return False
            self._bind(database, names, registry, key, origin)
            return True


    def fallback(self):
        """The registry of a loaded object resolved outside any reader block (see the class
        docstring); ``None`` when no database of the space lists modules."""
        memo = self._memo
        if memo[0] == self._generation:
            return memo[1]
        with self._lock:
            generation = self._generation
            bound = {name: binding for name, binding in self._bound.items() if binding.names}
            stale = dict(self._stale)
        for name in sorted(stale):              # the specific error first (review minor 3)
            if name in bound:
                raise _mismatch(name, bound[name].names, stale[name])
        # Two orders of one set are one list: the registry depends on the set (ruling R257).
        lists = {frozenset(binding.names) for binding in bound.values()}
        if not lists:
            found = None
        elif len(lists) > 1:
            raise ProtoUserError(
                f"A loaded object (read through this space's shared atom cache, which records no database) "
                f"needs a registry outside any block, and the databases of this space list different modules "
                f"({', '.join(repr(n) for n in sorted(bound))}): resolve it inside a transaction or a block "
                f"(with tr:, Database.run, with snapshot:) of the intended database")
        else:
            # One list: the most recent binding's registry (a reload of one database builds another
            # registry of the same list; it is the newest declarations, ruling R200).
            name, binding = max(bound.items(), key=lambda item: item[1].seq)
            found = self.registry(name, binding)
        if self._generation == generation:
            self._memo = (generation, found)
        return found


def _forget_dead(ident: dict, ref) -> None:
    """Weak-reference callback: drop ``ident[ref.key]`` only if it is still this dead reference
    (atomic, as ``WeakValueDictionary`` does)."""
    _remove_dead_weakref(ident, ref.key)


def _load_space(context, record) -> Optional[SpaceRoot]:
    if record is None:
        return None
    return context.load(record.pointer, SpaceRoot.__type_name__)


# -- read-set tokens --------------------------------------------------------------------------

# What the read set remembers of a value (D34, R6): proto_db.preconditions.token.
_token = token
_same_token = same_token


# -- the publish protocol ---------------------------------------------------------------------

def _ask_outcome(storage, ptr: AtomPointer, epoch: int) -> Optional[bool]:
    """The storage's ``publish_outcome`` verdict on ``ptr`` at ``epoch`` (``None``: unknown or no hook)."""
    hook = getattr(storage, "publish_outcome", None)
    if hook is None:
        return None
    try:
        verdict = hook(ptr, epoch)
    except (ProtoDBError, OSError) as e:
        logger.warning("publish_outcome failed (%s); the outcome of the commit stays unknown", e)
        return None
    return verdict if verdict is True or verdict is False else None


def _publish(storage, ptr: AtomPointer, expected_epoch: int, *, writers_excluded: Optional[bool] = None) -> None:
    """Publish ``ptr`` by CAS; resolve an unknown outcome (step 6 of D34).

    ``writers_excluded`` overrides the storage's ``root_lock_is_global``: the cluster lease
    path passes False, because a lease excludes other writers only while it is valid, so an
    epoch mismatch read back after a failure never proves that nothing was applied.

    The verdict comes from the storage's ``publish_outcome`` hook when it has one.
    Inferring a conflict from an epoch mismatch is valid only when the root lock excludes
    every other writer (``root_lock_is_global``): with an in-process root lock another
    process may have published on top of our root, so an unresolved outcome is reported
    as ``ProtoOutcomeUnknownError`` (which ``Database.run`` never retries).
    """
    try:
        storage.publish_root(ptr, expected_epoch)
        return
    except (ProtoDBError, OSError) as e:
        error = e
    unknown = isinstance(error, ProtoOutcomeUnknownError)
    if unknown:
        verdict = _ask_outcome(storage, ptr, expected_epoch + 1)
        if verdict is True:
            logger.warning("publish_root reported %r but the root was applied; the commit succeeded", error)
            return
        if verdict is False:
            raise ProtoConflictError("Another root was published concurrently; nothing was committed") from error
    if writers_excluded is None:
        writers_excluded = getattr(storage, "root_lock_is_global", True)
    if not writers_excluded:
        # Only an outcome-unknown error leaves doubt; any other error means nothing was applied.
        if isinstance(error, ProtoDBError):
            raise error
        raise ProtoUnexpectedError(f"Publishing the root failed: {error}") from error
    try:
        root = storage.read_root()
    except (ProtoDBError, OSError) as e:
        raise ProtoOutcomeUnknownError(
            f"Publishing the root failed ({error}) and reading it back failed ({e}); "
            f"the outcome of the commit is unknown") from error
    if root is not None and root.pointer == ptr:
        logger.warning("publish_root reported %r but the new root is visible; the commit succeeded", error)
        return
    if (root.epoch if root is not None else 0) != expected_epoch:
        raise ProtoConflictError("Another root was published concurrently; nothing was committed") from error
    if isinstance(error, ProtoDBError):
        raise error
    raise ProtoUnexpectedError(f"Publishing the root failed: {error}") from error


def _commit_root(storage, lock_timeout, build: Callable, coordinator=None) -> bool:
    """Run steps 3-7 of the commit protocol (D34); return True if a root was published.

    ``build(current_record, stamp)`` runs under the root lock; it checks conflicts and returns
    the pointer of the saved new :class:`SpaceRoot`, or ``None`` to publish nothing.
    With a cluster ``coordinator`` the cluster lease replaces the root lock and majority
    replication replaces the publish (:func:`_commit_under_lease`).

    Without one, the commit joins the storage's *group* (group commit, ruling R71): one thread
    at a time takes every queued commit, holds the root lock once, builds each commit on the
    root the previous one produced, and makes the last root durable with ONE flush and ONE
    publish (:func:`_standalone_round`).  A commit alone in the queue is exactly the
    single-commit protocol.
    """
    if coordinator is not None:
        return _commit_under_lease(coordinator, lock_timeout, build)
    group = _group_of(storage)
    entry = _Entry(build, storage, group)
    with group.cond:
        group.queue.append(entry)
        group.cond.notify_all()
        while not entry.done and group.running:
            group.cond.wait()
        runner = not entry.done
        if runner:
            group.running = True
            batch, group.queue = group.queue, []
    if runner:
        try:
            _standalone_round(storage, lock_timeout, batch)
        finally:
            with group.cond:
                group.running = False
                group.cond.notify_all()
    if entry.error is not None:
        if entry.error_shared:
            error = copy.copy(entry.error)
            error.__cause__ = entry.error
            raise error
        raise entry.error
    return entry.result


def _standalone_round(storage, lock_timeout, batch: list) -> None:
    """Decide ``batch`` under one root lock with one flush and one publish (group commit, R71).

    Each commit is built on the root the previous one produced (its validation reads that
    root, so conflicts within the group are detected as between sequential commits).  A
    commit whose build raises gets that error alone, in its own thread; the others go on.  The
    flush and the publish decide every built commit together: on failure each gets the same
    error (``ProtoOutcomeUnknownError`` only when the publish outcome is unknown, as alone).
    Nothing of the round is visible before the publish.
    """
    try:
        lock = storage.root_lock(lock_timeout)
        lock.__enter__()
    except BaseException as e:
        for entry in batch:
            entry.finish(error=e, shared=len(batch) > 1)
        if not isinstance(e, ProtoDBError):
            raise
        return
    built = []
    try:
        current = storage.read_root()
        expected = current.epoch if current is not None else 0
        ptr = None
        for entry in batch:
            try:
                with _HOLDING_ROOT:
                    built_ptr = entry.build(current, None)
            except Exception as e:      # noqa: BLE001 -- delivered to that commit's thread
                # One commit's error, even an unexpected one (a bug, a type error in user data),
                # is that commit's alone: it is raised in its own thread and the others go on
                # (review M2).  Nothing of it is published.
                entry.finish(error=e)
                continue
            if built_ptr is None:
                entry.finish(result=False)
                continue
            ptr = built_ptr
            current = RootRecord(next_root_version(current, storage), ptr.segment, ptr.offset, expected + 1)
            built.append(entry)
        if built:
            storage.flush()
            _publish(storage, ptr, expected)
    except BaseException as e:
        # Nothing of ours is published: release, but never let a release error mask the original one.
        try:
            lock.__exit__(*sys.exc_info())
        except (ProtoDBError, OSError) as release_error:
            logger.error("Releasing the root lock after a failed commit failed: %s", release_error)
        undecided = [entry for entry in batch if not entry.done]
        for entry in undecided:     # one error object raised in several threads: each gets a copy
            entry.finish(error=e, shared=len(undecided) > 1)
        if not isinstance(e, ProtoDBError):
            raise
        return
    # Published (or nothing to publish): nothing below may fail the commits.
    try:
        lock.__exit__(None, None, None)
    except (ProtoDBError, OSError) as e:
        logger.error("Releasing the root lock after a commit failed: %s", e)
    for entry in built:
        entry.finish(result=True)


def _confirm_build(current, stamp):
    """The build step of a confirmation: nothing to publish (see :func:`_commit_under_lease`)."""
    return None


def _commit_under_lease(coordinator, lock_timeout, build: Callable) -> bool:
    """Steps 3-7 of the commit protocol in cluster mode (D44, D45, D46, D50).

    The caller has saved its records to the local tier.  A node whose backlog reached its
    limit refuses the commit first (``ProtoBacklogFullError``).  The commit joins this node's
    *group* (D50): one round is in flight per node; the thread that finds none running takes
    every queued commit, obtains a write permission (:meth:`~proto_db.cluster.coordinator.
    ClusterCoordinator.permit`) and, under it, builds each commit in turn on the root the
    previous one produced -- the base being the newest committed root the owner piggybacked
    (a recovery round when it is not certain) -- then replicates the last root with the
    records of all of them; :meth:`~proto_db.cluster.coordinator.ClusterCoordinator.replicate`
    returns once a majority acknowledged it -- the commit point.  No storage root is written
    here: the persister writes it later.  A commit whose validation fails gets
    ``ProtoConflictError`` alone (after the round's replication, so its retry starts from the
    root the round committed), and the round keeps the permission for the retries of such
    commits (D-LIVE-2; :data:`_PERMIT_RETRIES`).  ``ProtoConflictError`` when the permission
    ended before anything was sent (retryable; an unreachable base, R133, is one such case and
    ends the permission ``"unknown"``), ``ProtoOutcomeUnknownError`` when no majority
    acknowledged in time (never retried).  A stale base (:func:`_lease_base` answers ``None``:
    a committed root above the base or the term, or a raised term floor) sends nothing, ends
    the permission ``"unknown"`` so the owner abandons the term (O6), and puts the round's
    commits back at the head of this node's queue for the next permission (``_requeue``): they
    get no error.  A proposal base that was superseded ends ``"none"`` instead, and a held-retry
    round of a permission already ``"committed"`` keeps that outcome.
    """
    tier = coordinator.tier
    if build is not _confirm_build:
        tier.check_commit_allowed()
    group = _group_of(coordinator)
    entry = _Entry(build, tier, group)
    with group.cond:
        group.queue.append(entry)
        group.cond.notify_all()
        while not entry.done and group.running:
            group.cond.wait()
        runner = not entry.done
        if runner:
            group.running = True
    if runner:
        try:
            stale = 0
            while not entry.done:
                with group.cond:
                    batch, group.queue = group.queue, []
                if not batch:
                    break               # pragma: no cover -- our own entry is queued or done
                if _run_round(coordinator, lock_timeout, batch, group):
                    stale = 0
                else:
                    stale += 1
                    if stale >= _TERM_RETRIES:
                        with group.cond:
                            pending, group.queue = group.queue, []
                        error = ProtoConflictError(
                            f"No permission with a base at or above the committed root after {_TERM_RETRIES} "
                            f"attempts")
                        for other in pending:
                            other.finish(error=error)
        finally:
            with group.cond:
                group.running = False
                group.cond.notify_all()
    if entry.error is not None:
        if entry.error_shared:
            error = copy.copy(entry.error)
            error.__cause__ = entry.error
            raise error
        raise entry.error
    return entry.result


#: Extra rounds a permission runs for the retries of commits that conflicted in it (D50, D-LIVE-2).
_PERMIT_RETRIES = 3
#: Seconds a round waits for the retries of commits that will not retry at once (a caller's own
#: loop) before it ends the permission.
_RETRY_WAIT = 0.005
#: Longest a round keeps its permission for the immediate retries of :meth:`Database.run`
#: (never beyond the permission's validity; D50 Amendment "held retries").
_RETRY_HOLD = 0.1

#: Per thread: whether the commit being made comes from :meth:`Database.run` with retries left
#: (it will retry a conflict at once when the conflict says the permission is held for it).
_RUN = threading.local()


class _Entry:
    """One commit in a group (D50 for a cluster node, R71 for a standalone storage): its build
    step and the tier (or storage) it wrote to, then its result (``True``/``False``) or error."""

    __slots__ = ("build", "tier", "done", "result", "error", "error_shared", "group", "retrying", "thread")

    def __init__(self, build: Callable, tier, group: "_Group"):
        self.build = build
        self.tier = tier
        self.retrying = getattr(_RUN, "retry_left", False)   # Database.run will retry a conflict
        self.thread = threading.get_ident()
        self.done = False
        self.result = None
        self.error = None
        self.error_shared = False
        self.group = group

    def finish(self, *, result=None, error=None, shared: bool = False) -> None:
        """Decide this commit and wake its thread."""
        group = self.group
        with group.cond:
            self.result, self.error, self.error_shared, self.done = result, error, shared, True
            group.cond.notify_all()


class _Group:
    """The commits of one coordinator (one node, D50) or one standalone storage (R71) waiting
    for a round."""

    def __init__(self):
        self.cond = threading.Condition()
        self.queue = []
        self.running = False
        # A permission kept for the immediate retry of the runner's own conflicting commit
        # (D50 Amendment "held retries"): ``(permission, tier, rounds run, keeper thread,
        # coordinator, deadline, expiry timer)``; kept for at most _RETRY_HOLD (review I2).
        # While a kept permission is being ended, an :class:`_Ending` marker (R148): set in the
        # critical section that takes the permission out, cleared once ``finish`` returned.
        self.kept = None


class _Ending:
    """The value of ``_Group.kept`` while a kept permission is being ended (Task KEPT-PERMIT,
    ruling R148): it was taken out of the group, and ``coordinator.finish`` has not returned
    yet, so the node's permission slot may still be taken.  A runner that finds it waits until
    it is cleared (:func:`_take_kept`) and then asks for a new permission: asking at once got
    ``permit()``'s misuse error, ``ProtoUserError("... already holds a write permission")``,
    which ``Database.run`` does not retry, for a commit that sent nothing."""

    __slots__ = ()


_GROUPS = weakref.WeakKeyDictionary()
_GROUPS_LOCK = threading.Lock()


def _group_of(owner) -> _Group:
    """The commit group of ``owner`` (a coordinator or a standalone storage)."""
    with _GROUPS_LOCK:
        group = _GROUPS.get(owner)
        if group is None:
            group = _GROUPS[owner] = _Group()
        return group


def _requeue(group: _Group, entries: list) -> None:
    """Put undecided commits back at the head of the queue (nothing of theirs was sent)."""
    with group.cond:
        group.queue[:0] = [e for e in entries if not e.done]
        group.cond.notify_all()


def _take_kept(group: _Group, coordinator, tier, timeout: Optional[float]):
    """``(permission, rounds run, timeout)``: the permission kept by a previous runner of
    ``group`` for the retry of its own commit, or ``(None, 0, timeout)`` when there is none to
    use and the runner must ask for one, with ``timeout`` what is left of its permit timeout.

    A kept permission that is no longer usable is ended here.  A kept permission being ended
    (an :class:`_Ending` marker, R148) is waited for: its ``finish`` frees the node's
    permission slot.  The wait is part of obtaining a permission, so it counts against the
    permit timeout (``timeout``, ``None``: the coordinator's ``acquire_timeout``) and ends, as
    :meth:`~proto_db.cluster.coordinator.ClusterCoordinator.permit` does, with
    ``ProtoTimeoutError``: a ``finish`` that hangs never hangs the node's runners (R82)."""
    with group.cond:
        if isinstance(group.kept, _Ending):
            bound = coordinator.acquire_timeout if timeout is None else timeout
            deadline = time.monotonic() + bound
            while True:
                remaining = deadline - time.monotonic()
                ending = isinstance(group.kept, _Ending)
                if remaining <= 0:
                    # Never ``permit(0.0)``: its "within 0.0 s" would hide the configured bound.
                    raise ProtoTimeoutError(
                        f"Node {coordinator.node_id} could not obtain a write permission within {bound} s: "
                        + ("its kept permission is still being ended" if ending else
                           "waiting for its kept permission to be ended used the whole timeout"))
                if not ending:
                    break
                group.cond.wait(timeout=remaining)
            timeout = remaining
        kept = group.kept
        if kept is None:
            return None, 0, timeout
        permission, kept_tier, rounds = kept[0], kept[1], kept[2]
        if kept_tier is tier and time.monotonic() < kept[5] and permission.is_valid() \
                and permission.outcome != "unknown" and not getattr(permission, "gate_closed", False):
            group.kept = None
            kept[6].cancel()
            return permission, rounds, timeout
        group.kept = marker = _Ending()
    _end_kept(group, kept, marker)
    return None, 0, timeout


def _keep(group: _Group, permission, tier, rounds: int, coordinator) -> None:
    """Keep ``permission`` in ``group`` for the immediate retry of this thread's commit, for at
    most :data:`_RETRY_HOLD` (review I2).  A timer ends it if no commit took it by then, so a
    retry whose ``fn`` works longer never stalls the other members of the cluster behind the
    owner's single outstanding permission.  Liveness only: ending a permission is always
    allowed, and the timer never decides an acceptance or an acknowledgement.

    Whoever ends a kept permission (this timer, :func:`_drop_kept`, :func:`_take_kept`) leaves
    an :class:`_Ending` marker in ``group.kept`` until ``coordinator.finish`` returned (R148):
    a kept permission is always either kept or finished for the node's next runner."""
    def expire():
        with group.cond:
            if group.kept is not kept:
                return              # taken (or dropped) meanwhile
            group.kept = marker = _Ending()
        _end_kept(group, kept, marker)

    timer = threading.Timer(_RETRY_HOLD, expire)
    timer.daemon = True
    kept = (permission, tier, rounds, threading.get_ident(), coordinator,
            time.monotonic() + _RETRY_HOLD, timer)
    with group.cond:
        group.kept = kept
        group.cond.notify_all()
    timer.start()


def _end_permission(coordinator, permission) -> None:
    try:
        coordinator.finish(permission)
    except (ProtoDBError, OSError) as e:
        logger.error("Ending the cluster write permission failed: %s", e)


def _end_kept(group: _Group, kept: tuple, marker: _Ending) -> None:
    """End the kept permission ``kept``, which the caller replaced by ``marker`` in
    ``group.kept`` in the critical section that took it out (R148); clear the marker and wake
    the runners waiting for it once ``coordinator.finish`` returned or raised."""
    try:
        kept[6].cancel()
        _end_permission(kept[4], kept[0])
    finally:
        with group.cond:
            if group.kept is marker:
                group.kept = None
            group.cond.notify_all()


def _drop_kept() -> None:
    """End the permission this thread's last commit kept for a retry that is not coming
    (:meth:`Database.run` returned or raised instead of retrying)."""
    group = getattr(_RUN, "kept_group", None)
    if group is None:
        return
    _RUN.kept_group = None
    with group.cond:
        kept = group.kept
        if kept is None or isinstance(kept, _Ending) or kept[3] != threading.get_ident():
            return
        group.kept = marker = _Ending()
    _end_kept(group, kept, marker)


def _run_round(coordinator, lock_timeout, batch: list, group: _Group) -> bool:
    """Run one permission's rounds for ``batch`` (D50); return False when the permission's base
    was stale (its commits were put back in the queue for the next permission).

    When the runner's own commit conflicts in a round that keeps the permission, the runner
    does not end it: it leaves it in ``group.kept`` and returns, so its thread can retry at
    once from the root the permission committed (:meth:`Database.run`), and the next runner
    -- that retry, or any commit queued meanwhile -- continues under the same permission.
    The runner cannot wait for its own retry: it is the thread that has to run it (measured,
    D50 Amendment "held retries")."""
    attached = coordinator.tier
    live = []
    for entry in batch:
        if entry.tier is not attached:
            entry.finish(error=ProtoValidationError(
                "The space this commit belongs to was closed: its tier is no longer attached to the "
                "coordinator; nothing was replicated"))
        else:
            live.append(entry)
    if not live:
        return True
    tier = attached
    me = threading.get_ident()
    try:
        permission, rounds, timeout = _take_kept(group, coordinator, tier, lock_timeout)
        if permission is None:
            try:
                permission = coordinator.permit(timeout)
            except ProtoTimeoutError as e:
                if timeout is lock_timeout:
                    raise               # no wait for an ending kept permission: permit()'s own message
                bound = coordinator.acquire_timeout if lock_timeout is None else lock_timeout
                raise ProtoTimeoutError(
                    f"Node {coordinator.node_id} could not obtain a write permission within {bound} s, "
                    f"{bound - timeout:.3f} s of it spent waiting for its kept permission to be ended") from e
    except BaseException as e:
        for entry in live:
            entry.finish(error=e, shared=True)
        raise_now = not isinstance(e, ProtoDBError)
        if raise_now:
            raise
        return True
    fresh = True
    keep = False
    try:
        with tier.critical_section():
            # Commits that queued while this runner waited for the permission join its first
            # round, as the retries of a held permission join its later rounds
            # (:func:`_await_retries`).  Waiting for a permission takes the other members'
            # rounds; without this, they would wait for one more permission.
            live += _drain_queue(group, attached)
            while live:
                rounds += 1
                result = _permit_round(coordinator, tier, permission, live, group,
                                       hold=rounds <= _PERMIT_RETRIES)
                if result is None:
                    fresh = False
                    break
                if getattr(permission, "proposed", False):
                    # D55 rule H1: a permission that proposed its root runs no further round
                    # (its successor may already build on that root); commits queued since
                    # wait for this node's next permission.
                    break
                if not result or rounds > _PERMIT_RETRIES or not permission.is_valid() \
                        or permission.outcome == "unknown" or getattr(permission, "gate_closed", False):
                    # A closed gate (D55) ends the permission too: its base is a proposal that
                    # will not be known committed under it, and a retry would rebuild on it.
                    break
                if any(e.thread == me and getattr(e.error, "permit_held", False) for e in result):
                    keep = True         # this thread retries its own commit under the permission
                    break
                live = _await_retries(group, result, attached, permission)
    finally:
        if keep:
            _keep(group, permission, tier, rounds, coordinator)
            _RUN.kept_group = group
        else:
            _end_permission(coordinator, permission)
    return fresh


def _await_retries(group: _Group, conflicted: list, tier, permission) -> list:
    """The retries of the round's conflicting commits, and whatever else queued meanwhile.

    A commit of :meth:`Database.run` retries at once from the root the round committed (its
    conflict said the permission is held for it): the round waits until every such thread
    has queued its retry, for at most :data:`_RETRY_HOLD` and never beyond the permission's
    validity.  Without the hold, a retry slept the backoff of ``run`` (7-10 ms measured with a
    10 ms backoff ceiling) and arrived after the permission had ended; the next permission carried a newer
    root again, and a member behind a delayed link committed nothing for many permissions
    (D50 Amendment "held retries", D-LIVE-2).  Other conflicting commits get
    :data:`_RETRY_WAIT`."""
    held = {e.thread for e in conflicted if e.retrying} - {threading.get_ident()}
    hold = min(_RETRY_HOLD, max(0.0, permission.remaining())) if held else 0.0
    deadline = time.monotonic() + max(hold, _RETRY_WAIT)
    with group.cond:
        while True:
            queued = {e.thread for e in group.queue}
            if held <= queued if held else len(group.queue) >= len(conflicted):
                break
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            group.cond.wait(timeout=remaining)
    return _drain_queue(group, tier)


def _drain_queue(group: _Group, tier) -> list:
    """Take every commit queued in ``group``; return those written to ``tier`` (the others are
    failed: their space was closed)."""
    with group.cond:
        batch, group.queue = group.queue, []
    live = []
    for entry in batch:
        if entry.tier is not tier:
            entry.finish(error=ProtoValidationError(
                "The space this commit belongs to was closed: its tier is no longer attached to the "
                "coordinator; nothing was replicated"))
        else:
            live.append(entry)
    return live


def _permit_round(coordinator, tier, permission, entries: list, group: _Group, *,
                  hold: bool = False) -> Optional[list]:
    """Build ``entries`` on the permission's base and replicate the result (one round, D50).

    ``hold``: the permission is kept for another round, so a conflict of a commit that
    :meth:`Database.run` will retry says so (``ProtoConflictError.permit_held``) and the
    retry starts at once.  Returns the commits that conflicted (decided only after the replication), or ``None`` when
    the base is stale -- the commits go back to the queue and the permission ends with an
    outcome its owner cannot take for granted (``"unknown"``: it abandons the term, D50).
    """
    sent = False
    built = []
    conflicted = []
    try:
        base = _lease_base(coordinator, tier, permission)
        if base is None:
            # A proposal base superseded by a committed root of this term (D55, H2) reports
            # "none": nothing was sent.  Any other stale base: an outcome the owner cannot take
            # for granted.
            if permission.outcome != "committed" and getattr(permission, "after", None) is None:
                permission.outcome = "unknown"
            _requeue(group, entries)
            return None
        current, label, replicated = base
        if replicated:
            coordinator.await_records(current, label, permission)   # its records: never read under the lease
        permission.bind_root(current, label)
        if current is not None and _base_needs_commit(coordinator, permission, current):
            # The base was accepted by some peer but is not known committed (its holder's
            # replication failed or its release was lost).  Commit it first with an unchanged
            # root on top, so that transactions starting from the committed root see it.  The
            # base travels with its records.  Never for a proposal base (D55, H2): it is not
            # committed yet by construction, and only the gate may let a root follow it.
            def sending():
                # R233: set just before the re-proposal's replicate, the first message a voter
                # may accept; the reads before it (commit_records, the base's space) send only
                # read-only page requests and commit queries.
                nonlocal sent
                sent = True

            try:
                current = _commit_base(coordinator, tier, permission, label, current, sending=sending)
            except _BaseUnreachable:
                # Re-review 3 of 8.3n, I1: abandon the term (O6), never end "none".  Rule O5
                # would issue the same base again, and every round of the term would stall on
                # it while a majority is alive; a fresh phase 1 on the live members settles it
                # (argument at _BaseUnreachable).  Nothing was sent: the commits get a
                # retryable conflict.  Planted test ``unreachable_base_none`` breaks this.
                permission.outcome = "unknown"
                raise
            except ProtoUnexpectedError as e:
                if not sent:
                    _check_expired_read(permission, e, tier)     # a base read, nothing sent (R233)
                raise
            permission.outcome, permission.committed = "committed", (permission.term, current)
            permission.bind_root(current, permission.term)
            sent = False
        gate = None         # D55, review 8.3k I1: the gate's verdict on a proposal base, once
        for entry in entries:
            stamp = _ClusterStamp(permission.term, (current.epoch if current is not None else 0) + 1)
            try:
                try:
                    ptr = entry.build(current, stamp)
                except (ProtoCorruptionError, ProtoUnexpectedError) as e:
                    _check_expired_read(permission, e, tier)
                    # A base read failed.  On a proposal base (``after``) that is not corruption:
                    # its records may be nowhere yet, or never -- the predecessor died or stalled
                    # before any copy left it.  Wait for the gate: once it opens the base is
                    # committed with ``f + 1`` copies and the read is retried once (a failure
                    # then is a real one); if it closes, nothing was sent, so the commit gets a
                    # truthful, retryable conflict (Lemma N).
                    if getattr(permission, "after", None) is None or permission.sent is not None:
                        raise
                    if gate is None:
                        gate = coordinator.await_proposal_base(permission)
                    if not gate:
                        raise ProtoConflictError("The proposal this permission was issued on never committed "
                                                 "(its holder failed or stalled); nothing was sent")
                    try:
                        ptr = entry.build(current, stamp)
                    except ProtoUnexpectedError as again:
                        _check_expired_read(permission, again, tier)
                        raise
            except ProtoConflictError as e:
                entry.error = e
                conflicted.append(entry)
                continue
            except ProtoDBError as e:
                entry.finish(error=e)
                continue
            if ptr is None:
                entry.finish(result=False)
                continue
            # The root's version travels with it (wire, acceptor log, persisted root): review I2.
            current = RootRecord(next_root_version(current, tier.storage), ptr.segment, ptr.offset, stamp.epoch)
            built.append((entry, stamp))
        if not built and getattr(permission, "after", None) is not None and permission.sent is None:
            # A pipelined round that sends nothing (every commit conflicted, or none had
            # anything to publish): wait for the gate first (D55, Task 8.3k ruling).  The
            # conflicted commits' retries then start from the proposal base, committed by
            # then (a transaction reads committed roots only), as the held retries of D-LIVE-2
            # need; and the "none" this permission reports most likely reaches the owner after
            # its predecessor's done, the single-entry case of rule O5.  Liveness only.
            coordinator.await_proposal_base(permission)
        if built:
            sent = True
            # D55 rule H1: only a round in which no commit conflicted proposes its root.
            replication = coordinator.replicate(permission, current, tier=tier, propose=not conflicted)
            sent = False
            permission.outcome, permission.committed = "committed", (permission.term, current)
            permission.bind_root(current, permission.term)
            if getattr(permission, "proposed", False):
                # D55 rule H6: its successor's gate waits for this done.
                coordinator.finish(permission)
            for entry, stamp in built:
                stamp.timings["replication"] = replication
                coordinator.record_critical(stamp.timings)
                entry.finish(result=True)
        for entry in conflicted:
            if hold and entry.retrying and permission.is_valid() and permission.outcome != "unknown" \
                    and not getattr(permission, "gate_closed", False):
                entry.error.permit_held = True
            entry.finish(error=entry.error)
        return conflicted
    except BaseException as e:
        # Nothing sent (a conflict or validation error raised before the replication left this
        # node; ``replicate`` raises a conflict exactly when nothing a voter may accept left it,
        # D55 rule H7): the commits may be retried.  Otherwise the outcome is unknown, for every
        # commit of the round, and the owner abandons the term.
        nothing_sent = not sent or isinstance(e, (ProtoConflictError, ProtoValidationError, ProtoUserError))

        if not nothing_sent:
            permission.outcome = "unknown"
        for entry in conflicted:
            if not entry.done:
                entry.finish(error=entry.error)     # not part of what was sent
        for entry in entries:
            if not entry.done:
                entry.finish(error=e, shared=True)
        if not isinstance(e, ProtoDBError):
            raise
        return []


def _check_expired_read(permission, error: BaseException, tier) -> None:
    """Raise a retryable ``ProtoConflictError`` (chained from ``error``) when a base read failed
    with exactly ``ProtoUnexpectedError`` (never a subclass: an unknown outcome, a refused
    write or a corruption keeps its meaning), the commit's tier has not failed (a poisoned
    tier's write error keeps its own, R231) and the write permission is no longer valid.  Such
    a read was cut at the permission's end, or outlived it (ruling R212).

    Called only where nothing was sent, and that is structural, not a flag: a build (and the
    reads of :func:`_commit_base` before its replicate, R233) runs before the round's
    ``replicate``, writes only to the local tier and sends only read-only ``fetch`` and
    ``commit_query`` requests, which no voter accepts; the failing commit's records are never
    part of what is replicated.  So the commit may be retried.  The permission's validity only
    chooses between a retryable and a non-retryable error; it decides no outcome (R82).  Under
    a valid permission the error stands: an honest failure."""
    if type(error) is ProtoUnexpectedError and getattr(tier, "failure", None) is None \
            and not permission.is_valid():
        raise ProtoConflictError("the write permission expired before its base could be read; "
                                 "nothing was sent") from error


def _base_needs_commit(coordinator, permission, current) -> bool:
    """True when the round must first commit its base by re-proposing it (:func:`_commit_base`):
    the base is not known committed here.  Never for a proposal base (D55, H2): it is not
    committed yet by construction, and only the gate may let a root follow it.  Planted test P5
    breaks this seam."""
    return getattr(permission, "after", None) is None and coordinator.known_root() != (True, current)


#: Leases :func:`_commit_under_lease` acquires before giving up on finding a high enough term.
_TERM_RETRIES = 5


def _lease_base(coordinator, tier, lease) -> Optional[tuple]:
    """``(base record, its label, replicated)`` for a commit under ``lease``, or ``None`` when
    the lease's term is not above the base's label (the term floor has been raised: acquire
    again).  ``replicated`` is False for the persisted root (no replication carries it).

    The base is the lease's root when it is certain (or a permit issued on a proposal, D55),
    else the higher, in :func:`~proto_db.cluster.rootlog.compare_roots` order, of the lease's
    root -- its phase-1 value, the floor (:func:`_phase_1_floor`, R127): the recovery query
    promises nothing, so its result alone may predate a root accepted afterwards -- and the
    result of a recovery round.  When neither knows any root (a cluster started on empty
    local tiers, or one that lost a majority of its disks), the cluster refounds from the
    persisted root with a term above any root a lost node accepted (D46).

    A base chosen here may still be unreachable: when it is not known committed, the round
    re-commits it first (:func:`_commit_base`), and if some of its records are on no
    reachable member and not in the object store that raises :class:`_BaseUnreachable`; the
    permission then ends ``"unknown"`` so the owner abandons the term (O6) and a fresh phase 1
    runs on the live majority, instead of issuing the same floor base again (R133).
    ``None`` from this function (a stale base) ends the permission ``"unknown"`` too, except
    for a proposal base (``"none"``) and a held-retry round of a committed permission.

    Hard guard: the base never orders below the committed root this node knows.  Every
    committed root was accepted by a majority, which every recovery and every granting
    majority of witnesses intersects, so an older base means acceptor logs were lost beyond
    the failure model (a majority of them); committing over it would silently drop an
    acknowledged commit.  When the committed root it knows is the persisted root (or an older
    one), the cluster refounds from the persisted root, whose records are in the object store,
    as for any majority loss (D46).  Otherwise it raises ``ProtoCorruptionError``, naming the
    operator's remedy (``force_rejoin()`` on this node once the loss is established).  The
    guard concerns roots committed before this lease was granted (labelled below its term); a
    committed root labelled with this term or a later one means another holder committed
    after this lease was granted -- the holder was paused past its lease -- so the lease is
    superseded and the caller acquires again.
    """
    replicated = True
    if lease.root_certain or getattr(lease, "after", None) is not None:
        # A proposal base (D55, H2) is the permit's root as given: no recovery round.
        current, label = lease.root, lease.root_term
    else:
        known, current, label = coordinator.recover_root()
        if _phase_1_floor(lease) and (not known or compare_roots(lease.root_term, lease.root, label, current) > 0):
            # Re-review 2 of 8.3n, C1: the recovery answers promised nothing and may predate
            # a root accepted afterwards; the phase-1 root may not (see the docstring).
            known, current, label = True, lease.root, lease.root_term
        if not known:
            persisted = tier.read_persisted()
            label, current = persisted if persisted is not None else (0, None)
            replicated = False
            coordinator.observe_root(current, from_storage=True, term=label, accept=False, tier=tier)
            if lease.term < label + REFOUND_TERM_STEP:
                coordinator.refound(label)
                return None
    known, committed, committed_label = coordinator.committed_root()[:3]
    permission = isinstance(lease, Permission)
    if known and (committed_label > lease.term or (committed_label == lease.term and (
            not permission or compare_roots(committed_label, committed, label, current) > 0))):
        # Superseded: by a later owner's commit, or (under a permission, D50) by a commit of
        # this term after the base the owner gave: acquire again.
        return None
    if known and compare_roots(label, current, committed_label, committed) < 0:
        try:
            persisted = tier.read_persisted()
        except (ProtoDBError, OSError) as e:
            raise _guard_error(label, current, committed_label, committed) from e
        if persisted is None or compare_roots(persisted[0], persisted[1], committed_label, committed) < 0:
            raise _guard_error(label, current, committed_label, committed)
        # The witnesses lost the persisted root (a majority of logs lost): refound from it.
        label, current = persisted
        replicated = False
        coordinator.observe_root(current, from_storage=True, term=label, accept=False, tier=tier)
        if lease.term < label + REFOUND_TERM_STEP:
            coordinator.refound(label)
            return None
    if label > lease.term or (label == lease.term and not permission):
        return None                 # acquire learnt the label: the next term is above it
    return current, label, replicated


def _phase_1_floor(lease) -> bool:
    """True when ``lease.root`` (labelled ``lease.root_term``) is a known root that bounds an
    uncertain lease's base from below (re-review 2 of 8.3n, C1; D46 amendment).

    ``lease.root`` is the phase-1 value: the highest root, in
    :func:`~proto_db.cluster.rootlog.compare_roots` order, that the granting majority Q_g
    reported (:meth:`~proto_db.cluster.lease.LeaseAttempt.best_root`).  A permission carries
    the owner's: its own lease's phase-1 value, or a root the owner later knew committed,
    which is above it.  The base of the first root of term T must extend every root chosen
    (accepted by a majority) in a term below T, because the ballot rule alone lets every voter
    accept that first root over whatever older root it holds (``_may_accept``).

    Why the phase-1 value is a sufficient floor, under arbitrary delay, loss, duplication,
    reordering and timer-rate faults (R82): let C be chosen in term T_c < T, accepted by a
    majority Q_c.  Q_c and Q_g share a member m.  m promised T before it replied to the
    grant, and an acceptor refuses every root of a term below its promise; so m accepted C
    before it replied, and reported a root that orders at or above C (an acceptor's accepted
    root only moves up; an acceptor that lost its disk, the one-disk loss of the failure
    model, regains a root at or above it before it votes again, through its rejoin's ballot
    round, in which ``min(V - 1, V - majority + 1)`` of the other voters -- V counts voters,
    learners excluded -- promise the ballot durably and then report their accepted roots,
    R78a).  Hence ``lease.root`` orders at or above C.  By induction over terms (every earlier
    first root obeyed this rule) and two premises within a term -- each acceptor accepts only
    roots that extend its own accepted root (D55, V2'), and every root of one term lies on one
    chain across acceptors (S2, ruling R79) -- any root that orders at or above C extends C, so
    a base at or above ``lease.root`` extends every chosen root below T.  A recovery result that orders higher is safe to adopt
    for the same reason (V2' and S2 again): it is a root that some voter accepted, and it
    orders above C.

    Why the recovery result alone is not: the recovery query carries ballot 0 and promises
    nothing, so a voter that answered it may accept an older term's root afterwards -- the
    old holder counts that acceptance while its own timer still shows its lease valid, which
    a timer-rate fault allows.  No timing premise ("every earlier lease ended") is used here.

    False when the lease knows no root (no granter knew one): there is no floor, and the
    recovery round or the persisted root decides (D46).  Planted test ``c1_no_floor``
    breaks this seam."""
    return lease.root is not None or bool(lease.root_term)


def _guard_error(label, current, committed_label, committed) -> ProtoCorruptionError:
    """The error of the commit guard of :func:`_lease_base`, naming the operator's remedy."""
    return ProtoCorruptionError(
        f"Protocol violation: the base root (label {label}, epoch {current.epoch if current else 0}) "
        f"orders below the committed root this node knows (label {committed_label}, epoch "
        f"{committed.epoch if committed else 0}); refusing to commit over it.  This follows the loss "
        f"of a majority of acceptor logs, which lost that commit.  Once an operator has established "
        f"that loss, call force_rejoin() on this node: it forgets the commit it cannot recover and "
        f"continues from the highest root the cluster accepted")


class _BaseUnreachable(ProtoConflictError):
    """The base a round must re-commit (:func:`_commit_base`) has records on no reachable
    member and not in the object store (re-review 3 of 8.3n, I1).  Nothing was replicated, so
    the commits get a retryable conflict; the permission ends ``"unknown"``, which makes its
    owner abandon the term (D50, O6) instead of issuing the same base again (O5).

    Why abandoning is safe and makes progress.  Abandoning a term is always safe: it is a
    conservative outcome (P5), and the next owner runs phase 1 again.  It makes progress
    whenever a majority is alive and answers, without any timing premise for safety:

    * If the base R was chosen (acknowledged), a majority of voters accepted it, and a voter
      accepts a root only once a majority of members hold its records durably (D50 phase B,
      D54: the records with the root, or the root alone after ``majority`` copies exist).
      With at most ``f`` members down, a live member holds them, so ``commit_records`` finds
      them unless its answers are late (a liveness matter, P5).
    * If R was not chosen, dropping it is legal.  The next phase 1 runs on the live members:
      each promises a ballot above R's term before it replies, so R can never be chosen
      afterwards, and the phase-1 floor of the next term is the highest root those members
      accepted.  A live acceptor of R either holds R's records itself, or accepted R alone
      after ``majority`` copies existed, at least one of them on a live member; so a floor
      that reports R again can re-commit it.
    So the stall the floor otherwise caused (every round of one term basing on R, ending
    ``none``, the owner renewing while demand lasts) ends after one abandoned term."""


def _commit_base(coordinator, tier, lease, label: int, base: RootRecord, *,
                 sending: Optional[Callable] = None) -> RootRecord:
    """Replicate a root equal to ``base`` (labelled ``label``; same databases), labelled with the
    lease term, on top of it, together with the base's records the object store lacks; return
    the new root's record (see :func:`_commit_under_lease`).

    Re-proposing the base is what makes it committed; without its records, a base whose
    records lived only on its holder's disk would be lost with that disk (ruling R50).
    :class:`_BaseUnreachable` (a ``ProtoConflictError``: nothing replicated) when they are on
    no reachable peer.  ``sending()`` is called just before the replicate: nothing a voter
    may accept leaves this node before it (R233).
    """
    where, records, ranges = coordinator.commit_records(label, base)
    if where is None:
        raise _BaseUnreachable(f"The base root (epoch {base.epoch}) cannot be re-committed now: {records}")
    context = _SpaceContext(tier.storage)      # the commit's tier, captured when it began
    space = _load_space(context, base)
    stamp = _ClusterStamp(lease.term, base.epoch + 1)
    ptr = context.save(_new_space_root(space.databases, context, stamp, space))
    record = RootRecord(next_root_version(base, tier.storage), ptr.segment, ptr.offset, stamp.epoch)
    if sending is not None:
        sending()
    coordinator.replicate(lease, record, base=(label, base, records, ranges) if where == "records" else None,
                          tier=tier)
    return record


def _new_space_root(databases: Dictionary, context, stamp: Optional[_ClusterStamp],
                    previous: Optional[SpaceRoot]) -> SpaceRoot:
    return SpaceRoot(databases=databases, context=context, cluster=stamp, previous=previous)


def _cluster_tier(storage, node_id: str):
    """The cluster tier serving ``storage`` for node ``node_id`` (D46): the storage itself when
    it is a tiered storage, a :class:`~proto_db.cluster.persister.PlainTier` for a storage
    shared by every node; an object store must go through a tiered storage."""
    if getattr(storage, "cluster_tier", False):
        return storage
    if not getattr(storage, "root_lock_is_global", True):
        raise ProtoValidationError(
            "In cluster mode an object store is used through TieredStorage (local WAL tier plus "
            "asynchronous replication), so that it stays off the commit path")
    from .cluster.persister import PlainTier
    return PlainTier(storage, node_id)


# -- ObjectSpace ------------------------------------------------------------------------------

class ObjectSpace:
    """A set of named databases over one :class:`~proto_db.storage.base.SharedStorage`.

    The space owns the storage: :meth:`close` closes it.

    Args:
        storage: the shared storage.
        lock_timeout: seconds commits wait for the root lock (``None``: the storage's
            default), or for the cluster write lease (``None``: the coordinator's
            ``acquire_timeout``); expiry raises ``ProtoTimeoutError``.
        coordinator: a started :class:`~proto_db.cluster.coordinator.ClusterCoordinator`
            (D44, D45, D46) when several processes write the space.  Commits then flush
            their records to the local tier, acquire the cluster write lease (instead of
            the root lock), validate and merge against the newest root of the granting
            majority and commit by majority-acknowledged replication; the storage root is
            persisted afterwards by the node's persister (:meth:`sync` waits for it).
            Transactions take their snapshot from the newest committed root the coordinator
            knows.  The storage must be a :class:`~proto_db.storage.tiered.TieredStorage`
            or a storage shared by every node (``MemoryStorage``, ``FileStorage`` on a
            shared filesystem).  A commit is durable when it returns -- in the local WAL or
            acceptor log of a majority, ``fsync``-ed per the durability mode -- except over
            ``MemoryStorage``, whose cluster keeps its acceptor logs in memory and is not
            durable.  A node grants and acknowledges only while a space is open on it.  Every writer of the space must use a coordinator of the
            same cluster.  The caller owns the coordinator (:meth:`close` detaches it but
            does not stop it).  ``None`` (default): no cluster, unchanged behaviour.
        atom_cache_entries: how many decoded atoms the space keeps loaded and shares between
            its transactions and threads, by storage pointer (ruling R75): a pointer's content
            never changes, so the cache needs no invalidation and is never stale.  The bound is
            on loaded atoms (Task 8.3m): an atom the cache evicts goes back to an unloaded stub
            and is read again (record cache, then storage) when something reads it next.
            Sizing: a read path stays warm when the atoms its concurrent transactions touch fit
            -- about ``2 * log2(n)`` per point read in a collection of ``n`` entries, plus every
            record a query returns; a larger working set costs reloads, never memory.  Each
            resident atom costs its decoded state plus about 0.4 KB of bookkeeping (measured
            on CPython 3.14t, Task 8.3m).  To tell whether it fits, compare two
            :meth:`atom_cache_stats` snapshots: ``read_unloads`` divided by ``loads`` near 0
            means the working set fits; near 1 means it does not and reads are reloading (D53
            "Sizing").  A first pass over a cold set larger than the cache also gives about 1:
            judge a second pass.  The total ``unloads`` is not the signal (saving evicts too).
            ``0`` disables it (each transaction decodes what it reads).
        query_cache_bytes: capacity, in estimated bytes, of the space's query result cache
            (:attr:`query_cache`, D56), shared by its transactions and threads and keyed by
            the pointers of what each query reads, so it is never stale.  ``0`` stores
            nothing (results are still computed).
        accept_policy: who may change what the model states (spec section 4.8, decision D74):
            ``accept_policy(statement, attribution) -> bool``, evaluated when a statement is
            accepted, replaced or retracted (``SemanticSession.accept``, ``replace``,
            ``retract``), in the transaction, outside every lock, with copies of the new
            statement's fields and of the transaction's attribution (``None``: none).  Anything
            but ``True`` refuses the call (``ProtoValidationError``).  ``None`` (default):
            :func:`proto_db.semantic.statements.default_accept_policy`, which refuses a
            transaction without attribution or attributed ``on_behalf_of`` someone.  A
            proposal and a withdrawal are never evaluated.  Attribution is declared, not
            authenticated: the policy guards against mistakes, not adversaries.
    """

    def __init__(self, storage, *, lock_timeout: Optional[float] = None, coordinator=None,
                 atom_cache_entries: int = ATOM_CACHE_ENTRIES, query_cache_bytes: int = QUERY_CACHE_BYTES,
                 modules_mapping: Optional[Mapping] = None, modules_allowed=None,
                 accept_policy: Optional[Callable[[Mapping, Optional[Mapping]], bool]] = None):
        if lock_timeout is not None:
            check_lock_timeout(lock_timeout)
        if accept_policy is not None and not callable(accept_policy):
            raise ProtoValidationError(f"accept_policy must be a callable (statement, attribution) -> bool, not "
                                       f"{type(accept_policy).__name__}")
        self._accept_policy = accept_policy
        if type(atom_cache_entries) is not int or atom_cache_entries < 0:
            raise ProtoValidationError("atom_cache_entries must be a non-negative int")
        self._modules_mapping = _modules_mapping(modules_mapping)
        self._modules_allowed = _modules_allowed(modules_allowed)
        self._storage = storage
        self._atoms = _AtomCache(storage, atom_cache_entries) if atom_cache_entries else None
        self._registries = _SpaceRegistries(self._modules_mapping, self._modules_allowed)
        if coordinator is not None:
            self._registries.committed_origin = functools.partial(_committed_origin, coordinator)
        if self._atoms is not None:
            self._atoms._space_registries = self._registries
        self._query_cache = QueryCache(query_cache_bytes, self._space_load)
        self._lock_timeout = lock_timeout
        self._coordinator = coordinator
        self._tier = None
        self._closed = False
        self._state_lock = threading.Lock()
        if coordinator is not None:
            self._tier = _cluster_tier(storage, coordinator.node_id)
            try:
                coordinator.attach(self._tier)
            except BaseException:
                if self._tier is not storage:
                    self._tier.close()
                raise

    @property
    def storage(self):
        """The underlying storage."""
        return self._storage

    def _space_load(self, ptr: AtomPointer, type_name: str) -> Atom:
        """Load an atom outside any transaction: through the shared atom cache, else as a stub."""
        atoms = self._atoms
        if atoms is not None:
            return atoms.load(ptr, type_name)
        return Atom._stub(_SpaceContext(self._storage, self._registries), ptr, type_name)

    @property
    def query_cache(self) -> QueryCache:
        """The space's query result cache (D56): ``query_cache.result(query)`` returns the
        immutable :class:`~proto_db.query.cache.QueryResult` of a plan, Queryable or collection."""
        return self._query_cache

    def query_cache_stats(self) -> dict:
        """Counters of the query result cache (see :meth:`QueryCache.stats`)."""
        return self._query_cache.stats()

    def atom_cache_stats(self) -> Optional[dict]:
        """Counters of the shared decoded-atom cache (``hits``, ``misses``, ``entries``: loaded
        atoms resident, ``capacity``, ``loads``: atoms a read loaded from the storage, ``saved``:
        decoded twins of saved atoms, ``unloads``: atoms returned to stubs, ``read_unloads``: the
        unloads that loads caused, ``identity_map``: objects served and still alive), or ``None``
        when it is disabled.  ``read_unloads`` per ``loads`` between two snapshots is the thrash
        signal (see ``atom_cache_entries``)."""
        return None if self._atoms is None else self._atoms.stats()

    @property
    def lock_timeout(self) -> Optional[float]:
        """Seconds a commit waits for the root lock (``None``: the storage default)."""
        return self._lock_timeout

    @property
    def modules_mapping(self) -> Mapping:
        """The runtime's mapping from registry module name to Python import path (read-only; a
        name it lacks is imported under its own name, spec section 7)."""
        return self._modules_mapping

    @property
    def accept_policy(self) -> Callable[[Mapping, Optional[Mapping]], bool]:
        """The acceptance policy of the space's statements (see the ``accept_policy`` argument)."""
        if self._accept_policy is not None:
            return self._accept_policy
        from .semantic.statements import default_accept_policy
        return default_accept_policy

    @property
    def modules_allowed(self) -> Optional[frozenset]:
        """The registry modules this runtime may install and load, or ``None`` for any (decision 6)."""
        return self._modules_allowed

    def reload_registry(self, database_name: str):
        """Rebuild the registry of the database ``database_name`` for the module list it lists
        now, and bind the database to it in this space (spec Q2: a module-list mismatch is never
        rebuilt automatically; this is the explicit rebuild).  The build is fresh: it reads the
        declarations of the modules as they are now (after an ``importlib.reload``, for example)
        for this database only (the process's cached registry of that list, which other databases
        and spaces use, is unchanged).  It invalidates every registry of this database cached
        before it in this space (ruling R243): later snapshots, installing transactions and the
        bindings after later installs build fresh for this database, so they all run the reloaded
        code.  Transactions and snapshot objects that already resolved keep the registry they had.
        The list is adopted, and the database is rebound to it even when its version orders below
        the bound one (after a failover beyond the cluster's failure model), unless an install
        commit of this space bound a newer version meanwhile: then that version is reloaded
        (:meth:`_SpaceRegistries.reload`).  Returns the registry, or ``None`` when the database
        lists no modules.  ``ProtoValidationError`` if the database does not exist;
        ``ProtoNotSupportedError`` if a listed module cannot be imported (nothing is rebound)."""
        _check_name(database_name, "database")
        self._check_open()

        def read() -> tuple:
            record = self._read_storage_root()
            space = _load_space(_SpaceContext(self._storage), record)
            root = None if space is None else space.databases.get_at(database_name)
            if root is None:
                raise ProtoValidationError(f"Database {database_name!r} does not exist")
            names = _registry.listed_modules(root.objects)
            _registry.forget_failure(names, self._modules_mapping)
            label, origin = _root_order(space, record, self._coordinator is not None)
            return names, (label, root.version), origin

        return self._registries.reload(database_name, read)

    @property
    def coordinator(self):
        """The cluster coordinator commits go through, or ``None``."""
        return self._coordinator

    def _snapshot_record(self):
        """The root a new transaction starts from: in cluster mode the newest committed root
        the coordinator knows (recovered from the peers, else the persisted root, when it
        knows none; epochs never go backwards), else the storage's."""
        return self._read_storage_root()

    def _published_record(self):
        """The last published root a commit's pre-pass validates against (R0, spec section 8
        phase 3): the storage's root, or in cluster mode the newest committed root this node
        knows (without the confirmation round a new transaction may run)."""
        coordinator = self._coordinator
        if coordinator is None:
            return self._storage.read_root()
        return coordinator.current_root()[1]

    def _read_storage_root(self):
        """The current root: the storage's, or in cluster mode the cluster's committed root
        (the persisted one may lag)."""
        coordinator = self._coordinator
        if coordinator is None:
            return self._storage.read_root()
        if coordinator.needs_confirmation:
            # One attempt per attach: under contention the node learns newer roots anyway, and
            # its logged committed root keeps its reads from going backwards across a process
            # crash.  Across a power loss a committed entry not yet synced by a later acceptor
            # entry can be lost (committed knowledge is not acceptor state, rootlog module
            # docstring, Task 8.3e); if this confirmation fails too, a read can then start from
            # an older committed root -- a committed state still, never a wrong one.
            coordinator.confirmed()
            try:
                _commit_under_lease(coordinator, self._lock_timeout, _confirm_build)
            except (ProtoTimeoutError, ProtoConflictError, ProtoOutcomeUnknownError) as e:
                logger.warning("Confirming the committed root under the cluster lease failed: %s", e)
        return coordinator.current_root()[1]

    @property
    def committed_epoch(self) -> int:
        """Cluster mode: the epoch of the newest committed root this node knows (else the storage epoch)."""
        if self._coordinator is None:
            record = self._storage.read_root()
            return record.epoch if record is not None else 0
        return self._coordinator.committed_epoch

    @property
    def persisted_epoch(self) -> int:
        """Cluster mode: the highest epoch this node knows to be persisted in the storage (else
        the storage epoch: every commit is persisted when it returns)."""
        if self._coordinator is None:
            return self.committed_epoch
        persister = self._coordinator.persister
        return persister.persisted_epoch if persister is not None else 0

    def sync(self, timeout: Optional[float] = None) -> None:
        """Wait until every commit this node knows is persisted in the storage (cluster mode:
        the persisted epoch reaches the committed epoch); ``ProtoTimeoutError`` after
        ``timeout`` seconds.  Without a cluster commits are persisted when they return.

        This is a durability barrier, not a visibility barrier: it says nothing about commits
        this node has not learnt yet.  A commit another member acknowledged reaches this node
        with its release, asynchronously, so a transaction started right after ``sync()`` can
        still miss it (it reads the newest committed root this node knows, a snapshot).

        To read every commit acknowledged anywhere before the read starts, run a barrier commit
        on this node and start the reading transaction after it returns normally, for example
        ``db.run(lambda tr: tr.set_root_object("_read_barrier", True))``.  It is a barrier
        only when both hold:

        * it writes at least one root or mutable: a transaction that writes nothing returns at
          once, obtains no permission and teaches this node nothing (``db.run(lambda tr:
          None)`` and an empty ``commit()`` are no barrier);
        * it returns normally: ``ProtoOutcomeUnknownError``, a conflict after the retries and a
          timeout are no barrier (they raise, so the caller knows; retry or give up).

        Then its base was at or above every acknowledged commit (else one would be lost, D50
        chain rule) and this node knows the root it committed.  An ``ObjectSpace`` API for such
        a read without a write does not exist yet (D46 amendment, Task 8.3n: ``read_barrier``
        is proposed, not implemented)."""
        self._check_open()
        if self._coordinator is None:
            return
        persister = self._coordinator.persister
        if persister is None:
            raise ProtoValidationError("The coordinator has no persister for this space")
        known, record, label = self._coordinator.committed_root()[:3]
        if known:
            persister.wait_persisted(label, record, timeout)

    def _check_open(self) -> None:
        if self._closed:
            raise ProtoClosedError("ObjectSpace is closed")

    def _current_space(self, context) -> Optional[SpaceRoot]:
        self._check_open()
        return _load_space(context, self._read_storage_root())

    def new_database(self, name: str) -> "Database":
        """Create the database ``name`` (``ProtoValidationError`` if it exists) and return it."""
        _check_name(name, "database")
        self._check_open()
        context = _SpaceContext(self._storage)

        def build(current, stamp):
            space = _load_space(context, current)
            databases = space.databases if space is not None else Dictionary(context=context)
            if databases.has(name):
                raise ProtoValidationError(f"Database {name!r} already exists")
            root = DatabaseRoot(objects=Dictionary(context=context), mutables=Dictionary(context=context),
                                previous=None, version=0, committed_at=_utc_now(), origin=uuid.uuid4().bytes,
                                context=context)
            return context.save(_new_space_root(databases.set_at(name, root), context, stamp, space))

        _commit_root(self._storage, self._lock_timeout, build, self._coordinator)
        return Database(self, name)

    def open_database(self, name: str) -> "Database":
        """Return the existing database ``name`` (``ProtoValidationError`` if absent)."""
        _check_name(name, "database")
        space = self._current_space(_SpaceContext(self._storage))
        if (space is None or not space.databases.has(name)) and self._coordinator is not None:
            # This node's committed root may lag a commit another node just made (its release
            # is on the way): ask every live voter before reporting the database missing.  A
            # round ended at a majority could miss the creator, the only node that may know the
            # create committed (re-review 2 of 8.3n, M6); a down voter costs request_timeout.
            # Best effort, never a barrier (D46 amendment on sync()).
            try:
                self._coordinator.recover_root(every=True)
            except ProtoConflictError as e:
                logger.info("Recovery before reporting database %r missing failed: %s", name, e)
            space = self._current_space(_SpaceContext(self._storage))
        if space is None or not space.databases.has(name):
            raise ProtoValidationError(f"Database {name!r} does not exist")
        return Database(self, name)

    def list_databases(self) -> list:
        """Sorted names of the databases of the space."""
        space = self._current_space(_SpaceContext(self._storage))
        return [] if space is None else sorted(space.databases.keys())

    def close(self) -> None:
        """Close the space and its storage (detaching the coordinator first).  Idempotent.

        Objects read from the space outlive it only as values already materialized: reading
        an object, or part of one, that is not loaded (never read, or unloaded by the atom
        cache) raises :class:`~proto_db.errors.ProtoClosedError`.  To keep data after close,
        copy it out first."""
        with self._state_lock:
            if self._closed:
                return
            self._closed = True
        if self._coordinator is not None:
            self._coordinator.detach(self._tier)
            if self._tier is not self._storage:
                self._tier.close()          # the node's acceptor log of a shared storage
        if self._atoms is not None:
            self._atoms.close()
        DERIVED.release(self._storage)      # process-wide vector structures built from this space
        self._storage.close()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()
        return False


# -- Database ---------------------------------------------------------------------------------

class Database:
    """Handle on a named database of an :class:`ObjectSpace`; cheap, stateless and thread-safe."""

    def __init__(self, space: ObjectSpace, name: str):
        """Bind the handle; use :meth:`ObjectSpace.new_database` / :meth:`ObjectSpace.open_database`."""
        self._space = space
        self._name = name
        self._origin_value = _ABSENT

    @property
    def space(self) -> ObjectSpace:
        """The space holding this database."""
        return self._space

    @property
    def name(self) -> str:
        """The database name."""
        return self._name

    def _root_in(self, context, record) -> DatabaseRoot:
        space = _load_space(context, record)
        root = None if space is None else space.databases.get_at(self._name)
        if root is None:
            raise ProtoValidationError(f"Database {self._name!r} does not exist")
        return root

    def new_transaction(self, *, attribution: Optional[Mapping[str, str]] = None,
                        principal=None) -> "Transaction":
        """Start a transaction on the current snapshot.

        ``attribution`` (D75) declares who makes the commit: a mapping with ``agent`` (who does it)
        and optionally ``on_behalf_of``, ``activity`` and ``source``, each a non-empty ``str``
        (``ProtoValidationError`` otherwise, here).  The version the commit produces carries it
        (:attr:`HistoryEntry.attribution`); it is declared, not authenticated.  Without it the
        version's attribution is unknown and its root is written as it was before D75.

        ``principal`` (W5, D117; a ``proto.Principal`` handle, or what
        :func:`~proto_db.semantic.scopes.authenticate` returned) is who the commit is made as: the version
        records it, the principal who answers for it as of now and the credential, as
        :attr:`HistoryEntry.authenticated`, beside the declared attribution.  The application that opens the
        transaction vouches for it (it is trusted code: :mod:`proto_db.semantic.scopes`, "The enforcement
        boundary").  A handle that names no principal is refused when the transaction first reads it."""
        self._space._check_open()
        return Transaction(self, attribution=attribution, principal=principal)

    def history(self) -> list:
        """The committed versions of this database, newest first, as :class:`HistoryEntry` objects.
        Reads through them are outside every transaction's read set (spec R21)."""
        self._space._check_open()
        context = _SpaceContext(self._space.storage, self._space._registries)
        return list(self._versions_back(self._root_in(context, self._space._read_storage_root())))

    def _versions_from(self, snapshot: "Snapshot") -> Iterator[HistoryEntry]:
        """The version ``snapshot`` reads and those before it, newest first, as :meth:`history` lists them, but
        lazily: a reader that stops early never loads an older version (Task 22i).  Reads outside every
        transaction's read set (spec R21)."""
        self._space._check_open()
        self._check_owned(snapshot.database.name, snapshot._root)
        return self._versions_back(snapshot._root)

    def _versions_back(self, root) -> Iterator[HistoryEntry]:
        """``root`` and the versions before it, newest first; each ``previous`` is loaded when the walk reaches it."""
        while root is not None:
            yield HistoryEntry(root, self._name)
            root = root.previous

    def sync(self, timeout: Optional[float] = None) -> None:
        """Wait until the commits this node knows are persisted (see :meth:`ObjectSpace.sync`:
        a durability barrier, not a visibility one)."""
        self._space.sync(timeout)

    def _origin(self):
        """This database's identity (``DatabaseRoot.origin``, D56): read once per handle (R101 N2).
        It never changes: ``new_database`` draws it, every commit copies it, and no API removes or
        renames a database."""
        origin = self._origin_value
        if origin is _ABSENT:
            context = _SpaceContext(self._space.storage)
            origin = self._origin_value = self._root_in(context, self._space._read_storage_root()).origin
        return origin

    def _check_owned(self, name, root) -> None:
        """``ProtoReferenceError`` unless ``root`` is a version of this database (R99 I2): the name
        recorded with the reference and the identity the version itself carries must both be
        this database's.  A misuse check, not a security boundary (references carry no MAC)."""
        if name is not None and name != self._name:
            raise ProtoReferenceError(f"The reference names the database {name!r}, not {self._name!r}")
        if root.origin != self._origin():
            raise ProtoReferenceError(f"The reference names a version of another database, not of "
                                      f"{self._name!r} (another incarnation of the name, or another space)")

    def snapshot_at(self, ref) -> Snapshot:
        """A read-only :class:`Snapshot` of the version ``ref`` names (Task 8.4b, D56).

        ``ref`` is a reference (bytes) from :attr:`Transaction.snapshot_ref` or
        :attr:`Snapshot.ref`, a pager token (:meth:`Pager.token`), a :class:`Snapshot` or a
        :class:`HistoryEntry`; or the text form of a reference, its base64, as the semantic
        layer and the agent interface give a version's ``ref`` (``version()["ref"]``, Task 22f).  Any process of the space may open it; the version is read
        through the space's atom cache, or from the object store when no local copy is
        left.  ``ProtoReferenceError`` (a client error) for a malformed reference, one that
        names no database version, or one of another database: the version's own identity
        (``DatabaseRoot.origin``) is checked, not only the name a reference records.  This
        is a misuse check, not a security boundary: a reference carries no MAC, so never hand
        one to a party that must not read every version of the database.
        """
        self._space._check_open()
        if isinstance(ref, Snapshot):
            name, root = ref.database.name, ref._root
        elif isinstance(ref, HistoryEntry):
            name, root = ref._database, ref.root
        else:
            return self._snapshot_of(decode_ref(_ref_bytes(ref), self._space._space_load))
        self._check_owned(name, root)
        return Snapshot(self, root)

    def _snapshot_of(self, fields: dict) -> Snapshot:
        """The snapshot a decoded reference names, after the identity checks of :meth:`snapshot_at`."""
        name = fields["db"]
        if name != self._name:
            raise ProtoReferenceError(f"The reference names the database {name!r}, not {self._name!r}")
        if fields["origin"] != self._origin():
            raise ProtoReferenceError(f"The reference names another database than {self._name!r} "
                                      f"(another incarnation of the name, or another space)")
        root = self._space._space_load(fields["root"], DatabaseRoot.__type_name__)
        try:
            root._load()
            root.origin, root.version            # a pointer that does not hold a DatabaseRoot fails here
        except (ProtoCorruptionError, ProtoValidationError, AttributeError, TypeError) as e:
            raise ProtoReferenceError(f"The reference names no version of {self._name!r} "
                                      f"({type(e).__name__})") from None
        if type(root) is not DatabaseRoot:
            raise ProtoReferenceError(f"The reference names no version of {self._name!r}")
        self._check_owned(name, root)
        return Snapshot(self, root)

    def resume_pager(self, token: bytes):
        """The pager a token describes (:meth:`Pager.token`), on the same snapshot: in any process,
        any later transaction, the same pages (Task 8.4b, D56).  ``ProtoReferenceError`` for a
        malformed token or one of another database; ``ProtoStalePagerError`` when the query
        no longer plans as it did (another query semantics version, planner or extractor
        version), since its pages could then come in another order."""
        self._space._check_open()
        fields = decode_ref(token, self._space._space_load)
        arguments = pager_arguments(fields)
        snapshot = self._snapshot_of(fields)
        root_name = arguments.pop("root_name")
        try:
            pager = snapshot.pager(root_name, **arguments)
        except ProtoReferenceError:
            raise
        except (ProtoValidationError, ProtoUserError) as e:
            raise ProtoReferenceError(f"The pager token does not describe a query of this version: {e}") from None
        return check_resumed(pager, fields)

    def run(self, fn: Callable[["Transaction"], Any], retries: int = 10,
            backoff: tuple = (0.001, 0.2), *, attribution: Optional[Mapping[str, str]] = None,
            principal=None) -> Any:
        """Run ``fn(tr)`` in a fresh transaction, commit it and return ``fn``'s result.

        On ``ProtoConflictError`` (from the commit, from a merge, or raised by ``fn``)
        the attempt is aborted and retried with a fresh transaction, up to ``retries``
        times, sleeping a bounded exponential backoff with jitter between attempts:
        ``uniform(d/2, d)`` with ``d = min(backoff[1], backoff[0] * 2**attempt)``.  After
        the last retry the conflict is re-raised.  In cluster mode a conflict decided under a
        write permission that the commit round keeps for this retry is retried at once,
        without the backoff (D50 Amendment "held retries"), so the retry starts from the
        root that permission committed.  Any other exception aborts the
        transaction and propagates unchanged; notably ``ProtoOutcomeUnknownError`` is never
        retried, because the commit may have been applied.  If ``fn`` ends the transaction itself
        (commit or abort), ``run`` returns its result without committing.

        ``attribution`` and ``principal`` are given to every attempt's transaction
        (:meth:`new_transaction`); the attribution is checked before the first one.
        """
        attribution = _checked_attribution(attribution)
        if isinstance(retries, bool) or not isinstance(retries, int) or retries < 0:
            raise ProtoValidationError("retries must be a non-negative int")
        try:
            low, high = backoff
        except (TypeError, ValueError) as e:
            raise ProtoValidationError("backoff must be a (min_seconds, max_seconds) pair") from e
        if not all(isinstance(v, (int, float)) and not isinstance(v, bool) for v in (low, high)) \
                or low < 0 or high < low:
            raise ProtoValidationError("backoff must satisfy 0 <= min_seconds <= max_seconds")
        # A run nested in an outer run's ``fn`` keeps its own retry state and restores the
        # outer one when it ends (review M1).
        outer_retry = getattr(_RUN, "retry_left", False)
        outer_kept = getattr(_RUN, "kept_group", None)
        _RUN.kept_group = None
        try:
            for attempt in range(retries + 1):
                tr = self.new_transaction(attribution=attribution, principal=principal)
                _RUN.retry_left = attempt < retries
                held = False
                try:
                    token = set_reader(tr)
                    try:
                        result = fn(tr)
                    finally:
                        reset_reader(token)
                    if tr.is_active:
                        tr.commit()
                    return result
                except ProtoConflictError as e:
                    if attempt == retries:
                        raise
                    held = getattr(e, "permit_held", False)
                    if held:
                        continue    # the cluster round keeps its permission for this retry (D50)
                finally:
                    _RUN.retry_left = outer_retry
                    if tr.is_active:
                        tr.abort()
                    if not held:
                        _drop_kept()    # a permission kept for a retry that is not coming
                delay = min(high, low * (2 ** attempt))
                time.sleep(delay * (0.5 + random.random() / 2))
            raise ProtoUnexpectedError("unreachable: the retry loop always returns or raises")  # pragma: no cover
        finally:
            _RUN.kept_group = outer_kept


    def dry_run(self, fn: Callable[["Transaction"], Any], *, attribution: Optional[Mapping[str, str]] = None,
                principal=None) -> "DryRun":
        """Run ``fn(tr)`` in a fresh transaction and evaluate everything its commit would, without publishing and
        without writing (W3, D134 to D137); return a :class:`~proto_db.dryrun.DryRun`: ``fn``'s result, the commit
        report and the audit reports the commit would store, the warnings it logs, the refusal (``error``, and
        ``refusal`` in the shape of D113) and the version of the snapshot it ran on.

        The evaluation is the commit's own (:meth:`Transaction._evaluate_commit`, then the build on the snapshot,
        in memory: :meth:`Transaction._dry_commit`): what ``fn``'s semantic operations check as they run, the scope
        index the commit keeps, the audit of what it makes stricter (a promotion, an install, the conversion of a
        migration it accepts, D106), the maintained aggregates, the cardinality and keys of what it wrote, the
        warned and audited rules, the principal it is made as, and the merge of the module list, the catalog and
        the statements.  On the same snapshot, without a concurrent commit, the real commit (``run`` with the same
        ``fn``, ``attribution`` and ``principal``) is refused, or reports, exactly as the dry run says.  After a
        concurrent commit it may merge or conflict instead (P2, P4): the answer is as of ``version``.

        Nothing is published and no byte is appended to the storage (the commit's saves are the only steps left
        out); nothing is consumed (no counter, no key; the statements and reports the commit would record are
        recorded by no one); the root is never taken, so a dry run never delays a real commit.  ``fn`` gets a
        transaction whose ``dry_run`` is true and whose :meth:`~Transaction.commit` is refused
        (``ProtoUserError``); if it aborts the transaction itself, the answer says it commits nothing.  Work ``fn``
        does in other transactions (another ``run``) is its own, and is not dry.

        A refusal (``ProtoValidationError``, among them a declared rule's ``ProtoConstraintError`` and a scope
        refusal; ``ProtoUserError``; ``ProtoNotSupportedError``; a ``ProtoConflictError`` ``fn`` raises) is the
        answer's.  Any other exception propagates, as it does from :meth:`run`: a failure of the storage, a corruption
        or a closed space means the dry run could not evaluate, not that the commit would be refused.  Nothing is
        retried."""
        from .dryrun import DryRun, captured_warnings
        from .catalog.atoms import audit_reports, commit_report_root, commit_reports
        self._space._check_open()
        tr = None
        result = objects = error = None
        with captured_warnings() as warnings:
            try:
                tr = Transaction(self, attribution=attribution, principal=principal, dry=True)
                token = set_reader(tr)
                try:
                    result = fn(tr)
                finally:
                    reset_reader(token)
                if tr.is_active:
                    objects = tr._dry_commit()
            except _DRY_RUN_REFUSALS as e:
                if isinstance(e, ProtoClosedError):
                    raise
                error, result, objects = e, None, None
            finally:
                if tr is not None and tr.is_active:
                    tr.abort()
            if tr is None:
                probe = self.new_transaction()
                version, ref = probe._db_root.version, probe.snapshot_ref
                probe.abort()
            else:
                version, ref = tr._db_root.version, tr.snapshot_ref
            reports, audits = [], {}
            if objects is not None:
                reports = commit_reports(commit_report_root(objects))
                if tr._audit_reports:
                    audits = {rule: report for rule, report in audit_reports(reports_value(objects.get_at(
                        REPORTS_ROOT, None))).items() if rule in tr._audit_reports}
        return DryRun(result=result, version=version, ref=ref, reports=reports, audits=audits,
                      warnings=tuple(warnings), error=error, publishes=objects is not None)


#: What :meth:`Database.dry_run` answers as the commit's refusal (D134); ``ProtoClosedError`` excepted.
_DRY_RUN_REFUSALS = (ProtoValidationError, ProtoUserError, ProtoNotSupportedError, ProtoConflictError)


# -- Transaction ------------------------------------------------------------------------------

class Transaction:
    """A snapshot-isolated unit of work on a :class:`Database` (see the module docstring).

    Implements :class:`~proto_db.core.atom.PersistenceContext`.  Once committed or
    aborted, every public method raises ``ProtoUserError``.  As a context manager it
    commits on success and aborts on an exception (which propagates).

    Locks (concurrency model, "Free-threading"): a transaction is meant for one thread at a
    time, and a misuse from several threads sees each call happen entirely before or after the
    others.  One reentrant lock per transaction, ``_lock``, gives that:

    - every public method that reads or writes the transaction's roots, cells, module list,
      catalog or semantic slot holds it for the call (``install_module`` for its two steps, never
      across its imports);
    - a semantic operation (:meth:`semantic_operation`), and a read of a semantic session over
      the transaction, holds it throughout: the calls it makes re-enter it;
    - :meth:`commit` holds it while it builds and publishes, and releases it around its imports
      (import-time code that uses the transaction from another thread then fails fast: the
      state is ``committing``).  :meth:`commit` and :meth:`abort` called inside a semantic
      operation of the same thread are refused, so that release never happens inside one.

    The order is ``_lock``, then the root lock (and the space's registry lock).  A commit's
    build, under the root lock, never takes the ``_lock`` of a transaction being built: a call
    on a transaction that is not active fails before taking the lock, so a computed attribute
    that reads a cell (in this thread, or in a group-commit leader that builds this
    transaction) raises instead of waiting for the committing thread; and resolution reads the
    registry memo the commit filled beforehand (:meth:`_prebuild_registries`).  The one
    exception is resolution of an object whose context is another, active transaction with no
    registry resolved yet: :meth:`_resolution_registry` takes that transaction's ``_lock``
    briefly.  It is harmless: a call or a semantic operation holding that lock never waits for
    the root lock (committing another transaction from inside an operation is not supported),
    and that transaction's own commit fills its memo, or remembers its error, before it waits
    for the root lock, after which its resolution takes no lock.

    Constraints (spec section 10, :mod:`proto_db.semantic.constraints`): the outermost semantic operation
    is all or nothing (:meth:`semantic_operation` undoes its writes when it raises), and :meth:`commit`
    checks the cardinality of the entities the semantic operations wrote under the lock, before the state
    leaves active and outside the root lock, so its reads enter the read set; a violation aborts the
    transaction (``ProtoConstraintError``).  A transaction that ran no semantic write checks nothing.

    """

    def __init__(self, database: Database, *, attribution: Optional[Mapping[str, str]] = None, principal=None,
                 dry: bool = False):
        """Start a transaction on ``database``'s current snapshot (use :meth:`Database.new_transaction`; ``dry``:
        the transaction of :meth:`Database.dry_run`)."""
        # Checked and copied first: the commit builds the Attribution record from it, under the root lock.
        self._attribution = _checked_attribution(attribution)
        # W5 (D117): who the commit is made as.  Given here, it is resolved on first use (it reads the principal's
        # cell through this transaction); a scoped session binds it (bind_principal).
        self._principal = None
        self._principal_given = principal
        self._database = database
        self.storage = database.space.storage
        atoms = database.space._atoms
        # Shared decoded atoms only when they read the storage this transaction writes to.
        self._atoms = atoms if atoms is not None and atoms.storage is self.storage else None
        # What resolution reads from an object's context (proto_db.resolution.registry_of).
        self._space_registries = database.space._registries
        self._lock = threading.RLock()
        self._state = _ACTIVE
        self._writes: dict = {}         # root name -> value or REMOVED
        self._read_roots: set = set()   # names read through get_root_object
        # Linked collections (spec section 9): the linked copy returned for each fine-grained root
        # read (one per root), and the written roots whose value is linked to that root (R46),
        # decided when it is written, while the transaction is active.
        self._linked: dict = {}
        self._linked_writes: set = set()
        #: Whether the commit preparation is persisting this transaction's written values: a
        #: linked collection met nested in one records its whole root then (final review C1).
        self._persisting_links = False
        # Root name -> the prepared record of intentions of its linked write (prepare_changes: the
        # changes with their index keys, R24), computed at commit before the space root is taken.
        self._prepared: dict = {}
        self._mwrites: dict = {}        # mutable name -> value or REMOVED
        # Mutable name -> the field of its written record that the build sets to the version the commit produces
        # (stamp_version; D141: an idempotency key, an intent request and its decision record their version).
        self._stamped: dict = {}
        # The runtime registry (proto_db.registry): modules to add at commit (name -> depends, in
        # install order), catalog objects to add (registry name -> DBObject), the names whose new
        # catalog object was handed to the application, and the module list the installs were
        # validated against (the snapshot's list with the additions).
        self._installs: dict = {}
        self._catalog_new: dict = {}
        self._catalog_given: set = set()
        self._catalog_updates: dict = {}    # registry name -> (snapshot entry's pointer, new version)
        self._validated_modules: Optional[tuple] = None
        self._validated_registry: Optional[_registry.Registry] = None   # the registry of _validated_modules
        # The semantic catalog (proto_db.semantic.store): an install whose list has semantic contributions,
        # or whose snapshot's catalog lacks some of them, merges the catalog at commit.
        self._semantic_pending = False
        # The field version of each entity a version-bound role binds (proto_db.semantic.entities):
        # cell name -> record; read and written under the lock (semantic_field_version).
        self._semantic_versions: dict = {}
        # The semantic operations in progress (semantic_operation), nested ones included; changed under the
        # lock only, so a non-zero count seen by the lock's holder is its own (see "Locks").
        self._semantic_depth = 0
        # The undo log of the top-level semantic operation in progress (None outside one), and the cells the
        # semantic operations that succeeded wrote, in order: the commit checks their constraints
        # (proto_db.semantic.constraints).  Both under the lock.
        self._semantic_undo: Optional[_SemanticUndo] = None
        self._semantic_touched: dict = {}
        # The cells written outside a semantic operation (raw writes), in order: the commit keeps their scope index
        # markers (D119).  Under the lock.
        self._raw_cells: dict = {}
        # The statements this transaction writes (proto_db.semantic.statements), in order, without their
        # commit order: the commit stores them under the root lock with transaction = the version it
        # produces and sequence = their position here.  _statements_change: one of them changes the
        # in-force set (an acceptance, a replacement, a retraction), so the commit recomposes the catalog.
        self._statements_pending: list = []
        self._statements_change = False
        # The commit report (D77): the warned rules this transaction's semantic writes violate, computed by
        # _check_semantic_commit outside the root lock, without the version, which the build adds.
        self._commit_reports: list = []
        # The audit reports this transaction writes (D77), rule -> report: the build stores them in __semanticReports.
        self._audit_reports: dict = {}
        # The notes this transaction writes (D82), cell name -> {note name: value, None to remove}: the build merges
        # them into __semanticNotes, each entity's entry under its key.
        self._notes_pending: dict = {}
        self._committed_version: Optional[int] = None    # the version the last build produced
        self._committed_key: Optional[tuple] = None      # its (label, version), for the rebind
        self._committed_origin: Optional[tuple] = None   # its root's (label, cluster epoch), cluster mode
        self._recorded: list = []           # the list of each build that installs (committing)
        self._own_modules: tuple = ()           # the list this transaction's installs saw (snapshot + pending)
        self._import_needed: Optional[tuple] = None     # set by a build that needs imports (I-1)
        # The pre-pass result (R64), set by _commit before the lock step; None: no pre-pass (a
        # build then validates fully, R65).
        self._candidate: Optional[_Candidate] = None
        # Root name -> _CatchUp: the linked writes the pre-pass may catch up (R69), decided in the
        # preparation; and the catch-up rounds the pre-passes of this commit ran.
        self._catch_ups: dict = {}
        self._catch_up_rounds = 0
        record = database.space._snapshot_record()
        self._epoch = record.epoch if record is not None else 0
        self._snapshot_pointer = record.pointer if record is not None else None
        self._snapshot_space = _load_space(self, record)
        self._db_root = database._root_in(self, record)
        self._objects = self._db_root.objects
        self._mutables = self._db_root.mutables
        _data_type_classes(self._objects)       # the records of the catalog's data types decode as their class
        # The preconditions this transaction declared (spec sections 4-6): roots (ROOT, ROOT_PRESENCE,
        # ROOT_NAMES, WHOLE) and mutable cells (CELL, CELL_NAMES); every expected value is the base's (R8).
        self._read_log = ReadLog(self._base_whole_token)
        # The registry (Task 8): the space's binding of this database when it is for this
        # snapshot's list (kept for the transaction's life), else None (a mismatch, raised at the
        # first resolution through the registry); nothing is imported here.
        listed = _listed_modules(self._objects)
        self._listed = () if listed is None else listed
        label, self._snapshot_origin = _root_order(self._snapshot_space, record,
                                                   database.space._coordinator is not None)
        self._snapshot_key = (label, self._db_root.version)
        self._binding = (None if listed is None else
                         self._space_registries.started(database.name, listed, self._snapshot_key,
                                                        self._snapshot_origin))
        # (number of installs, registry): the registry once resolved; the snapshot's list is fixed
        # for the transaction's life, so only its own installs change it (review Important 3).
        self._registry_memo: Optional[tuple] = None
        self._prebuild_error: Optional[ProtoDBError] = None     # a registry the commit could not build
        self._dry = dry      # a dry run's transaction (D134): never committed, its evaluation writes nothing
    @property
    def _linearizations(self) -> BoundedCache:
        """The linearizations of parents tuples for objects whose context is this transaction:
        tuples holding an unsaved parent, and saved parents loaded through it when the space's
        atom cache is off (:mod:`proto_db.resolution`).  Made on first use, so a transaction
        that resolves nothing through its parents pays nothing for it."""
        store = self.__dict__.get("_linearization_cache")
        if store is None:
            store = self.__dict__.setdefault("_linearization_cache", new_cache())
        return store

    # -- PersistenceContext -----------------------------------------------------------------

    def save(self, atom: Atom) -> AtomPointer:
        """Persist ``atom`` (children first) and return its pointer; adopts atoms with no context."""
        return _save_atom(self, atom)

    def load(self, ptr: AtomPointer, type_name: str) -> Atom:
        """Return the atom stored at ``ptr``: the space's shared decoded atom (R75), or a lazy
        stub of this transaction when the space's atom cache is disabled.

        Not recorded in the read set: a read by pointer names no root, so nothing validates it at
        commit (spec R21, review N2).  It is outside the serializability guarantee; read through
        :meth:`get_root_object` and :meth:`get_mutable` what the commit must validate."""
        check_not_extracting("load")
        return self._load(ptr, type_name)

    def _load(self, ptr: AtomPointer, type_name: str) -> Atom:
        """:meth:`load` without the purity check: what the engine's own decoding uses to resolve the
        atoms a value references (R27 forbids a read *through* the transaction, not that)."""
        atoms = self._atoms
        if atoms is not None:
            return atoms.load(ptr, type_name)
        return Atom._stub(self, ptr, type_name)

    def _atom_saved(self, atom: Atom, ptr: AtomPointer, state: dict) -> None:
        """The :meth:`Atom._save` hook: the space's atom cache receives what this transaction
        pushes (Task 8.3i), when it shares decoded atoms with this transaction."""
        atoms = self._atoms
        if atoms is not None:
            atoms._atom_saved(atom, ptr, state)

    # -- state ------------------------------------------------------------------------------

    @property
    def database(self) -> Database:
        """The database this transaction works on."""
        return self._database

    @property
    def is_active(self) -> bool:
        """True until the transaction is committed or aborted."""
        return self._state == _ACTIVE

    @property
    def attribution(self) -> Optional[dict]:
        """A copy of the attribution this transaction's commit declares (D75), or ``None``."""
        return None if self._attribution is None else dict(self._attribution)

    @property
    def principal(self):
        """The principal this transaction's commit is made as (W5, D117): a resolved
        :class:`~proto_db.semantic.scopes.Principal`, or ``None``."""
        if self._principal is None and self._principal_given is not None:
            from .semantic.scopes import resolve_principal
            self._principal = resolve_principal(self, self._principal_given)
        return self._principal

    def bind_principal(self, principal) -> None:
        """Make the commit of this transaction be made as ``principal`` (a resolved
        :class:`~proto_db.semantic.scopes.Principal`): a scoped session over it does.  A transaction commits as one
        principal: another one is refused (``scope.principal_mismatch``)."""
        current = self.principal
        if current is None:
            self._principal = principal
            return
        if current.handle.name != principal.handle.name:
            from .refusals import refused
            raise refused(ProtoValidationError("This transaction commits as another principal; a transaction "
                                               "commits as one"), "scope.principal_mismatch")
        if current.credential is None and principal.credential is not None:
            self._principal = principal     # the same principal, now with the credential that authenticated it

    def _authenticated(self) -> Optional[dict]:
        """The authenticated fields of this transaction's commit (``None``: no principal; W5, D117)."""
        principal = self.principal
        if principal is None:
            return None
        out = {"principal": principal.handle.name}
        if principal.answerable is not None:
            out["answerable"] = principal.answerable.name
        if principal.credential is not None:
            out["credential"] = principal.credential
        return out

    @property
    def committed_version(self) -> Optional[int]:
        """The version of the database root this transaction published, which is its place in the
        commit order (spec section 2), or ``None`` when it did not commit or published nothing (a
        transaction without writes, R23).  Within a group commit round several transactions share
        one published space root and its epoch, but each builds its own database version."""
        return self._committed_version if self._state == _COMMITTED else None

    def _check_active(self) -> None:
        if self._state != _ACTIVE:
            raise ProtoUserError(f"The transaction is {self._state}; start a new one")

    # -- roots ------------------------------------------------------------------------------

    def get_root_object(self, name: str):
        """Return the value of root ``name`` (``None`` if absent); records the read (see module docs).

        An absent or object root records ``Unit(ROOT, name)`` with its base value (ABSENT
        included); a collection root records ``Unit(ROOT_PRESENCE, name)`` with its class (R12).
        A fine-grained collection root returns a linked copy (one per root and transaction),
        whose reads and writes record their own units (spec section 9).  A root this transaction
        wrote returns its own value and records nothing (R9).

        A registry root (``__currentModules``, ``__catalog``) is read here like any root: the
        whole root is recorded, so a concurrent install makes this transaction's commit conflict
        (ruling R241); :meth:`installed_modules` and :meth:`catalog_object` read the same state
        without recording it."""
        check_not_extracting("get_root_object")
        _check_name(name)
        if self._state != _ACTIVE:      # fails before the lock (see "Locks" in the class docstring)
            self._check_active()
        with self._lock:
            if self._state != _ACTIVE:
                self._check_active()
            if name in self._writes:
                value = self._writes[name]
                return None if value is _REMOVED else value
            value = self._objects.get_at(name, _ABSENT)
            linked = self._record_root_read(name, value)
            self._read_roots.add(name)
            if name in _REGISTRY_ROOTS and self._registry_pending():
                return self._registry_view(name)
            if linked is not None:
                return linked
            return None if value is _ABSENT else value

    @property
    def snapshot_ref(self) -> bytes:
        """A reference to the version this transaction reads (:meth:`Database.snapshot_at`)."""
        return encode_ref("snapshot", self._database.name, self._db_root.atom_pointer, self._db_root.origin)

    def pager(self, root_name: str, *, where=None, order_by=None, page_size: int):
        """A portable pager over root ``root_name`` of this transaction's snapshot (see
        :meth:`Snapshot.pager`).  Refused (``ProtoUserError``) when this transaction has written
        that root: uncommitted data does not exist for anyone else (P2).  The read is recorded."""
        _check_name(root_name)
        if self._state != _ACTIVE:      # fails before the lock (see "Locks" in the class docstring)
            self._check_active()
        with self._lock:
            if self._state != _ACTIVE:
                self._check_active()
            if root_name in self._writes:
                raise ProtoUserError(f"Root {root_name!r} was written in this transaction; a pager pages a "
                                     f"committed snapshot (commit first, or page from another transaction)")
        # A pager reads the whole collection (spec section 6).
        record_whole(self.get_root_object(root_name))
        return Snapshot(self._database, self._db_root).pager(root_name, where=where, order_by=order_by,
                                                            page_size=page_size)

    def set_root_object(self, name: str, value) -> None:
        """Set root ``name`` to ``value`` (any canonical value or atom) at commit.

        A version of the linked collection this transaction got from root ``name`` (R46) records
        nothing here: its operations recorded their preconditions, and at commit its intentions
        are reapplied on the current collection (R34); a version marked whole (an unlisted
        operation produced it, P-B) records ``Unit(WHOLE, name)`` and is published as is.  A
        version that only ``add_index``/``remove_index`` produced records it at commit instead
        (:meth:`_prepare_writes`), when the transaction's other reads of the root are known (R69).

        Any other write replaces the root and records ``Unit(ROOT, name)`` with the root's base
        value (ABSENT included), also when the root was not read: at commit the root must still
        hold that value, or ``ProtoConflictError`` is raised (no last writer wins, R11).  This
        holds for a collection built separately too (``new_counted_set()``, ``from_items``, ...):
        to compose with concurrent writers, write through the collection
        :meth:`get_root_object` returns.
        """
        _check_name(name)
        _check_not_reserved(name)
        value = canonical_for(value, f"Root {name!r}")
        if self._state != _ACTIVE:      # fails before the lock (see "Locks" in the class docstring)
            self._check_active()
        with self._lock:
            if self._state != _ACTIVE:
                self._check_active()
            link = link_of(value, self)
            if link is not None and link.root == name:
                self._linked_writes.add(name)
                if value._whole and not value._definitions_only:
                    unit = Unit(UnitKind.WHOLE, name)
                    if unit not in self._read_log:
                        self._read_log.record(unit, self._base_whole_token(name))
                self._writes[name] = value
                return
            self._linked_writes.discard(name)
            self._observe_root(name)
            self._writes[name] = value

    def remove_root_object(self, name: str) -> None:
        """Remove root ``name`` at commit.  Records ``Unit(ROOT, name)``
        with the base value: a concurrent change, removal or creation (when absent in the base) of
        the root conflicts."""
        _check_name(name)
        _check_not_reserved(name)
        if self._state != _ACTIVE:      # fails before the lock (see "Locks" in the class docstring)
            self._check_active()
        with self._lock:
            if self._state != _ACTIVE:
                self._check_active()
            self._observe_root(name)
            self._writes[name] = _REMOVED
            self._linked_writes.discard(name)

    def root_names(self) -> list:
        """Sorted names of the roots as this transaction sees them.

        Records ``Unit(ROOT_NAMES)`` with the token of the base's name tuple: a concurrent
        creation or removal of any root makes the commit raise ``ProtoConflictError``; a
        change of a root's value does not (spec section 6).
        """
        check_not_extracting("root_names")
        if self._state != _ACTIVE:      # fails before the lock (see "Locks" in the class docstring)
            self._check_active()
        with self._lock:
            if self._state != _ACTIVE:
                self._check_active()
            base_names = tuple(self._objects.keys())
            unit = Unit(UnitKind.ROOT_NAMES)
            if unit not in self._read_log:
                self._read_log.record(unit, _token(base_names))
            names = set(base_names)
            for name, value in self._writes.items():
                if value is _REMOVED:
                    names.discard(name)
                else:
                    names.add(name)
            return sorted(names)

    def _observe_root(self, name: str) -> None:
        """Under the lock, before a write of root ``name``: record ``Unit(ROOT, name)`` with the
        base value (R8) unless it is recorded already (R9)."""
        unit = Unit(UnitKind.ROOT, name)
        if unit not in self._read_log:
            self._read_log.record(unit, _token(self._objects.get_at(name, _ABSENT)))

    def _record_root_read(self, name: str, value):
        """Under the lock: record the read of root ``name`` whose base value is ``value`` (section 6);
        return the linked copy of a fine-grained collection root (section 9), else ``None``."""
        log = self._read_log
        if value is not _ABSENT and not name.startswith("__"):
            if fine_grained(type(value)):
                unit = Unit(UnitKind.ROOT_PRESENCE, name)
                if unit not in log:
                    log.record(unit, type(value).__type_name__)
                linked = self._linked.get(name)
                if linked is None:
                    linked = linked_copy(value, Link(self, name, value.atom_pointer))
                    self._linked[name] = linked
                return linked
        # An absent root, an object root (a Dictionary subclass overriding a listed operation
        # included, N5) or a reserved root (R37).
        unit = Unit(UnitKind.ROOT, name)
        if unit not in log:
            log.record(unit, _token(value))
        return None

    # -- mutable cells (D11, D35) ------------------------------------------------------------

    def _base_whole_token(self, root: str):
        """The expected value of ``Unit(WHOLE, root)``: the token of the root's base value (R8)."""
        return _token(self._objects.get_at(root, _ABSENT))

    def _base_root_value(self, root: str):
        """The value of root ``root`` in the base (R8): what a linked collection's unit expects
        when its version composes the base with its own changes (``record_key(from_base=True)``)."""
        return self._objects.get_at(root)

    def _mutable_view(self, name: str):
        """The cell ``name`` as this transaction sees it (value or ABSENT); the caller holds the lock.

        Every operation on a cell observes it: the first one that sees the base records
        ``Unit(CELL, key=name)`` with the base's token (R8); a cell this transaction already
        wrote reads its own value and records nothing more (R9).
        """
        if name in self._mwrites:
            value = self._mwrites[name]
            return _ABSENT if value is _REMOVED else value
        value = self._mutables.get_at(name, _ABSENT)
        unit = Unit(UnitKind.CELL, key=name)
        if unit not in self._read_log:
            self._read_log.record(unit, _token(value))
        return value

    def new_mutable(self, name: str, value) -> MutableObject:
        """Create the mutable cell ``name`` holding ``value`` at commit; return its handle.

        Raises ``ProtoValidationError`` if the cell exists in this transaction's view.
        The precondition is that the cell is still absent (spec section 5), so a
        concurrent creator of the same name makes one of the two commits raise
        ``ProtoConflictError``.
        """
        _check_name(name, "mutable")
        value = canonical_for(value, f"Mutable {name!r}")
        if self._state != _ACTIVE:      # fails before the lock (see "Locks" in the class docstring)
            self._check_active()
        with self._lock:
            if self._state != _ACTIVE:
                self._check_active()
            if self._mutable_view(name) is not _ABSENT:
                raise ProtoValidationError(f"Mutable {name!r} already exists")
            if self._semantic_depth:
                self._note_undo(name)
            else:
                self._raw_cells[name] = None      # written outside the semantic layer (D119)
            self._mwrites[name] = value
        return MutableObject(name)

    def get_mutable(self, name: str):
        """Return the value of the mutable cell ``name`` (``None`` if absent); records the read.

        The precondition is the cell's base value (an exact token, or ABSENT, R6), so a
        concurrent change, creation or removal of the cell makes the commit raise
        ``ProtoConflictError``.
        """
        check_not_extracting("get_mutable")
        _check_name(name, "mutable")
        if self._state != _ACTIVE:      # fails before the lock (see "Locks" in the class docstring)
            self._check_active()
        with self._lock:
            if self._state != _ACTIVE:
                self._check_active()
            value = self._mutable_view(name)
            return None if value is _ABSENT else value

    def snapshot_mutable(self, name: str):
        """Return the value of the mutable cell ``name`` in the snapshot this transaction reads (``None`` if
        absent there): never the transaction's own writes, and not recorded in the read set.

        A caller that needs the read validated at commit reads the cell with :meth:`get_mutable` too.
        Raises ``ProtoUserError`` if the transaction is not active.
        """
        check_not_extracting("snapshot_mutable")
        _check_name(name, "mutable")
        if self._state != _ACTIVE:      # fails before the lock (see "Locks" in the class docstring)
            self._check_active()
        with self._lock:
            if self._state != _ACTIVE:
                self._check_active()
            value = self._mutables.get_at(name, _ABSENT)
        return None if value is _ABSENT else value

    @contextlib.contextmanager
    def semantic_operation(self):
        """Hold the transaction's lock for a semantic operation (:mod:`proto_db.semantic.entities`):
        ``with tr.semantic_operation() as top: ...``.  Every other call of this transaction, its commit and
        its abort happen entirely before or after the block (see "Locks" in the class docstring).  The
        transaction is checked active once the lock is held, so an operation that waited for a commit
        fails before its first step.  Reentrant: an operation may run others; ``top`` is true for the
        outermost one only.

        The outermost operation is all or nothing in the transaction: when its block raises, every cell
        write and field-version binding it made is undone (its reads stay in the read set), and when it
        returns, the cells it wrote join those whose constraints the commit checks
        (:meth:`semantic_changes`, :mod:`proto_db.semantic.constraints`).  The first operation that writes
        also enters the catalog roots (``__currentModules``, ``__catalog``, ``__semanticCatalog``) in the read
        set: its writes were checked against this version's catalog, so a concurrent install makes the commit
        conflict and a retry checks them against the new one.  The undo log is
        made by the operation's first write, so an operation that only reads allocates nothing.

        Only the outermost operation is undone: a nested operation that fails inside it is not undone by
        itself, so an intent that catches a nested operation's failure and goes on keeps that operation's
        partial writes.  No rule is bypassed by it: the outermost operation's invariants are checked on
        everything it wrote, partial writes included, before it returns."""
        if self._state != _ACTIVE:      # fails before the lock (see "Locks" in the class docstring)
            self._check_active()
        with self._lock:
            if self._state != _ACTIVE:
                self._check_active()
            depth = self._semantic_depth
            top = depth == 0
            try:
                self._semantic_depth = depth + 1
                yield top
                if top and self._semantic_undo is not None:
                    self._semantic_touched.update(dict.fromkeys(self._semantic_undo.cells))
                    self._read_catalog_roots()
            except BaseException:
                if top and self._semantic_undo is not None:
                    self._undo_semantic_operation()
                raise
            finally:
                self._semantic_depth = depth        # restored exactly, whatever interrupted the block
                if top:
                    self._semantic_undo = None

    def _read_catalog_roots(self) -> None:
        """Under the lock: record the catalog roots, whole (R37; see :meth:`semantic_operation`)."""
        for name in _SEMANTIC_CATALOG_ROOTS:
            unit = Unit(UnitKind.ROOT, name)
            if unit not in self._read_log:
                self._read_log.record(unit, _token(self._objects.get_at(name, _ABSENT)))

    def _note_undo(self, name: str) -> None:
        """Under the lock, inside a top-level semantic operation: remember the cell ``name`` as it was
        before the operation's first write of it (the first write makes the undo log)."""
        if self._semantic_undo is None:
            self._semantic_undo = _SemanticUndo()
        cells = self._semantic_undo.cells
        if name not in cells:
            cells[name] = (name in self._mwrites, self._mwrites.get(name))

    def _undo_semantic_operation(self) -> None:
        """Under the lock: undo what the failed top-level semantic operation wrote (see
        :meth:`semantic_operation`)."""
        undo = self._semantic_undo
        for name, (had, previous) in undo.cells.items():
            # The preconditions the operation recorded stay: it observed the base (P-A).
            if had:
                self._mwrites[name] = previous
            else:
                self._mwrites.pop(name, None)
        for name, previous in undo.versions.items():
            if previous is _ABSENT:
                self._semantic_versions.pop(name, None)
            else:
                self._semantic_versions[name] = previous

    def semantic_changes(self) -> dict:
        """Inside the top-level semantic operation in progress (holding the lock): the cells it wrote so far,
        each with its value before the operation in this transaction's view (``None``: absent).  Raises
        ``ProtoUserError`` outside one."""
        with self._lock:
            undo = self._semantic_undo
            if not self._semantic_depth:
                raise ProtoUserError("semantic_changes() is read inside a semantic operation")
            if undo is None:
                return {}                       # nothing written yet
            out = {}
            for name, (had, previous) in undo.cells.items():
                if not had:
                    previous = self._mutables.get_at(name, _ABSENT)
                out[name] = None if previous is _ABSENT or previous is _REMOVED else previous
            return out

    def semantic_touched(self) -> tuple:
        """The cells the transaction's semantic operations wrote, in the order of their first write (the
        commit checks their cardinality, :mod:`proto_db.semantic.constraints`)."""
        with self._lock:
            return tuple(self._semantic_touched)

    def _end(self, verb: str) -> None:
        """Under the lock: the change of state of :meth:`commit` and :meth:`abort`; refused inside a
        semantic operation of this thread (it would publish or drop half of it).  A semantic operation
        of another thread was waited for by taking the lock."""
        self._check_can_end(verb)
        self._state = _COMMITTING if verb == "commit" else _ABORTED

    def _check_can_end(self, verb: str) -> None:
        if self._semantic_depth:
            raise ProtoUserError(f"Cannot {verb} the transaction inside one of its semantic operations; "
                                 f"{verb} after the operation returns")
        self._check_active()

    def _keep_scope_index(self) -> None:
        """Under the lock, before the commit leaves the active state and outside the root lock: keep the scope index
        of the version this commit produces (D119; :mod:`proto_db.semantic.scopes`).  An install that changes the
        attribute scope keys of the catalog builds the index over every stored record and reports the records that
        have no value for a key (:func:`~proto_db.semantic.scopes.index_install`); a cell written outside a semantic
        operation (a raw ``set_mutable``, ``new_mutable`` or ``remove_mutable``, a marker included) has its markers
        made to match its record (:func:`~proto_db.semantic.scopes.heal_index`).  What it reads is recorded as
        preconditions.  Nothing happens in a database whose catalog declares no attribute scope key, nor in one
        without a semantic catalog (S5).  A failure aborts the transaction."""
        raw = list(self._raw_cells)
        if not raw and not self._semantic_pending:
            return
        if not self._semantic_pending and self._objects.get_at(SEMANTIC_CATALOG_ROOT, None) is None:
            return
        from .semantic import scopes
        try:
            scopes.keep_index(self, raw, installing=self._semantic_pending)
        except BaseException:
            self._state = _ABORTED
            raise

    def _check_semantic_commit(self) -> None:
        """Under the lock, before the commit leaves the active state and outside the root lock (preflight
        F28): the cardinality of every entity the transaction's semantic operations wrote
        (:func:`proto_db.semantic.constraints.check_commit`).  What it reads is recorded as
        preconditions, so the commit's validation keeps the check valid.  A violation aborts the transaction and raises
        ``ProtoConstraintError``; a refusal to commit (inside an operation, not active) keeps today's
        behaviour.  The warned and audited rules of those entities are evaluated here too (user-defined
        expressions, never under the root lock, P-C); what they find is kept as the commit report, which the
        build writes with the version it produces (:meth:`_applied_maps`, D77)."""
        self._check_can_end("commit")
        try:
            self._commit_reports = _constraints().check_commit(self)
        except BaseException:
            self._state = _ABORTED
            raise

    def semantic_field_version(self, name: str):
        """The field version the semantic layer bound for the entity in cell ``name`` in this transaction
        (``None`` if none); see :mod:`proto_db.semantic.entities`.  Raises ``ProtoUserError`` if the
        transaction is not active."""
        if self._state != _ACTIVE:      # fails before the lock (see "Locks" in the class docstring)
            self._check_active()
        with self._lock:
            if self._state != _ACTIVE:
                self._check_active()
            return self._semantic_versions.get(name)

    def set_semantic_field_version(self, name: str, expected, record):
        """Store ``record`` as the field version of cell ``name`` if the stored one is ``expected``
        (``None``: none stored); return the one stored afterwards (compare-and-set).  Raises
        ``ProtoUserError`` if the transaction is not active."""
        if self._state != _ACTIVE:      # fails before the lock (see "Locks" in the class docstring)
            self._check_active()
        with self._lock:
            if self._state != _ACTIVE:
                self._check_active()
            current = self._semantic_versions.get(name)
            if current is expected:
                if self._semantic_depth:
                    if self._semantic_undo is None:
                        self._semantic_undo = _SemanticUndo()
                    if name not in self._semantic_undo.versions:
                        self._semantic_undo.versions[name] = self._semantic_versions.get(name, _ABSENT)
                self._semantic_versions[name] = current = record
            return current

    def set_mutable(self, name: str, value) -> None:
        """Set the mutable cell ``name`` to ``value`` at commit; the cell must exist.

        Raises ``ProtoValidationError`` if the cell is absent in this transaction's view
        (use :meth:`new_mutable`).  The value is stored as written, never merged.  The
        precondition is the cell's base value (spec section 5): any concurrent change or
        removal of the cell is a conflict, also for a set without a prior read, and also
        when ``value`` is the base value (R10).
        """
        _check_name(name, "mutable")
        value = canonical_for(value, f"Mutable {name!r}")
        if self._state != _ACTIVE:      # fails before the lock (see "Locks" in the class docstring)
            self._check_active()
        with self._lock:
            if self._state != _ACTIVE:
                self._check_active()
            if self._mutable_view(name) is _ABSENT:
                raise ProtoValidationError(f"Mutable {name!r} does not exist; create it with new_mutable")
            if self._semantic_depth:
                self._note_undo(name)
            else:
                self._raw_cells[name] = None      # written outside the semantic layer (D119)
            self._mwrites[name] = value

    def remove_mutable(self, name: str) -> None:
        """Remove the mutable cell ``name`` at commit; the cell must exist in this transaction's view.

        Raises ``ProtoValidationError`` if it is absent.  The precondition is the cell's
        base value (spec section 5): a cell changed or removed meanwhile by a concurrent
        commit is a conflict.
        """
        _check_name(name, "mutable")
        if self._state != _ACTIVE:      # fails before the lock (see "Locks" in the class docstring)
            self._check_active()
        with self._lock:
            if self._state != _ACTIVE:
                self._check_active()
            if self._mutable_view(name) is _ABSENT:
                raise ProtoValidationError(f"Mutable {name!r} does not exist")
            if self._semantic_depth:
                self._note_undo(name)
            else:
                self._raw_cells[name] = None      # written outside the semantic layer (D119)
            self._mwrites[name] = _REMOVED

    def mutable_names(self) -> list:
        """Sorted names of the mutable cells as this transaction sees them.

        Records ``Unit(CELL_NAMES)`` with the token of the base's sorted name tuple: a
        concurrent creation or removal of any cell makes the commit raise
        ``ProtoConflictError``; a change of a cell's value does not (spec section 6).
        """
        check_not_extracting("mutable_names")
        if self._state != _ACTIVE:      # fails before the lock (see "Locks" in the class docstring)
            self._check_active()
        with self._lock:
            if self._state != _ACTIVE:
                self._check_active()
            base_names = tuple(self._mutables.keys())
            unit = Unit(UnitKind.CELL_NAMES)
            if unit not in self._read_log:
                self._read_log.record(unit, _token(base_names))
            names = set(base_names)
            for name, value in self._mwrites.items():
                if value is _REMOVED:
                    names.discard(name)
                else:
                    names.add(name)
            return sorted(names)

    def mutable_names_with_prefix(self, prefix: str) -> list:
        """Sorted names of the mutable cells as this transaction sees them that start with ``prefix``: a range of
        the base's ordered names, O(log n + k), with this transaction's own creations and removals in it (D120).

        Records ``Unit(CELL_PREFIX, key=prefix)`` with the token of the base's names in the range: a concurrent
        creation or removal of a cell whose name starts with ``prefix`` makes the commit raise
        ``ProtoConflictError``; one of any other cell, and a change of a cell's value, do not.
        """
        check_not_extracting("mutable_names_with_prefix")
        if type(prefix) is not str or not prefix:
            raise ProtoValidationError(f"A prefix of cell names is a non-empty str, not {prefix!r}")
        if self._state != _ACTIVE:      # fails before the lock (see "Locks" in the class docstring)
            self._check_active()
        with self._lock:
            if self._state != _ACTIVE:
                self._check_active()
            base = _names_with_prefix(self._mutables, prefix)
            unit = Unit(UnitKind.CELL_PREFIX, key=prefix)
            if unit not in self._read_log:
                self._read_log.record(unit, _token(base))
            names = set(base)
            for name, value in self._mwrites.items():
                if not name.startswith(prefix):
                    continue
                if value is _REMOVED:
                    names.discard(name)
                else:
                    names.add(name)
            return sorted(names)

    # -- the runtime registry ----------------------------------------------------------------

    def install_module(self, name: str) -> None:
        """Install the registry module ``name`` at commit, with the dependencies the list lacks.

        The module is imported to learn its ``depends`` (and so are its dependencies); the
        modules the list lacks are added -- the module ``base`` first when the list lacks it
        (ruling R205: every database that installs a module has it), then dependencies before
        the modules that need them -- and a catalog object is made for
        each registry name their extensions introduce that has none.  The resulting list must
        build a registry (:meth:`proto_db.registry.Registry.build`).  A module outside the
        runtime's ``modules_allowed`` or a dependency cycle raises ``ProtoValidationError``, a
        module that cannot be imported ``ProtoNotSupportedError``; nothing of a refused install
        stays pending.  Installing an installed module adds only what it lacks (idempotent).

        It also collects the semantic additions (spec section 5): the list's contributions are
        composed with the snapshot's semantic catalog here, outside every lock, so a refused
        composition (a change R282 forbids, a structural redefinition) raises ``ProtoValidationError``
        with nothing pending; at commit the catalog merges add-if-absent (see the module docstring).
        A stored catalog that lacks contributions of the installed list (a writer without the
        semantic layer installed modules since) gets them at the next install, of any module; a
        database without a catalog gets one at its next install that adds a module, and its
        reinstalls behave exactly as before the semantic layer.

        The imports run without the transaction's lock held (review M-5): a module's import-time
        code may use this transaction from another thread.  At commit the list and the catalog
        merge add-if-absent against the current root (see :mod:`proto_db.registry`): the merge
        never makes installs conflict with each other.  Installing is permanent; there is no
        uninstall.
        """
        if self._state != _ACTIVE:      # fails before the lock (see "Locks" in the class docstring)
            self._check_active()
        space = self._database.space
        mapping, allowed = space.modules_mapping, space.modules_allowed
        while True:
            with self._lock:
                if self._state != _ACTIVE:
                    self._check_active()
                if self._semantic_depth:
                    # Its imports would run holding the lock the operation holds (review M-5).
                    raise ProtoUserError("Cannot install a module inside a semantic operation of the transaction; "
                                         "install it before or after the operation")
                installed = self._installed_names()
            additions, introduced = _registry.install_plan(name, installed, mapping, allowed)
            candidate = installed + tuple(module for module, _ in additions)
            imported = (name,) + tuple(module for module, _ in additions)
            store = _semantic_store()
            stored = store.read_stored(self._objects)[0]
            if additions:
                registry = _registry.registry_for(candidate, mapping=mapping, allowed=allowed)
                imported += candidate
            elif stored is not None and stored["module_set"] != sorted(set(installed)):
                # Nothing to add to the list, but the stored catalog lacks part of it (a writer without
                # the semantic layer installed since): repaired from the list's registry.  A database
                # without a catalog reinstalls as before the semantic layer, building nothing.
                registry = _registry.registry_for(installed, mapping=mapping, allowed=allowed)
            else:
                registry = None
            # Only the modules this call imported (review NB-1): import_module waited for any other
            # thread's import of them, so one still being imported is this thread's own, whose
            # declarations so far are not the module's.  A module this call did not import may be
            # inside another thread's import; that is not this call's concern.
            unfinished = _registry.being_imported(imported, mapping)
            if unfinished:
                raise ProtoUserError(
                    f"Module(s) {', '.join(map(repr, unfinished))} are still being imported by this thread: "
                    f"a module's import-time code cannot install itself or a module that needs it (review N-3)")
            # The semantic additions, composed outside every lock: a refused composition (a forbidden
            # change, R282, or a disagreement with a data extension in force, D76) raises here, so nothing of
            # a refused install stays pending.  The commit composes again over the statements current then.
            merged = None if registry is None else store.merged_model(
                stored, registry, self._snapshot_statements() if stored is not None else None)
            semantic = merged is not None
            if semantic and stored is not None:
                # D84: a requirement added to a stored type is audited over its stored entities, here (outside
                # every lock, engine code); the cells it read are preconditions of the commit.
                from .semantic.migrations import audit_install
                audit_install(self, stored, merged)
            with self._lock:
                if self._state != _ACTIVE:
                    self._check_active()
                if self._installed_names() != installed:
                    continue            # another install of this transaction landed meanwhile: plan again
                catalog = _registry.registry_root(self._objects, _registry.CATALOG_ROOT, _registry.Catalog)
                missing = [rn for rn in introduced
                           if rn not in self._catalog_new and (catalog is None or catalog.get(rn) is None)]
                # Validated: from here nothing raises, so a refused install leaves nothing pending.
                for module, depends in additions:
                    self._installs[module] = depends
                for rn in missing:
                    self._catalog_new[rn] = DBObject(context=self, parents=(rn,))
                if additions:
                    self._validated_modules = candidate
                    self._validated_registry = registry
                    self._own_modules = candidate
                if semantic:
                    self._semantic_pending = True
                return

    def installs_pending(self) -> bool:
        """Whether this transaction installs modules (its own pending installs), read without a precondition."""
        return bool(self._installs)

    def installed_modules(self) -> tuple:
        """The installed module names, in installation order, as this transaction sees them (its
        own installs last).  Not recorded in the read set, so a concurrent install never makes
        this transaction conflict.  ``get_root_object("__currentModules")`` shows the same list
        (review M-6), as a :class:`~proto_db.registry.ModuleList`, but it is an ordinary read: it
        enters the read set, and a concurrent install then makes this transaction's commit
        conflict (``ProtoConflictError``; ruling R241).  Use this method to read the list."""
        if self._state != _ACTIVE:      # fails before the lock (see "Locks" in the class docstring)
            self._check_active()
        with self._lock:
            if self._state != _ACTIVE:
                self._check_active()
            return self._installed_names()

    def _installed_names(self) -> tuple:
        return _registry.listed_modules(self._objects) + tuple(self._installs)

    def _snapshot_statements(self) -> list:
        """The statements of the snapshot's ``__semanticStatements`` as items, read from the version directly (never
        through the read set): what an install's early composition folds over its stored catalog."""
        from .catalog.atoms import statements_root
        from .semantic.statements import statement_items
        return statement_items(statements_root(self._objects))

    @property
    def registry(self) -> Optional[_registry.Registry]:
        """The registry this transaction resolves through (Task 8, spec section 8): the one of
        its snapshot's module list with its own pending installs, ``None`` when that list is
        empty.  Built on first use, outside every lock, through the process cache
        (:func:`proto_db.registry.registry_for`): transactions on the same list share one
        registry.  A transaction that installs a module resolves through a registry built for
        its own pending list; other transactions see the module after the commit.  Otherwise the
        list must be one the space adopted (see ``ObjectSpace.reload_registry``): another list
        raises ``ProtoValidationError`` ("registry built for modules ... but the
        database lists ..."), never an automatic rebuild (spec Q2).  A listed module that cannot
        be imported raises ``ProtoNotSupportedError`` naming it and the database.  Usable after the
        transaction ended, like ``load`` (its objects outlive it)."""
        return self._resolution_registry()

    def _resolution_registry(self):
        """:attr:`registry`.  The memo is read before any lock: the snapshot's list never changes
        for the transaction, so a resolved registry stays valid until its own next install."""
        memo = self._registry_memo
        if memo is not None and memo[0] == len(self._installs):
            return memo[1]
        if self._state == _COMMITTING and self._prebuild_error is not None:
            raise self._prebuild_error      # what the commit could not build before its lock step
        with self._lock:
            names = self._installed_names()
            installs = len(self._installs)
        registries = self._space_registries
        name = self._database.name
        if not names:
            found = None
        elif installs:
            found = registries.build(name, names)
        elif self._binding is not None and self._binding.names == names:
            found = registries.registry(name, self._binding)
        else:
            found = registries.bound_for(name, names, self._snapshot_key, self._snapshot_origin)
        self._registry_memo = (installs, found)
        return found

    # The reader protocol of proto_db.resolution.registry_of (ruling R201).
    @property
    def _reader_space(self) -> "_SpaceRegistries":
        return self._space_registries

    @property
    def _reader_database(self) -> str:
        return self._database.name

    def _reader_registry(self):
        return self._resolution_registry()

    def _reader_names(self) -> tuple:
        return self._listed

    def _check_reader(self, reader) -> None:
        """Called for an object of this transaction resolved inside the block of ``reader``."""
        _check_block(self._space_registries, self._database.name, self._listed, reader)

    def _prebuild_registries(self) -> None:
        """Before the commit's lock step, outside every lock: build the registries resolution may
        need while the lock is held (an index extractor replayed by a merge resolves its
        elements, review minor 4): this transaction's and its database's binding.  The lock step
        never builds one (:func:`proto_db.registry.no_builds`).  A registry that cannot be built
        does not fail the commit: its error is remembered (this transaction's, and per list in
        the process, ruling R202) and raised where a resolution needs that registry.  So the
        first commit of a database with modules imports them, and their import-time code runs
        then, even if nothing resolves."""
        try:
            self._resolution_registry()
        except ProtoDBError as e:
            self._prebuild_error = e
        binding = self._binding
        if binding is not None and binding.names:
            try:
                self._space_registries.registry(self._database.name, binding)
            except ProtoNotSupportedError:
                pass                # remembered by registry_for (R202), raised where resolution needs it
            except _registry.ModulesBeingImported:
                pass                # this thread is importing a listed module: nothing built (R234)

    def catalog_object(self, registry_name: str) -> Optional[DBObject]:
        """The catalog object of ``registry_name`` as this transaction sees it (its own update or
        new object included), or ``None``.  Not recorded in the read set: an entry is never
        removed, and is replaced only by a version of itself (ruling R189).  A catalog object
        this transaction's own install created is handed out here; if a concurrent install
        commits another one for the same name first, this commit then conflicts instead of
        leaving the object handed out unreachable from the catalog."""
        _registry._check_name("A registry name", registry_name)
        if self._state != _ACTIVE:      # fails before the lock (see "Locks" in the class docstring)
            self._check_active()
        with self._lock:
            if self._state != _ACTIVE:
                self._check_active()
            pending = self._catalog_new.get(registry_name)
            if pending is not None:
                self._catalog_given.add(registry_name)
                return pending
            update = self._catalog_updates.get(registry_name)
            if update is not None:
                return update[1]
            catalog = _registry.registry_root(self._objects, _registry.CATALOG_ROOT, _registry.Catalog)
            return None if catalog is None else catalog.get(registry_name)

    def set_catalog_object(self, registry_name: str, obj: DBObject) -> None:
        """Replace the catalog object of ``registry_name`` with ``obj`` at commit (ruling R189).

        ``obj`` must be a plain ``DBObject`` with ``registry_name`` still among its persisted
        parents, typically ``tr.catalog_object(name).with_(...)``; otherwise
        ``ProtoValidationError``, and so is a name without a catalog object.  A new version is a
        new atom with a new ``oid`` (D18), so the oid cannot tie versions together (ruling R190):
        the entry's continuity is the root, not the object.  As for any parent, objects that
        already list the previous version as a parent keep it (they reference that record).  Normal conflict rules: when the entry was changed by a
        concurrent commit since this transaction's snapshot, the commit raises
        ``ProtoConflictError`` (the first updater wins).  That includes a name this transaction's
        own install introduces, absent from the snapshot, that a concurrent install adds first
        (review N-1): an update is never silently dropped.  Installs that add other names never
        conflict with it.
        """
        _registry._check_name("A registry name", registry_name)
        if type(obj) is not DBObject:
            raise ProtoValidationError(
                f"The catalog object of {registry_name!r} must be a DBObject, not {type(obj).__name__}")
        if registry_name not in obj._persisted_parents():
            raise ProtoValidationError(
                f"The catalog object of {registry_name!r} must keep {registry_name!r} among its parents")
        if self._state != _ACTIVE:      # fails before the lock (see "Locks" in the class docstring)
            self._check_active()
        with self._lock:
            if self._state != _ACTIVE:
                self._check_active()
            if registry_name in self._catalog_new:
                # An update of the object this transaction's own install creates: an update against an
                # entry absent from the snapshot.  If a concurrent install adds the name first, the
                # commit conflicts (review N-1): the update is never silently dropped.
                self._catalog_new[registry_name] = obj
                self._catalog_given.add(registry_name)
                return
            catalog = _registry.registry_root(self._objects, _registry.CATALOG_ROOT, _registry.Catalog)
            existing = None if catalog is None else catalog.get(registry_name)
            if existing is None:
                raise ProtoValidationError(f"{registry_name!r} has no catalog object; install a module that "
                                           f"extends it")
            self._catalog_updates[registry_name] = (existing.atom_pointer, obj)

    def _registry_pending(self) -> bool:
        """Whether the commit merges the reserved roots: module installs, catalog objects, the semantic
        catalog or statements."""
        return bool(self._installs or self._catalog_new or self._catalog_updates or self._semantic_pending
                    or self._statements_pending)

    def _add_statement(self, item: dict, *, changes: bool) -> None:
        """Add the checked statement ``item`` (see :mod:`proto_db.semantic.statements`) to the commit; ``changes``
        when it changes the in-force set.  The first statement records ``Unit(ROOT, "__semanticStatements")``,
        the first that changes the in-force set ``Unit(ROOT, "__semanticCatalog")`` too
        (:meth:`_record_statement_roots`).  A statement that supersedes one another pending statement of this
        transaction already supersedes is ``ProtoValidationError`` (two threads closing the same statement)."""
        if self._state != _ACTIVE:      # fails before the lock (see "Locks" in the class docstring)
            self._check_active()
        with self._lock:
            if self._state != _ACTIVE:
                self._check_active()
            target = item.get("supersedes")
            if target is not None and any(p.get("supersedes") == target for p in self._statements_pending):
                raise ProtoValidationError(f"The statement {target!r} is already superseded in this transaction")
            self._record_statement_roots(changes)
            self._statements_pending.append(dict(item))
            if changes:
                self._statements_change = True

    def _add_audit_report(self, rule: str, report: dict) -> None:
        """Add the audit ``report`` of ``rule`` (``Type.constraint``) to the commit, which stores it under ``rule`` in
        ``__semanticReports`` (D77), replacing the rule's earlier one.  Records ``Unit(KEY, "__semanticReports",
        rule)`` with the base value, so a concurrent audit of the same rule conflicts this commit; when the root does
        not exist yet, ``Unit(ROOT)`` with the absent base (a first report conflicts with another first report).
        Reports are about the version the audit read, never recomputed here."""
        if self._state != _ACTIVE:      # fails before the lock (see "Locks" in the class docstring)
            self._check_active()
        with self._lock:
            if self._state != _ACTIVE:
                self._check_active()
            base = reports_value(self._objects.get_at(REPORTS_ROOT, None))
            if base is None:
                unit, expected = Unit(UnitKind.ROOT, REPORTS_ROOT), _token(_ABSENT)
            else:
                unit, expected = Unit(UnitKind.KEY, REPORTS_ROOT, key=unit_key(rule)), base._unit_token(UnitKind.KEY, rule)
            if unit not in self._read_log:
                self._read_log.record(unit, expected)
            self._audit_reports[rule] = dict(report)

    def _notes_unit(self, cell: str) -> None:
        """Under the lock: record the unit a note read or write of the entity ``cell`` depends on: ``Unit(KEY,
        "__semanticNotes", cell)`` with the base entry, so a concurrent note write of the same entity conflicts this
        commit and one of another entity does not; ``Unit(ROOT)`` with the absent base while the root does not exist
        (a first note conflicts with another first note)."""
        base = notes_value(self._objects.get_at(NOTES_ROOT, None))
        if base is None:
            unit, expected = Unit(UnitKind.ROOT, NOTES_ROOT), _token(_ABSENT)
        else:
            unit, expected = Unit(UnitKind.KEY, NOTES_ROOT, key=unit_key(cell)), base._unit_token(UnitKind.KEY, cell)
        if unit not in self._read_log:
            self._read_log.record(unit, expected)

    def _semantic_notes(self, cell: str) -> dict:
        """The notes of the entity ``cell`` as this transaction sees them (the base's with its own pending notes),
        ``{name: value}``; the read is recorded (:meth:`_notes_unit`): reading is declaring (P-E)."""
        if self._state != _ACTIVE:      # fails before the lock (see "Locks" in the class docstring)
            self._check_active()
        with self._lock:
            if self._state != _ACTIVE:
                self._check_active()
            self._notes_unit(cell)
            out = entity_notes(notes_value(self._objects.get_at(NOTES_ROOT, None)), cell)
            for name, value in self._notes_pending.get(cell, {}).items():
                if value is None:
                    out.pop(name, None)
                else:
                    out[name] = value
            return out

    def _add_note(self, cell: str, name: str, value) -> None:
        """Add to the commit the note ``name`` of the entity ``cell`` with the checked canonical ``value`` (``None``
        removes it; :mod:`proto_db.semantic.notes`).  Records the entity's key in ``__semanticNotes``
        (:meth:`_notes_unit`) and the catalog roots, whole (R37): the note was checked against this version's catalog,
        so a concurrent declaration of its name conflicts the commit and its retry is refused."""
        if self._state != _ACTIVE:      # fails before the lock (see "Locks" in the class docstring)
            self._check_active()
        with self._lock:
            if self._state != _ACTIVE:
                self._check_active()
            self._notes_unit(cell)
            self._read_catalog_roots()
            self._notes_pending.setdefault(cell, {})[name] = value

    def _notes_table(self, current_objects: Dictionary) -> Optional[Dictionary]:
        """Under the root lock: the ``__semanticNotes`` table of ``current_objects`` with this transaction's notes
        merged into each entity's entry (an entry left empty is removed); ``None`` when the root is absent and the
        merge leaves it empty (removing notes that do not exist creates no root).  The preconditions proved each entry
        unchanged since the base.  Engine code only (P-C)."""
        current = notes_value(current_objects.get_at(NOTES_ROOT, None))
        table = current if current is not None else Dictionary(context=self)
        for cell, changes in sorted(self._notes_pending.items()):
            entry = table.get_at(cell, None)
            if entry is None:
                entry = Dictionary(context=self)
            for name, value in sorted(changes.items()):
                if value is not None:
                    entry = entry.set_at(name, value)
                elif entry.has(name):
                    entry = entry.remove_at(name)
            if any(True for _ in entry.items()):
                table = table.set_at(cell, entry)
            elif table.has(cell):
                table = table.remove_at(cell)
        if current is None and not any(True for _ in table.items()):
            return None
        return table

    def _audit_table(self, current_objects: Dictionary) -> Dictionary:
        """Under the root lock: the ``__semanticReports`` table of ``current_objects`` with this transaction's audit
        reports set under their rules.  Engine code only (P-C): no rule is evaluated here."""
        table = reports_value(current_objects.get_at(REPORTS_ROOT, None))
        if table is None:
            table = Dictionary(context=self)
        for rule, report in sorted(self._audit_reports.items()):
            table = table.set_at(rule, ValidationReport(
                context=self, rule=rule, kind="audit", version=report["version"], checked=report["checked"],
                conforming=report["conforming"], exempted=report["exempted"],
                **({"violators": tuple(report["violators"])} if report["violators"] else {})))
        return table

    def _record_statement_roots(self, changes: bool) -> None:
        """Under the lock: record the roots a statement write depends on, whole (spec section 4.5 as amended):
        ``__semanticStatements`` always, ``__semanticCatalog`` when the statement changes the in-force set.  A
        concurrent statement then conflicts this commit; a concurrent data write conflicts it only when it
        changes the composition (the data write reads ``__semanticCatalog``, never ``__semanticStatements``)."""
        from .catalog.atoms import STATEMENTS_ROOT
        for name in (STATEMENTS_ROOT, SEMANTIC_CATALOG_ROOT) if changes else (STATEMENTS_ROOT,):
            unit = Unit(UnitKind.ROOT, name)
            if unit not in self._read_log:
                self._read_log.record(unit, _token(self._objects.get_at(name, _ABSENT)))

    def _registry_view(self, name: str):
        """The registry root ``name`` as this transaction sees it: the snapshot's with this
        transaction's pending changes (review M-6).  Unsaved; never the value written at commit."""
        if name == _registry.MODULES_ROOT:
            listed = _registry.registry_root(self._objects, name, _registry.ModuleList)
            merged = _registry.merged_module_list(listed, self._installs, self)
            return merged if merged is not None else listed
        catalog = _registry.registry_root(self._objects, name, _registry.Catalog)
        merged = _registry.merged_catalog(catalog, self._catalog_new, (), self, self._catalog_updates)
        return merged if merged is not None else catalog

    def _merged_registry(self, objects: Dictionary, current_objects: Dictionary,
                         version: int) -> Optional[Dictionary]:
        """Under the root lock: ``objects`` with this transaction's installs merged add-if-absent
        into the registry roots of ``current_objects``, the roots current at commit (never the
        snapshot's, never through the read set), and its catalog updates applied when their
        entries are unchanged.  A merged list that differs from the one the installs were
        validated against (a concurrent install committed first) is built again, so a union
        that cannot be loaded is refused here, explicitly, instead of committed: a retryable
        ``ProtoConflictError`` naming the concurrently installed modules (review N-4; retried,
        ``install_module`` states the real refusal).  That build never imports (review I-1).  ``None`` when it needs modules this process has not fully
        imported: they are named in ``_import_needed`` and the commit imports them outside the
        lock, then runs its lock step again.  ``version`` is the version the commit produces (the
        ``transaction`` of the statements it stores)."""
        listed = _registry.registry_root(current_objects, _registry.MODULES_ROOT, _registry.ModuleList)
        merged = _registry.merged_module_list(listed, self._installs, self)
        committed = merged if merged is not None else listed
        self._committed_modules = committed.names() if committed is not None else ()
        if merged is not None:
            names = merged.names()
            if names != self._validated_modules and self._commit_registry(names) is None:
                return None
            objects = objects.set_at(_registry.MODULES_ROOT, merged)
        catalog = _registry.registry_root(current_objects, _registry.CATALOG_ROOT, _registry.Catalog)
        merged_catalog = _registry.merged_catalog(catalog, self._catalog_new, self._catalog_given, self,
                                                  self._catalog_updates)
        if merged_catalog is not None:
            objects = objects.set_at(_registry.CATALOG_ROOT, merged_catalog)
        if self._installs or self._semantic_pending or self._statements_pending:
            objects = self._merged_semantic_catalog(objects, current_objects, version)
        return objects

    def _merged_semantic_catalog(self, objects: Dictionary, current_objects: Dictionary,
                                 version: int) -> Optional[Dictionary]:
        """Under the root lock, after the module list merged: ``objects`` with the semantic catalog of
        ``current_objects`` (the one current at commit, never through the read set) merged add-if-absent
        for the committed list, the entities recomposed from the registry of that list and the statements
        in force current at commit (:func:`proto_db.semantic.store.merged_semantic_catalog`); no import.
        A database with no catalog whose list contributes nothing gets none (its records stay format 4 or
        5).  A union whose composition fails is refused like a union that does not build (review N-4).
        ``None`` when the registry needs modules this process has not fully imported (see
        :meth:`_merged_registry`).

        The transaction's statements are stored here as :class:`~proto_db.catalog.atoms.Statement` records
        in ``__semanticStatements``, with ``transaction`` ``version``, ``sequence`` their position in
        the transaction (D74) and ``attribution`` a copy of the transaction's (an empty map: none; D95).  The catalog is recomposed for them only when they change the in-force set:
        a proposal or a withdrawal writes ``__semanticStatements`` alone (spec section 4.5 as amended).
        Engine code only (P-C): the composition evaluates no expression and runs no user code."""
        from .catalog.atoms import STATEMENTS_ROOT, semantic_catalog_root, statements_root
        from .semantic import statements as _statements
        store = _semantic_store()
        current = semantic_catalog_root(current_objects)
        stored_statements = statements_root(current_objects)
        items = _statements.statement_items(stored_statements)
        if self._statements_pending:
            root = stored_statements if stored_statements is not None else Dictionary(context=self)
            for position, pending in enumerate(self._statements_pending):
                item = dict(pending, transaction=version, sequence=position, attribution=self._attribution or {})
                authenticated = self._authenticated()
                if authenticated is not None:
                    item["authenticated"] = authenticated    # W5, D117: who the statement's commit was made as
                root = root.set_at(item["id"], _statements.statement_record(item, self))
                items.append(item)
            objects = objects.set_at(STATEMENTS_ROOT, root)
        if current is None and not self._semantic_pending:
            return objects
        merged = None
        if self._installs or self._semantic_pending:
            names = self._committed_modules
            registry = self._commit_registry(names)
            if registry is None:
                return None
            try:
                merged = store.merged_semantic_catalog(current, registry, self, items)
            except ProtoValidationError as e:
                raise self._union_conflict(names, e) from e
        if merged is None and self._statements_change:
            # The transaction's preconditions held: the catalog is the one its statements were checked against.
            merged = store.recomposed_semantic_catalog(current, items, self)
        return objects if merged is None else objects.set_at(SEMANTIC_CATALOG_ROOT, merged)

    def _commit_registry(self, names: tuple) -> Optional[_registry.Registry]:
        """Under the root lock: the registry of the module list ``names``, built without importing when
        it is not the one already validated; ``None`` (with ``_import_needed`` set) when it needs modules
        this process has not fully imported."""
        registry = self._validated_registry
        if registry is not None and set(registry.key) == set(names):
            return registry
        space = self._database.space
        try:
            registry = _registry.Registry.build(names, mapping=space.modules_mapping, allowed=space.modules_allowed,
                                                imports=False)
        except _registry.ModulesNotImported:
            self._import_needed = names
            return None
        except ProtoDBError as e:
            raise self._union_conflict(names, e) from e
        self._validated_modules = names
        self._validated_registry = registry
        return registry

    def _import_for_commit(self, names: tuple) -> None:
        """Outside the root lock and the transaction's lock: build the registry of ``names`` (the
        merged list), importing what this process lacks.  A module still being imported by this
        very thread cannot finish first.  When the merged list cannot be built, the error depends
        on whose modules make it so (review N-4): only modules a concurrent commit installed,
        ``ProtoConflictError`` naming them (retryable: a retry installs on the list as it is now,
        and ``install_module`` then states the real refusal); this transaction's own list,
        ``ProtoUserError``, or the build's own error."""
        space = self._database.space
        registry = None
        try:
            registry = _registry.Registry.build(names, mapping=space.modules_mapping, allowed=space.modules_allowed)
        except _registry.ModulesBeingImported as e:
            unfinished = e.names
        except ProtoDBError as e:
            raise self._union_conflict(names, e) from e
        else:
            unfinished = _registry.not_fully_imported(names, space.modules_mapping)
        if unfinished:
            concurrent = [name for name in unfinished if name not in self._own_modules]
            if len(concurrent) == len(unfinished):
                raise ProtoConflictError(
                    f"The union of this transaction's modules with the concurrently installed "
                    f"{', '.join(map(repr, concurrent))} cannot be built yet: this thread is still importing "
                    f"them; retry the transaction")
            raise ProtoUserError(
                f"Module(s) {', '.join(map(repr, unfinished))} of this transaction's list are still being imported "
                f"by this thread: a module's import-time code cannot commit an install whose list needs it")
        self._validated_modules = names
        self._validated_registry = registry

    def _union_conflict(self, names: tuple, error: ProtoDBError) -> ProtoDBError:
        """The error for a merged list ``names`` whose build raised ``error``: the list this
        transaction validated built, so modules installed concurrently make the union fail, a
        retryable ``ProtoConflictError`` naming them (review N-4); ``error`` itself otherwise."""
        concurrent = [name for name in names if name not in self._own_modules]
        if not concurrent:
            return error
        return ProtoConflictError(
            f"The union of this transaction's modules with the concurrently installed "
            f"{', '.join(map(repr, concurrent))} cannot be built: {error}")

    # -- factories --------------------------------------------------------------------------

    def _new(self, cls):
        self._check_active()
        return cls(context=self)

    def new_list(self) -> List:
        """A new empty :class:`List` bound to this transaction."""
        return self._new(List)

    def new_dictionary(self) -> Dictionary:
        """A new empty :class:`Dictionary` bound to this transaction."""
        return self._new(Dictionary)

    def new_hash_dictionary(self) -> HashDictionary:
        """A new empty :class:`HashDictionary` bound to this transaction."""
        return self._new(HashDictionary)

    def new_set(self) -> Set:
        """A new empty :class:`Set` bound to this transaction."""
        return self._new(Set)

    def new_counted_set(self) -> CountedSet:
        """A new empty :class:`CountedSet` bound to this transaction."""
        return self._new(CountedSet)

    def new_repeated_keys_dictionary(self) -> RepeatedKeysDictionary:
        """A new empty :class:`RepeatedKeysDictionary` bound to this transaction."""
        return self._new(RepeatedKeysDictionary)

    def new_object(self, **attributes) -> DBObject:
        """A new :class:`DBObject` with ``attributes``, bound to this transaction."""
        self._check_active()
        return DBObject(context=self, **attributes)

    # -- end --------------------------------------------------------------------------------

    def abort(self) -> None:
        """Discard the transaction's writes; publishes nothing.  Waits for a semantic operation in
        progress in another thread; refused (``ProtoUserError``) inside one of this thread."""
        with self._lock:
            self._end("abort")

    def commit(self) -> None:
        """Commit the writes (commit protocol in the module docstring).

        Raises ``ProtoConflictError`` when a precondition no longer holds or a merge
        conflicts; nothing is published then.  The transaction ends either way: after a
        failed commit it is aborted.  It waits for a semantic operation in progress in another
        thread, and is refused (``ProtoUserError``, the transaction stays active) inside one of
        this thread.
        """
        if self._dry:
            raise ProtoUserError("A dry run's transaction is never committed: Database.dry_run evaluates its commit "
                                 "when the function returns")
        with self._lock:
            self._evaluate_commit()
            self._end("commit")
            committed = False
            try:
                self._commit()
                committed = True
            finally:
                self._state = _COMMITTED if committed else _ABORTED

    def _evaluate_commit(self) -> None:
        """Under the lock, while the transaction is active and outside the root lock: what the commit evaluates before
        it ends the active state, the same for a commit and a dry run (D134).  The scope index it keeps (D119), the
        semantic checks and the commit report (the audit of what it makes stricter, cardinality, keys, the warned and
        audited rules; :meth:`_check_semantic_commit`) and the principal it is made as (W5, D117)."""
        if (self._raw_cells or self._semantic_pending) and not self._semantic_depth and self._state == _ACTIVE:
            self._keep_scope_index()
        if self._semantic_touched or self._statements_change:
            self._check_semantic_commit()
        if self._principal_given is not None:
            _ = self.principal      # resolved while the transaction reads (W5, D117): its record is a precondition

    def stamp_version(self, name: str, field: str = "version") -> None:
        """Make the build write the record this transaction writes in the cell ``name`` with ``field`` set to the
        version the commit produces (D141): what a record of the version that committed it needs, since that version
        is decided only under the space root, after the transaction's own code ran (a merged commit lands on a later
        root than it read).  The record is a ``DBObject`` written in this transaction; the stamp is applied in the
        build (``with_``), never seen by the transaction's own reads, and a dry run's in-memory build applies it too
        (nothing is saved).  The cell's other preconditions are unchanged: a concurrent creation of the same name
        still conflicts."""
        _check_name(name, "mutable")
        if not isinstance(field, str) or not field:
            raise ProtoValidationError("stamp_version takes the name of the field to stamp, a non-empty str")
        with self._lock:
            self._check_active()
            value = self._mwrites.get(name)
            if value is None or value is _REMOVED or not isinstance(value, DBObject):
                raise ProtoValidationError(f"stamp_version stamps a record this transaction writes in {name!r}; it "
                                           f"writes none there")
            self._stamped[name] = field

    @property
    def dry_run(self) -> bool:
        """Whether this is the transaction of a dry run (:meth:`Database.dry_run`): it is never committed, and its
        evaluation writes nothing.  A write that records state of its own at commit (an idempotency key, W4) reads
        it here: a dry run reads what is recorded and records nothing (D136)."""
        return self._dry

    def _dry_commit(self) -> Optional[Dictionary]:
        """The commit's evaluation without its effect (D134): :meth:`_evaluate_commit`, then the build of
        :meth:`_commit` on the snapshot, in memory, as the pre-pass builds on the root it read: the preparation
        without its saves (:meth:`_prepare_commit` with ``persist=False``) and the candidate maps
        (:meth:`_applied_maps`).  No atom is saved, no lock but the transaction's is taken, nothing is published.
        Returns the candidate root map (``None``: nothing to publish, R23); a refusal propagates.  The transaction
        ends aborted either way."""
        with self._lock:
            try:
                self._evaluate_commit()
                self._end("commit")
                if not self._writes and not self._mwrites and not self._audit_reports and not self._notes_pending \
                        and not self._registry_pending():
                    return None
                self._prepare_commit(persist=False)
                plan = self._write_plan(self._db_root.objects, True)
                for _ in range(_IMPORT_ROUNDS):
                    self._import_needed = None
                    reader = set_reader(self)
                    try:
                        with _registry.no_builds():
                            applied = self._applied_maps(self._db_root, plan)
                    finally:
                        reset_reader(reader)
                    if applied is not None:
                        return applied[0]
                    with _released(self._lock):
                        self._import_for_commit(self._import_needed)
                raise ProtoConflictError(
                    f"Modules were installed concurrently through {_IMPORT_ROUNDS} attempts of this dry run; retry it")
            finally:
                self._state = _ABORTED
                self._catch_ups = {}

    def _commit(self) -> None:
        """The commit protocol of spec section 8: close (R23: nothing to publish ends here; module
        installs and catalog updates count as intentions, N3), preparation (:meth:`_prepare_commit`),
        pre-pass (:meth:`_prepass`, without the space root), publication (:meth:`_build_root`
        under the space root: the candidate when the root did not change, else delta validation
        and reapplication), after (the links end with the transaction, R47)."""
        if not self._writes and not self._mwrites and not self._audit_reports and not self._notes_pending \
                and not self._registry_pending():
            return
        self._prepare_commit()
        space = self._database.space
        published = unknown = False
        try:
            for _ in range(_IMPORT_ROUNDS):
                self._import_needed = None
                with _registry.no_builds():
                    # R31: one pre-pass per lock step; a conflict here never takes the space root.
                    self._candidate = self._prepass()
                    if self._import_needed is None:
                        try:
                            published = _commit_root(self.storage, space.lock_timeout, self._scoped_build_root,
                                                     space.coordinator)
                        except ProtoOutcomeUnknownError:
                            unknown = True
                            raise
                if self._import_needed is None:
                    break
                # The build published nothing: it needs modules this process has not fully imported,
                # which are never imported under the root lock (review I-1).  Import them, then run the
                # lock step again (on the root current then).
                # Without the transaction's lock either (review N-2): a module's import-time code may use
                # this transaction from another thread, and fails fast (the state is committing).
                with _released(self._lock):
                    self._import_for_commit(self._import_needed)
            else:
                raise ProtoConflictError(
                    f"Modules were installed concurrently through {_IMPORT_ROUNDS} attempts of this commit; retry it")
            if published:
                if self._installs:
                    # This space installed: it binds the database to the list it committed (the
                    # merged one), built on need, so it never mismatches itself (spec 14 item 4).
                    space._registries.rebind(self._database.name, self._committed_modules,
                                             key=self._committed_key, origin=self._committed_origin)
        finally:
            # A finished commit keeps neither R0 nor the candidate maps (nor the catch-up state).
            self._candidate = None
            self._catch_ups = {}
            if self._recorded:
                # Published and rebound, or failed: no build is pending any more; the published one
                # (or one of unknown outcome) is adopted.
                space._registries.committed(
                    self._database.name, self._recorded,
                    self._recorded[-1] if published or unknown else None)

    def _prepare_commit(self, *, persist: bool = True) -> None:
        """The preparation phase (spec section 8 phase 2), without the space root: the index keys
        of the intentions (:meth:`_prepare_writes`), every written atom persisted, and the
        registries resolution may need built (outside every lock).  A dry run (D134) passes
        ``persist=False``: the same preparation, with no atom saved."""
        # A linked collection persisted other than as its own root's linked write depends on its
        # whole source root (final review C1): recorded first, so the preparation of the linked
        # writes, the pre-pass and delta validation all see the unit.
        self._persisting_links = True
        try:
            self._record_linked_values()
            if persist:
                self._save_written(containers=True)
        finally:
            self._persisting_links = False
        self._prepare_writes()
        if persist:
            self._save_written()        # versions the preparation rebuilt; the rest are saved
        # In cluster mode the round's replication makes every record of the round durable with
        # one local sync (D50); no flush per transaction.
        with _released(self._lock):
            self._prebuild_registries()

    def _records_persisted_links(self) -> bool:
        """Whether a linked collection of this transaction persisted inside another value records
        its whole root now (:func:`~proto_db.collections.linking.record_persisted`): while the
        transaction is active and during its commit preparation, never in the pre-pass or the
        build."""
        return self._state == _ACTIVE or self._persisting_links

    def _record_linked_values(self) -> None:
        """Preparation (C1): every written root or cell whose value is itself a linked collection
        of this transaction, other than the linked write of the root it was read from, records
        ``Unit(WHOLE)`` of that source root (its nested ones record when they are saved)."""
        for name, value in self._writes.items():
            link = _own_link(value, self)
            if link is not None and not (name in self._linked_writes and link.root == name):
                record_persisted(link)
        for value in self._mwrites.values():
            link = _own_link(value, self)
            if link is not None:
                record_persisted(link)

    def _save_written(self, containers: bool = False) -> None:
        """Persist every written value (roots, cells, catalog objects): what the build publishes.

        With ``containers``, a written value that is no atom (a tuple, a list, a mapping: a plain
        container) is encoded too, the encoding discarded, so that every atom nested in it, at any
        depth, is saved now: the codec is where a nested linked collection records its whole
        source root (C1), and the root and cell maps that hold the container are encoded only in
        the pre-pass or the build, where recording is off (final re-review, C1 residual).  The
        preparation's first save passes it; the containers hold no version the preparation
        rebuilds, so the second save does not re-encode them."""
        written = (list(self._writes.values()) + list(self._mwrites.values()) + list(self._catalog_new.values())
                   + [obj for _, obj in self._catalog_updates.values()])
        for value in written:
            if isinstance(value, Atom):
                self.save(value)
            elif containers and type(value) not in _SCALARS:
                encode_value(value, self.save)

    def _prepass(self) -> Optional[_Candidate]:
        """The pre-pass (spec section 8 phase 3, R31, R64), without the space root: read the last
        published root R0, validate every precondition against it (a failure raises
        ``ProtoConflictError`` before the space root is taken), reapply the intentions on it,
        persist the new nodes, and return the candidate maps with the plan of delta validation
        (R65).  ``None`` when there is no published root, when the registry merge needs
        modules imported first (``_import_needed`` is set), or when R0 cannot be read here
        (:meth:`_prepass_unavailable`).  This transaction is the reader, as in a build (ruling
        R201)."""
        record = self._database.space._published_record()
        if record is None:
            return None
        reader = set_reader(self)
        try:
            return self._prepass_on(record)
        except ProtoUnexpectedError as e:
            if not self._prepass_unavailable(e):
                raise
            logger.info("The pre-pass of a commit to database %r could not read the last published root (%s); validating under "
                        "the write permission only", self._database.name, e)
            return None
        finally:
            reset_reader(reader)

    def _prepass_unavailable(self, error: ProtoUnexpectedError) -> bool:
        """Whether the pre-pass failure ``error`` means only that R0 is unavailable here (a cluster
        ruling of the precondition plan, D73).  In cluster mode the pre-pass reads R0 -- the newest committed root this node
        knows -- outside the write permission, before the records a replication carries may
        have arrived, so a read can find a segment that is not uploaded yet while some peer is
        silent (exactly ``ProtoUnexpectedError``, ruling R230).  The commit then runs without a
        pre-pass: the full validation against the permission's base, under the permission
        (R65, "R0 unavailable"), where the base's records are awaited and a failed read keeps
        the rules of :func:`_check_expired_read`.  Never for a subclass (an unknown outcome
        keeps its meaning), a failed tier (its error is its own, R231) or a standalone space
        (the storage's read error is the same with or without the root lock)."""
        coordinator = self._database.space.coordinator
        return (coordinator is not None and type(error) is ProtoUnexpectedError
                and getattr(coordinator.tier, "failure", None) is None)

    def _prepass_on(self, record) -> Optional[_Candidate]:
        """The body of :meth:`_prepass` on the published root ``record`` (R0)."""
        if self._catch_ups:
            record, space, db_root = self._catch_up(record)
        else:
            space, db_root = self._published_database(record)
        if record.pointer == self._snapshot_pointer:
            plan = self._write_plan(db_root.objects, True)
        else:
            plan = self._write_plan(db_root.objects, False)
            self._check_roots(db_root.objects)
            self._check_mutables(db_root.mutables)
        applied = self._applied_maps(db_root, plan)
        if applied is None:
            return None
        objects, mutables, _ = applied
        self.save(objects)
        self.save(mutables)
        committed = self._committed_modules if self._registry_pending() else None
        return _Candidate(record.pointer, space, db_root, objects, mutables, committed,
                          _DeltaPlan(self._read_log.preconditions(), self._read_log.ranges()))

    @staticmethod
    def _holding_root_lock() -> bool:
        """Whether the current thread holds the space root (the root lock, or a cluster lease or
        permit): true inside the lock region of a commit round and inside every build.  Nothing
        that runs then may run user code (P-C): a test hook for that rule, and the guard of every
        entry point of user code (:func:`proto_db.purity.check_not_holding_root`)."""
        return holding_root()

    def _prepare_writes(self) -> None:
        """The preparation phase of the commit (spec section 8 phase 2), before the space root is
        taken: for each linked collection write that may be reapplied, the index keys of every
        element its intentions touch, computed against the base collection's indexes (R24) and
        kept in ``_prepared``; ``Unit(INDEX_DEFS)`` recorded, so a concurrent change of the
        index definitions conflicts (R25).  A collection whose base holds an index that cannot be
        maintained from precomputed keys (an ivf_flat vector index, an index kind that does not
        opt in, an index with format-3 member tokens, R30, B7, B8), or whose class cannot
        enumerate the elements, takes the whole collection instead: a stale index is rebuilt now,
        and the version is published as is."""
        log = self._read_log
        self._catch_ups = {}
        for name in sorted(self._linked_writes):
            value = self._writes.get(name)
            if value is not None and value is not _REMOVED and value._whole:
                self._prepare_whole_write(name, value)
        for name in sorted(self._linked_writes):
            value = self._writes.get(name)
            if value is None or value is _REMOVED or value._whole or log.whole(name) or not value._changes:
                continue
            base = self._base_root_value(name)
            if not value._reapplies_from_keys(base):
                with engine_reads():
                    indexes = value.indexes.rebuilt_stale(value.elements)
                self._writes[name] = value._with(indexes=indexes, _whole=True)
                log.record(Unit(UnitKind.WHOLE, name), self._base_whole_token(name))
                continue
            self._prepared[name] = value.prepare_changes(base)
            unit = Unit(UnitKind.INDEX_DEFS, name)
            if unit not in log:
                log.record(unit, base._index_definitions_token())

    def _prepare_whole_write(self, name: str, value) -> None:
        """The preparation of a linked write marked whole: record ``Unit(WHOLE, name)`` with the
        base's token (P-B, R26), and when the version is the base with index definition changes
        only and the transaction recorded no other read of the root (only its presence and its
        index definitions), keep it for the catch-up of R69 (``_catch_ups``)."""
        log = self._read_log
        unit = Unit(UnitKind.WHOLE, name)
        other_reads = log.whole(name) or any(r.root == name for r in log.ranges()) or any(
            u.root == name and u.kind is not UnitKind.ROOT_PRESENCE and u.kind is not UnitKind.INDEX_DEFS
            for u in log.preconditions())
        if unit not in log:
            log.record(unit, self._base_whole_token(name))
        if other_reads or not value._definitions_only:
            return
        base = self._base_root_value(name)
        changes = value._definition_changes(base)
        if changes is not None:
            self._catch_ups[name] = _CatchUp(base, value, *changes)

    def _catch_up(self, record):
        """The catch-up of R69, in the pre-pass (outside the space root): ``(record, space,
        db_root)`` of the published root the pre-pass is to validate against.  While a root of
        ``_catch_ups`` differs in that root from the value its ``WHOLE`` precondition expects
        (same class and index definitions: otherwise validation reports the conflict), run a
        round (:meth:`_catch_up_round`) and read the published root again; a commit that would
        need more than ``INDEX_CATCH_UP_ROUNDS`` rounds raises ``ProtoConflictError`` on the
        whole collection, which ``Database.run`` retries."""
        while True:
            space, db_root = self._published_database(record)
            due = [name for name, state in self._catch_ups.items() if self._catch_up_due(name, state, db_root)]
            if not due:
                return record, space, db_root
            if self._catch_up_rounds >= INDEX_CATCH_UP_ROUNDS:
                unit = Unit(UnitKind.WHOLE, due[0])
                raise ProtoConflictError(
                    f"Root {due[0]!r} of database {self._database.name!r} was changed by concurrent commits "
                    f"through {INDEX_CATCH_UP_ROUNDS} catch-up rounds of its index definition change (unit "
                    f"{unit.kind.name})", unit=unit, database=self._database.name)
            self._catch_up_rounds += 1
            self._catch_up_round(due, db_root)
            newer = self._database.space._published_record()
            if newer is None or newer.pointer == record.pointer:
                return record, space, db_root
            record = newer

    def _catch_up_due(self, name: str, state: _CatchUp, db_root: "DatabaseRoot") -> bool:
        """Whether root ``name`` needs a catch-up round against ``db_root``: its collection there is
        of the version's class, has the base's index definitions and is not the collection the
        ``WHOLE`` precondition expects."""
        current = db_root.objects.get_at(name, _ABSENT)
        if current is _ABSENT or type(current) is not type(state.version):
            return False
        expected = self._read_log.preconditions().get(Unit(UnitKind.WHOLE, name))
        if _same_token(expected, _token(current)):
            return False
        return _same_token(state.previous._index_definitions_token(), current._index_definitions_token())

    def _catch_up_round(self, names: list, db_root: "DatabaseRoot") -> None:
        """One catch-up round (R69): bring each root of ``names`` to its collection in ``db_root``
        (:meth:`IndexedCollection._caught_up`: the changed elements applied to the indexes under
        construction, extractors outside the lock), write that version, and expect that
        collection in the ``WHOLE`` precondition.  A unique index the newer state holds a key twice
        in conflicts on the whole collection (R29): the retry's ``add_index`` refuses it."""
        objects = db_root.objects
        for name in names:
            state = self._catch_ups[name]
            current = objects.get_at(name)
            try:
                version = state.version._caught_up(state.previous, current, state.added, state.removed, name)
            except IntentionConflict as e:
                unit = Unit(UnitKind.WHOLE, name)
                raise ProtoConflictError(
                    f"Root {name!r} of database {self._database.name!r} was changed by a concurrent commit: "
                    f"{e.detail} (unit {unit.kind.name})", unit=unit, database=self._database.name) from None
            state.previous, state.version = current, version
            self._writes[name] = version
            self._read_log.caught_up(Unit(UnitKind.WHOLE, name), _token(current))

    def _published_database(self, record):
        """``(space, db_root)`` of the published root ``record`` (the snapshot's own when it is the
        snapshot); ``ProtoConflictError`` when the database no longer exists there."""
        if record.pointer == self._snapshot_pointer:
            return self._snapshot_space, self._db_root
        space = _load_space(self, record)
        db_root = space.databases.get_at(self._database.name) if space is not None else None
        if db_root is None:
            raise ProtoConflictError(f"Database {self._database.name!r} no longer exists")
        return space, db_root

    def _scoped_build_root(self, current, stamp: Optional[_ClusterStamp] = None) -> AtomPointer:
        """:meth:`_build_root` with this transaction as the reader (review I1, ruling R201): what
        the build resolves (an index extractor run by a reapplied intention or a registry merge) is decided by
        the transaction being built, whichever thread builds it (its own, a group-commit leader
        or a cluster round leader) and whatever reader that thread has."""
        token = set_reader(self)
        try:
            with _HOLDING_ROOT:        # a build runs only while the space root is held
                return self._build_root(current, stamp)
        finally:
            reset_reader(token)

    def _build_root(self, current, stamp: Optional[_ClusterStamp] = None) -> AtomPointer:
        """Under the root lock (or the cluster lease), spec section 8 phase 4: with the current root
        R1 the very root of the pre-pass candidate (same pointer, R64), build on the candidate
        maps (no validation, no reapplication, no storage read); otherwise check the
        preconditions -- by delta over the diff R0 -> R1 after a pre-pass (R65), fully without
        one -- apply the writes (reapplying linked collections' intentions, merging the reserved
        roots), save and return the new SpaceRoot pointer.  With a cluster ``stamp`` the stage
        timings are recorded in it."""
        clock = time.perf_counter
        started = clock()
        replay = 0.0
        candidate = self._candidate
        pointer = current.pointer if current is not None else None
        if candidate is not None and pointer == candidate.pointer:
            # R32: only a round's first commit can find the root its pre-pass read; a later one
            # finds the root the previous commit of the round produced.
            space, db_root = candidate.space, candidate.db_root
            objects, mutables = candidate.objects, candidate.mutables
            if candidate.committed_modules is not None:
                self._committed_modules = candidate.committed_modules
            validated = clock()
        else:
            # The snapshot is current only if it is the very same root: in cluster mode, after a
            # refound, an epoch no longer identifies a root (D46).
            if pointer == self._snapshot_pointer:
                space = self._snapshot_space
                db_root = self._db_root
                plan = self._write_plan(db_root.objects, True)
            else:
                space = _load_space(self, current)
                db_root = space.databases.get_at(self._database.name) if space is not None else None
                if db_root is None:
                    raise ProtoConflictError(f"Database {self._database.name!r} no longer exists")
                # How each written root is applied, decided once (the check and the application
                # must agree); then every precondition before any intention (R33, P-F).
                plan = self._write_plan(db_root.objects, False)
                if candidate is not None:
                    self._delta_check(candidate, db_root)
                else:
                    self._check_roots(db_root.objects)
                    self._check_mutables(db_root.mutables)
            validated = clock()
            applied = self._applied_maps(db_root, plan)
            if applied is None:
                return None             # modules to import first, outside the lock (_commit)
            objects, mutables, replay = applied
        self._committed_version = db_root.version + 1
        self._committed_key = (stamp.term if stamp is not None else 0, self._committed_version)
        self._committed_origin = (stamp.term, stamp.epoch) if stamp is not None else None
        if self._installs:
            # Before the publish: a transaction of this space that starts on this list before the
            # commit's rebind binds to it (review I1).
            self._database.space._registries.committing(self._database.name, self._committed_modules)
            self._recorded.append(self._committed_modules)
        # Engine code only under the lock (P-C): the record is built from the mapping checked when the
        # transaction started; a commit without attribution builds none, and its root has master's fields.
        authenticated = self._authenticated()
        attribution = None if self._attribution is None and authenticated is None else \
            Attribution(context=self, **(self._attribution or {}), **(authenticated or {}))
        new_root = DatabaseRoot(objects=objects, mutables=mutables, previous=db_root,
                                version=self._committed_version,
                                committed_at=max(_utc_now(), db_root.committed_at), origin=db_root.origin,
                                attribution=attribution, context=self)
        new_space = _new_space_root(space.databases.set_at(self._database.name, new_root), self, stamp, space)
        ptr = self.save(new_space)
        if stamp is not None:
            stamp.timings["validation"] = validated - started
            stamp.timings["replay"] = replay
            stamp.timings["path_copy"] = clock() - validated - replay
        return ptr

    def _applied_maps(self, db_root: "DatabaseRoot", plan: dict) -> Optional[tuple]:
        """``(objects, mutables, replay seconds)``: the maps of ``db_root`` with this transaction's
        writes applied as ``plan`` says (R34, R35: reapplied linked intentions with their
        precomputed keys, the reserved roots merged, R37), or ``None`` when the registry merge
        needs modules imported first.  Run on R0 by the pre-pass and on R1 under the space root;
        engine code only (P-C)."""
        clock = time.perf_counter
        replay = 0.0
        current_objects = db_root.objects
        objects = current_objects
        for name, value in self._writes.items():
            how = plan[name]
            if how is _APPLY_REMOVE:
                if objects.has(name):
                    objects = objects.remove_at(name)
                continue
            if how is _APPLY_REAPPLY:
                # R34: the intentions of the linked version on the current collection, which the
                # preconditions just proved present and of the same class (R12).
                merge_started = clock()
                try:
                    value = value._reapplied_on(current_objects.get_at(name), self._prepared.get(name))
                except IntentionConflict as e:
                    unit = (Unit(UnitKind.INDEX_GROUP, name, key=unit_key(e.key), index=e.index)
                            if e.kind is UnitKind.INDEX_GROUP else Unit(UnitKind.WHOLE, name))
                    raise ProtoConflictError(
                        f"Root {name!r} of database {self._database.name!r} cannot take this transaction's "
                        f"changes: {e.detail} (unit {unit.kind.name})", unit=unit,
                        database=self._database.name) from None
                replay += clock() - merge_started
            objects = objects.set_at(name, value)
        if self._registry_pending():
            merge_started = clock()
            objects = self._merged_registry(objects, current_objects, db_root.version + 1)
            replay += clock() - merge_started
            if objects is None:
                return None             # modules to import first, outside the lock (_commit)
        mutables = db_root.mutables
        if INTENT_LOG_ROOT not in self._writes and current_objects.has(INTENT_LOG_ROOT):
            # R55: a leftover __intentLog of an older release is dropped by this commit (a reserved-root write).
            objects = objects.remove_at(INTENT_LOG_ROOT)
        if self._audit_reports:
            objects = objects.set_at(REPORTS_ROOT, self._audit_table(current_objects))
        notes = self._notes_table(current_objects) if self._notes_pending else None
        if notes is not None:
            objects = objects.set_at(NOTES_ROOT, notes)
        commit_records = self._commit_report(db_root.version + 1)
        written = self._write_reports_table(current_objects, commit_records) \
            if self._audit_reports or commit_records else None
        if written is not None:
            objects = objects.set_at(WRITE_REPORTS_ROOT, written)
        if commit_records:
            objects = objects.set_at(COMMIT_REPORT_ROOT, List.from_iterable(commit_records, context=self))
        elif COMMIT_REPORT_ROOT not in self._writes and current_objects.has(COMMIT_REPORT_ROOT):
            # D77: the commit report describes the commit that wrote the version; a commit without one drops it.
            objects = objects.remove_at(COMMIT_REPORT_ROOT)
        stamped = self._stamped
        for name, value in self._mwrites.items():
            if value is not _REMOVED:
                if stamped and name in stamped and isinstance(value, DBObject):
                    value = value.with_(**{stamped[name]: db_root.version + 1})    # D141
                mutables = mutables.set_at(name, value)
            elif mutables.has(name):
                mutables = mutables.remove_at(name)
        return objects, mutables, replay

    def _commit_report(self, version: int) -> list:
        """Under the root lock: the :class:`~proto_db.catalog.atoms.ValidationReport` records (kind ``commit``) of the
        commit that produces ``version``, built from the reports :meth:`_check_semantic_commit` computed (empty when it
        found no violation): the elements of ``__commitReport``, and each its rule's entry of
        ``__semanticWriteReports`` (:meth:`_write_reports_table`).  Engine code only (P-C): no rule is evaluated here."""
        return [ValidationReport(context=self, rule=report["rule"], kind="commit", version=version,
                                 checked=report["checked"], conforming=report["conforming"],
                                 exempted=report["exempted"],
                                 **({"violators": tuple(report["violators"])} if report["violators"] else {}))
                for report in self._commit_reports]

    def _write_reports_table(self, current_objects: Dictionary, commit_records: list) -> Optional[Dictionary]:
        """Under the root lock: the ``__semanticWriteReports`` table of ``current_objects`` after this commit (D99): the
        entry of each rule this transaction audited removed (its audit checked every entity, at a version no earlier
        than any write report the table holds), then each of ``commit_records`` (about the version this commit
        produces, later than the one its audits read) set under its rule; ``None`` when nothing changes (the root is
        then left as it is).  It records no precondition: the table is merged onto the current root, so two concurrent commits that
        violate one rule never conflict over it, and the later version's report is the one kept.  An audit's commit
        is never concurrent with a write report of its rule: that write changed an entity the audit read (a ``CELL``
        or the ``CELL_NAMES`` precondition), so the audit conflicts and reruns.  Engine code only (P-C)."""
        current = write_reports_value(current_objects.get_at(WRITE_REPORTS_ROOT, None))
        table = current if current is not None else Dictionary(context=self)
        removed = [rule for rule in sorted(self._audit_reports) if table.has(rule)]
        if not removed and not commit_records:
            return None
        for rule in removed:
            table = table.remove_at(rule)
        for record in commit_records:
            table = table.set_at(record._state()["rule"], record)
        return table

    def _write_plan(self, current: Dictionary, snapshot_current: bool) -> dict:
        """How each written root is applied on the current root map ``current``: removed, set as
        written, or its linked intentions reapplied (R34).  Decided once per build, before the
        checks, so that the checks and the application agree.

        A linked write is reapplied unless the snapshot is the current root (the written version
        already derives from it), the version is marked whole or the root has a WHOLE
        precondition: those publish the transaction's value (R34)."""
        plan = {}
        log = self._read_log
        for name, value in self._writes.items():
            if value is _REMOVED:
                plan[name] = _APPLY_REMOVE
            elif name in self._linked_writes:
                plan[name] = (_APPLY_SET if snapshot_current or value._whole or log.whole(name)
                              else _APPLY_REAPPLY)
            else:
                plan[name] = _APPLY_SET
        return plan

    def _check_roots(self, current: Dictionary) -> None:
        """Full validation of the roots (R65 without a pre-pass, and the pre-pass itself): raise
        ``ProtoConflictError`` naming the first unit, in recording order, whose ``ROOT``,
        ``ROOT_PRESENCE``, ``WHOLE``, ``ROOT_NAMES``, index or collection unit (``KEY``,
        ``ELEMENT``, ``COUNT``, ``RECORDS``, ``POSITION``) precondition does not hold against the
        root map ``current`` (R6, R12, R36), then the first range that does not hold
        (:meth:`_root_violation`, :meth:`_range_violation`)."""
        for unit, expected in self._read_log.preconditions().items():
            error = self._root_violation(unit, expected, current)
            if error is not None:
                raise error
        for r in self._read_log.ranges():
            error = self._range_violation(r, current)
            if error is not None:
                raise error

    def _root_violation(self, unit: Unit, expected, current: Dictionary, *,
                        names_changed: Optional[bool] = None) -> Optional[ProtoConflictError]:
        """The ``ProtoConflictError`` naming ``unit`` when its precondition ``expected`` does not
        hold against the root map ``current``, else ``None`` (also for the cell units, which
        :meth:`_cell_violation` checks).  A collection unit compares the current collection's
        ``_unit_token`` (a Dictionary key's stored form, D51: a box by its pointer, never loaded; a
        Set element's presence; a CountedSet element's count; the pointer of a
        RepeatedKeysDictionary key's records; a List position's item, ``NOT_A_UNIT`` when it no
        longer exists).  ``names_changed`` (delta validation): whether the set of root names
        differs from the pre-pass root's, which the pre-pass proved equal to the base's -- a
        ``ROOT_NAMES`` unit then needs no listing of the names."""
        database = self._database.name
        kind = unit.kind
        if kind is UnitKind.ROOT or kind is UnitKind.WHOLE:
            holds = _same_token(expected, _token(current.get_at(unit.root, _ABSENT)))
        elif kind in _COLLECTION_UNIT_KINDS:
            value = current.get_at(unit.root, _ABSENT)
            # R12: a root absent or of a class without this unit now is a conflict (_unit_token
            # gives NOT_A_UNIT, equal to no token, for a kind the class does not have).
            holds = (value is not _ABSENT and fine_grained(type(value))
                     and _same_token(expected, value._unit_token(kind, lookup_key(unit.key))))
            if holds:
                return None
            return ProtoConflictError(
                f"{_UNIT_NOUNS[kind]} {lookup_key(unit.key)!r} of root {unit.root!r} of database "
                f"{database!r} was changed by a concurrent commit (unit {kind.name})",
                unit=unit, database=database)
        elif kind is UnitKind.ROOT_PRESENCE:
            value = current.get_at(unit.root, _ABSENT)
            # A plain value (int, str, ...) has no type name: never the expected class.
            holds = value is not _ABSENT and getattr(type(value), "__type_name__", None) == expected
        elif kind is UnitKind.INDEX_DEFS or kind is UnitKind.INDEX_GROUP:
            value = current.get_at(unit.root, _ABSENT)
            if value is _ABSENT or not fine_grained(type(value)):
                actual = None
            elif kind is UnitKind.INDEX_DEFS:
                actual = value._index_definitions_token()
            else:
                actual = value._index_group_token(unit.index, lookup_key(unit.key))
            if actual is not None and _same_token(expected, actual):
                return None
            what = ("The index definitions" if kind is UnitKind.INDEX_DEFS else
                    f"The group of key {lookup_key(unit.key)!r} in index {unit.index!r}")
            return ProtoConflictError(
                f"{what} of root {unit.root!r} of database {database!r} was changed by a concurrent "
                f"commit (unit {kind.name})", unit=unit, database=database)
        elif kind is UnitKind.ROOT_NAMES:
            if names_changed is None:
                names_changed = not _same_token(expected, _token(tuple(current.keys())))
            if not names_changed:
                return None
            return ProtoConflictError(
                f"The root names of database {database!r} were changed by a concurrent commit "
                f"(unit {kind.name})", unit=unit, database=database)
        else:
            return None
        if holds:
            return None
        return ProtoConflictError(
            f"Root {unit.root!r} of database {database!r} was changed by a concurrent commit "
            f"(unit {kind.name})", unit=unit, database=database)

    def _range_violation(self, r, current: Dictionary) -> Optional[ProtoConflictError]:
        """Full validation of the range precondition ``r`` (R67, R68): ``None`` if the keys inside
        it (the Dictionary's own keys, or the groups of index ``r.index``) and their values are
        the same in the current state as in the base, else the error naming
        ``Unit(RANGE, root, key=r, index=r.index)``.  Engine data only (P-C): the two keyed trees
        are compared by pointer, then walked over the range only (O(log n + k) nodes each,
        values by token, never loaded).  A root absent, of another class or without the source
        now is a conflict (R12)."""
        value = current.get_at(r.root, _ABSENT)
        base = self._base_root_value(r.root)
        holds = False
        if value is not _ABSENT and type(value) is type(base) and fine_grained(type(value)):
            current_tree, base_tree = value._range_tree(r.index), base._range_tree(r.index)
            holds = (current_tree is not NOT_A_UNIT and base_tree is not NOT_A_UNIT
                     and range_holds(r, base_tree, current_tree))
        return None if holds else self._range_error(r)

    def _range_error(self, r) -> ProtoConflictError:
        database = self._database.name
        source = "keys" if r.index is None else f"keys of index {r.index!r}"
        return ProtoConflictError(
            f"The {source} of root {r.root!r} of database {database!r} in the range read were changed by a "
            f"concurrent commit (unit RANGE)", unit=Unit(UnitKind.RANGE, r.root, key=r, index=r.index),
            database=database)

    def _check_mutables(self, current: Dictionary) -> None:
        """Full validation of the cells: raise ``ProtoConflictError`` naming the first ``CELL`` or
        ``CELL_NAMES`` unit, in recording order, whose precondition does not hold against the
        current mutable table (R6, R36)."""
        for unit, expected in self._read_log.preconditions().items():
            error = self._cell_violation(unit, expected, current)
            if error is not None:
                raise error

    def _cell_violation(self, unit: Unit, expected, current: Dictionary, *,
                        names_changed: Optional[bool] = None) -> Optional[ProtoConflictError]:
        """The ``ProtoConflictError`` naming the ``CELL`` or ``CELL_NAMES`` ``unit`` when its
        precondition does not hold against the mutable table ``current``, else ``None`` (also for
        any other kind).  ``names_changed``: as in :meth:`_root_violation`, for ``CELL_NAMES``."""
        database = self._database.name
        if unit.kind is UnitKind.CELL:
            if not _same_token(expected, _token(current.get_at(unit.key, _ABSENT))):
                return ProtoConflictError(
                    f"Mutable {unit.key!r} of database {database!r} was changed by a concurrent commit "
                    f"(unit {unit.kind.name})", unit=unit, database=database)
        elif unit.kind is UnitKind.CELL_NAMES:
            if names_changed is None:
                names_changed = not _same_token(expected, _token(tuple(current.keys())))
            if names_changed:
                return ProtoConflictError(
                    f"The mutable cell names of database {database!r} were changed by a concurrent commit "
                    f"(unit {unit.kind.name})", unit=unit, database=database)
        elif unit.kind is UnitKind.CELL_PREFIX:
            if names_changed is None:
                names_changed = not _same_token(expected, _token(_names_with_prefix(current, unit.key)))
            if names_changed:
                return ProtoConflictError(
                    f"The mutable cell names of database {database!r} that start with {unit.key!r} were changed by "
                    f"a concurrent commit (unit {unit.kind.name})", unit=unit, database=database)
        return None

    def _delta_check(self, candidate: _Candidate, db_root: "DatabaseRoot") -> None:
        """Delta validation under the space root (R65): the pre-pass proved every precondition
        against R0 (``candidate.db_root``), so one holds against R1 (``db_root``) iff its unit did
        not change between them.  The engine diffs R0 and R1 -- the root map, each changed
        fine-grained collection (:meth:`changed_units`), the index groups read
        (:meth:`changed_index_groups`) and the mutable table -- skipping shared subtrees unloaded,
        and checks only the recorded preconditions and ranges the changes cover: cost
        O(changes since R0 x log n), independent of the read set.  A changed root that cannot be
        diffed (absent on one side, another class, a list that shrank, a set indexed on one side
        only) has every unit of it checked.  Raises the ``ProtoConflictError`` of the violated
        unit of lowest rank, the one full validation raises first (R33, R36)."""
        plan = candidate.plan
        old_db = candidate.db_root
        old_objects, new_objects = old_db.objects, db_root.objects
        found: list = []
        seen: set = set()

        def check(unit, names_changed=None):
            if unit in seen:
                return
            seen.add(unit)
            rank = plan.rank[unit]
            expected = plan.expected[unit]
            if rank[0] == _RANK_CELLS:
                error = self._cell_violation(unit, expected, db_root.mutables, names_changed=names_changed)
            else:
                error = self._root_violation(unit, expected, new_objects, names_changed=names_changed)
            if error is not None:
                found.append((rank, error))

        def check_range(rank, r, keys):
            # keys: exactly the keys (or index keys) whose entry differs between R0 and R1, or
            # None when the source could not be diffed (full check of the range).
            error = (self._range_violation(r, new_objects) if keys is None
                     else self._range_error(r) if range_violated(r, keys) else None)
            if error is not None:
                found.append((rank, error))

        with engine_reads():
            old_tree, new_tree = old_objects.root, new_objects.root
        for name, old_stored, new_stored in _diff.changed_entries(old_tree, new_tree):
            for unit in plan.root_level.get(name, ()):
                check(unit)
            if plan.root_names is not None and (old_stored is ABSENT) != (new_stored is ABSENT):
                check(plan.root_names, names_changed=True)
            if name in plan.fine_roots:
                self._delta_check_collection(plan, name, old_objects, new_objects, check, check_range)
        with engine_reads():
            old_cells, new_cells = old_db.mutables.root, db_root.mutables.root
        for name, old_stored, new_stored in _diff.changed_entries(old_cells, new_cells):
            unit = plan.cells.get(name)
            if unit is not None:
                check(unit)
            if (old_stored is ABSENT) != (new_stored is ABSENT):
                if plan.cell_names is not None:
                    check(plan.cell_names, names_changed=True)
                for prefixed in plan.cell_prefixes:
                    if name.startswith(prefixed.key):
                        check(prefixed, names_changed=True)
        delta = min(found, key=lambda item: item[0])[1] if found else None
        if _VERIFY_DELTA:
            self._verify_delta(delta, db_root)
        if delta is not None:
            raise delta

    def _delta_check_collection(self, plan: _DeltaPlan, name: str, old_objects: Dictionary,
                                new_objects: Dictionary, check, check_range) -> None:
        """The keyed units, index groups and ranges of the changed root ``name`` that the diff of
        its collection R0 -> R1 covers (see :meth:`_delta_check`)."""
        old, new = old_objects.get_at(name, _ABSENT), new_objects.get_at(name, _ABSENT)
        whole = (old is _ABSENT or new is _ABSENT or type(old) is not type(new) or not fine_grained(type(new)))
        keys: list = []
        if not whole:
            cls = type(new)         # fine-grained: its diff methods are the engine's (N5)
            for unit in cls.changed_units(old, new, name):
                if unit.kind is UnitKind.WHOLE:
                    whole = True
                    break
                key = lookup_key(unit.key)
                keys.append(key)
                for covered in plan.keyed.get((unit.kind, name, None, order_key(key)), ()):
                    check(covered)
        if whole:
            for unit in plan.by_root.get(name, ()):
                check(unit)
            for rank, r in plan.ranges_by_root.get(name, ()):
                check_range(rank, r, None)
            return
        for rank, r in plan.ranges.get((name, None), ()):
            check_range(rank, r, keys)
        for index in sorted(plan.group_indexes.get(name, ())):
            groups = list(cls.changed_index_groups(old, new, index))
            if any(key is _diff.EVERYTHING for key in groups):
                for unit in plan.by_root.get(name, ()):
                    if unit.kind is UnitKind.INDEX_GROUP and unit.index == index:
                        check(unit)
                for rank, r in plan.ranges.get((name, index), ()):
                    check_range(rank, r, None)
                continue
            for key in groups:
                for covered in plan.keyed.get((UnitKind.INDEX_GROUP, name, index, order_key(key)), ()):
                    check(covered)
            for rank, r in plan.ranges.get((name, index), ()):
                check_range(rank, r, groups)
        for unit in plan.unkeyed.get(name, ()):
            check(unit)

    def _verify_delta(self, delta: Optional[ProtoConflictError], db_root: "DatabaseRoot") -> None:
        """Test switch :data:`_VERIFY_DELTA`: run the full validation against ``db_root`` and raise
        ``AssertionError`` unless it gives the outcome delta validation gave (R65)."""
        try:
            self._check_roots(db_root.objects)
            self._check_mutables(db_root.mutables)
            full = None
        except ProtoConflictError as e:
            full = e
        same = (full is None and delta is None) or (
            full is not None and delta is not None and full.unit == delta.unit and str(full) == str(delta))
        if not same:
            raise AssertionError(f"Delta validation gave {delta!r} (unit {getattr(delta, 'unit', None)}) where full "
                                 f"validation gives {full!r} (unit {getattr(full, 'unit', None)})")

    # -- context manager --------------------------------------------------------------------

    def __enter__(self):
        """Start the block; the transaction is the **reader** of the block's code (Task 8): an
        object read through the space's shared atom cache resolves with this transaction's
        registry inside it."""
        self._check_active()
        enter_reader(self)
        return self

    def __exit__(self, exc_type, exc, tb):
        # The reader is always cleared (finally), and a block-nesting misuse never replaces the
        # exception of the body or of the commit (review N6): it is raised only when none is.
        nested, failed = True, False
        try:
            try:
                # Check and end in one step under the transaction's lock (final review I3): of two
                # threads leaving the same block, the second finds the transaction ended (or being
                # ended) by the first, and its exit is a no-op.
                with self._lock:
                    if exc_type is None:
                        if self.is_active:
                            self.commit()
                    elif self.is_active:
                        self.abort()
            except BaseException:
                failed = True
                raise
        finally:
            try:
                nested = exit_reader(self)
            except ProtoUserError as e:
                if exc_type is None and not failed:
                    raise               # nothing else is propagating: the misuse is the error (M1)
                logger.warning("Ending the reader block of %r: %s", self, e)
        if not nested and exc_type is None:
            raise _not_nested(self)
        return False
