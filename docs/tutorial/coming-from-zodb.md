# Coming from ZODB

[Tutorial](README.md) · [Glossary](glossary.md)

This page is for readers who know ZODB, Python's object database. It maps ZODB's concepts to `proto_db`'s: what
corresponds, what differs, and what `proto_db` does not do. It is written with respect for a system that showed, for
Python, that objects can persist as objects, reachable from a root, with no mapping layer and no query language in
between. `proto_db` stands in that tradition and is not offered as a better ZODB. Where ZODB is stronger, this page
says so.

Every statement about ZODB and its companion packages (`persistent`, `transaction`, `BTrees`, ZEO, RelStorage) is
taken from their documentation or source code and carries a source mark such as [Z3]; the sources are listed at the
end. A statement marked **(not verified)** is one this page could not confirm in those sources; treat it as a
question, not a fact. Every statement about `proto_db` is about the code of this repository, and each row links the
chapter of the [complete tutorial](README.md) that teaches it.

## The short version

ZODB persists a **mutable graph of Python objects**. A class subclasses `persistent.Persistent`, its instances are
stored when they become reachable from the database root, ZODB notices which of them changed, and
`transaction.commit()` writes them [Z2, Z3]. It offers "ACID transactions with snapshot isolation", "highly
transparent persistence" and a pluggable storage architecture; its development started in 1996, and "it has been used
in production in thousands of applications for many years", notably by the Pyramid and Plone communities [Z1]. Its
maturity, production record and ecosystem are of another order than anything `proto_db` can show.

`proto_db` also persists objects reachable from roots, in your process, with no mapping layer. It differs in the
model: its records and collections are **immutable values**, a change answers a new value that you **assign back**
explicitly, a few **mutable cells** hold the things whose identity outlives their state, and **every committed version
stays readable**, with no pack. Its commit is **serializable in commit order** rather than snapshot isolation, its
conflicts are detected on what a transaction read and wrote at the level of keys and elements, and its indexes and
queries are part of the database. Those fine units apply only to a collection that is the **direct value of a root**:
a collection nested in a record, in another collection or in a cell is one unit with what holds it, so two
transactions that change different keys of a nested dictionary conflict ([chapter 5](05-concurrency.md), "One level
only"). A ZODB design that nests `BTrees` inside persistent objects maps to separate roots here. It stores a declared, language-neutral **type name** with each record, not a Python
module path.

The question this page answers is not "is it a better ZODB?" (it is not) but: what changes when the persistent
objects are values, history is never erased, and indexes belong to the data?

## Concept by concept

| ZODB | `proto_db` | Comment |
|---|---|---|
| `ZODB.DB` over a storage; `db.open()` returns a connection; `conn.root()` "Return the database root object" [Z4] | An [object space](glossary.md) over a [storage](glossary.md), with named [databases](glossary.md); each database has named [roots](glossary.md) ([chapter 1](01-first-database.md)) | A space holds several databases; a database has any number of roots instead of one root mapping. |
| Persistence by reachability: "most objects are added implicitly by being set as subobjects" of objects already in the database [Z2]; pack deletes "all object revisions that are not reachable as of the pack time" [Z4] | Everything stored is reached from a root or a named [mutable cell](glossary.md) ([chapters 1](01-first-database.md) and [3](03-modelling.md)) | The same principle. A change reaches the database differently: in ZODB you modify a persistent object; in `proto_db` you build a new value and assign it to a root or a cell. |
| Subclass `persistent.Persistent`; "you can't change your mind about whether a class is persistent" [Z2] | A [record](glossary.md) is a `DBObject` (`tr.new_object(...)`, or a subclass that declares `__type_name__`) ([chapters 1](01-first-database.md) and [2](02-values-and-collections.md)) | Records are immutable: assigning an attribute raises, and `with_(...)` answers a new record. |
| `_p_changed`: for a list or dict held by a persistent object, "you need to mark the persistent object as changed yourself" [Z2]; changing such a value "will *not* cause the containing object to be changed" [Z12] | Nothing to mark. A stored list or dict is frozen, and changing it raises ([chapter 2](02-values-and-collections.md)) | ZODB's trap is a change that is silently not saved; `proto_db`'s is a new version that is derived and never assigned, which publishes nothing ([chapter 2](02-values-and-collections.md)). |
| `PersistentList`, `PersistentMapping` [Z2] | [Immutable collections](glossary.md): `List`, `Dictionary`, `Set`, `HashDictionary`, `CountedSet` ([chapter 2](02-values-and-collections.md)) | Each change answers a new collection that shares every unchanged part with the old one ([structural sharing](glossary.md)). |
| An object whose state changes, referenced from many places | An [entity](glossary.md) in a mutable cell; records hold a [handle](glossary.md) to it, which reads the current value ([chapter 3](03-modelling.md)) | The one place where `proto_db` keeps "the current state of" something. Everything else is a value. |
| Ghosts: an object loaded "as a ghost", whose state is loaded the first time it is accessed [Z10, Z12] | A stored record is a stub until an attribute is first touched ([the concepts](../source/concepts.rst)) | The same lazy loading. A decoded record is then shared by every transaction of the process. |
| The connection cache, "a consistent partial database replica", kept current by invalidations [Z1] | One cache of decoded values per space, shared by every transaction and thread, never invalidated ([chapter 2](02-values-and-collections.md)) | A stored value never changes, so a cached one never goes stale. |
| `transaction.commit()`, `transaction.abort()`; a transaction manager with "exactly one active transaction" at any time; "each thread has its own transaction manager" [Z3] | `db.new_transaction()`, [commit](glossary.md), [abort](glossary.md), or a `with` block ([chapter 1](01-first-database.md)) | A `proto_db` [transaction](glossary.md) is an ordinary object, not tied to a thread; several can be open at once in one thread. There is no thread-bound "current transaction", and no two-phase commit with other data managers. |
| Savepoints (`transaction.savepoint()`) [Z13] | No savepoints | |
| Snapshot isolation: "we see its state as of the time the transaction began" [Z3] | The [base](glossary.md): the version a transaction reads for its whole life ([chapters 1](01-first-database.md) and [5](05-concurrency.md)) | The same view. What a commit checks differs (next rows). |
| `ConflictError`: "Two transactions tried to modify the same object at once" [Z9] | `ProtoConflictError`, raised when a [precondition](glossary.md) fails: something the transaction **read or wrote** changed since its base, at the [conflict unit](glossary.md) it touched (a record, number or string root as a whole, a key, an element, a list position, a cell, an index group, a key range, a whole collection; the full list is `UnitKind`) ([chapter 5](05-concurrency.md)) | `proto_db` checks reads as well as writes, so committed transactions are [serializable](glossary.md) in commit order. The error names the unit. |
| `Connection.readCurrent(obj)`, "used when applications want to ensure a higher level of consistency": call it when "the information read is used to write a separate object"; a stale read then raises `ReadConflictError` [Z8, Z9] | Implicit: every read is a precondition ("reading is declaring", [chapter 5](05-concurrency.md)) | What ZODB lets an application ask for, object by object, `proto_db` does for every read. The cost is the other way round: do not read what the logic does not need, or the transaction conflicts with changes to it. |
| Retrying: `transaction.manager.attempts()`, or `run(func, tries=3)`, which retries "some kind of retriable error"; `ConflictError` is a `TransientError` [Z3, Z9, Z13] | [`Database.run(fn, retries=10)`](01-first-database.md) retries on `ProtoConflictError`, with back-off, on a fresh base ([chapter 5](05-concurrency.md)) | The same discipline. `run` never retries an unknown outcome on cloud or cluster storage, because a retry could apply the work twice. |
| `_p_resolveConflict(oldState, savedState, newState)`: application code merges two states, or raises `ConflictError` [Z7]; conflict resolution "risks data integrity" [Z7] and "weakens consistency" [Z3] | No application-level merge. The operations that commute never conflict (`add` to a set or a [counted set](glossary.md), `append_last` to a list), and each committed transaction's [intentions](glossary.md) are applied to the newest version only when all its preconditions hold ([chapter 5](05-concurrency.md)) | ZODB's mechanism is more general: any class can define a merge. `proto_db` gives up that freedom so that no merge can produce a state no serial order produces. |
| `BTrees.Length`: a counter whose `_p_resolveConflict` adds the two changes (`s1 + s2 - old`) [Z15] | A `CountedSet`: concurrent additions never conflict ([chapters 2](02-values-and-collections.md) and [5](05-concurrency.md)) | Closely related ideas. A counted set counts occurrences of elements; a plain number stored in a root conflicts like any record. |
| `OOBTree`, `IOBTree` and the other BTrees: sorted mappings that "require a total ordering on keys" [Z14] | `Dictionary`, ordered by key, with key ranges; `HashDictionary` for keys with no order ([chapter 2](02-values-and-collections.md)) | Both are balanced trees. A `proto_db` dictionary is a value: a change copies only the path to the changed leaf ([path copying](glossary.md)). |
| Bucket conflict resolution: concurrent changes of different keys in one bucket merge; two changes of the same key, the same key inserted twice, the same key deleted twice, a bucket emptied, a change of a bucket's first key or of its link to the next bucket raise `BTreesConflictError`, and an interior BTree node is never merged [Z15] | Two transactions that touch different keys of a dictionary root both commit, whatever the size or shape of the tree, under three conditions: neither reads the whole collection (`len`, iteration, a scan); each records at most 1,024 fine units (keys, index groups) on the root, its writes included, or it depends on the whole collection; and each changes the dictionary that `get_root_object` returned in that same transaction and assigns the result back to the same root (a dictionary built elsewhere, or kept from an older transaction, replaces the root). Two that touch the same key conflict when the earlier commit changed it ([chapter 5](05-concurrency.md)) | In `proto_db` the outcome does not depend on how keys fall into buckets or on a concurrent split. But fine units apply only to a collection that is the direct value of a root: a collection inside a record, another collection or a cell is one unit ([chapter 5](05-concurrency.md), "One level only"). |
| Historical connections: `DB.open(at=...)` or `before=...`, "a read-only connection", given a transaction id or a datetime [Z4, Z6] | `db.history()` and `db.snapshot_at(entry)`, read-only; a transaction's `snapshot_ref` reopens its version later ([chapters 1](01-first-database.md) and [6](06-time.md)) | The same idea, opened differently: ZODB opens a historical connection directly by transaction id or time, while here a lookup by time walks `history()` ([chapter 6](06-time.md)). ZODB keeps history until a pack; here there is no pack. With the semantic model, an [as-of read](glossary.md) can also use the module list and catalog of its time, when asked (`with snapshot:` or a semantic session over the snapshot); the code that runs is the code imported today ([chapter 8](08-extensible-models.md), [semantic chapter 7](semantic-model/07-history.md)). |
| History lasts until the next pack: "limited time travel, back to the last pack time" [Z1] | Every committed version stays readable; there is no pack and no compaction ([chapter 6](06-time.md)) | A design property, paid for with a space that only grows. Data that must become unreadable needs encryption with a key held outside the database. |
| `DB.undo(id)`: a transaction "can be undone if all of the objects involved in the transaction were not modified subsequently", or if conflict resolution can merge the changes [Z4] | No undo. To revert, read the old value from a snapshot and commit it as a new version | The revert is itself a version in the history, checked like any other commit. |
| `DB.pack()`: "deleting unused object revisions", "usually an expensive operation" [Z4] | Nothing to pack | |
| `FileStorage`: one file that "behaves like a traditional transaction log"; records appended; an in-memory index of object ids, whose loss "may cause extremely slow startup" [Z5] | `FileStorage`: a directory of write-once segment files and one root file, replaced atomically on each commit; records are addressed by position, so there is no object index to rebuild ([chapter 7](07-durability-and-operations.md)) | Both are append-only. `proto_db` adds a checksum to every record; both have a verifier (ZODB's `fstest` and `fsrefs`, `proto_db.tools.verify`), but only ZODB has a repair tool, `fsrecover`: here the answer to damage is a backup ([chapter 7](07-durability-and-operations.md)). |
| ZEO, "a client-server storage for ZODB for sharing a single storage among many clients" [Z16]; RelStorage, which "stores pickles in a relational database" (PostgreSQL, MySQL, Oracle, SQLite) and lets processes on several machines share a database [Z17] | Several processes on one host share a `FileStorage` directory through an advisory file lock; several machines share a space through a [cluster](glossary.md) of peers over an object store such as S3 or GCS ([chapters 7](07-durability-and-operations.md) and [10](10-cluster.md)) | ZODB's choice of storages is wider and far more proven. The `proto_db` cluster is new and has no production history ([chapter 10](10-cluster.md)). |
| Blobs: "database-managed files" [Z1]; a storage provides them with a `blob_dir` [Z5] | No blobs: a `bytes` value is stored inside its record | Large files are better kept outside a `proto_db` space; how large a `bytes` value can be before it hurts is not measured here. |
| No query language: "ZODB has no query language other than Python", and its "primary support for search is through mapping objects called BTrees" [Z1] | [Indexes](glossary.md) belong to a collection (`EqualityIndex`, `RangeIndex`, `VectorIndex`), a [planner](glossary.md) chooses among them, `explain()` shows the [query plan](glossary.md), and queries are LINQ-style ([chapters 4](04-indexes-and-queries.md) and [9](09-vector-search.md)) | Each change of a collection updates its indexes in the same commit, so an index never disagrees with its collection, in any version. |
| Catalogs outside ZODB: `Products.ZCatalog` ("Zope's built in search engine"), `zope.catalog`, `repoze.catalog` [Z18] | No separate catalog to keep in step ([chapter 4](04-indexes-and-queries.md)) | The ZODB introduction warns that "internal search indexes can lead to lots of conflicts" [Z1]. In `proto_db` an index narrows conflicts: a lookup conflicts only with changes to the group it read ([chapter 5](05-concurrency.md)). It does not remove them, and a scan still conflicts with any change of the collection. |
| A record stores its class as `(module name, class name)` in a pickle [Z10]. Renaming a class: "leave aliases for the old name" in code [Z2]; an object whose class is gone loads as a `Broken` placeholder that "can't change" [Z11] | A record stores the type name its class declares, `__type_name__` (`"erp.Opportunity"`), never a Python module path; saving an instance of a class that declares none is refused ([chapter 3](03-modelling.md)). A rename lists the old name in `__type_aliases__` | Moving a class between modules does not touch the data. The verifier reads a record of a type the process cannot import as an opaque atom and lists it, as a probable missing import rather than damage ([chapter 7](07-durability-and-operations.md)). |
| Instance state: "the value used by `__getstate__` and `__setstate__`: a dictionary, in most cases" [Z7], pickled; migrations are scripts, "usually application dependent" [Z2] | Attributes by name, in [canonical values](glossary.md) only, in a format with a written specification ([chapter 2](02-values-and-collections.md), [the format](../source/format-spec.rst)) | Only canonical values are accepted, which is a restriction ZODB does not have. For field renames and retypes, the semantic model declares a migration that converts on read ([semantic chapter 11](semantic-model/11-migrations.md)). |
| Behaviour: the methods of the persistent class | The class's methods, plus [registry modules](glossary.md) that extend a type without rewriting its records; the database stores the module names ([chapter 8](08-extensible-models.md)) | |

## What a ZODB user will miss

- **Transparent persistence of a mutable graph**: change an attribute, commit, done. In `proto_db` every change is a new
  value that you assign back.
- **Any Python value as state.** ZODB pickles what your classes hold; `proto_db` accepts only canonical values.
- **Application-level conflict resolution** for any class, not only the built-in commutative collections.
- **Undo, savepoints, two-phase commit with other data managers**, and blobs.
- **Pack.** A ZODB database can give disk space back; a `proto_db` space only grows.
- **The storages and the ecosystem**: ZEO, RelStorage on a relational database, many years in production, Zope,
  Pyramid and Plone, and the people who know them.

## What `proto_db` tries instead

- **Values.** A stored record or collection never changes, so there is nothing to mark as changed, nothing to
  invalidate in a cache, and nothing to roll back in memory on abort ([chapter 2](02-values-and-collections.md)).
- **Serializable commits, without locks on data and without merges written by hand**: reads are checked, and writers of
  different keys of one collection both commit ([chapter 5](05-concurrency.md)).
- **Perennial history.** Every committed version is readable, as-of reads are reads, and the version chain of a record
  is its audit trail ([chapter 6](06-time.md)).
- **Indexes and queries in the database**, maintained in the same commit as the data ([chapter 4](04-indexes-and-queries.md)).
- **Stored names, not module paths**: a declared type name, and a semantic model whose catalog any program reads
  ([chapter 3](03-modelling.md), [the semantic model tutorial](semantic-model/README.md)).

## Sources

All consulted 2026-12-29.

- [Z1] ZODB documentation, "Introduction": <https://zodb.org/en/latest/introduction.html>
- [Z2] ZODB documentation, "Writing persistent objects":
  <https://zodb.org/en/latest/guide/writing-persistent-objects.html>
- [Z3] ZODB documentation, "Transactions and threading":
  <https://zodb.org/en/latest/guide/transactions-and-threading.html>
- [Z4] ZODB API reference (`DB.open`, `DB.undo`, `DB.pack`, `Connection.root`):
  <https://zodb.org/en/latest/reference/zodb.html>
- [Z5] ZODB documentation, "Storages": <https://zodb.org/en/latest/reference/storages.html>
- [Z6] ZODB, "Historical Connections":
  <https://github.com/zopefoundation/ZODB/blob/master/src/ZODB/historical_connections.rst>
- [Z7] ZODB, "Conflict Resolution":
  <https://github.com/zopefoundation/ZODB/blob/master/src/ZODB/ConflictResolution.rst>
- [Z8] ZODB source, `interfaces.py` (`readCurrent`, `checkCurrentSerialInTransaction`):
  <https://github.com/zopefoundation/ZODB/blob/master/src/ZODB/interfaces.py>
- [Z9] ZODB source, `POSException.py` (`ConflictError`, `ReadConflictError`):
  <https://github.com/zopefoundation/ZODB/blob/master/src/ZODB/POSException.py>
- [Z10] ZODB source, `serialize.py` (ghosts, the pickle format and its class description):
  <https://github.com/zopefoundation/ZODB/blob/master/src/ZODB/serialize.py>
- [Z11] ZODB source, `broken.py`: <https://github.com/zopefoundation/ZODB/blob/master/src/ZODB/broken.py>
- [Z12] `persistent` documentation, "Using persistent objects": <https://persistent.readthedocs.io/en/latest/using.html>
- [Z13] `transaction` documentation, API reference (`attempts`, `run`, `TransientError`, `savepoint`):
  <https://transaction.readthedocs.io/en/latest/api.html>
- [Z14] BTrees documentation, overview: <https://btrees.readthedocs.io/en/latest/overview.html>
- [Z15] BTrees source: the Python implementation of bucket conflict resolution, `_base.py`
  (<https://github.com/zopefoundation/BTrees/blob/master/src/BTrees/_base.py>), and `Length.py`
  (<https://github.com/zopefoundation/BTrees/blob/master/src/BTrees/Length.py>)
- [Z16] ZEO documentation: <https://zeo.readthedocs.io/en/latest/>
- [Z17] RelStorage documentation: <https://relstorage.readthedocs.io/en/latest/>
- [Z18] The catalogs' package pages: <https://pypi.org/project/Products.ZCatalog/>,
  <https://pypi.org/project/zope.catalog/>, <https://pypi.org/project/repoze.catalog/>
- The `proto_db` side: [the concurrency model](../source/concurrency-model.rst) and
  [objects across transactions](../source/objects-across-transactions.rst).

## Not verified

- Whether any ZODB storage checks, by default, objects that a transaction only read. The sources describe
  `ConflictError` as two transactions modifying the same object and `readCurrent` as the way to ask for a read to be
  checked [Z8, Z9]; this page did not confirm that nothing else is checked in every storage, so it makes no claim that
  ZODB permits write skew in a given configuration. (Write skew: two transactions each read the same data, each write
  something different, and together break a rule that each kept on its own snapshot, such as two that each check
  that a login is free and each add it under a different key. A check of writes alone does not see it, because the
  two wrote different objects.)
- That the compiled (C) implementation of BTrees resolves bucket conflicts exactly as the Python implementation read
  for this page [Z15].
- Whether undo is available in RelStorage's history-free mode; its documentation says the history-preserving mode
  "supports undo, packing, and object history preservation just like FileStorage" [Z17].
- How ZODB blobs interact with history, pack and undo.
- Any ZODB performance figure beyond its own statement that it "can commit thousands of transactions per second with
  suitable storage configuration and without conflicting changes" [Z1]. No comparison of speed or scale with
  `proto_db` is made.

Corrections from people who run ZODB are welcome.
