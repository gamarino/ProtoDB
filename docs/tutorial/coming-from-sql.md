# Coming from SQL and an ORM

[Tutorial](README.md) · [Glossary](glossary.md)

This page is for readers who know a relational database and an object-relational mapper. It maps their concepts to
`proto_db`'s: what corresponds, what differs, and what `proto_db` does not do. The examples of a relational database
are PostgreSQL, and of an ORM, SQLAlchemy. It is written with respect for both: the relational model, SQL and the
databases built on them are among the most successful ideas in computing, and `proto_db` is not offered as a
replacement for them. Where they are stronger, this page says so.

Statements about SQL databases in general are standard and carry no citation. Specific behaviour of PostgreSQL,
MariaDB or SQLAlchemy is taken from their documentation and carries a source mark such as [S1]; the sources are
listed at the end. A statement marked **(not verified)** is one this page could not confirm in those sources; treat it
as a question, not a fact. Every statement about `proto_db` is about the code of this repository, and each row links
the chapter of the [complete tutorial](README.md) that teaches it.

## The short version

A relational database keeps the **current state** of the data in tables, changes rows in place, and serves many
clients from a server process, through SQL. An ORM maps those rows to objects of your program, tracks what you
change, and writes it back as `INSERT` and `UPDATE` statements.

`proto_db` is a library: your Python process opens a directory (or memory, or a cluster) and is the database engine.
It stores **immutable records and collections**, reached from named **roots**, and a few **mutable cells** for the
things whose identity outlives their state. A change never updates anything in place: it publishes a **new version**
of the database that shares everything unchanged with the one before, and **every version stays readable**. There is
one isolation level, **serializable in commit order**; there are no locks on data (the only wait is the brief turn
each commit takes to be checked and published); and there is no SQL, but a LINQ-style query
front end and, for the semantic model, query trees.

PostgreSQL's maturity, tooling, ecosystem and scale are of another order than anything `proto_db` can show. The
question this page answers is not "is it a better PostgreSQL?" (it is not) but: what changes when the data is values,
when history is never erased, and when the database is a library inside the program that uses it?

## Concept by concept

| SQL database or ORM | `proto_db` | Comment |
|---|---|---|
| A database server with databases and schemas | An [object space](glossary.md) owns one [storage](glossary.md) and several named [databases](glossary.md) ([chapter 1](01-first-database.md)) | There is no server process: the space lives in your process. |
| A table of rows | A [root](glossary.md) that holds a collection, usually a `Dictionary` of [records](glossary.md) keyed by number ([chapters 1](01-first-database.md) and [2](02-values-and-collections.md)) | A root may also hold a single record, a list, a set or a number. Nothing makes all the elements of a collection have the same attributes. |
| A row | A record (`DBObject`): named attributes, immutable ([chapter 2](02-values-and-collections.md)) | Its attributes may hold lists, dictionaries, other records and whole collections, not only scalars. |
| A column type | The [canonical values](glossary.md): `None`, numbers, `Decimal`, strings, bytes, dates and times, `UUID`, tuples, lists, dictionaries, records, collections ([chapter 2](02-values-and-collections.md)) | Anything else is refused when the record is built, not at commit. |
| `NULL` | A missing attribute reads as `None`; `has_defined_attr` tells "absent" from "set to `None`" ([chapter 2](02-values-and-collections.md)) | The semantic model also tells an unknown value from no value ([semantic chapter 10](semantic-model/10-rules-and-reports.md)). |
| Primary key | The key of the dictionary that holds the record; for an [entity](glossary.md), the name of its [mutable cell](glossary.md) (`user:ann`) ([chapter 3](03-modelling.md)) | |
| Foreign key | A [handle](glossary.md) to a mutable cell, which always reads the entity's current value; or a key stored as a plain value ([chapter 3](03-modelling.md)) | In the plain model nothing checks that the target exists: a transaction that must not leave a dangling reference reads the target, and the read makes a concurrent removal a conflict ([chapter 5](05-concurrency.md)). The semantic model declares a [relation](glossary.md) with both ends ([semantic chapter 2](semantic-model/02-entities-and-relations.md)). |
| An ORM relationship with a back reference (`back_populates`) | A `Relation` and its [inverse](glossary.md); a [relationship](glossary.md) for an association with columns of its own ([chapter 3](03-modelling.md)) | Declared once, navigable from both ends. |
| `UPDATE ... SET` in place | `with_(...)` makes a new record, `set_at` a new collection, `set_root_object` assigns it ([chapter 2](02-values-and-collections.md)) | The old record is not overwritten; a reader that holds it keeps seeing it. A version that is derived and never assigned publishes nothing, a mistake an ORM's change tracking does not let you make. |
| `DELETE` | `remove_at`, `remove`, `remove_mutable` ([chapters 2](02-values-and-collections.md) and [5](05-concurrency.md)) | The element is gone from the new version and still present in every earlier one. There is no way to erase it from history ([chapter 6](06-time.md)). |
| `BEGIN`, `COMMIT`, `ROLLBACK` | `db.new_transaction()`, [commit](glossary.md), [abort](glossary.md); a `with` block commits, or aborts when it raises ([chapter 1](01-first-database.md)) | A [transaction](glossary.md) is an ordinary object, not tied to a thread or a connection. |
| The ORM session: identity map, unit of work, flush [S5] | No mapping layer: the records are what is stored, and a transaction records the changes as you make them ([chapters 1](01-first-database.md) and [5](05-concurrency.md)) | There is no flush and no generated SQL. Stored records are loaded lazily, on first touch of an attribute, and a decoded record is shared by every transaction of the process. |
| `expire_on_commit`: objects reload after a commit [S5] | A transaction reads its [base](glossary.md) for its whole life; to see newer commits, start a new transaction | Nothing is refreshed in place, because nothing changes in place. |
| Isolation levels set per transaction (`SET TRANSACTION`) [S1] | One level for every transaction: [serializable](glossary.md) in commit order ([chapter 5](05-concurrency.md)) | There is no setting to lower it. The deliberate way out is a read-only `Snapshot` object, opened with `db.snapshot_at`: it reads one fixed version and its reads are never checked at commit, unlike the reads of a transaction, which come from its base and are checked ([chapter 5](05-concurrency.md), "What this does not do"; [the concurrency model](../source/concurrency-model.rst)). It is not a lower isolation level: it is reading outside the transaction. |
| `READ COMMITTED`, PostgreSQL's default: each statement sees a snapshot taken when it starts [S1] | No statement-level snapshot: every read of a transaction comes from its base | Two reads in one transaction never see different results of what others committed. |
| `REPEATABLE READ`, in PostgreSQL a snapshot as of the transaction's first statement [S1]; snapshot isolation | The base, fixed when the transaction begins ([chapters 1](01-first-database.md) and [5](05-concurrency.md)) | Snapshot isolation alone permits write skew; `proto_db` adds the checks below. |
| `SERIALIZABLE`, in PostgreSQL Serializable Snapshot Isolation: non-blocking predicate locks (`SIReadLock`) that detect when a write would have changed a concurrent read [S1] | Every read records a [precondition](glossary.md) on a [conflict unit](glossary.md) (a key, an element, an index group, a key range, a whole collection); at commit each must still hold in the newest version, and the transaction's [intentions](glossary.md) are applied to that version ([chapter 5](05-concurrency.md)) | Both are optimistic and neither blocks a reader. The guarantee is checked by randomized tests that rerun committed transactions serially. No claim is made here about which of the two refuses fewer transactions on a given workload. |
| A serialization failure, SQLSTATE `40001`, and the advice to retry the whole transaction [S1] | `ProtoConflictError`, which names the unit that changed; [`Database.run`](glossary.md) retries the function with back-off, 10 times by default ([chapters 1](01-first-database.md) and [5](05-concurrency.md)) | The retry loop that a PostgreSQL application writes around a serializable transaction is built in. External effects go after `run` returns, because the function may run several times. |
| Optimistic locking in the ORM: a version column checked by `UPDATE ... WHERE version = ...`, `StaleDataError` [S6] | Not needed: every write is checked against its base, also a [blind write](glossary.md) of a value that was never read ([chapter 5](05-concurrency.md)) | A version column counts the changes of one row. Chapter 5 writes a coarser counter by hand, one per collection, and measures the retries it causes. The column is finer than that counter; the [conflict units](glossary.md) of chapter 5 are finer still (one key, one index group, one range of keys) and need no column, and no writer can forget them. |
| Row locks, `SELECT ... FOR UPDATE`, which block other writers of those rows until the transaction ends [S2] | No locks of any kind on data. Reading a key is declaring it: a concurrent change of it makes the commit conflict ([chapter 5](05-concurrency.md)) | While it works, a transaction never waits for another, and there are no deadlocks. The one wait is short and at commit: the commits of one space are checked and published one at a time, under the storage's root lock (between processes, an operating-system lock on `space.lock`, [chapter 1](01-first-database.md)). The price is redone work on a hot unit, and no fairness between retrying writers. |
| Advisory locks, for work outside the database [S2] | A lock cell: a mutable cell with an owner and an expiry ([the concurrency tutorial](../source/tutorials/concurrency.rst), "Lock cells") | A convention built from ordinary cells, not an engine feature. |
| `CREATE INDEX` on a table | `collection.add_index(EqualityIndex(...))`, `RangeIndex`, `VectorIndex`: an [index](glossary.md) is part of the collection, and each change of the collection updates it in the same step ([chapters 4](04-indexes-and-queries.md) and [9](09-vector-search.md)) | Every version of a collection has its own consistent index, so an [as-of read](glossary.md) uses the indexes of that time. |
| `EXPLAIN`: the plan the planner chose and its estimated cost [S3] | `explain()`: the [query plan](glossary.md) as a dictionary, with the index read and the [planner](glossary.md)'s estimate of rows and cost ([chapter 4](04-indexes-and-queries.md)) | The plan also decides which conflict units a query declares ([chapter 5](05-concurrency.md)). This page shows no equivalent of `EXPLAIN ANALYZE`. |
| `UNIQUE` constraint | `EqualityIndex(..., unique=True)`: a [unique index](glossary.md) ([chapter 5](05-concurrency.md)) | A duplicate in one transaction is refused at once (`ProtoValidationError`); a duplicate written by a concurrent transaction is a conflict, even when neither read first, and its retry is refused. The semantic model has no uniqueness rule on an entity's field ([semantic 1a](semantic-model/01a-your-first-model.md#what-this-does-not-do)). |
| `NOT NULL`, `CHECK`, domain constraints | Nothing for plain records. The [semantic model](glossary.md) declares required fields, enumerations and rules, checked at commit ([chapter 3](03-modelling.md), [semantic chapters 4](semantic-model/04-validation-and-intents.md) and [10](semantic-model/10-rules-and-reports.md)) | |
| DDL and the information schema | No schema for plain records. A [registry module](glossary.md) of the semantic model, installed into the database, writes its description, the [catalog](glossary.md), where any program reads it ([chapter 3](03-modelling.md), [semantic chapter 1](semantic-model/01-declaring-a-model.md)) | The catalog also carries each element's meaning and unit, which an information schema does not. |
| Schema migrations (`ALTER TABLE`, a migration tool such as Alembic) | Adding: a new module, audited against the stored data before it takes effect ([semantic chapter 6](semantic-model/06-schema-evolution.md)). Renaming or retyping: a declared migration, converted on read, with an optional idempotent backfill ([semantic chapter 11](semantic-model/11-migrations.md)) | No stored record is rewritten by a rename. A structural change a module cannot make in place is refused at installation. A renamed record type keeps loading through `__type_aliases__`. |
| Stored procedures and functions | Behaviour lives in registry modules imported by each process; the database stores the module names, not the code ([chapter 8](08-extensible-models.md)) | There is no code execution inside the database. |
| Generated columns, materialized views kept by triggers | A [computed attribute](glossary.md); a [maintained aggregate](glossary.md), updated in the same transaction as each change of its relation ([chapter 3](03-modelling.md), [semantic chapter 3](semantic-model/03-computed-and-aggregates.md)) | |
| Triggers that fill an audit table | The [version chain](glossary.md) of a record (`previous`) and the database's [history](glossary.md) ([chapters 3](03-modelling.md) and [6](06-time.md)); who made a change, through `attribution=` on a transaction and the semantic model's statements ([semantic chapter 9](semantic-model/09-statements-and-attribution.md)) | Who changed a record is known only if something stores it: a field of the record, or the attribution. |
| Temporal tables (SQL:2011 system versioning, `FOR SYSTEM_TIME AS OF` [S4]) | Every committed version is readable: `history()` and `snapshot_at` ([chapter 6](06-time.md)); valid time ("in force from a date") in the semantic model's `valid_at` ([semantic chapter 13a](semantic-model/13a-identity-and-valid-time.md)) | MariaDB can prune system-versioned history with `DELETE HISTORY` [S4]; `proto_db` never drops a version. Whether PostgreSQL's core offers system-versioned tables is **(not verified)** here. |
| `LIMIT ... OFFSET` pages, or a cursor held open on the server | A [pager](glossary.md) bound to one version, resumable from a token by another request ([chapters 4](04-indexes-and-queries.md) and [6](06-time.md)) | No row repeats or is skipped while others commit, and nothing is held open. |
| SQL | No SQL. A LINQ-style front end in Python (`from_collection(...).where(...).order_by(...)`, `group_by`, `join`, `select`) ([chapter 4](04-indexes-and-queries.md), [the queries tutorial](queries/02-aggregates-and-joins.md)); JSON query trees over the semantic model ([semantic chapters 2](semantic-model/02-entities-and-relations.md) and [2a](semantic-model/02a-query-reference.md)) | Queries are Python objects in the program, not text sent to a server. A query tree is JSON, so another program or an agent can send it. |
| Many clients over the network, users, roles, `GRANT` | A library in your process. Several processes on one host share a directory through an advisory file lock; several machines, through a [cluster](glossary.md) ([chapters 1](01-first-database.md), [7](07-durability-and-operations.md) and [10](10-cluster.md)) | No wire protocol, no client drivers for other languages, and no access control: who may read what is the application's decision ([objects across transactions](../source/objects-across-transactions.rst), "No access policy"). In a cluster the nodes talk over plain TCP, with no authentication or encryption ([chapter 10](10-cluster.md)). |
| `synchronous_commit`, fsync settings | [Durability modes](glossary.md) of `FileStorage`: `fsync` (default), `flush`, `none` ([chapter 7](07-durability-and-operations.md)) | |
| Write-ahead log, crash recovery, point-in-time recovery | No log to replay: a commit is published by atomically replacing one root file, and a crash leaves the last published commit ([chapter 7](07-durability-and-operations.md)) | Point-in-time reads need no recovery: the past versions are in the space. |
| Backups (`pg_dump`, base backups) | A copy of the closed space directory, checked with `proto_db.tools.verify` ([chapter 7](07-durability-and-operations.md)) | No backup tool beyond the copy and the verifier. |
| Streaming replication, read replicas | A cluster: commits ordered by agreement among voting nodes and durable on a majority; a [local read](glossary.md) may lag, a [linearizable read](glossary.md) pays a commit ([chapter 10](10-cluster.md)). The nodes share an object store (S3 or Google Cloud Storage), written off the commit path | The cluster is new and has no production history. |

## What a SQL or ORM user will miss

- **SQL itself**, and everything that speaks it: reporting and BI tools, notebooks, `psql`, drivers for every
  language, and people who already know it. `proto_db` is read and written from Python, and from Smalltalk by
  protoBaseST, which reads and writes the spaces of `2.0.0rc6` but not the writes of the semantic model ([chapter
  7](07-durability-and-operations.md)).
- **Declarative integrity in the plain model**: foreign keys and `CHECK` constraints that the server enforces
  whatever the client does. In `proto_db` they come with the semantic model, which checks the writes made through
  it, not a raw write of a stored record ([semantic chapter
  4](semantic-model/04-validation-and-intents.md#what-is-not-checked)), or from the application.
- **Access control**: users, roles, grants, row-level security.
- **Deleting data for good.** A right-to-erasure request needs another mechanism, such as encryption with a key held
  outside the database ([chapter 6](06-time.md)).
- **A mature optimizer** with table statistics, many join algorithms and decades of tuning; online DDL; monitoring,
  administration and backup tools; and the scale, production record and ecosystem of PostgreSQL. `proto_db` makes no
  claim of comparable scale.
- **Pessimistic locking**, when a workload really needs writers to queue rather than retry: one hot unit written by
  many transactions commits one per attempt ([chapter 5](05-concurrency.md), "What this does not do").
- **Space that is reclaimed.** A `proto_db` space only grows; there is no compaction ([chapter
  2](02-values-and-collections.md)).

## What `proto_db` tries instead

- **Values.** A stored record or collection never changes, so a reader holds a consistent value without a lock, and a
  decoded record is shared by every transaction and thread without invalidation ([chapter 2](02-values-and-collections.md)).
- **History as a property, not a feature to add.** Every committed version is readable; "as of last Tuesday" is a read,
  and the version chain of a record is its audit trail ([chapter 6](06-time.md)).
- **One isolation level, the strict one, without locks on data**, with conflict units fine enough that writers of different
  keys of one collection both commit, and a conflict that names what changed ([chapter 5](05-concurrency.md)).
- **Indexes that cannot drift**, because they are part of the collection version they index ([chapter 4](04-indexes-and-queries.md)).
- **A model stored with the data**: the semantic model's catalog, with meanings, relations in both directions and
  rules, readable by any program or agent ([the semantic model tutorial](semantic-model/README.md)). If your facts
  stay in a relational system of record, [semantic chapter 14a](semantic-model/14a-a-legacy-system-of-record.md)
  shows what a model over a synced copy keeps and what it loses.

## Sources

All consulted 2026-12-29.

- [S1] PostgreSQL documentation, "Transaction Isolation":
  <https://www.postgresql.org/docs/current/transaction-iso.html>
- [S2] PostgreSQL documentation, "Explicit Locking" (row-level locks, deadlocks, advisory locks):
  <https://www.postgresql.org/docs/current/explicit-locking.html>
- [S3] PostgreSQL documentation, "EXPLAIN": <https://www.postgresql.org/docs/current/sql-explain.html>
- [S4] MariaDB documentation, "System-Versioned Tables" (SQL:2011, `FOR SYSTEM_TIME`, `DELETE HISTORY`):
  <https://mariadb.com/kb/en/system-versioned-tables/>
- [S5] SQLAlchemy 2.0 documentation, "Session Basics" (identity map, unit of work, flush, `expire_on_commit`):
  <https://docs.sqlalchemy.org/en/20/orm/session_basics.html>
- [S6] SQLAlchemy 2.0 documentation, "Configuring a Version Counter":
  <https://docs.sqlalchemy.org/en/20/orm/versioning.html>
- The `proto_db` side: [the concurrency model](../source/concurrency-model.rst),
  [objects across transactions](../source/objects-across-transactions.rst) and [the decisions](../decisions.md).

## Not verified

- Whether PostgreSQL's core offers SQL:2011 system-versioned tables. This page relied on MariaDB's documentation for
  the standard feature and did not check PostgreSQL's.
- How the number of transactions refused by PostgreSQL's Serializable Snapshot Isolation compares with `proto_db`'s on
  any workload: no such measurement was made.

Corrections from people who run these systems are welcome.
