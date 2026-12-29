# Glossary of the complete tutorial

[Tutorial](README.md) · the ideas: [chapter 0](00-the-ideas.md) · the semantic model's own terms:
[its glossary](semantic-model/glossary.md)

Every term the [complete tutorial](README.md) teaches, with a plain definition, the chapter that teaches it
(`Taught in`), and the nearest idea of a relational database or an ORM. That last column is a help, not an
equivalence: where the likeness stops, the chapter says so. A chapter links a term here where it first uses it.

The table is in alphabetical order; to read the terms in the order the tutorial teaches them, follow the
`Taught in` column. `tests/docs/test_tutorial_glossary.py` fails when a chapter uses a term before the chapter that
teaches it, so a reader who follows the chapters in order never meets one of these terms before its
explanation. The guard checks only the terms of this table; a name in code (a class, a method, an argument) is
explained in the chapter where it is first used. A term with variants lists them after a slash.

| Term | Plain definition | Taught in | Nearest SQL or ORM idea |
| --- | --- | --- | --- |
| abort | To end a transaction and drop its changes: nothing it wrote is published. A transaction that only read is ended this way. | 1 | `ROLLBACK` |
| acceptor log | The small file in which a cluster voter records, forced to disk, every promise and acceptance before it answers. | 10 | no analogue: the nearest is a consensus group's vote log |
| advisory lock | A lock of the operating system that only the programs asking for it respect, released by the system when the process that holds it ends; it orders the commits of several processes on one space. | 7 | `flock`, or PostgreSQL's advisory locks |
| as-of read | Reading the database, or one record, as it was at an earlier version. | 6 | a temporal query (`FOR SYSTEM_TIME AS OF`, SQL:2011), where a database offers one |
| attribution | Who a commit says made it (an agent, on whose behalf, which activity), declared by the writer and kept with that version only; the database does not check it. | 6 | an audit column such as `modified_by`, filled by the application |
| barrier commit | A small commit run before a read so that the reading node learns every commit acknowledged before it; it stays in the history. | 10 | no analogue: the nearest is waiting for a replica to catch up |
| base | The committed version a transaction reads, fixed when the transaction begins; whatever others commit later, it reads only this. | 1 | the snapshot of snapshot isolation |
| blind write | A write of a root or a cell that the transaction did not read first. It is still checked: the commit refuses it if the value changed since the base. | 5 | an `UPDATE` that does not look at the old value ("the last writer wins") |
| C3 | The rule that orders a record's parents, and theirs, into the one list an attribute is searched in: each record before its parents, the parents in the order each record lists them. When no such order exists the lookup is refused. | 8 | Python's method resolution order (MRO) |
| canonical value | A kind of value a record may hold: `None`, booleans, numbers, `Decimal`, strings, bytes, dates and times, `UUID`, tuples, lists, dictionaries, records and collections. Anything else is refused when the record is built. | 2 | a column type |
| catalog | The stored description of a semantic model, written into the database when its module is installed; any program reads it. | 3 | the information schema, with the meaning of each column |
| checksum | A short fingerprint stored with each record, so that a damaged record is found when it is read. | 7 | a page checksum |
| cluster | Several machines running one space together, so that it survives the loss of some of them. | 10 | a replicated database cluster |
| commit | To end a transaction by publishing its changes as a new version, after checking that what it relied on still holds. | 1 | `COMMIT` |
| computed attribute | An attribute of the semantic model whose value is an expression over the entity's other attributes, worked out when it is read. | 3 | a generated column |
| conflict | The refusal of a commit because another commit changed something the transaction relied on; the work is redone on a new base. | 1 | a serialization failure |
| conflict unit | The part of the state one operation depends on (a root, a key, an element, a cell, an index group, a key range, a whole collection). A commit is refused when an earlier commit, made after its base, changed a unit it depends on; additions to a set or a counted set and appends to a list take no unit, and never conflict. | 5 | lock granularity: row, page or table |
| coordinator | The part of a cluster that agrees, among its voting nodes, on one order of commits. | 10 | the consensus layer of a replicated database |
| counted set | A collection that counts how many times each element was added; concurrent additions never conflict. | 2 | a `GROUP BY ... COUNT(*)` kept as a value |
| data replica / data replicas | For a cluster commit, the members after the committer in the sorted list of ids that also store its records, so that one more disk than the cluster may lose holds them. | 10 | a synchronous standby |
| database | A named set of roots inside an object space. | 1 | a database, or a schema |
| durability mode | How far a file storage goes to make a returned commit survive a crash (forcing it to the disk, or leaving that to the operating system). | 7 | `synchronous_commit`: `flush` is close to `synchronous_commit = off` (a power loss loses the last commits); `none` is closer to `fsync = off` |
| embedding | A list of numbers that stands for the meaning of a text or an image, computed by a model outside the database; similar things have near embeddings. | 9 | no analogue: a column of floats |
| entity | A thing whose identity outlives its facts: when it changes, everything that refers to it sees the change. Kept in a mutable cell. | 3 | a row with a primary key that other rows reference |
| epoch | The counter in a space's root record, raised by one each time a root is published; not the version of a database, which counts that database's commits. | 7 | a log sequence number, loosely |
| equality index | An index that answers equality conditions (`==`, `in`) on one attribute. | 4 | a hash index |
| fencing | Keeping a node that lost its authority from committing: a commit sent under an older term is refused by every voter that promised a newer one, whatever the old owner still believes. | 10 | fencing tokens |
| format version | The number a space's root record carries, which says which rules its readers and writers must follow. | 7 | the on-disk format version of a database |
| full scan | A read of every element of a collection, used when no index is cheaper. | 4 | a sequential scan |
| handle | The small reference to a mutable cell that a record holds; it always reads the cell's current value. | 3 | a foreign key |
| history | The list of a database's versions, newest first; every one stays readable. | 1 | a system-versioned temporal table, but for every root and never purged |
| hot unit | A conflict unit that many transactions change at once: one of them commits per attempt and the others redo their work. | 5 | a hot row, contended by many writers |
| immutable collection | A dictionary, list, set or other collection whose every change answers a new collection and leaves the old one as it was. | 2 | no analogue: a table is changed in place |
| index | A structure kept inside a collection that finds elements by an attribute without reading them all; every change of the collection keeps it current. | 4 | an index |
| index group | The elements that share one key of an equality index (all the proposals of an index by stage); a lookup reads one group. | 4 | the rows an index entry points to |
| intention | What an operation of a transaction wants to change ("key 5 becomes this record"), recorded as data and applied, at commit, to the newest version. | 5 | the write of a transaction's write set |
| inverse | The other end of a relation, read from the other entity: a deal has an `owner`, and the user has `opportunities`. | 3 | an ORM's back reference |
| learner / learners | A cluster member that is not a voter: it reads and commits, but its answers never count in a majority. | 10 | a read replica that can also write |
| lease | A time-limited grant by which one node of a cluster may act as the owner of the commit order; it only decides who may try, never what is safe. | 10 | a leader lease, but one that serves no reads: closer to Raft's leader stickiness |
| linearizable read | A read that sees every commit acknowledged before it started, at the price of a round of agreement. | 10 | a read from a primary with synchronous replication and no failover in between |
| liveness | That a system keeps making progress; in a cluster, timers serve liveness only, never safety (never doing something wrong). | 10 | no analogue: availability |
| load order | The order in which a database's installed modules apply, computed from their names and dependencies: the modules are placed one at a time, each time the one whose name sorts first among those whose dependencies are all placed; the order of installation plays no part. | 8 | the dependency order of an ORM's installed applications |
| local read | A read of a node's newest committed version, which may lag behind commits made elsewhere. | 10 | a read from a replica |
| maintained aggregate | A sum or count over a relation that the database stores and updates in the same transaction as every change of the relation. | 3 | a materialized view kept current by triggers |
| majority | More than half of a cluster's voters (two of three). Any two majorities share a voter, which is what lets a later decision see an earlier one. | 10 | a quorum |
| metric | How a vector index measures closeness: cosine (direction), l2 (straight-line distance) or ip (inner product). | 9 | a pgvector distance operator |
| mutable cell / cell | A named place whose value a commit replaces; the one place where `proto_db` keeps "the current state of" something. | 3 | a row updated in place |
| nearest neighbour | The elements whose embedding is closest to a given one. | 9 | `ORDER BY embedding <-> q LIMIT k` with pgvector |
| object space | The object that owns one storage and the databases in it. | 1 | a database server |
| object store | A cloud storage of files shared by every node of a cluster (S3, Google Cloud Storage), where each node later writes its data and the newest committed version. | 10 | the shared storage of a cloud database |
| pager | A reader of a long, ordered result page by page, bound to one version, so that no page repeats or skips a row. | 4 | a cursor over a snapshot |
| parent | A record that another record lists, in order, as a place to find the attributes it does not hold itself. | 8 | no analogue: the nearest is table inheritance |
| path copying | Copying, on a change, only the nodes on the path from the changed element to the top of the collection's tree, and sharing every other node. | 2 | no analogue |
| persister | The background thread of a cluster node that writes committed data and the newest committed version to the object store, off the commit path. | 10 | a WAL archiver |
| planner | The part of the database that chooses how to answer a query: which index to read, which conditions to keep as filters. | 4 | the query optimizer |
| precondition | What an operation saw of its base, which must still hold at commit ("key 5 still holds the record I read"). | 5 | a row of the read set that serializable isolation checks |
| query plan | The steps chosen to answer a query, from the index or scan up; `explain()` shows it. | 4 | the output of `EXPLAIN` |
| range index | An index that also answers order conditions (`<`, `>=`, `between`) and yields its elements in key order. | 4 | a B-tree index |
| recall | The share of the true nearest neighbours an approximate vector search finds. | 9 | no analogue: SQL answers exactly |
| record | An immutable object with named attributes (`DBObject`); a change answers a new record. | 1 | a row, but never updated in place |
| registry module | A Python module installed into a database, whose declarations the database keeps and every reader composes. | 3 | an ORM's model module, but stored in the database |
| registry name | The name of a kind, such as erp.Opportunity, under which modules add definitions; a record lists it as a parent to find them. | 8 | an Odoo model name (_name / _inherit) |
| relation | A declared link between two kinds of entity, navigable from both ends. | 3 | a foreign key with its back reference |
| relationship | A relation that carries facts of its own, such as a user's role in a group. | 3 | an association table with extra columns |
| residual filter | A condition the query plan checks on each element after reading it, because no index answered it. | 4 | a filter step of a plan |
| root | A name bound to a stored value in a database; everything stored is reached from a root. | 1 | a table, loosely: an entry point to the data |
| root record | The small file `space.root` of a file storage, replaced as a whole by each commit: the format version, where the newest version starts, and the epoch. | 7 | the control file (`pg_control`) |
| runtime registry | What a database's installed modules compose into: the extensions that every record of a type finds after its own attributes and its parents. | 8 | no analogue: the nearest is a mixin added to every model class |
| segment | A file of a space to which only the process that created it appends records, each with its checksum; no byte of it is ever rewritten. | 7 | a WAL segment file, but holding the data itself |
| semantic model | A description of the business (its entities, their attributes, relations and rules) that the database stores and checks. | 3 | a schema with its documentation and constraints |
| serializable | The guarantee that committed transactions have the effect of running one after the other, in commit order. | 5 | the `SERIALIZABLE` isolation level |
| snapshot | A read-only view of one committed version of a database. | 1 | a read-only transaction |
| snapshot reference | The small value that names the version a transaction started on, and reopens it later. | 6 | an exported snapshot (`pg_export_snapshot()`), but one that outlives every transaction |
| storage | Where a space keeps its versions: memory, or a directory of files. | 1 | a storage engine |
| structural sharing | The reuse, by a new version of a collection, of every part that did not change. | 2 | no analogue |
| term | A number a cluster member asks the voters to promise; holding a majority of promises makes it the owner of the commit order until a higher term is promised. | 10 | a leader's term in Raft, a ballot in Paxos |
| transaction | A snapshot of one database plus the changes it wants to make, which a commit publishes or an abort drops. | 1 | a transaction |
| transaction function | A function of one transaction, handed to `Database.run`, which may run it several times. | 1 | a retry loop around a transaction |
| transaction time | When the database learned a fact: the time of the commit that stored it. Every version keeps it. | 6 | the system time of a system-versioned table |
| unique index | An equality index that refuses two elements with the same key, also between concurrent transactions. | 5 | a unique constraint |
| unknown outcome | The end of a cluster commit whose root left the node but whose acknowledgement by a majority was not seen in time: it may or may not take effect, and is never retried automatically (`ProtoOutcomeUnknownError`). | 10 | a commit whose acknowledgement was lost in transit |
| valid time | When a fact was true in the world, which can differ from when it was entered; the database does not keep it for you. | 6 | the application time period of SQL:2011 |
| vector index | An index that finds the nearest neighbours of an embedding. | 9 | a vector index of an extension such as pgvector |
| version | What a commit publishes: the whole database at one moment, sharing what did not change with the version before. | 1 | no analogue: a committed state that stays readable |
| version chain | The versions of one record, each pointing at the one it replaced. | 3 | a history table |
| voter | A member of a cluster whose promises and acceptances count; a fixed, odd set (three by default). | 10 | a member of a consensus group |
| write permission | A short grant, handed out in turn by the owner of the current term, that lets one node run one commit round of its own transactions. | 10 | no analogue: the nearest is holding a lock for one commit |
