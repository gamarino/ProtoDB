# proto_db

[![PyPI version](https://img.shields.io/pypi/v/proto_db.svg)](https://pypi.org/project/proto_db/)
[![Python Version](https://img.shields.io/pypi/pyversions/proto_db.svg)](https://pypi.org/project/proto_db/)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![Project Status](https://img.shields.io/badge/status-release_candidate_(2.0.0rc7)-orange.svg)](#status)

`proto_db` is an embedded, transactional, object-oriented database for Python. It stores immutable,
persistent collections with secondary indexes, runs queries through an index-aware planner, and
commits serializable transactions whose conflicts are as narrow as a dictionary key, a set element or a
cell, all in-process, without a separate server.

On top of the database sits a **semantic layer**: a model of the business (entities, relationships, rules, and the
definitions of terms such as "booked sales") stored in the database itself, enforced on every semantic write, and
read the same way by programs, reports and AI agents. The model evolves by ordinary commits that say who changed it
and why, and every earlier version of the data and of the model stays readable. A fact can state the period in which
it held in the world, so the database tells a correction from a change; a new type or definition can be added as
data, without code; and an MCP server lets an agent read the model, check its queries against it and propose
changes that a person accepts. The database stands on its own; the semantic layer is what the project is for.

### Five minutes: one definition, every consumer

`proto_db` is model-first: it aims to **derive the data from the ontology**, so the semantic model is the schema
of record and governs the facts stored as its instances. Here a business definition lives in the model, once: which
deals are *booked*. A program's query, a report and an AI agent's checked query all name `booked`; none restates its
condition. Then finance changes the definition, once, by an ordinary commit that carries its author and its reason,
and every consumer follows. It needs 2.0.0rc6 or later:

```bash
pip install --pre "proto_db>=2.0.0rc6"
```

```python
import pathlib, sys, tempfile
from proto_db import MemoryStorage, ObjectSpace
from proto_db.agent import operations
from proto_db.semantic import semantic

home = tempfile.mkdtemp()        # the model module: in a project, a file beside your code
pathlib.Path(home, "sales_model.py").write_text('''
from decimal import Decimal
from proto_db import DBObject
from proto_db.registry import module
from proto_db.semantic import Enum, Field
module("sales_model")
class Deal(DBObject):
    __type_name__ = "sales.Deal"
    __meaning__ = "A possible sale"
    title = Field(str, required=True)
    amount = Field(Decimal, required=True)
    stage = Field(Enum("open", "won", "lost"), default="open")
''')
sys.path.insert(0, home)
db = ObjectSpace(MemoryStorage()).new_database("sales")
db.run(lambda tr: tr.install_module("sales_model"))

def load(tr):                    # three deals, and ONE definition of "booked", stated in the model
    s = semantic(tr)
    for title, amount, stage in (("A", 100, "won"), ("B", 250, "open"), ("C", 40, "lost")):
        s.create("sales.Deal", title=title, amount=amount, stage=stage)
    booked = s.propose("defined_concept", "sales.Deal.booked", ["!=", ["attr", "stage"], ["const", "lost"]])
    return s.accept(booked, reason="sales: a deal counts unless it is lost")
definition = db.run(load, attribution={"agent": "carla"})

BOOKED = {"from": ["extent", "sales.Deal"], "where": ["attr", "booked"]}
LISTING = {**BOOKED, "select": ["title"], "order_by": [[["attr", "title"], "asc"]]}
def consumers():                 # none restates the condition: each one names "booked"
    tr = db.new_transaction()
    total = semantic(tr).query({**BOOKED, "aggregate": ["sum", ["attr", "amount"]]})["rows"][0]["sum"]
    report = [row["title"] for row in semantic(tr).query(LISTING)["rows"]]
    tr.abort()
    agent = operations.query(db, {**BOOKED, "aggregate": ["count"]}, checked=True)  # an AI agent's tool call
    print(f"program: {total} | report: {report} | agent: {agent['rows']} ({agent['trust']['basis']})")

consumers()
db.run(lambda tr: semantic(tr).replace(definition, ["==", ["attr", "stage"], ["const", "won"]],
                                       reason="finance: only a won deal counts"), attribution={"agent": "dana"})
consumers()                      # one ordinary commit changed the definition; every consumer follows
```

Output:

```text
program: 350 | report: ['A', 'B'] | agent: [{'count': 2}] (checked)
program: 100 | report: ['A'] | agent: [{'count': 1}] (checked)
```

No consumer was edited, redeployed or told. `operations.query` is what the agent interface's `query` tool runs,
and its answer says it was `checked`: the model's diagnostics ran on the query before it answered. The change is a
statement, not an edit: the previous definition, who replaced it and why stay in the database, and a report pinned
to the earlier version still gives the earlier figure.
[Chapter 0](docs/tutorial/semantic-model/00-why-a-model.md) of the semantic model tutorial states the problem this
solves, and what the model is and is not authoritative for;
[chapter 14](docs/tutorial/semantic-model/14-one-truth-many-consumers.md) runs the same experiment on a full ERP, with
verified queries, audits, commit reports and the history of the change.

Keeping a separate ontology over a legacy system of record is possible and may be used
([14a](docs/tutorial/semantic-model/14a-a-legacy-system-of-record.md) works it through, with what a sync keeps and
what it loses), but it is not the main goal, nor the only way to evaluate `proto_db`.

### Try it: ask the demonstration database from a chat client

The demonstration database holds two companies, a price that was corrected and then changed, and a definition of
"booked sales" that two people changed with their reasons. It is served read-only over Streamable HTTP, at
`http://localhost:8000/mcp`. Build and serve it with one command, from a checkout:

```bash
pip install -e ".[agent-http]"
python examples/demo/build_demo.py --out demo --serve --port 8000
```

or in a container (the space is built into the image, and served by a non-root user that cannot write it):

```bash
docker build -t proto-db-demo .
docker run --rm --read-only -p 8000:8000 proto-db-demo
```

Point an MCP client at the URL. With no key it reads as `public-reader`, which sees one company only. An analyst's
key (`demo/keys.json`, in the container `/srv/demo/keys.json`) is sent as `Authorization: Bearer <key>`. The ten
questions to ask, with their expected answers, are in [docs/demo/questions.md](docs/demo/questions.md);
[chapter 16a](docs/tutorial/semantic-model/16a-serving-an-agent-over-http.md) explains the server.

### Status

`2.0.0rc7` is the published release candidate of the 2.0 rebuild (design:
`docs/superpowers/specs/2026-11-01-protodb-v2-design.md`, decisions: `docs/decisions.md`). It brings the
**semantic layer** onto the **precondition concurrency model** of 2.0.0rc5 (decision D73,
`docs/source/concurrency-model.rst`): the evolving semantic model, relationships with identity, valid time and
lineage, new types as data, and the agent interface (see [An evolving semantic model](#an-evolving-semantic-model)).
2.0.0rc7 makes it an **agent-ready system of record**: scopes and principals, refusals an agent can act on, a
read-only HTTP server, dry runs, intents agents may apply, and an impact report on every proposal; the CHANGELOG
lists every change. A space that uses one of these features is written with format 9 (feature `agent_ready`) and
cannot be opened by 2.0.0rc6 or earlier, which refuse it with `ProtoNotSupportedError`; a space that uses none of
them is written as 2.0.0rc6 writes it. Cluster nodes of protocols 17 and 18 do not exchange messages.
`FileStorage(path)` no longer creates a space: pass `create=True` to start one. A checkout after a release reports a
`.dev0` version of the next one, so it never claims to be a published release. The 0.1 implementation has been
removed; the API below is the 2.0 API. Everything this page lists is implemented and covered by the test suite, which
runs on CPython 3.14t (free-threaded) and with the GIL.

`proto_db` has no production installations yet. The stored format and the API may still change before 2.0.0, and
the decisions most likely to be revisited (relationship identity, valid time and lineage) are opt-in, so a model
that does not declare them is not affected. The cluster is new: it is documented, tested and measured in this
repository and has no production history. Open defects are listed where they apply (see the cluster item under
Features). The performance suite has run (results by workload in `docs/source/performance.rst`), at a commit before
the precondition model: none of its figures measures the precondition model's commit path, and they are to be
re-measured before 2.0.0.

### A note on names

The product is named after its import. The repository has its own name, and the sibling
Smalltalk project keeps its name too:

| | Name |
|---|---|
| The product (the library, the database) and its documentation | **`proto_db`** — `pip install proto_db`, `import proto_db` |
| The repository | **protoBase** — `github.com/gamarino/ProtoDB` |
| The Smalltalk sibling project | **protoBaseST** |

Earlier documentation called the product *ProtoDB* or *ProtoBase*; both are the same
product, now named `proto_db` everywhere so that the name matches the import. The old
spelling survives in `ProtoBaseException`, a deprecated alias of `ProtoDBError` (the base
of the exception hierarchy) that is removed in 2.1.

## Tutorials

There are three tutorials, all on the same small ERP (users, groups, persons, opportunities and quotes): the
database tutorial, the queries tutorial that goes deep on querying, and the semantic model tutorial. Every code
block runs in the test suite, and every output shown is the one it printed.

- **[The database tutorial](#the-database-tutorial)**: how to store, query and operate data with `proto_db`, from a
  first database to a cluster. Start here if you are new to `proto_db`.
- **[The semantic model tutorial](#the-semantic-model-tutorial-the-ontology)**: the ontology. How to declare a
  model that the database stores and checks, make it the source of truth for code, reports and AI agents, and
  evolve it. Start here if you came for the model.

### The database tutorial

[Index](docs/tutorial/README.md). Written for someone new to the subject: each chapter starts from a problem in the
running ERP, says the idea in plain words before naming it, works a simple, a realistic and an edge example, asks
the database, shows the copy that drifts, and ends with exercises (whose solutions run) and with what it does not
do. Each chapter is also a self-checking script in `examples/tutorial/`. The [glossary](docs/tutorial/glossary.md)
gives every term the chapter that teaches it; [coming from SQL](docs/tutorial/coming-from-sql.md) and
[coming from ZODB](docs/tutorial/coming-from-zodb.md) map other systems' concepts to `proto_db`'s.

0. [The ideas, before the code](docs/tutorial/00-the-ideas.md): the eight ideas the tutorial makes run.
1. [Install and first database](docs/tutorial/01-first-database.md): memory and file storage, and the life of a
   transaction.
2. [Objects and immutable collections](docs/tutorial/02-values-and-collections.md): records and the collections,
   with structural sharing measured on disk.
3. [Modelling](docs/tutorial/03-modelling.md): values against entities, versions, and an introduction to the
   semantic model.
4. [Indexes and queries](docs/tutorial/04-indexes-and-queries.md): indexes, the planner, `explain()`, LINQ
   queries and a stable pager.
5. [Concurrency: preconditions and intentions](docs/tutorial/05-concurrency.md): whole-root locking and where it
   fails, what a transaction records, the conflict units, and `Database.run` retries.
6. [Time](docs/tutorial/06-time.md): as-of reads, an audit without an audit table, stable pages while others
   write.
7. [Durability and operations](docs/tutorial/07-durability-and-operations.md): how a commit is published,
   durability modes, a process killed mid-commit, `verify`, backup, and the storage format.
8. [Extensible models](docs/tutorial/08-extensible-models.md): parents, registry modules, `_super`, an explicit
   reload, and as-of reads with the module list of their time, when asked.
9. [Vector search](docs/tutorial/09-vector-search.md): nearest neighbours, alone and with ordinary conditions.
10. [Cluster](docs/tutorial/10-cluster.md): why machines agree instead of locking the storage, the coordinator,
    local reads that may lag, linearizable reads.
11. [Where to go next](docs/tutorial/11-where-next.md): the topic tutorials, the reference and the design guide.

Going deeper on querying: [the queries tutorial](docs/tutorial/queries/README.md), covering
[building queries](docs/tutorial/queries/01-building-queries.md),
[aggregates and joins](docs/tutorial/queries/02-aggregates-and-joins.md),
[indexes and the planner](docs/tutorial/queries/03-indexes-and-the-planner.md),
[pagination](docs/tutorial/queries/04-pagination.md),
[range, vector and custom indexes](docs/tutorial/queries/05-range-vector-and-custom-indexes.md),
[queries under concurrency](docs/tutorial/queries/06-queries-under-concurrency.md) (what each plan declares to a
concurrent commit) and [performance pitfalls](docs/tutorial/queries/07-performance-pitfalls.md), measured.

### The semantic model tutorial (the ontology)

[Index](docs/tutorial/semantic-model/README.md). It teaches the model as the source of truth, and one habit
throughout: to answer a question about the business, ask the model first. The
[glossary](docs/tutorial/semantic-model/glossary.md) defines every term, with the chapter that teaches it.

0. [Why a model](docs/tutorial/semantic-model/00-why-a-model.md): the truth in copies, and what the model is and
   is not authoritative for.

Building the model:

1. [Declaring a model](docs/tutorial/semantic-model/01-declaring-a-model.md), and hands-on,
   [your first model](docs/tutorial/semantic-model/01a-your-first-model.md).
2. [Entities and relations](docs/tutorial/semantic-model/02-entities-and-relations.md), with the
   [query reference](docs/tutorial/semantic-model/02a-query-reference.md).
3. [Computed attributes and aggregates](docs/tutorial/semantic-model/03-computed-and-aggregates.md).
4. [Validation and intents](docs/tutorial/semantic-model/04-validation-and-intents.md).
5. [Modules and composition](docs/tutorial/semantic-model/05-modules-and-composition.md).
6. [Schema evolution](docs/tutorial/semantic-model/06-schema-evolution.md).
7. [History](docs/tutorial/semantic-model/07-history.md).

Evolving the model:

8. [One question, one tree](docs/tutorial/semantic-model/08-one-question-one-tree.md).
9. [Statements and attribution](docs/tutorial/semantic-model/09-statements-and-attribution.md).
10. [Rules and reports](docs/tutorial/semantic-model/10-rules-and-reports.md).
11. [Migrations](docs/tutorial/semantic-model/11-migrations.md).
12. [Data modules and notes](docs/tutorial/semantic-model/12-data-modules-and-notes.md).
13. [Richer models](docs/tutorial/semantic-model/13-richer-models.md), with
    [relationships with identity, and valid time](docs/tutorial/semantic-model/13a-identity-and-valid-time.md).

The capstone and the agents:

14. [One truth, many consumers](docs/tutorial/semantic-model/14-one-truth-many-consumers.md), with
    [a model over a legacy system of record](docs/tutorial/semantic-model/14a-a-legacy-system-of-record.md).
15. [An agent over the model](docs/tutorial/semantic-model/15-agent-over-the-model.md), with
    [evaluating an agent](docs/tutorial/semantic-model/15a-evaluating-an-agent.md).
16. [Who may see what, and who answers for it](docs/tutorial/semantic-model/16-who-may-see-what.md).
17. [An agent that acts](docs/tutorial/semantic-model/17-an-agent-that-acts.md): a dry run of any write, and the
    intents an agent applies, with
    [reviewing a proposal](docs/tutorial/semantic-model/17a-reviewing-a-proposal.md): its impact report.

## Design principles

`proto_db` is built from a small set of principles. Every design decision cites them, and
a change that contradicts one is treated as conceptual debt, resolved before it is built.
If you read only one thing before the code, read
[docs/design-principles.md](docs/design-principles.md).

1. **Everything is immutable.** A pointer names one content forever. History is never lost,
   caches keyed by pointer never go stale, and snapshots are stable.
2. **A transaction is an explicit object.** It is not bound to a thread, and its commit
   concerns only its own reads and writes.
3. **Each node owns its work.** Commits are built where they happen, local contention is
   resolved first, and replication is bounded.
4. **Contention is resolved among the processes, never by the storage.** The storage only
   fences, and the object store is written after the commit.
5. **Safety never depends on time.** Timers drive liveness only, and delays can cause only
   conservative failures.
6. **Known techniques, honestly measured.** Established mechanisms are adopted and cited, and
   every performance claim carries its measurement.
7. **Correct before fast.**

## Features

- **Transactions**: snapshot isolation and serializable commits under the precondition model: every read
  and write declares what it saw of the transaction's snapshot (a dictionary key, a set element, a list
  position, a cell, an index group, a key range, a whole root), and the commit checks exactly that before it
  reapplies the transaction's changes on the newest state. Writers of different keys of one collection do not
  conflict, counters compose, writes made without reading are compared too (no last writer wins), and a
  conflict (`ProtoConflictError`, which `Database.run` retries) names the unit that failed. Named mutable
  cells (`MutableObject`), unique equality indexes, and a version history per database.
- **Values**: one value model with a total order across types (`1 == 1.0 == Decimal(1)`, `True != 1`),
  used identically by collections, indexes and queries.
- **Collections**: `List`, `Dictionary` (key-ordered), `HashDictionary`, `RepeatedKeysDictionary`,
  `Set`, `CountedSet` and `DBObject` records, all immutable and persistent (every change returns a new
  version; unchanged parts are shared).
- **Indexes on every collection**: `EqualityIndex`, `RangeIndex`, `VectorIndex` (exact, IVF-Flat, or
  HNSW when `hnswlib` is installed), and an `Index` base class for custom indexes. Indexes are
  persisted with the collection and maintained by every mutator.
- **Queries**: a LINQ front end (`from_collection`, `F`) and expression terms over physical plans; the
  planner picks indexes by cost, never drops a predicate, and `explain()` shows the plan that runs.
  Python lambdas are allowed and appear as an explicit `PythonFilter` node.
- **Storage**: `MemoryStorage`; `FileStorage` (append-only segments, CRC-checked records, `fsync` per
  commit by default); `CloudStorage` over S3 or Google Cloud Storage; `TieredStorage` and a cluster
  coordinator for several writer processes. The cluster is new, with no production history, and its
  guarantees assume that the storage devices honour `fsync`:
  - *Power loss with the disks intact* (D50, Task 8.3f): a node accepts a root with ONE synced
    acceptor-log entry that also holds the root's records, in every durability mode, so an acknowledged
    commit survives power loss of any set of nodes.
  - *Lease and ballots* (D46, Task 8.3e): every node syncs its acceptor log before replying, in every
    durability mode, so across process crashes and power losses no term is granted twice, provided at
    most one acceptor log is lost at a time (R48).
  - *Loss of disks* (D54, Task 8.3g): replication is bounded. Three voters (configurable) order roots, the
    other members are learners, and a commit's records are synced on the committer plus `f` data replicas
    (one, with three voters), not on every member; the others keep them only in a bounded cache and fetch on
    demand what they miss. Losing `f + 1` voters stops writes while learners keep serving reads; losing every
    durable copy of a commit's records (`f + 1` disks) before the persister uploads them to the object store
    loses that data, as no re-replication runs.
  - *Fairness*: two to four contending writer processes take the lease in turn; at eight, and for hot-key
    read-modify-write transactions, fairness is not yet guaranteed (open defect D-LIVE-2).
  - *Reads*: a local read is a committed snapshot that may lag; a linearizable read is a barrier commit,
    which adds a permanent version per read (see the cluster tutorial).
- **Semantic layer**: a registry module declares entities, fields, relations navigable from both sides,
  relationships with roles, computed attributes, maintained aggregates, invariants and intents; installing it
  writes a catalog into the database that any program or agent can read (see the semantic model tutorial).
  Declared value types are enforced on semantic writes, and a named enumeration declared `enforced` refuses other
  values. Queries are one JSON tree (filters, paths through relations, aggregates, grouping, `as_of` a version,
  `valid_at` a date) checked against the model before they run. The model evolves by statements and declared
  migrations (see [An evolving semantic model](#an-evolving-semantic-model)), and an MCP server exposes it to
  agents. The model governs the facts stored in `proto_db` (model-first, see
  [the five-minute example](#five-minutes-one-definition-every-consumer)); data left in another system stays
  governed by that system.
- **Extensible models**: a `DBObject` may have parents (other records, or registry names); `o.x` and
  `o["x"]` resolve own attributes, then the parents in C3 order, then the extension chains that the
  database's installed modules define. Methods and data defaults extend by the same rule, `_super()`
  reaches the next definition, and the database stores only data and module names, never code.
- **Free-threading**: tested on CPython 3.14t (GIL disabled) and with the GIL; `parallel_scan` and
  `parallel_filter` scale on free-threaded builds.
- **Interop**: export to Apache Arrow and Parquet (`to_arrow`, `to_parquet`).

## An evolving semantic model

A model changes with the business, and the semantic layer lets it change without a rewrite and without losing its
past (design:
[the evolving semantic model specification](docs/superpowers/specs/2026-11-30-semantic-model-evolution-design.md),
reference: [docs/source/semantic-evolution.rst](docs/source/semantic-evolution.rst)):

- **Statements written by ordinary commits.** A change of meaning (a definition, a defined concept, an alternative
  label, a verified query) is a statement, proposed and accepted (or replaced, retracted, withdrawn) in a normal
  transaction; it is never edited or deleted, so the model of any earlier version can be read back
  ([chapter 9](docs/tutorial/semantic-model/09-statements-and-attribution.md)).
- **Attribution.** Every commit can declare who made it, on whose behalf and why; history reads it back. It is
  declared by the writer, not authenticated.
- **Structural versus operational rules.** A structural rule refuses a violating commit; an operational one
  (`warned`, `audited`) stores the data and reports it, and query answers carry its caveats. A rule is promoted to
  structural only after an audit finds no violator, and a change of a concept a structural rule reads is audited
  the same way ([chapter 10](docs/tutorial/semantic-model/10-rules-and-reports.md)).
- **Migrations converted on read.** Renames keep the old name as an alias, and a declared conversion, a pure
  function, is applied when an old value is read, so stored data is not rewritten. A migration whose conversion
  fails on a stored record is refused at acceptance, naming the record
  ([chapter 11](docs/tutorial/semantic-model/11-migrations.md)).
- **New types and extensions as data.** A data module adds fields and rules to a type without code, and a
  `data_type` statement declares a whole new entity type: proposed (by a person or an agent) and accepted like any
  statement, its records are created, queried and read back by a process that has no code for it
  ([chapter 12](docs/tutorial/semantic-model/12-data-modules-and-notes.md)).
- **Richer models (ER and UML).** Multiplicity bounds, abstract and complete types, disjoint subtypes,
  relationship keys, named enumerations and lifecycles; a stricter rule over stored data takes effect only after
  an audit of the stored entities
  ([chapter 13](docs/tutorial/semantic-model/13-richer-models.md)).
- **Relationships with identity, valid time and lineage.** A relationship may be declared identified, so it is
  updated in place, annotated and pointed at by other relationships. A type may declare a valid-time period: a
  query reads the world at a date (`valid_at`) as well as the database as of a version (`as_of`), and a change in
  the world (`supersede`) is told apart from a correction (`update`). A superseded record and its successor are
  linked in a lineage, and a role chooses whether it stays with the record it was given or follows the lineage to
  the one in force at the date it is read
  ([13a](docs/tutorial/semantic-model/13a-identity-and-valid-time.md)). All three are opt-in.
- **Agents that propose and check their queries.** An agent writes only proposals, under its own attribution, and
  a person accepts them; it asks the model to diagnose a query before trusting its rows
  ([chapter 15](docs/tutorial/semantic-model/15-agent-over-the-model.md)).
- **Who may see what, and who answers for it.** A type declares which stored value puts a record in a slice (its
  owner, its company); a principal (a person, an agent or a service, ordinary data in the system module `proto`) is
  bound to the slices it may read, and a session opened with it reads only those, at every step and from an index.
  A commit made through a principal records who it was and who answers for it, beside what the writer declared
  ([chapter 16](docs/tutorial/semantic-model/16-who-may-see-what.md)).
- **A dry run of any write.** `db.dry_run(fn)` runs a write and everything its commit would check (rules, audits,
  reports, the principal), and stops before anything is saved: it answers what the commit would refuse or report, as
  of the version it read, and writes nothing. An agent's proposal can be tried the same way
  ([chapter 17](docs/tutorial/semantic-model/17-an-agent-that-acts.md)).
- **An impact report on every proposal.** Before a person accepts a change of the model, `impact_report(db, change)`
  lists what it would move on the current data: the verified queries whose figures change (before and after), the
  rules that gain offenders, the principals who would read more, the intents opened to agents and what a migration
  converts or fails on. It is one dry run within a budget, says what it did not compute, and an agent reads only its
  part ([chapter 17a](docs/tutorial/semantic-model/17a-reviewing-a-proposal.md)).
- **Agents act through intents.** An intent declares whether an agent may apply it (`allowed`), only ask a person
  for it (`propose`) or neither (`never`, the default); a role lists the intents it opens, and the scope says on
  which records. An agent asks `intents` what applies, `apply_intent` checks everything before the intent runs and
  refuses a record of another slice exactly as a missing one, and an idempotency key makes a retry commit once. An
  intent's code reads with its caller's eyes unless it declares `runs_as="definer"`, so it cannot read for an agent
  what the agent may not ([chapter 17](docs/tutorial/semantic-model/17-an-agent-that-acts.md)).

> **The enforcement boundary.** Scopes hold in a session opened with a principal (`semantic(tr, principal=...)`)
> and in the agent interface that opens one (an MCP server started with a credential's key). Code that opens the
> storage, or an unscoped session, is trusted and sees everything; nothing is refused at commit. An MCP server
> started without a key reads unscoped: whoever reaches it sees the whole database.

The agent interface is an MCP server (`python -m proto_db.agent`) whose answers state a trust basis the server
computes, not one the agent claims; `python -m proto_db.agent.evaluate` scores an agent's recorded answers against
the model's verified queries ([15a](docs/tutorial/semantic-model/15a-evaluating-an-agent.md)). The
[agent experiment kit](docs/kit/semantic/agent-experiment.md) compares an agent's answers with the evolving model,
with a data dictionary (the current meanings, no history) and with the bare stored structure. In its run of
2026-12-13 (27 questions about an ERP, two models, five runs each), the evolving model was answered correctly 135 of
135 times per model, the data dictionary 115 (it declared the four questions that need the history not answerable,
never guessing) and the bare structure 94 and 83. The questions that need the history were written to need it: the
run shows that agents use the history when a question needs it, not how often real questions do.

## Installation

Requirements: Python 3.12+.

```bash
pip install --pre proto_db
```

Until 2.0.0 is final, the published versions are release candidates, so `pip` needs `--pre` (or an
explicit version such as `proto_db==2.0.0rc7`). Start with a single-node space: under heavy load the
cluster reports outcomes as unknown, or times out, more often than it should (see the CHANGELOG's known
limitations). On Python 3.14, end the process after a Ctrl-C that interrupted `proto_db` code: the
interrupt can leave one of its locks held (see the concurrency model).

Optional extras:

| Extra | Installs | Needed for |
|---|---|---|
| `vectors` | numpy | `VectorIndex` |
| `hnsw` | numpy, hnswlib | the HNSW vector backend (note: hnswlib re-enables the GIL on 3.14t) |
| `parquet` | pyarrow | `to_arrow`, `to_parquet`, `scan_parquet` |
| `s3` / `gcs` | boto3 / google-cloud-storage | `CloudStorage` with `S3ObjectStore` / `GCSObjectStore` |
| `dev` | pytest, hypothesis, sphinx, build, twine, ... | development |

`import proto_db` imports none of them and starts no thread; each optional package is imported when
the feature that needs it is first used.

## Quick start

```python
from proto_db import MemoryStorage, ObjectSpace

space = ObjectSpace(MemoryStorage())
db = space.new_database("example")

# A transaction commits when the block ends without an exception.
with db.new_transaction() as tr:
    numbers = tr.new_list().append_last(1).append_last(2).append_last(3)
    tr.set_root_object("numbers", numbers)
    tr.set_root_object("ada", tr.new_object(name="Ada Lovelace", born=1815))

tr = db.new_transaction()
print(list(tr.get_root_object("numbers")))   # [1, 2, 3]
print(tr.get_root_object("ada").name)        # Ada Lovelace
tr.abort()
space.close()
```

Use `FileStorage("/path/to/space", create=True)` instead of `MemoryStorage()` to persist the space
(`create=True` starts a new space; without it, a path that holds no space is refused);
`durability="fsync"` (the default), `"flush"` or `"none"` selects what a returned commit survives.

## Indexes and queries

```python
from proto_db import EqualityIndex, F, MemoryStorage, ObjectSpace, RangeIndex, from_collection

space = ObjectSpace(MemoryStorage())
db = space.new_database("people")
with db.new_transaction() as tr:
    people = tr.new_dictionary() \
        .add_index(EqualityIndex("by_city", "city")) \
        .add_index(RangeIndex("by_age", "age"))
    for key, city, age in [("ann", "Paris", 25), ("bob", "Rome", 40), ("cid", "Paris", 33)]:
        people = people.set_at(key, tr.new_object(name=key, city=city, age=age))
    tr.set_root_object("people", people)

tr = db.new_transaction()
people = tr.get_root_object("people")
query = from_collection(people).where((F.city == "Paris") & (F.age > 30))
print(query.explain()["plan"])            # IndexLookup or IndexRange, chosen by cost
print([p.name for p in query.to_list()])  # ['cid']
tr.abort()
space.close()
```

The LINQ front end works over plain iterables too:

```python
from proto_db import Agg, F, from_collection

orders = [{"customer": 1, "total": 10.0}, {"customer": 2, "total": 7.5}, {"customer": 1, "total": 2.5}]
totals = (from_collection(orders)
          .group_by(F.customer, {"customer": Agg.key(), "spent": Agg.sum(F.total)})
          .order_by(F.spent, descending=True))
print(totals.to_list())  # [{'customer': 1, 'spent': 12.5}, {'customer': 2, 'spent': 7.5}]
```

## Concurrency

```python
import threading
from proto_db import MemoryStorage, ObjectSpace

space = ObjectSpace(MemoryStorage())
db = space.new_database("counters")
with db.new_transaction() as tr:
    tr.set_root_object("hits", 0)

def increment(tr):
    tr.set_root_object("hits", tr.get_root_object("hits") + 1)

# A read-modify-write that loses the race raises ProtoConflictError; run() retries it.
threads = [threading.Thread(target=lambda: [db.run(increment, retries=100) for _ in range(50)])
           for _ in range(4)]
for t in threads:
    t.start()
for t in threads:
    t.join()

tr = db.new_transaction()
print(tr.get_root_object("hits"))  # 200
tr.abort()
space.close()
```

A collection root is not one unit: writers of different keys commit side by side, and a conflict names
the unit that failed.

```python
from proto_db import MemoryStorage, ObjectSpace, ProtoConflictError

space = ObjectSpace(MemoryStorage())
db = space.new_database("shop")
with db.new_transaction() as tr:
    tr.set_root_object("stock", tr.new_dictionary().set_at("pen", 10).set_at("ink", 5))

a, b, c = db.new_transaction(), db.new_transaction(), db.new_transaction()
for tr, item in ((a, "pen"), (b, "ink"), (c, "pen")):
    stock = tr.get_root_object("stock")
    tr.set_root_object("stock", stock.set_at(item, stock.get_at(item) - 1))
a.commit()
b.commit()                                  # another key: no conflict
try:
    c.commit()                              # the same key as a
except ProtoConflictError as error:
    print(error.unit.kind.name, error.unit.key)   # KEY pen
tr = db.new_transaction()
print(dict(tr.get_root_object("stock").items()))  # {'ink': 4, 'pen': 9}
tr.abort()
space.close()
```

[Chapter 5 of the tutorial](docs/tutorial/05-concurrency.md) starts from whole-root optimistic locking, shows
where it fails, and builds the precondition model on the ERP, unit by unit; the [queries under
concurrency](docs/tutorial/queries/06-queries-under-concurrency.md) chapter measures what each query plan
declares. The [concurrency topic tutorial](docs/source/tutorials/concurrency.rst) covers the units of every
collection, "check and add", identifiers without a counter, lock cells and the one deliberate escape (a
`Snapshot`); the [concurrency model](docs/source/concurrency-model.rst) states every rule and the known
limits.

## Extensible models

A module extends a registry name; a record lists the name (through its catalog object) among its parents.
The database stores the record and the module names; the code lives in the imported module.

```python
import os, sys
from proto_db import MemoryStorage, ObjectSpace

with open("readme_contacts.py", "w") as f:   # a module, normally a file of the application
    f.write(
        "from proto_db.registry import module\n"
        "contacts = module('readme_contacts')\n"
        "@contacts.extends('readme.Partner')\n"
        "class Partner:\n"
        "    country = 'AR'                                  # a data default\n"
        "    def greeting(self):                             # a method\n"
        "        return f'Dear {self.name} ({self.country})'\n")
sys.path.insert(0, os.getcwd())

space = ObjectSpace(MemoryStorage())
db = space.new_database("erp")
with db.new_transaction() as tr:
    tr.install_module("readme_contacts")             # added to the database's module list at commit

with db.new_transaction() as tr:
    partner_class = tr.catalog_object("readme.Partner")
    ana = tr.new_object(parents=(partner_class,), name="Ana")
    print(ana.greeting(), ana["country"], ana.phone)  # Dear Ana (AR) AR None: a miss is None
    print("country" in ana, ana.has_defined_attr("country"))  # True False: inherited, not own
space.close()
```

The [extensible-models tutorial](docs/source/tutorials/extensible-models.rst) covers `_super`, C3, catalog
objects, as-of reads with the module list of their time, when asked, and every error the registry raises.

## Examples

Runnable, self-checking scripts live in `examples/` (see `examples/README.md`): getting started,
file storage, indexed queries with `explain()`, LINQ queries, transactions under concurrency, and
vector search. `examples/tutorial/` holds one self-checking script per tutorial chapter, generated from the
chapter. Each one runs in the test suite, as do the Python snippets of this README and every code block of the
tutorials.

## Documentation

The Sphinx site is under `docs/source` (build it with `python -m sphinx -W -b html docs/source docs/build/html`):

- **The tutorials** under `docs/tutorial/` (Markdown, linked from the site's tutorials page): the complete
  tutorial, the queries tutorial and the semantic model tutorial (see [Tutorials](#tutorials) above).
- **Topic tutorials**, each executed by the test suite: getting started, modelling data, indexing and querying,
  concurrency and retries, vector search, writing a custom index, operations (durability, inspection,
  backup), an ERP example ("as of" queries, an audit with no audit table, stable paginated reports), a CAD
  example (reusing decoded objects across transactions), a cluster tutorial (local against linearizable
  reads) and extensible models (parents, modules and the runtime registry).
- **The semantic layer**: the evolving model's reference (`docs/source/semantic-evolution.rst`), the semantic
  model tutorial and its [glossary](docs/tutorial/semantic-model/glossary.md), and the
  [agent experiment kit](docs/kit/semantic/agent-experiment.md).
- **Design**: concepts, architecture, the concurrency and isolation model, the index framework, the query
  planner, durability and recovery, objects across transactions, the storage format.
- **Reference**: the API (generated from the docstrings of the `proto_db` package, whose module docstring
  lists the public names) and the performance results by workload profile.
- Design specification: `docs/superpowers/specs/2026-11-01-protodb-v2-design.md`; decision log:
  `docs/decisions.md`; principles: `docs/design-principles.md`.

The 0.1 pages are kept for reference in `docs/legacy/`.

## Testing

```bash
pip install -e ".[dev]"
python -m pytest            # runs tests/ (pytest's testpaths)
```

The suite has unit, contract, property-based (Hypothesis), integration, crash (fault injection
and SIGKILL), concurrency and static-check layers. The primary target is the free-threaded build:
`python3.14t -m pytest`, and once more with `-X gil=1`.

## License

MIT License. See LICENSE for details.
