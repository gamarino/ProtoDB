# 11. Where to go next

[Tutorial](README.md) · [Glossary](glossary.md) · previous: [10. Cluster](10-cluster.md)

You have built the ERP's model, queried it, written it from several threads, read it as of last week, crashed
and restored it, extended it with modules, searched it by meaning and run it on a cluster. This chapter has no
code: it is the map of what to read next, and of where to check what you have learnt.

## Check what you have learnt

* [Chapter 0](00-the-ideas.md) states the eight ideas of the tutorial in plain words. Read it again: each idea
  should now name, for you, the code that makes it run.
* The [glossary](glossary.md) lists every term with the chapter that teaches it. A term you cannot define in your
  own words is a chapter to reread.
* Each chapter's exercises have worked solutions that run. To experiment, copy the chapter's script from
  `examples/tutorial/` (it is generated from the chapter, and regenerating overwrites it), change a solution in
  the copy and run it: the script stops at the first printed figure that differs from the chapter's.
* Answer these without looking, then check them against the chapter named:
  1. What does a commit publish, and why can an old version still be read? (1)
  2. What does a change to an immutable list return, and what does it share? (2)
  3. When is a fact a record, and when does it need a mutable cell? (3)
  4. How do you see which index a query used? (4)
  5. Two transactions add to the same set at once: does either conflict, and why? (5)
  6. How do you read the database as it was last Tuesday, and what does its history not record? (6)
  7. What may a crash lose under each durability mode, and when is a copy a backup? (7)
  8. Two modules extend the same record: which definition wins? (8)
  9. What does an approximate vector index give up, and how do you measure it? (9)
  10. Why does a cluster need a majority, and what does a linearizable read cost? (10)
* If you came from another system, [Coming from SQL](coming-from-sql.md) and [Coming from ZODB](coming-from-zodb.md)
  map its concepts to what you have just read, with what each does better.

## The two in-depth tutorials

* [The queries tutorial](queries/README.md): building queries, filters, projections, ordering, joins,
  aggregates, how the planner chooses an index and how to read `explain()`, pagination, range, vector and
  custom indexes, what a query declares under concurrency, and the performance pitfalls, measured.
* [The semantic model tutorial](semantic-model/README.md): the model of the business as the source of truth.
  Declaring a model, entities and relations, computed attributes and aggregates, validation and intents, modules,
  schema evolution and history; then evolving it: queries as trees, statements and attribution, rules and reports,
  migrations, data modules, richer models and valid time; then one definition followed by every consumer, and AI
  agents over the model. It has [its own glossary](semantic-model/glossary.md).

## The topic tutorials

Each one is a page of the Sphinx documentation whose code blocks all run in the test suite. GitHub renders the
links below; in a local clone, build the pages with the command under "The reference" and open
`docs/build/html/index.html`.

| Tutorial | Read it for |
|---|---|
| [Getting started](../source/tutorials/getting-started.rst) | the four nouns, values that do not change, history, files |
| [Modelling data](../source/tutorials/modelling-data.rst) | records, collections, values against entities, a versioned order, the relational contrast |
| [Indexing and querying](../source/tutorials/indexing-querying.rst) | indexes, several conditions, computed keys, what a query declares |
| [Concurrency and retries](../source/tutorials/concurrency.rst) | units of every collection, check and add, unique indexes, identifiers without a counter, lock cells |
| [Vector search](../source/tutorials/vector-search.rst) | the exact and IVF-Flat backends, recall measured |
| [Writing a custom index](../source/tutorials/custom-index.rst) | a trigram index, and how to prove it correct |
| [Operations](../source/tutorials/operations.rst) | durability modes measured, inspection, backup of a live space, damage |
| [The ERP example](../source/tutorials/erp.rst) | as-of queries, audits, stable reports, the storage cost of history |
| [The CAD example](../source/tutorials/cad.rst) | reusing decoded objects across transactions, and its limit |
| [Cluster](../source/tutorials/cluster.rst) | local and linearizable reads, and why CPU-bound readers slow a node's commits on the GIL build |
| [Extensible models](../source/tutorials/extensible-models.rst) | parents, modules, catalog objects, C3, every registry error |

## The reference

* [Concepts](../source/concepts.rst): values, atoms, collections, transactions, indexes and queries.
* [The concurrency and isolation model](../source/concurrency-model.rst): every rule of chapter 5, the commit
  protocol and the known limits.
* [The query planner](../source/query-planner.rst) and [the index framework](../source/indexing-framework.rst).
* [Durability and recovery](../source/durability.rst) and [the storage format](../source/format-spec.rst).
* [Objects across transactions](../source/objects-across-transactions.rst) and
  [the architecture](../source/architecture.rst).
* [Performance](../source/performance.rst): the measured results by workload, with their sources.
* [The API](../source/api.rst), generated from the docstrings of the `proto_db` package. With no hosted site,
  build it locally: `python -m sphinx -b html docs/source docs/build/html`.

## The design guide

[The design guide](../source/design-guide.rst) explains why the design is what it is, each choice against
the obvious alternative: [immutability](../source/design-guide/immutability.rst),
[modelling](../source/design-guide/modelling.rst), [history links](../source/design-guide/history-links.rst),
[referential integrity](../source/design-guide/referential-integrity.rst),
[the pager and rank](../source/design-guide/pager-and-rank.rst),
[cache layers](../source/design-guide/cache-layers.rst), [the registry](../source/design-guide/registry.rst),
[the coordinator](../source/design-guide/coordinator.rst) and
[unknown outcomes](../source/design-guide/unknown-outcomes.rst). The principles every decision cites are in
[design principles](../design-principles.md), and the decisions themselves in [the decision log](../decisions.md).

## Before production

The tutorial ran everything in one process, the cluster included. Before you build on `proto_db`, accept or plan
for its limits; each chapter's "What this does not do" states them, and these are the ones that most often
decide:

* **Growth.** Nothing is ever deleted and there is no compaction (chapters 6 and 7): plan disk space from the
  growth per commit you measure on your own data ([the ERP example](../source/tutorials/erp.rst) shows how, in
  "What does history cost?"; [performance](../source/performance.rst)). A linearizable read in a cluster is a commit that
  stays (chapter 10). The documentation does not describe what a full disk does: watch free space.
* **Operations.** There is no backup tool, no repair tool and no downgrade; a copy is a backup once it is
  restored and verified (chapter 7, [operations](../source/tutorials/operations.rst),
  [durability and recovery](../source/durability.rst)). Monitor a cluster node with `stats()` (chapter 10); a
  single node offers `verify` and the inspection of chapter 7.
* **Security.** There is no authentication, no access control and no encryption, at rest or on the cluster's
  wire: whoever can open the files or reach a node's port reads everything, every version included (chapters 6
  and 10, [objects across transactions](../source/objects-across-transactions.rst), "No access policy").
* **Change across a fleet.** Format versions only go up, and machines of a cluster upgrade together (chapter 7);
  a module's code must be the same in every process that composes it (chapter 8).
* **Runbooks to write.** For an unknown outcome (chapter 10, [unknown outcomes](../source/design-guide/unknown-outcomes.rst)),
  for a space that refuses to open (chapter 7), and for the loss of a cluster's voters (chapter 10,
  [the coordinator protocol](../source/coordinator-protocol.rst), "Crash and rejoin").
* **Production history.** The cluster is new, and the measured figures come from the repository's own
  benchmarks, not from a user base ([performance](../source/performance.rst)).

## The examples

* The tutorials' scripts: [`examples/tutorial/`](../../examples/tutorial), one per chapter of each tutorial,
  each generated from its chapter and checking every `Output` the chapter shows (a `Sample output`, which varies
  from run to run, is shown but not compared; the code asserts what always holds instead).
* The short examples: [`examples/`](../../examples/README.md), self-checking scripts for files, indexed and
  LINQ queries, concurrency and vector search.
* The demos: [the ERP demo](../kit/erp_demo.py) and [the semantic model demo](../kit/semantic/README.md).

Back to [the tutorial's contents](README.md).
