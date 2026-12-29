# The queries tutorial

An in-depth tutorial on querying `proto_db`: how a query is built, how the planner chooses an access path and
how to read its `explain()`, the indexes it chooses from, pagination, what a query declares to concurrent
commits (inside a transaction that writes, every read becomes a check made at commit), and the pitfalls that
cost the most. It uses the ERP of the [complete tutorial](../README.md)
(users Ann, Bob and Cy, groups, persons and 1,000 opportunities, seeded by `examples/tutorial/erp_app.py`).

## For whom

A Python programmer who has read chapters 1 to 4 of the complete tutorial: who knows what a database, a
transaction, a root and a collection are in `proto_db`, how the ERP is modelled
([3. Modelling](../03-modelling.md)), and what an index and a query are at first sight
([4. Indexes and queries](../04-indexes-and-queries.md)). That is enough for chapters 1 to 5. Chapter 6 also
relies on [5. Concurrency](../05-concurrency.md), and uses a snapshot reference from
[6. Time](../06-time.md); chapter 7 opens a file storage with a durability setting from
[7. Durability and operations](../07-durability-and-operations.md), which it explains in passing. SQL or an ORM
helps, and each chapter says where the likeness holds and where it stops; neither is required.

## How each chapter works

Each chapter opens with **The problem**: one question from the ERP that the chapter makes answerable, the
obvious way to answer it and why it falls short, then the idea in plain words and its name. Its own sections
follow, each with code and the output it printed. It ends with **Exercises**, two or three, whose solutions
run on the chapter's data and show their output, and with **What this does not do**: the limits, with links
to the reference pages.

## Terms

The [glossary](../glossary.md) of the complete tutorial defines the terms this tutorial shares with it (planner,
query plan, full scan, residual filter, index group, pager, precondition, conflict unit, snapshot). The terms of
this tutorial alone are explained in plain words where they are first used:

| Term | Explained in |
| --- | --- |
| query (`Queryable`), operator, `MISSING`, `PythonFilter`, query result cache | 1 |
| grouping, aggregation, join, flattening | 2 |
| access path, estimate, cost, term, `Filter`, `Union`, extractor (computed key) | 3 |
| offset window, rank, token, list form, keyset pagination | 4 |
| filtered vector search, custom index | 5 |
| `INDEX_GROUP`, `RANGE`, `WHOLE`, escalation | 6 |
| atom, cold read | 7 |

## A reader's path

* **A newcomer to querying `proto_db`:** chapters 1 to 4 in order, then 6 after chapter 5 of the complete
  tutorial. Do the exercises; each takes a few lines.
* **A SQL programmer who wants to know why a query is slow:** 1 (skim, but read "Absent and `None`"), 3, 4,
  then 7; its pitfall on conflicts assumes 6.
* **A programmer writing a web application on `proto_db`:** 1, 3, 4 and 6: what a page costs, and what a
  query declares inside a transaction that writes.
* **Someone who needs search beyond equality and ranges:** 3, then 5, then
  [Writing a custom index](../../source/tutorials/custom-index.rst).

Every chapter is executed by the test suite, and every output shown is the one it printed. Each chapter also
exists as a self-checking script in `examples/tutorial/queries/`, which asserts what it prints:

```bash
python examples/tutorial/queries/01_building_queries.py
```

## Chapters

1. [Building queries](01-building-queries.md): `from_collection`, conditions with `F`, projections, order,
   windows, and the conditions only Python can evaluate.
2. [Aggregates, joins and relations](02-aggregates-and-joins.md): `group_by` with `Agg`, groups as rows,
   equi-joins, following references, flattening.
3. [Indexes and the planner](03-indexes-and-the-planner.md): choice by cost, reading `explain()` node by node,
   ordered reads, computed keys, unique indexes, and the index-equals-scan invariant.
4. [Pagination](04-pagination.md): offset windows, pagers and their tokens, key-ordered access on a dictionary.
5. [Range, vector and custom indexes](05-range-vector-and-custom-indexes.md): range bounds, a prefix as a
   range, filtered vector search, composite keys through extractors, and the `Index` hooks.
6. [Queries under concurrency](06-queries-under-concurrency.md): what each plan declares (`INDEX_GROUP`,
   `RANGE`, `WHOLE`), windows and key walks, escalation, and snapshots as the way out.
7. [Performance pitfalls](07-performance-pitfalls.md): scans, sorts, counts, index write costs, conflict
   width and deep offsets, with measured atom counts and cited suite figures.

## Reference

* [Indexing and querying](../../source/tutorials/indexing-querying.rst), the topic tutorial
* [The query planner](../../source/query-planner.rst) and [the index
  framework](../../source/indexing-framework.rst)
* [Writing a custom index](../../source/tutorials/custom-index.rst)
* [The concurrency model](../../source/concurrency-model.rst)
* [Performance](../../source/performance.rst)
