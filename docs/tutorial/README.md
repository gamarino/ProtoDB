# The proto_db tutorial

A progressive tutorial of `proto_db`, the object database for Python, to read from start to finish. It is written for
someone who does not know the subject: each chapter starts from a problem in one running story, says the idea in
plain words, names it, and only then shows the code; every term is in the [glossary](glossary.md) with the chapter
that teaches it. By the end you will know not only what to type, but why the database works the way it does, and
what it does not do.

The story is a small **ERP**, the software a company runs its business on, reduced to **users, groups, persons and
opportunities** (possible sales): Ann, Bob and Cy at work on one database. It is a model only, with no ERP features:
enough to show every part of the database on data that means something.

There are three tutorials here. This one, the **complete tutorial**, is about the database itself, and is where to
start. The other two go deep, and assume its first chapters:

* [The queries tutorial](queries/README.md): every part of querying, from filters to the planner, pagination,
  custom indexes, queries under concurrency and the performance pitfalls, measured.
* [The semantic model tutorial](semantic-model/README.md): the model of the business kept in the database as its
  source of truth, read by code, reports and AI agents; how to declare it, evolve it and serve it to an agent. It has
  [its own glossary](semantic-model/glossary.md).

## For whom

- **A Python programmer who knows a relational database**, from SQL or from an ORM. Chapters have a paragraph "If
  you know SQL or an ORM" where an idea looks like one you know; [Coming from SQL](coming-from-sql.md) maps the
  concepts one by one.
- **A programmer who knows ZODB**, Python's long-standing object database: read
  [Coming from ZODB](coming-from-zodb.md) first.
- **A programmer who knows neither.** Nothing is assumed beyond Python. Start at chapter 0.

## How each chapter works

Chapters 1 to 10 have the same parts, under the same headings, in this order:

1. **The problem.** A situation in the ERP where the obvious way fails, or where the truth ends up in two places.
   Then *the idea, in plain words*, then *its name*.
2. **Examples.** Three, all runnable: a simple one, a realistic one, and one at an edge, where the idea is tested
   against a case it might not cover.
3. **Ask the database.** The question you answer from the database itself rather than from the code or a colleague,
   and how.
4. **The copy that drifts.** The tempting way of keeping this truth by hand, or outside the database, what goes
   wrong, and what the database does instead.
5. **Exercises**, with worked solutions that run.
6. **What this does not do.** The limits, honestly.
7. **What to take away.**

Chapter 0 has no code: it states the eight ideas behind the rest. Chapter 11 is a map of what to read next.

## Chapters

0. [The ideas, before the code](00-the-ideas.md): the eight ideas the tutorial makes run, in plain words, each
   mapped to its chapter.
1. [Install and first database](01-first-database.md): a space, a database and its roots, the life of a transaction
   from begin to commit or abort, `Database.run`, and the history every commit leaves.
2. [Objects and immutable collections](02-values-and-collections.md): records and the collections, the trap of a
   change whose result is dropped, structural sharing measured on disk, and why values are immutable.
3. [Modelling](03-modelling.md): values against entities, versions that point at their predecessor, and the semantic
   model with relations, roles, computed attributes and maintained aggregates.
4. [Indexes and queries](04-indexes-and-queries.md): why walking a collection and keeping a lookup by hand both fail,
   equality and range indexes, the planner and `explain()`, queries, grouping and a stable pager.
5. [Concurrency: preconditions and intentions](05-concurrency.md): what a commit checks. Whole-root locking and where
   it fails, what a transaction records, why writers of different keys both commit, the conflict units, check and
   add, and `Database.run` retries.
6. [Time](06-time.md): as-of reads, an audit without an audit table, and stable pages while others write.
7. [Durability and operations](07-durability-and-operations.md): how a commit is published, the durability modes, a
   process killed mid-commit, `verify`, backup and restore, and the storage format.
8. [Extensible models and the runtime registry](08-extensible-models.md): parents, modules that add behaviour
   without rewriting data, `_super`, an explicit reload, and as-of reads with the module list of their time, when asked.
9. [Vector search](09-vector-search.md): embeddings, a vector index on the opportunities, nearest neighbours, and
   `near` combined with ordinary conditions.
10. [Cluster](10-cluster.md): why several machines agree instead of locking the storage, the coordinator, local reads
    that may lag, and linearizable reads.
11. [Where to go next](11-where-next.md): every topic tutorial, the reference, the design guide and the examples.

Beside the chapters:

* [Glossary](glossary.md): every term of this tutorial, the chapter that teaches it, and the nearest SQL or ORM idea.
* [Coming from SQL](coming-from-sql.md) and [Coming from ZODB](coming-from-zodb.md): another system's concepts mapped,
  one by one, to what `proto_db` does, does differently, or does not do, with sources.

## Reading paths

* **A newcomer:** chapter 0, then 1 to 7 in order. Then 8 to 10 as you need them, and the two deep tutorials.
* **A SQL or ORM programmer:** [Coming from SQL](coming-from-sql.md), chapter 0, then 1 to 6; chapter 5 is the one
  that differs most from what you know.
* **A ZODB user:** [Coming from ZODB](coming-from-zodb.md), then chapters 2, 3, 5 and 6, which are where `proto_db`
  works the other way round.
* **A builder of AI agents or data products:** chapters 0 to 3, then the
  [semantic model tutorial](semantic-model/README.md), whose README gives a path of its own.

## Running the code

`proto_db` needs Python 3.12 or later. Until 2.0.0 is final the published versions are release candidates, so `pip`
needs `--pre`. The chapter scripts are in a clone of the repository (`examples/tutorial/`), not in the installed
package:

```text
pip install --pre proto_db                 # chapter 9 also needs: pip install --pre "proto_db[vectors]"
python examples/tutorial/05_concurrency.py   # from a clone of the repository
```

The chapters share a few modules in `examples/tutorial/` (`erp_app.py`, the plain model; `erp_model.py`, the
semantic model; `erp_labels.py` and `erp_crm.py`, two extension modules), and the scripts put that directory on
`sys.path`. To run a chapter's code by hand, do the same.

## What is checked, and what is not

Every chapter is runnable. Its code blocks run in order, like the cells of a notebook, and every `Output` shown is
what the code printed: the test suite runs each chapter (`tests/docs/test_markdown_tutorials.py`) and fails when a
figure changes, and each chapter with code also has a script in [`examples/tutorial/`](../../examples/tutorial),
generated from it, that checks every output and prints `<script>: OK` at the end. Timing-dependent figures are shown
as a `Sample output` of one run, with the hardware it ran on, and the code asserts the property they illustrate
instead.

Two more guards keep the chapters in shape: `tests/docs/test_tutorial_structure.py` checks that chapters 1 to 10
have the parts listed above, and `tests/docs/test_tutorial_glossary.py` that no chapter uses a term of the glossary
before the chapter that teaches it.

The prose is not checked by a machine. It is written to be accurate to the code it sits beside; where it is not,
that is a defect to report.

## How the chapters were reviewed

A reader who has not seen the text is the best test of it. Chapters 0 to 5 and the two comparison pages were read
by two reviewers playing this tutorial's readers, a SQL and ORM programmer and a ZODB programmer, who reported every
sentence they could not follow, every term they needed before it was taught, what they could do at the end, and
their own answer to the central question of chapter 5. Their reports, verbatim, and what was done about each of
their 98 findings are in [the review of chapters 0 to 5](reviews/2026-12-complete-tutorial.md). Both readers were
played by fresh AI agents; no outside reader, and not the maintainer, has reviewed the chapters yet.

## Conventions

* The product is `proto_db` (`pip install proto_db`, `import proto_db`); the repository is protoBase.
* The rules behind the behaviour are in the reference pages under [`docs/source`](../source), which the chapters
  link. There is no hosted documentation site: the links open the reStructuredText sources, which GitHub renders,
  and `python -m sphinx -b html docs/source docs/build/html` builds the site locally.
