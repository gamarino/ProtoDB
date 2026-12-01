# The semantic model tutorial

The truth about a business (what "pipeline" means, who counts as a key account, which rules hold) usually lives
in copies: in the application's code, in a report's SQL, in a wiki, in an AI agent's prompt, in people's heads.
The copies drift, and nobody can tell from any one of them that it has become wrong.

`proto_db` keeps that truth in one place: a **semantic model** stored in the database, next to the data it
describes. A registry module declares what each entity is, its fields with their meanings and units, its
relations in both directions, what is computed and which rules hold, and how strongly. Installing it writes that
description, the catalog, into the database, where any program, tool or agent reads it, and where every change
of meaning is attributed and kept. The model is the **source of truth**: code, queries, reports and agents read
it instead of keeping their own copy, and the database checks data against its structural rules at every commit.

This tutorial teaches the model as that source of truth, and trains one habit throughout: **to answer a question
about the business, ask the model first** (`describe`, the verbalization, `check_answerable`, `coverage`, history
as of a version), not the code, not a colleague, not a copy. Start with [chapter 0](00-why-a-model.md), which
states the problem and what the model is and is not authoritative for. The [glossary](glossary.md) defines every
term, with the chapter that teaches it.

The running example is the ERP of the [complete tutorial](../README.md) (users, groups, persons, opportunities,
quotes), declared in `examples/tutorial/erp_model.py` and extended by the modules `erp_forecast.py`,
`erp_regions.py`, `erp_regions_required.py`, `erp_positive.py`, `erp_positive_warned.py`, `erp_labels.py`, `erp_crm.py`, `erp_rules.py`, `erp_unknown.py`
and `erp_sales.py` in the same directory.

It assumes chapters 1 and 3 of the complete tutorial; chapter 3 here also relies on its chapter 5 (concurrency),
and chapters 5 and 7 on its chapter 8 (the runtime registry). Every chapter is executed by the test suite, and
every output shown is the one it printed. Each chapter also exists as a self-checking script in
`examples/tutorial/semantic/`:

```bash
python examples/tutorial/semantic/00_why_a_model.py
```

## How each chapter works

Each chapter states its concept first, and why it belongs in the model rather than in a copy. It then works
through examples on the ERP (a simple case, a realistic one, an edge case), shows the question a person or an
agent has answered from the model ("ask the model"), and has a box on **the copy that drifts**: the tempting way
of keeping that truth outside the model, what goes wrong, and how the model prevents it. It ends with exercises
and worked solutions. Where a design choice is not obvious, the chapter shows the obvious solution first and why
it fails.

## Chapters

0. [Why a model](00-why-a-model.md): the truth in copies and how they drift, what the model is, what "source
   of truth" means and does not mean, and the habit of asking the model first.

### Building the model

1. [Declaring a model](01-declaring-a-model.md): registry modules, type names, the descriptors, installing,
   and what the catalog says (and what it does not enforce).
2. [Entities and relations](02-entities-and-relations.md): cells and versions, both ends of a relation,
   relationships that carry data, binding to a version, and query trees.
3. [Computed attributes and aggregates](03-computed-and-aggregates.md): the expression language, maintained
   aggregates moved by deltas, and the contention they create.
4. [Validation and intents](04-validation-and-intents.md): what an operation refuses, what a commit refuses,
   invariants, and intents with preconditions.
5. [Modules and composition](05-modules-and-composition.md): extensions, provenance, a subtype from another
   module, behaviour through the registry, and the rules of composition.
6. [Schema evolution](06-schema-evolution.md): a new aggregate and a new required field over existing
   entities, the install audit, migrating the data, and what a module cannot change.
7. [History](07-history.md): as-of reads with the model and the modules of their time, and rereading the
   version a report read.

### Evolving the model

The chapters of the [evolving semantic model](../../superpowers/specs/2026-11-30-semantic-model-evolution-design.md):
queries that answer a question in one tree, changes of meaning that carry their author, rules whose strength is
stated, and models that change without a rewrite.

8. [One question, one tree](08-one-question-one-tree.md): grouping, ordering and limits in a query tree, why
   division has an error value, what a `limit` reads, and checking a query before running it.
9. [Statements and attribution](09-statements-and-attribution.md): who changed what, one record for every
   change of meaning, commit order, qualifiers, and agents that propose.
10. [Rules and reports](10-rules-and-reports.md): rules that refuse and rules that warn, exceptions, audit
    reports of one version, caveats with the rows, and unknown against no value.
11. [Migrations](11-migrations.md): renaming without rewriting, conversion on read as a pure function,
    perennial names, backfill, dry runs, reclassification, and promoting a rule.
12. [Data modules and notes](12-data-modules-and-notes.md): declarations without code, the loading rule, and
    values the type does not declare.
13. [Richer models](13-richer-models.md): multiplicity bounds, enumerations, abstract types, relationship keys,
    lifecycles, and what is deferred.

### The capstone

14. [One truth, many consumers](14-one-truth-many-consumers.md): one business definition (what counts as
    revenue) changed once, every consumer following it (queries, the agent interface, verified queries, the
    verbalization, audits, commit reports), a structural rule over the definition that every change of it is
    audited against, and history answering what it was before, who changed it and why; with a checklist, "is my
    model the source of truth?".

## Reference

* [Glossary](glossary.md): every term of this tutorial, with the chapter that teaches it
* [Extensible models](../../source/tutorials/extensible-models.rst): parents, the runtime registry, C3 and its
  errors
* [Modelling data](../../source/tutorials/modelling-data.rst): values and entities, versioned records
* [The semantic-model kit](../../kit/semantic/README.md): the same ideas on a sales domain, with an agent over MCP
* [The registry chapter of the design guide](../../source/design-guide/registry.rst)
* [The evolving semantic model design](../../superpowers/specs/2026-11-30-semantic-model-evolution-design.md),
  the specification of chapters 8 to 13
* [The semantic model design](../../superpowers/specs/2026-11-15-semantic-model-mvp-design.md) and the
  [format spec](../../source/format-spec.rst), "Semantic catalog (format 6)"
