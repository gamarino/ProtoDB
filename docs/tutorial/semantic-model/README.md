# The semantic model tutorial

`proto_db` aims to *derive the data from the ontology* (here, a closed schema of record with meanings, checked by the
database; not an OWL ontology, with no open world and no inference): the ontology is the schema of record, and the
facts are stored as instances of the model and checked by it (at commit, with history and attributed changes of
meaning), not described by a layer over another schema. Keeping a separate ontology over a system of record in a
legacy database (PostgreSQL, Snowflake and the like) is possible, for example by loading or syncing facts into
`proto_db`, but it is not the main objective. The model's guarantees apply to the facts stored in `proto_db`; data
that stays in another system is governed by that system. [14a](14a-a-legacy-system-of-record.md) works that path
through, with code: what a sync keeps and what it loses.

The truth about a business (what "pipeline" means, who counts as a key account, which rules hold) usually lives
in copies: in the application's code, in a report's SQL, in a wiki, in an AI agent's prompt, in people's heads.
The copies drift, and nobody can tell from any one of them that it has become wrong.

`proto_db` keeps that truth in one place: a **semantic model** stored in the database, next to the data it
describes. A registry module declares what each entity is, its fields with their meanings and units, its
relations in both directions, what is computed and which rules hold, and how strongly. Installing it writes that
description, the catalog, into the database, where any program, tool or agent reads it. A change of meaning
stated in the database (chapter 9) is attributed and kept; an installed module records only which module declared
what (chapter 5). The model is the **source of truth**: code, queries, reports and agents read it instead of keeping
their own copy, and the database checks data against its structural rules at every commit of a write made through
the semantic session. A raw write of a stored record (`tr.set_mutable`, from the complete tutorial) is not checked;
chapter 4 shows it and how to find what it left.

This tutorial teaches the model as that source of truth, and trains one habit throughout: **to answer a question
about the business, ask the model first** (`describe`, the verbalization, `check_answerable`, `coverage`, history
as of a version), not the code, not a colleague, not a copy. Start with [chapter 0](00-why-a-model.md), which
states the problem and what the model is and is not authoritative for. The [glossary](glossary.md) defines every
term, with the chapter that teaches it.

The running example is the ERP of the [complete tutorial](../README.md) (users, groups, persons, opportunities,
quotes), declared in `examples/tutorial/erp_model.py` and extended by the modules `erp_forecast.py`,
`erp_regions.py`, `erp_regions_required.py`, `erp_positive.py`, `erp_positive_warned.py`, `erp_labels.py`, `erp_crm.py`, `erp_rules.py`, `erp_unknown.py`
and `erp_sales.py` in the same directory.

Chapter 1a uses a domain of its own, a small lending library, written by the reader. The tutorial assumes chapters 1
and 3 of the complete tutorial; chapter 3 here also relies on its chapter 5 (concurrency),
and chapters 5 and 7 on its chapter 8 (the runtime registry). Every chapter is executed by the test suite, and
every output shown is the one it printed. Each chapter also exists as a self-checking script in
`examples/tutorial/semantic/`:

```bash
python examples/tutorial/semantic/00_why_a_model.py
```

## How each chapter works

Each chapter states its concept first, and why it belongs in the model rather than in a copy. It then works through
examples on the ERP (a simple case, a realistic one, an edge case), shows the question a person or an agent has
answered from the model ("ask the model"), and has a box on **the copy that drifts**: the tempting way of keeping
that truth outside the model, what goes wrong, and how the model prevents it. Before its exercises and worked
solutions, a section **what this does not do** (in a few chapters, a section of the same purpose under its own
title) states the limits of what the chapter taught, with links to the reference pages and decisions that give them
in full. Where a design choice is not obvious, the chapter shows the obvious solution first and why it fails.

**What a machine checks, and what it does not.** The test suite runs every `python` block of every chapter, in
order, in a fresh interpreter, and compares what it printed with each `Output:` block; the script of each chapter in
`examples/tutorial/semantic/` is generated from the chapter, and a script that differs from it fails; every relative
link must name a file that exists. A figure shown here is therefore one the code printed at this version. The prose
is not checked by a machine: an explanation can be unclear, or claim more than the code shows. Where it does, the
code and its output are the authority.

## Chapters

0. [Why a model](00-why-a-model.md): the truth in copies and how they drift, what the model is, what "source
   of truth" means and does not mean, and the habit of asking the model first.

### Building the model

1. [Declaring a model](01-declaring-a-model.md): registry modules, type names, the descriptors, installing,
   and what the catalog says (and what it does not enforce).
   * 1a. [Your first model](01a-your-first-model.md), hands-on: write a complete module for a small library, install
     it, ask it `describe` and the verbalization, check a query with `diagnose` before running it, read a name
     through a checked read, see it refuse a write, start it as a real application does (files, first run and
     restart), and see an agent get the same answers from the model.
2. [Entities and relations](02-entities-and-relations.md): cells and versions, handles, both ends of a relation,
   relationships that carry data, binding to a version, and query trees.
   * 2a. [Query reference](02a-query-reference.md): every part of a query tree (origins, conditions, projections,
     aggregates, groups, order, limits, versions, missing values, checks), each with an example that runs.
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
    - 13a. [Relationships with identity, and valid time](13a-identity-and-valid-time.md): an agreement corrected,
      annotated and quoted; a price that changes in the world from a date, read at a date and as of a version.

### The capstone

14. [One truth, many consumers](14-one-truth-many-consumers.md): one business definition (what counts as
    revenue) changed once, every consumer following it (queries, the agent interface, verified queries, the
    verbalization, audits, commit reports), a structural rule over the definition that every change of it is
    audited against, and history answering what it was before, who changed it and why; with a checklist, "is my
    model the source of truth?".
    * 14a. [A model over a legacy system of record](14a-a-legacy-system-of-record.md): the secondary path, an
      ontology over facts that stay in another database, synced by a job from a small SQLite CRM; what the copy
      keeps (rules at write, audits, history, checked reads, an agent held to the model) and what it loses (writes
      that bypass `proto_db`, history between syncs, who wrote a fact upstream, and a mapping the model does not
      check).

### The agent

15. [An agent over the model](15-agent-over-the-model.md): the real MCP server, started with a fixed attribution;
    what a language model receives; a round trip from `check_answerable` to `propose`; screening, propose-only
    and attribution as the boundary; verified queries; `describe` in a context window; a retry loop that answers the
    whole question or says what it dropped; one answer policy over unmatched words, errors, warnings and caveats;
    the server beside a live application, a host configuration, and a reviewers' queue under a stricter acceptance
    policy.
    * 15a. [Evaluating an agent](15a-evaluating-an-agent.md): does the agent answer settled questions the way the
      owners do? An evaluation set tied to verified queries, a recorded run, exact scoring at one version, the
      agent's own trees run again, and a report that checks itself; what such a figure does not claim.
16. [Who may see what, and who answers for it](16-who-may-see-what.md): a type's scope (a key such as the owner or
    the business unit, a parent, or shared), principals, roles and bindings as data in the system module `proto`, a
    session opened with a principal that reads only its slices at every step and from an index, the agent interface
    behind a credential's key (`whoami`, raw mode refused, refusals served inside the slice), and the authenticated
    principal of a commit beside its declared attribution; what the rule does not do.
    * 16a. [Serving an agent over HTTP](16a-serving-an-agent-over-http.md): the demonstration database, a server
      that reads every call as the principal of the key it presents (and a call with no key as an anonymous
      principal the operator names), the same tools over Streamable HTTP, what one call may cost (an evaluation
      budget, a request size, a rate per key), a storage opened read-only; what this does not do.
17. [An agent that acts](17-an-agent-that-acts.md): trying a write first, without effect: `db.dry_run(fn)` runs the
    write and everything its commit would check (the commit report, the audits of what it makes stricter, the
    principal) and stops before anything is saved; the answer as of the version it read; the agent's `propose` with
    `dry_run=True`; why an abort is not a dry run. Then the agent's one write: the intents its roles open, each with
    its agent mode (`never`, `propose`, `allowed`), `intents` and `apply_intent`, a request a person accepts or
    refuses, an idempotency key that makes a retry safe, and refusals that say nothing of another slice; whose
    rights an intent's code reads with (`runs_as`: the caller's by default, the confused deputy it avoids, and an
    intent declared `definer` on purpose).
    * 17a. [Reviewing a proposal](17a-reviewing-a-proposal.md): the impact report of a proposed change, computed on
      the current data by one dry run: the verified queries whose figures move (before and after), the rules that
      gain offenders, the scopes, principals and intents it widens or opens, what a migration converts or fails on;
      bounded by a budget that says what it did not run; the part an agent reads; what this does not do.

## Reading paths

* **A Python developer starting a model:** 0, 1, 1a (it includes the application's start-up), 2, 2a, 3, 4, then 8
  to 14 in order. Chapters 5 to 7 when your
  model has several modules or history to keep.
* **A builder of AI agents or data products** ("one definition everyone uses"): start with the quickstart at the
  top of 15, which points to the four sections that show the whole agent picture (the server, one round trip, the
  answer policy, the boundary); then 0 (with its comparison with semantic layers and knowledge graphs), 1, 1a, 2a,
  3, 8 (to the end of "Asking before answering"), 9, 10 (levels, reports, caveats), 14, 14a if your facts live in
  another database, 15 and 15a; 16 and 16a to serve it to callers you do not know; 17 to let it try a write first, and act; 17a
  to review what a proposal would change before accepting it.
* **A course:** every chapter in order; each ends with exercises and worked solutions.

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
