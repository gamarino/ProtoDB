# The semantic model tutorial

An in-depth tutorial on the semantic model of `proto_db`: a database that describes itself. A registry module
declares what each entity is, its fields, its relations in both directions, what is computed and what is
checked; installing the module writes that description, the catalog, into the database, where any program,
tool or agent can read it. The tutorial declares the ERP of the [complete tutorial](../README.md) (users,
groups, persons, opportunities, quotes) in `examples/tutorial/erp_model.py`, and extends it with the modules
`erp_forecast.py`, `erp_regions.py`, `erp_regions_required.py`, `erp_labels.py`, `erp_crm.py`, `erp_rules.py` and `erp_unknown.py` in the same directory.

It assumes chapters 1 and 3 of the complete tutorial; chapter 3 here also relies on its chapter 5
(concurrency), and chapters 5 and 7 on its chapter 8 (the runtime registry). Every chapter is executed by the
test suite, and every output shown is the one it printed. Each chapter also exists as a self-checking script
in `examples/tutorial/semantic/`:

```bash
python examples/tutorial/semantic/01_declaring_a_model.py
```

## Chapters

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
   entities, migrating the data, and what a module cannot change.
7. [History](07-history.md): as-of reads with the model and the modules of their time, and rereading the
   version a report read.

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

## Evolving the model

Chapters 8 to 13 are the tutorial of the [evolving semantic model](../../superpowers/specs/2026-11-30-semantic-model-evolution-design.md):
queries that answer a question in one tree, changes of meaning that carry their author, and rules whose strength
is stated, and models that change without a rewrite. They are written before the code, as drafts: a sample
whose API is not built yet is a `python-pending` block that names the task that will make it run, and is shown, not executed. As each task
lands, its samples become runnable and the chapter's script is generated, exactly as for chapters 1 to 7.

## Reference

* [Extensible models](../../source/tutorials/extensible-models.rst): parents, the runtime registry, C3 and its
  errors
* [Modelling data](../../source/tutorials/modelling-data.rst): values and entities, versioned records
* [The semantic-model kit](../../kit/semantic/README.md): the same ideas on a sales domain, with an agent over MCP
* [The registry chapter of the design guide](../../source/design-guide/registry.rst)
* [The evolving semantic model design](../../superpowers/specs/2026-11-30-semantic-model-evolution-design.md),
  the specification of chapters 8 to 13
* [The semantic model design](../../superpowers/specs/2026-11-15-semantic-model-mvp-design.md) and the
  [format spec](../../source/format-spec.rst), "Semantic catalog (format 6)"
