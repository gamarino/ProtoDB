# Glossary

Every term the [semantic model tutorial](README.md) uses, with a one-line definition and the chapter that teaches
it. Chapters link a term here the first time they use it. Terms are in alphabetical order; a term in *italics*
inside a definition has its own entry. Four companion pages go with the chapters: [1a](01a-your-first-model.md), a
model of your own; [2a](02a-query-reference.md), the query reference, which every query term below points to;
[14a](14a-a-legacy-system-of-record.md), a model over a legacy system of record; and
[15a](15a-evaluating-an-agent.md), evaluating an agent.

The one idea behind all of them is chapter 0's: the model is the **source of truth** for what the business
means and which rules hold, and every consumer (code, query, report, agent) reads it instead of keeping a copy.

## A

### abstract type
A type declared with `__abstract__ = True`: no entity is of the type itself, only of its *subtypes*.
Taught in [13](13-richer-models.md).

### accept
The act that makes a *proposed* *statement* part of the model, by writing an accepting statement that
supersedes it; until then, the proposal changes nothing anyone reads. Taught in
[9](09-statements-and-attribution.md).

### acceptance policy
The hook `accept_policy(statement, attribution)` that decides who may accept, replace or retract; the default
refuses when the *attribution* has an `on_behalf_of` (an agent acting for a person). It guards against mistakes,
not adversaries. It is code of the process that accepts (`ObjectSpace(..., accept_policy=...)`), not part of the
database. Taught in [9](09-statements-and-attribution.md); a stricter one (a review board, no self-acceptance) in
[15](15-agent-over-the-model.md).

### agent experiment
The measured comparison of an agent's answers with and without the catalog (`docs/kit/semantic/agent-experiment.md`).
Two runs are reported, neither at the protocol's scale:
- 2026-11-18: the demo's company, one model, one run per question.
- 2026-12-02: the ERP question set, two models, the three modes, two runs per question. Here the catalog arm
  answered the questions about order-state codes, and the raw arm declared every one of them not answerable.

Taught in [8](08-one-question-one-tree.md).

### agent interface
The operations an AI agent calls through a tool server (`proto_db.agent.operations`): `list_entities`, `describe`,
`check_answerable`, `query`, `check_query`, `verified_queries` and one write, `propose`. It *withholds* personal and
secret values. Taught in [1](01-declaring-a-model.md), [8](08-one-question-one-tree.md),
[9](09-statements-and-attribution.md), [14](14-one-truth-many-consumers.md) and, behind the real *tool server*,
[15](15-agent-over-the-model.md); for a caller with a *principal*, `intents`, `apply_intent` and `intent_requests`
in [17](17-an-agent-that-acts.md).

### agent mode
What an agent may do with an *intent*, declared with `@intent(..., agent=...)`: `never` (the default: only a person or
a trusted application applies it), `propose` (an agent records an *intent request* that a person accepts or refuses)
or `allowed` (an agent whose roles open the intent applies it, through `apply_intent`). Catalogued as the intent
record's `agent`, and listed by `intents` beside whether the intent applies now. Taught in
[17](17-an-agent-that-acts.md).

### agent surface
Everything an agent can reach through the *agent interface*: every tool, its arguments and every field of its
answers and refusals, each classified as `scoped` (served under a caller's scope), `model` (the same for every
caller) or `refused` (never served to a scoped caller) in one table, `proto_db.agent.surface.TOOLS`, that every call
goes through. Taught in [15](15-agent-over-the-model.md).

### aggregate
An `Aggregate` attribute: a sum or a count over a *relation*, optionally with a condition (`where`). In a query tree,
also the `aggregate` key (`sum`, `count`, `min`, `max`, `avg`). Taught in [1a](01a-your-first-model.md); in depth in
[3](03-computed-and-aggregates.md) and [8](08-one-question-one-tree.md).

### alias
The old name an element keeps after a rename: still resolved on read, refused for writes once the *migration*
is complete. Taught in [11](11-migrations.md).

### alt_label
A *statement* kind that adds a synonym to an element (a type is also called "deal"). Taught in
[9](09-statements-and-attribution.md).

### anonymous principal
The *principal* a call that presents no key reads as, named by the operator (`anonymous=`, `--anonymous`). Allowed
only on a read-only server, so no write tool is offered to it; a key that does not authenticate is refused, never
read as anonymous. Taught in [16a](16a-serving-an-agent-over-http.md).

### answer policy
The rules an agent's host follows before it answers: every word grounded in the model or declared unanswered; an
error never answered; warnings and caveats answered and stated; the version named; a zero checked before it is
said. Taught in [15](15-agent-over-the-model.md).

### as-of read
A read of an earlier version of the database through a session over `Database.snapshot_at(version)`: the data,
the *catalog* and the modules of that moment. Taught in [7](07-history.md).

### atom
A record of a *Relationship* that has no identity of its own: found by its ends, never updated in place (a change
is a removal and a new atom), and nothing can point at it unless the relationship is *identified*. The queries
tutorial uses the word for any stored object. Taught in [13](13-richer-models.md) and
[13a](13a-identity-and-valid-time.md).

### attribution
The record of who made a commit: `agent`, `on_behalf_of`, `activity`, `source`. It is stored with the version,
not in the data, and it is **declared, not authenticated**. The words follow W3C PROV, where the `agent` is whoever
acted: a person, a program or an AI agent alike. Taught in [0](00-why-a-model.md) and
[9](09-statements-and-attribution.md).

### audit
A check of an operational *rule* over every stored entity of its type, which writes a *validation report* about
one version. An install or a *promotion* that makes the model stricter runs an audit first. Not an audit trail: the
record of who changed what is *attribution* and *history*. A structural rule cannot be audited (`audit` refuses
it); what a raw write left is found by a query. Taught in [6](06-schema-evolution.md) and
[10](10-rules-and-reports.md).

### audited
The *rule level* of an *operational rule* that is checked on each write, like `warned`, and also over every stored
entity when an *audit* runs. Taught in [10](10-rules-and-reports.md).

### authenticated attribution
The fields of a commit's *attribution* that the database fills and no caller may set: `principal` (the *principal*
the commit was made through), `answerable` (who answers for it at that moment) and `credential` (the identifier of
the key it authenticated with). They sit beside the declared fields; a mismatch with the declared `agent` is kept
and shown in `history`, never refused. A caller that sets one is refused with `attribution.authenticated_field`.
Taught in [16](16-who-may-see-what.md).

## B

### backfill
Rewriting stored entities in the shape a *migration* declares, in batches of ordinary commits; idempotent and
resumable. Taught in [6](06-schema-evolution.md) (by hand) and [11](11-migrations.md).

### baseline
The agent interface as it was on 2026-11-18 (`describe(..., baseline=True)`, the server's `--baseline`), kept so that
a later *agent experiment* compares like with like. Taught in [8](08-one-question-one-tree.md).

### binding
How a *role* refers to an entity: by identity (the default; it reads the current *version*), by version
(`binding="version"`; it reads the version the entity had when the link was made) or by lineage
(`binding="lineage"`; it reads the member of the target's *lineage* in force at the date read). Taught in
[2](02-entities-and-relations.md) and [13a](13a-identity-and-valid-time.md).

## C

### cardinality
How many entities an end of a *relation* holds: `one`, `optional`, `many`, `some`, or bounds such as `1..20` and
`3..*`. On `A.r`, a relation of `A` to `B`, `X-to-Y` says "X of A for each B, and Y of B for each A"
(`Opportunity.owner` is `many-to-one`: many opportunities for each user, one user for each opportunity). Taught in
[1a](01a-your-first-model.md); in depth in [2](02-entities-and-relations.md) and [13](13-richer-models.md).

### catalog
The composed description of the model, stored in the database (root `__semanticCatalog`) by installing modules.
A program in another language reads it without the Python code (format spec); a Python process that opens the
database also imports the listed modules' code, to verify it against the catalog (chapter 5, and chapter 15 for the
agent server). Taught in [1](01-declaring-a-model.md).

### caveat
A warning that travels with the rows of a query answer: an operational rule (or a *caveats* note) that governs an
attribute the query read, with its latest report; with `since`, a `definition_changed` caveat for each element the
query read whose definition changed since that version. Taught in [7](07-history.md), [8](08-one-question-one-tree.md)
and [10](10-rules-and-reports.md).

### cell
The stored home of an entity: a `MutableObject` named `Type#identity` whose value is the entity's current
record. Taught in [2](02-entities-and-relations.md).

### check_answerable
The agent-interface operation that says which words of a question the model knows (by name, label, synonym or
hidden label), which are values an attribute declares (*grounded*), and which it does not. Taught in
[0](00-why-a-model.md) and [15](15-agent-over-the-model.md).

### check_query
The check of a query tree against the model's meaning before it runs (units, declared values, direction of
relations), returning diagnostics with suggested repairs. Taught in [8](08-one-question-one-tree.md).

### checked query
A query asked of the model before it runs: in a program, `check_declared` and `diagnose` first (the helper
`checked_query` of [1a](01a-your-first-model.md)); for an agent, *check_query*, or `query` with `checked=True` (the
server's `--checked`). A plain `query` refuses only undeclared names, kinds that do not go together and a comparison
that can never match; a value outside a described list and a unit finding (units that do not add up, or a unit
that cannot be checked) it carries in its `diagnostics` beside the rows, without refusing. Taught in
[1a](01a-your-first-model.md), [8](08-one-question-one-tree.md) and [15](15-agent-over-the-model.md).

### checked read
A read of an attribute that refuses a name the model does not declare, where `version.name` answers `None`: the
helper `read` of [1a](01a-your-first-model.md), which asks `describe`. The plain read cannot refuse by design;
`proto_db` has no opt-in strict reader built in. Taught in [1a](01a-your-first-model.md) and
[2](02-entities-and-relations.md).

### commit order
The order in which *statements* compose: the version their commit produced, then their position in it. Every
process reads it alike. Taught in [9](09-statements-and-attribution.md).

### commit report
The reports of `warned` and `audited` rules that a commit's writes violated, stored with that version; the next
commit's replaces it as "the last commit's", and each finding also stays with its rule as a *write report*. Taught
in [10](10-rules-and-reports.md).

### composition
The model a database describes: the catalog composed from every installed module, each element with its
*provenance*, independent of the installation order. Taught in [5](05-modules-and-composition.md).

### computed attribute
A `Computed` attribute: an expression over the entity's own data, evaluated on each read and never written. Taught in
[1](01-declaring-a-model.md); in depth in [3](03-computed-and-aggregates.md).

### conflict (of statements)
Two accepted statements in force with the same subject, kind and *specificity* and different values; `describe`
reports both and applies neither. Not to be confused with a *write conflict*. Taught in
[9](09-statements-and-attribution.md).

### confused deputy
A program with more rights than its caller that the caller uses to reach what the caller may not: an *intent* that
read every record, applied by an agent of one slice, could copy a figure of another slice into a record the agent
reads. An intent runs as its caller by default (*runs_as*) so that it cannot be one. Taught in
[17](17-an-agent-that-acts.md).

### consumer
Anything that reads the model to do its work: a program's query, a report, a form, an *agent*, an audit. A
consumer that reads instead of copying follows every change of the model. Taught in [0](00-why-a-model.md) and
[14](14-one-truth-many-consumers.md).

### conversion
The expression a *migration* uses to turn an old stored value into the new shape, applied on read; a pure function
of stored data. Taught in [11](11-migrations.md).

### copy that drifts
A definition or rule kept outside the model (in code, a report, a prompt, a wiki) that stays in use after the
model changes. Each chapter has a box on one. Taught in [0](00-why-a-model.md) and [14](14-one-truth-many-consumers.md).

### coverage
`coverage(type)`: how many entities hold a value of each attribute, and the source of each entity's current
version, read from the commits' *attribution*: the attribution's `source` when the commit declares one, else its
`agent`, else `None` (unknown). Taught in [0](00-why-a-model.md).

### credential
A `proto.Credential`: an identifier, an expiry and the SHA-256 digest of a secret, issued for one *principal*
(`scopes.issue_credential`). The key an MCP server is started with is `identifier:secret`; the secret is never
stored. Taught in [16](16-who-may-see-what.md).

## D

### data module
A module whose content is data: a `data_extension` *statement* that declares fields, roles, computed attributes
or operational rules without code, or a `data_type` statement that declares a new entity type. Taught in
[12](12-data-modules-and-notes.md).

### data type
An entity type declared by a `data_type` *statement* (`declare_type`) instead of by code: its supertypes, fields,
computed attributes, roles and rules. Once accepted, its records are created, read, queried, noted and reclassified
like a code type's, and their class is built from the catalog, so a process with no code for the type reads them.
Its name is perennial: a migration retires it, nothing retracts it. Taught in [12](12-data-modules-and-notes.md).

### defined_concept
A *statement* kind that adds a read-only attribute evaluated from an expression; replacing it changes what every
consumer computes, and the statements that describe it (a *definition*, a label) stay in force on it. A replacement
that changes what a structural rule reads is audited over the stored data, as a *promotion* is. Taught in
[9](09-statements-and-attribution.md) and [14](14-one-truth-many-consumers.md).

### definition
A *statement* kind whose value composes into an element's *meaning*. Taught in
[9](09-statements-and-attribution.md).

### describe
`describe(type)`: the composed declaration of a type as plain data (attributes, relations, rules, intents,
provenance, notes, reports, migrations). The first question to ask the model. Taught in
[1](01-declaring-a-model.md).

### described
The *rule level* of a rule that is catalogued and verbalized, and never checked at write time. Taught in
[10](10-rules-and-reports.md).

### diagnostic
One finding of *check_query*: a code (`mixed_units`, `undeclared_value`, `wrong_direction`, `many_step`, `caveat`,
`wrong_kind`, `not_computed`),
a severity (an error refuses the query, a warning qualifies it), the path in the tree and a repair; `diagnose(session,
tree)` returns them in a program. Taught in [1a](01a-your-first-model.md) and [8](08-one-question-one-tree.md).

### disjoint
Two types no entity may belong to at once (`__disjoint_with__`). Taught in [13](13-richer-models.md).

### dry run
Evaluating a proposed *migration*'s conversion over a snapshot, writing nothing, to see what it would convert and
where it would fail (`migrations.dry_run`). Taught in [11](11-migrations.md); for any write, see *dry run of a
write*.

### dry run of a write, dry_run
Running a write and everything its commit would check (the commit report, the audits, the *principal*), then
stopping before anything is saved: `db.dry_run(fn)` answers the result, the reports, the warnings and the refusal,
with the version it read, and leaves no version, byte, cell, statement or history entry behind. On the same version
the real commit answers the same; it reserves nothing. The agent's `propose` takes `dry_run=True`. Taught in
[17](17-an-agent-that-acts.md).

## E

### E1-E6, E1
The six principles of the evolving model (in `docs/design-principles.md`): E1 one primitive (every change of
meaning is an attributed *statement*); E2 the commit trusts structure only; E3 names are *perennial*; E4 model
changes are safe under any schedule; E5 absent stays the evolution signal (`None`); E6 evidence before mechanism.
Taught in [9](09-statements-and-attribution.md) to [12](12-data-modules-and-notes.md).

### enforcement boundary
Where *scope declarations* hold: in a *semantic session* opened with a *principal* and in the *agent interface* that opens
one. Code that opens the storage, or an unscoped session, is trusted and sees everything. Taught in [16](16-who-may-see-what.md).

### entity
A thing the business tracks (a user, an opportunity), stored in a *cell* and read as a *version*. Taught in
[1](01-declaring-a-model.md); in depth in [2](02-entities-and-relations.md).

### entity type
A concept of the model (`erp.Opportunity`), declared by a class with a *registry name*, a *meaning*, a label and
attributes. Taught in [1](01-declaring-a-model.md).

### Enum, Enumeration
`Enum(...)` lists the values of a field. Unnamed, the list is catalogued and not enforced; a named `Enumeration`
is shared by every field that names it and is enforced (structural) or described. Taught in
[1](01-declaring-a-model.md) and [13](13-richer-models.md).

### evaluation (of an agent)
The operator's measurement of whether an agent answers settled questions the way the model's owners do: an
*evaluation set* (a file of questions, each tied to a *verified_query* or marked not answerable), an agent's
recorded answers and usage logs, scored exactly at the version each run read (`python -m proto_db.agent.evaluate`). It is no agent
tool and publishes no accuracy figure. Taught in [15a](15a-evaluating-an-agent.md).

### evaluation budget
What one call may cost: `budget_records=` counts every record the evaluation reaches, inside the caller's slice,
and `budget_seconds=` checks the clock as it goes; over either the call stops and is refused with
`budget.exceeded`, naming the limit and not the data. Beside it, `max_request_bytes=` and `rate=` (calls per key
per minute) refuse before anything runs. Taught in [16a](16a-serving-an-agent-over-http.md).

### expression language
The small neutral language of computed attributes, aggregates' conditions, invariants and preconditions: paths,
constants, arithmetic, comparisons, `and`, `or`, `not`. Taught in [3](03-computed-and-aggregates.md) and
[8](08-one-question-one-tree.md) (division).

### Extension
A class with `__extends__` that adds elements to a type another module declared, without editing it. Taught in
[5](05-modules-and-composition.md).

### extent
Every entity of a type, as the origin of a query: `["extent", "erp.Opportunity"]`. Its order is not meaningful, so a
query over it that returns several rows says `order_by`. Taught in [2](02-entities-and-relations.md) and
[2a](02a-query-reference.md#origins-from).

## G

### grounded
A word of a question that `check_answerable` finds among the values an attribute declares ("won", a value of
`stage`): a value of the model, written in a query as a constant, not a term. Only declared values ground a word;
stored data is never searched. Taught in [15](15-agent-over-the-model.md).

### group_by, order_by (and limit)
The query-tree keys that split rows into groups (an aggregate per group), order the rows or groups, and keep the
first ones. A `limit` shortens what is returned, never what the query reads. Taught in
[8](08-one-question-one-tree.md).

## H

### handle
The identity of an entity, which never changes: what `create` returns and what `update`, `link` and a query's
`["cell", name]` take. Its `.name` is the name of its cell, not a field called `name`. Taught in
[1a](01a-your-first-model.md); in depth in [2](02-entities-and-relations.md).

### hidden_label
A *statement* kind: a text that matches a term in `check_answerable` and is never shown. Taught in
[9](09-statements-and-attribution.md).

### hint
One sentence in a *refusal as data* on how to recover: fixed text per code, or the text a declared rule states with itself
(`Invariant(..., hint=...)`), never built from stored values. See *refusal as data*. Taught in
[15](15-agent-over-the-model.md).

### history
Every commit is a version of the whole database, model included, and old versions stay readable. Taught in
[7](07-history.md). For an agent, the `history` tool gives the *statements* about an element over time: what each
did, why, in which version and under whose *attribution*, screened like `describe`; `describe` with `as_of` reads
the model as an earlier version declared it. Taught in [15](15-agent-over-the-model.md).

## I

### idempotency key
A name the caller gives a call of `apply_intent` (`idempotency_key=`), so that retrying it never applies the intent
twice: the first answer is recorded with the version that committed it (`proto.IdempotencyKey`, one cell per
*principal* and key), a retry answers it again with `replayed` true, two concurrent calls conflict and the second
reads the first answer, and the key reused for another call is refused. A *dry run of a write* reads a used key and
never records one; keys are kept forever. Taught in [17](17-an-agent-that-acts.md).

### identified relationship
A relationship declared `__identified__ = True`: each of its atoms lives in a cell of its own, so it is updated in
place, read as of any version, carries notes and may be the target of another relationship's role. Taught in
[13a](13a-identity-and-valid-time.md).

### impact report, impact_report
What a proposed change of the model would move, on the current data: the verified queries that answer differently,
with their figures before and after, the rules that gain offenders, the types whose scope changes, the *principals*
whose visible slice widens, the intents whose agent mode changes or that come to run as their definer (*runs_as*),
what a migration converts or fails on, and what the commit would say. `impact_report(db, change)` computes it by one
*dry run of a write*, names the version it read and stores nothing; it runs within a budget, lists in `not_run` what it did not compute, and never shows a partial
figure. An agent asks for it with `propose(impact=True)` or the `impact` tool and reads its part only. Taught in
[17a](17a-reviewing-a-proposal.md).

### install
`tr.install_module(name)`: a commit that composes the module (and those it depends on) into the *catalog*. An
install that would make stored data violate the model is refused by its *audit*. Taught in
[1](01-declaring-a-model.md) and [6](06-schema-evolution.md).

### intent
A method of the model with a meaning and a precondition (`requires`), invoked by name; the model's statement of
how an entity should change. Taught in [4](04-validation-and-intents.md); applied by a *principal* whose roles open
it, with its *agent mode* and *runs_as*, in [17](17-an-agent-that-acts.md).

### intent request
The record (`proto.IntentRequest`) of an agent asking a person to apply an *intent* declared `propose`: the target, the
intent, the arguments, who asked and with what *attribution*. A person accepts it (`intents.accept_request`: the
intent is applied under the person's own roles, scope and attribution, its `requires` checked again) or refuses it
with a reason; either decision is a record beside the request, which is never rewritten, and a request is decided
once. Taught in [17](17-an-agent-that-acts.md).

### invariant
An `Invariant`: a rule as an expression, in `__constraints__`. Structural (enforced at every write) by default;
operational with `enforced=False` and a *rule level*. Taught in [4](04-validation-and-intents.md) and
[10](10-rules-and-reports.md).

## K

### key
`__key__`: the fields that identify an entity of a type. On an entity type it names them and is not checked: it
does not make them unique, and the model has no uniqueness rule across a type (SQL's `UNIQUE`). On a
*Relationship*, a key is unique among the relationships one entity of its first role holds, enforced at commit.
Taught in [1](01-declaring-a-model.md), [1a](01a-your-first-model.md) and [13](13-richer-models.md).

### known disclosure
What a *scope declaration* cannot hide and therefore declares: a key unique across slices (`unique_across_slices`), whose
refusal of a duplicate says the value exists in another slice. `describe` lists them under `known_disclosures`.
Taught in [16](16-who-may-see-what.md).

## L

### layer
One of the three parts the model composes from, in a fixed order: code modules, then data-defined extensions,
then the other accepted statements. Only the code layer is verified against the running code. Taught in
[9](09-statements-and-attribution.md) and [12](12-data-modules-and-notes.md).

### lifecycle
The allowed transitions of a field's values (`transitions=`), enforced on every semantic write that changes it.
Taught in [13](13-richer-models.md).

### lineage
The records that succeeded one another in the world: `supersede` ends a record's period and links its successor to
it, in both cells. Not the data lineage of a catalog (where a derived value came from). A role declared
`binding="lineage"` follows those links to the member whose period holds at the date read (the session's
`valid_at`, a query's, or else today's date in UTC, so that without a date the same version can answer differently
on another day); `lineage(handle)` lists them in order. Taught in
[13a](13a-identity-and-valid-time.md).

### link, unlink
The session operations that change a *relation*; both ends move together in the same transaction. Taught in
[2](02-entities-and-relations.md).

## M

### maintained aggregate
An *aggregate* with `maintained=True`: stored on the entity and moved by every change of the relation in the same
transaction, so reading it is free and writing the relation also writes its owner. Its terms read only the member's
own attributes. Taught in [3](03-computed-and-aggregates.md).

### meaning
The sentence that says what an element is (`__meaning__`, `meaning=`); it composes with accepted *definition*
statements. Taught in [1](01-declaring-a-model.md).

### migration
A declared change of an element (`rename`, `change_type`, `retire`, `reclassify`, `tighten`, `relax`,
`promote_note`, ...), recorded as a *statement* and applied on read by a *conversion*; states `declared`,
`backfilling`, `complete`. In chapter 6, also the ordinary code that fills in a new field. Taught in
[6](06-schema-evolution.md) and [11](11-migrations.md).

### module, registry module
A Python module that calls `proto_db.registry.module(name)` and declares types; the database stores only its
name. Taught in [1](01-declaring-a-model.md) and [5](05-modules-and-composition.md).

### module set
The modules installed at a version, recorded in that version's catalog. Taught in [7](07-history.md).

## N

### navigate
`navigate(entity, role)`: the entity or members at the other end of a relation. Taught in
[2](02-entities-and-relations.md).

### NO_VALUE (and UNKNOWN)
The two opt-in values (`unknown_allowed=True`) that distinguish "there is none" from "nobody knows yet"; `None`
still means absent. Taught in [10](10-rules-and-reports.md).

### not_enforced
What `describe` says of a relationship key or a structural invariant of a relationship that a catalog written by
an earlier release states: it reads as described, and is enforced only after a *promotion* audits the stored
atoms. Taught in [10](10-rules-and-reports.md) and [13](13-richer-models.md).

### note
A value an entity carries under a name its type does not declare, in a separate namespace (`note`, `notes()`);
never a field in disguise. Taught in [12](12-data-modules-and-notes.md).

## O

### on_behalf_of
The *attribution* field that names the person an agent acts for. Taught in [9](09-statements-and-attribution.md).

### operational rule
A rule that never refuses a commit; it is `described`, `warned` or `audited`, and what it reports is about a
moment, not a guarantee. Taught in [0](00-why-a-model.md) and [10](10-rules-and-reports.md).

## P

### perennial name
A name in the model is never removed and never reused (principle E3). Taught in [11](11-migrations.md).

### precondition
What a transaction read, recorded so that its commit conflicts when a concurrent commit changed it; the reason a
*maintained aggregate*, an install audit or a promotion is safe under concurrency. Taught in
[3](03-computed-and-aggregates.md) and the [concurrency chapter](../05-concurrency.md) of the complete tutorial.

### principal
A person, an agent or a service that a session reads for: a `proto.Principal` of the system module `proto`, with
its roles (`proto.Role`, each listing the types it may read; not a relationship's *Role*) and its bindings (per scope
dimension, `company` or `owner`, the values it may read; not a role's *binding*). `semantic(tr, principal=...)`
opens a read-only session that reads through its *scope declaration*. Taught in [16](16-who-may-see-what.md); the
intents a role opens, the one write of such a session, in [17](17-an-agent-that-acts.md).

### promote, promotion
Making a model stricter over stored data (a field required, an operational rule structural, a bound narrower)
after an *audit* in the same transaction finds no violation; recorded as a `tighten` *migration*. Taught in
[6](06-schema-evolution.md), [10](10-rules-and-reports.md), [11](11-migrations.md) and
[14](14-one-truth-many-consumers.md) (a rule over a defined concept).

### propose
Writing a *statement* with status `proposed`; the one write of the model an agent has through the agent interface
(its writes of data are intents, with their *agent mode*). Taught in [9](09-statements-and-attribution.md).

### provenance
Which modules (or data modules) declared an element, listed with it by `describe`. With *attribution*, the answer to
"where does this come from?". Taught in [1](01-declaring-a-model.md); in depth in [5](05-modules-and-composition.md).

## Q

### qualifier
A map that scopes where a *statement* holds (`{"business_unit": "retail"}`); a read passes the qualifiers that
apply to it. Qualifiers scope words (definitions, labels, notes), never computations: queries read the model without
qualifiers, so a *defined concept* with qualifiers is refused. Taught in [9](09-statements-and-attribution.md).

### query tree
A query in the JSON form every language and agent uses: `from`, `where`, `select`, `aggregate`, `group_by`,
`order_by`, `limit`, `as_of`, `since`. Every answer carries the version it read. Taught in
[1a](01a-your-first-model.md); in depth in [2](02-entities-and-relations.md) and [8](08-one-question-one-tree.md);
every part is in the [query reference](02a-query-reference.md).

## R

### read-only storage, storage opened read-only
`FileStorage(path, read_only=True)`: opens an existing space and never writes. Every write path refuses with
`store.read_only`, and its file-system adapter refuses too; it never creates a space, so a path that holds none is
refused and `create=True` beside it is refused. The public server opens its space this way. Taught in [16a](16a-serving-an-agent-over-http.md).

### reclassify
Changing an entity's type to a subtype (and back) while it keeps its identity, history and links. Taught in
[11](11-migrations.md).

### refusal as data, refusal code
An error as an agent can act on it: `{"code", "rule", "field", "message", "hint", "entity", "values", "retry"}`
(`proto_db.agent.operations.refusal`). The code names the rule that refused (`query.unknown_attribute`,
`proposal.limit`, `rule.required`), never the exception's class; `retry` says whether the same call can succeed
(`never`, `after_change`, `later`). The codes, hints and retries are one table, `proto_db.refusals.REFUSALS`. A
failure that is not the caller's stays content-free: its code names only its kind. Taught in
[15](15-agent-over-the-model.md).

### registry name
The name the database stores for a type (`__type_name__`, such as `erp.Opportunity`). Taught in
[1](01-declaring-a-model.md).

### relate, unrelate
The session operations that create an atom of a *Relationship* with every role and remove one (by its version, or
by its roles and fields) from every end that holds it; both are ordinary semantic writes, checked like any other.
Taught in [2](02-entities-and-relations.md) and [13](13-richer-models.md).

### relation
A link between two entity types, declared once with its inverse (`Relation`), navigable from both ends. Taught in
[1](01-declaring-a-model.md); in depth in [2](02-entities-and-relations.md).

### Relationship, RelationTo (and its Role ends)
A relation that carries data (`Relationship`), its ends (`Role`), and how each end entity sees it
(`RelationTo`). Taught in [2](02-entities-and-relations.md).

### relax
The declared *migration* that turns a structural rule operational; the converse of `tighten`. Taught in
[10](10-rules-and-reports.md).

### replace
Writing a new accepted *statement* that supersedes one in force, with a reason. Taught in
[9](09-statements-and-attribution.md); [14](14-one-truth-many-consumers.md) changes a business definition with one.

### retire
A *migration* that hides an element from current reads and `describe`, and keeps its name taken. Taught in
[11](11-migrations.md).

### retract
Taking back an accepted *statement* with a reason, which changes what readers see; retracting a replacement brings
back what it replaced. Not to be confused with *withdraw*, which closes a proposal nobody accepted. Taught
in [9](09-statements-and-attribution.md).

### rule level
How strongly the database holds a rule: `structural` (refused at commit), or one of the operational levels
`described`, `warned`, `audited`. A `rule_level` *statement* changes an operational level; only a migration
(`tighten`, `relax`) crosses into or out of structural. Taught in [10](10-rules-and-reports.md).

### rule_exception (an exception to a rule)
A *statement* that exempts one entity from an operational rule, with a reason. A structural rule admits none.
Taught in [10](10-rules-and-reports.md).

## S

### runs_as
Whose rights an *intent*'s code reads with when a *principal* applies it, declared with `@intent(..., runs_as=...)`:
`"caller"` (the default: its `get`, navigation and the aggregates it reads see only the principal's slice) or
`"definer"` (it reads every record, as the module that declares it would; an explicit escalation, listed by
`describe`, `intents` and `whoami`). In both, what it writes is checked against every record. Taught in
[17](17-an-agent-that-acts.md).

### scope declaration, scoped session
A type's declaration (`__scope__ = Scope(...)`) of which stored value puts a record in a slice: a key per
dimension (`Scope(owner="owner")`), a parent (`Scope(through="order")`) or `shared`. A record is visible to a
*principal* when one of its roles reads the type (a `shared` type needs no role) and, for every dimension the
principal is bound on that the type keys, the record's value is among its bindings; anything else reads as absent.
A type with no scope is closed to principals. Everything else a scoped answer says (counts, plans, history,
listings, the vocabulary of `check_answerable`) is computed inside the slice. Taught in [16](16-who-may-see-what.md).

### scope index
The marker cells (`~scope#<dimension>#<digest>#<cell>`) that serve a scoped *extent* by a field key: a range of
cell names, read through a transaction with a precondition on that range only. It keeps itself: every semantic
write maintains it, the install that adds a field key builds it and reports the records without a value, and a
commit heals the cells written outside the semantic layer. A role key needs none: its inverse is the index.
Taught in [16](16-who-may-see-what.md).

### semantic session
`semantic(tr)` or `semantic(snapshot)`: the object through which a program creates, reads, changes and asks
about entities through the model. Taught in [1](01-declaring-a-model.md).

### sensitivity
A field's classification (`personal`, `secret`); the agent interface withholds such fields, and refuses a query
that filters, groups, sorts or totals by one. It is not access control, and a personal value is never erased from
the history. Taught in
[1](01-declaring-a-model.md).

### since
The query key that names the version a series started at (a `ref`, or a version number): the answer carries a
`definition_changed` *caveat* for each element it reads whose definition differs between that version's catalog and
the catalog it reads, with the statements that changed it. Taught in [7](07-history.md); every field is in the
[query reference](02a-query-reference.md#a-series-across-versions-since).

### source of truth
The model is where meaning and rules live; consumers read it and are checked against it; data are facts checked
by its structural rules at commit. It is not authoritative for declared attribution, for what operational rules
merely report, or for facts no rule covers. Taught in [0](00-why-a-model.md); [14](14-one-truth-many-consumers.md) ends with a checklist.

### specificity
How many qualifiers a statement carries; among applicable statements, the more specific compose last. Taught in
[9](09-statements-and-attribution.md).

### statement
An attributed, write-once record about an element of the model (`kind`, `subject`, `value`, `qualifiers`,
`status`); every change of meaning stated in the database is one (principle E1). Not an RDF statement (a triple).
Taught in [9](09-statements-and-attribution.md).

### status
A statement's state: `proposed`, `accepted`, `superseded` or `retracted`. Taught in
[9](09-statements-and-attribution.md).

### storage key
The key an attribute is stored under; a change of type moves it to a fresh key (`amount~1`), so a record's shape
says which migrations apply. Taught in [11](11-migrations.md).

### Streamable HTTP
The MCP transport over HTTP that `proto_db.agent.http.serve_http` serves at `/mcp` (`python -m proto_db.agent
--http`, the optional extra `agent-http`). Each request presents its own key, `Authorization: Bearer
identifier:secret`, and reads as that key's *principal*, or as the *anonymous principal*. Taught in
[16a](16a-serving-an-agent-over-http.md).

### structural rule
A rule enforced at commit: a write through the semantic session that breaks it is refused, whoever wrote the program,
and no exception is taken. A raw write of a stored record (`tr.set_mutable`) is not checked. Taught in
[0](00-why-a-model.md), [4](04-validation-and-intents.md) and [10](10-rules-and-reports.md).

### subtype, supertype
A type declared as a subclass of another inherits its elements and is accepted wherever the supertype is.
Taught in [5](05-modules-and-composition.md).

### supersede
Two senses. Of a *statement*: what a replacement or an acceptance does to the statement it follows, which leaves
the composition and stays in the history. Of a record with a period of *valid time*: the session call
`supersede(record, instant, **changes)`, which ends the record's period at that instant and relates its successor
from then on, linked to it as its *lineage*. Taught in [9](09-statements-and-attribution.md) and
[13a](13a-identity-and-valid-time.md).

### synonym
Another word for a type (`__synonyms__`, or an *alt_label* statement); `list_entities` and `check_answerable`
match it. Taught in [1](01-declaring-a-model.md).

### system of record
The system whose writes are the authoritative facts. `proto_db` aims to be it, with the data derived from the model;
a model over another database's facts, loaded or synced into `proto_db`, is possible and secondary. Taught in
[0](00-why-a-model.md) and [14a](14a-a-legacy-system-of-record.md).

## T

### tighten
The declared *migration* that makes the model stricter (an operational rule structural, a field required, a bound
narrower), accepted only after an *audit*. Taught in [10](10-rules-and-reports.md) and [11](11-migrations.md).

### tool server
`python -m proto_db.agent`: a Model Context Protocol (MCP) server that offers the *agent interface* to an AI agent
as tools, over stdio, with the agent's attribution fixed at start. It offers `propose` and never `accept`. Taught in
[15](15-agent-over-the-model.md).

### trust
What every `query` answer of the *tool server* says about how it was produced, decided by the server and never by
the caller: `verified` (a *verified_query* run by reference, with who verified it and in which version), `checked`
(the server ran `check_query` on the tree in that call and found no error) or `unchecked`. `verified` means a person
accepted the tree, under the name their commit declared, as the agreed way of asking; it does not mean the tree was
proven correct. Taught in [15](15-agent-over-the-model.md).

## U

### unit
What a numeric attribute is measured in, written `<dimension>:<source>` (`currency:company`, "a currency amount, in
the company's currency"); when the source is a path of the entity, `check_query` refuses a sum that mixes units,
and when it cannot check the unit (the source is not a path, or reaches an entity), it says "unit not checked". Taught in [1](01-declaring-a-model.md) and [8](08-one-question-one-tree.md).

## V

### valid time
When a fact was true in the world, as opposed to when the database learned it (the *version*, read with an *as-of
read*). A type declares a period with `__validity__ = Validity(...)`; a query reads the world at a date with
`valid_at`, and a session opened with `semantic(tr, valid_at=...)` reads it at that date; a change in the world is a
`supersede` (which links the two records in a *lineage*), a correction an `update`. Taught in
[13a](13a-identity-and-valid-time.md).

### validation report
The result of an *audit*: the rule, the version checked, counts of checked, conforming and exempted entities, and
a sample of violators. It describes one version forever. Taught in [10](10-rules-and-reports.md).

### value_meaning
A *statement* kind that says what one value of a field means (`erp.SalesOrder.state=H`). Taught in
[9](09-statements-and-attribution.md) and [13](13-richer-models.md).

### verbalization
Plain sentences that say what a type's roles and rules state, derived from the model on every call and never
stored. Taught in [0](00-why-a-model.md) and [9](09-statements-and-attribution.md).

### verified_query
A *statement* that holds a question and the query tree that answers it, offered to agents for reuse. It may
declare named parameters, each with a value kind, which its tree reads as `["param", name]` and a reference binds
(`{"verified": id, "parameters": {name: value}}`). It is the ground truth of an *evaluation*. Taught in
[9](09-statements-and-attribution.md), [14](14-one-truth-many-consumers.md), [15](15-agent-over-the-model.md) and
[15a](15a-evaluating-an-agent.md).

### version
Two senses: a *version of an entity* is the record its cell holds at a moment (`get` returns one); a *version of the
database* is what one commit produced, model included. Taught in [1a](01a-your-first-model.md); in depth in
[2](02-entities-and-relations.md) and [7](07-history.md).

## W

### warned
The *rule level* of an operational rule that is checked on each write of an entity it concerns; a violation is
recorded in the *commit report* and the commit proceeds. Taught in [0](00-why-a-model.md) and
[10](10-rules-and-reports.md).

### whoami
The agent tool that tells a caller its own *principal*: its name, kind, roles, the types they open, the dimensions it
is bound and not bound on, and the sensitivities withheld from it. Taught in [16](16-who-may-see-what.md).

### withdraw
Closing a *proposed* statement without accepting it: a new statement with the status `superseded`. It changes
nothing anyone reads, so no *acceptance policy* applies. Taught in [9](09-statements-and-attribution.md) and
[14](14-one-truth-many-consumers.md).

### withheld, withhold
Not shown to an agent: a personal or secret attribute, and anything computed from one, never reaches the *agent
interface*, as a value, in a verified query or in a report's sample. Taught in [1](01-declaring-a-model.md) and
[9](09-statements-and-attribution.md).

### write conflict
`ProtoConflictError`: a commit refused because a concurrent commit changed what it read; `Database.run` retries
it. Taught in [3](03-computed-and-aggregates.md).

### write report
The latest commit report that found an operational rule violated since the rule's last *audit*, kept with the rule
until an audit or a later violating write replaces it; a *caveat* carries it as `write_report`. Taught in
[10](10-rules-and-reports.md).
