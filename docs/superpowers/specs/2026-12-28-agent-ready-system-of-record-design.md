# An agent-ready system of record, step 1: reading that is scoped and attributable

Date: 2026-12-29 (revision 3). The external review of 2026-12-26 compared proto_db (checkout `20bf8ef8`,
2.0.0rc7.dev0) with SORlean 0.4.0 (`callmefredcom/sorlean`, commit `2f9fc32`), a schema-first PostgreSQL ERP that
shares the thesis "the system of record is the product; applications and agents are replaceable heads". Its brief
proposed ten items, W1 to W10. Revision 2 (2026-12-28) checked that brief against the tree and corrected it. This
revision cuts it to the first step and keeps the rest as a documented backlog.

This brief is for the coding agent. It states what to build and how to tell when it is done. It does not fix the
internal design. Where it sketches one, the sketch is a starting point. The implementer records their calls as
decisions (D112 onward) for review, as the briefs of 2026-12-13 did. Item labels keep the review's numbering
(W0-W10), so each decision traces back to it.

## Why this step, and why only this

proto_db already does what SORlean cannot:

- the meaning of the data has a history;
- a past version reads with the model of its time;
- a correction is distinct from a change in the world (D107-D111).

What it cannot yet do is let more than one kind of caller read one database safely. An agent connected today sees
everything, and what it did is recorded only as its own declaration. Before an organisation lets an agent near
its data, it asks three questions:

- **What will it see?** Only what it is entitled to, by company, by owner. Today: everything.
- **Who answers for what it did?** An authenticated identity and a named person, not a declaration.
- **Can it recover alone when refused?** A refusal it can read as data, not prose.

Step 1 answers those three questions for **reading**. Writing by agents, change feeds and packaged extensions are
real capabilities, but nobody needs them yet. Each of them also pulls proto_db towards being the operational
system of record that a business runs, rather than the semantic model that sits beside one. They wait until a use
case asks for them (see "Backlog").

**The use case this step is measured against.** An analyst agent connected over MCP to a database that holds
several companies' data. It answers questions only about the companies and the records it is bound to. Every
answer is attributable to the agent's authenticated principal and to the person who answers for it. A newcomer
can try the same thing from a chat client against a public, read-only demonstration.

## Goals

1. A caller reads only the slices of the data it is bound to, by keys the collections already index (W1).
2. What a caller did is attributable to an authenticated identity, and to the person who answered for it then
   (W5).
3. Every refusal an agent can meet carries a stable code and a hint, and never leaks what the caller may not read
   (W2).
4. Every tool and every answer field is classified, so "nothing from another slice" is a claim a test can check
   (W0).
5. A newcomer can ask the model questions from a chat client without installing anything (W7, read-only).

## Non-goals

- Business writes by agents, intents applied by agents, a dry run of arbitrary writes, impact reports, change
  feeds, bundles (see "Backlog").
- A general HTTP/REST API or a web client. The agent interface (MCP) and the Python API stay the two heads.
- Dimensions other than `company` and `owner`.
- Performance work beyond what each item must measure. Every item still reports what it costs a caller that does
  not use it (S5).
- Protecting data from code that opens the storage directly (see "The enforcement boundary" under W1).

## Anti-goals: these would fail the step even if every test passed

- A scoped caller learns that a record of another slice exists: through a count, a refusal, a cursor, a stored
  answer, a hint, or a timing difference that the evidence set can measure.
- A declared permission that nothing enforces (S2).
- A database that declares no scope and no principal stops behaving byte for byte as today (S5).
- An agent's action is shown with the authority of the person, or the person's with the agent's.

## Principles that bind every item

- **E1:** what changes the model (a scope key, a type declared shared) is a declared element or an attributed
  statement. Principals, roles and bindings are ordinary data with ordinary history (P1).
- **E2:** the commit still trusts structure only. Scopes restrict what a scoped session reads. They add no rule to
  the commit.
- **S1/S2:** what is declared is used. Where enforcement is partial, `describe` says so.
- **S6:** every new catalog element is neutral data that protoST can read.
- **E6:** every claim ships with a measurement that can fail (see "Evidence").
- **Red first, for guards:** every guard whose failure is silent must be shown to fail before it is trusted.
  Plant the defect on purpose, see the test go red, then remove it. This covers the leak tests, the W0 and W2
  enumeration tests, and the byte-for-byte S5 test.

## Verified against the tree (`20bf8ef8`)

Only the findings that bear on this step are listed here; the rest are under "Backlog".

| Subject | Found | Consequence |
|---|---|---|
| Principals, per-caller restriction | None: no `principal`, `scope` or `whoami` | W1 builds them |
| Attribution | D75: `agent`, `on_behalf_of`, `activity`, `source` on the version's `DatabaseRoot`. The writer declares them; nothing authenticates them | W5 adds authenticated fields beside them, not a second notion of agent |
| Errors at the agent boundary | `operations._boundary` re-raises every non-evaluation failure content-free (`_content_free`) and logs the original. Evaluation failures pass with their message | W2 keeps that guarantee |
| `ProtoNotAuthorizedError` | Exists; it means a refused storage credential (S3, GCS) | Scope refusals get their own codes (E3) |
| Agent tools | `list_entities`, `describe`, `history`, `verified_queries`, `propose`, `check_answerable`, `query`, `check_query`. None writes business data | W0 classifies all eight |
| Raw mode | `raw=True` reads stored structure without the catalog (the experiment's control group). `check_answerable`'s vocabulary then comes from stored records | Raw mode cannot be scoped, because scopes are catalog declarations. It is refused for a scoped principal |
| `Field(indexed=True)` | Exists | An attribute scope key must be indexed |
| A role's `index_by` | Orders or indexes the members of a `many` end by attribute paths. It is not an index of records by the target they reference | A role scope key is served by the role's inverse |
| MCP transport | stdio only, over a `FileStorage` space (`mcp_server.serve`) | W7 adds Streamable HTTP |
| Read-only storage | `FileStorage` has no read-only open | W7 adds one, or proves one unnecessary |
| Cluster mode | Single-writer lease and root propagation (D44, D45) | Principals and bindings are ordinary data, so they replicate like any other data |

## Format versions: one plan, decided once

No installation exists yet, so format decisions are cheap now. This step needs new stored fields in two places:

- scope declarations on a type (W1);
- authenticated attribution on a version (W5).

**Proposal.** Use the D111 pattern for both. A record that uses a new field is marked with format version 9, so an
older reader refuses it instead of misreading it. A record that does not use it is written exactly as today
(S5). Each field gets one new conformance vector.

The later steps reuse version 9 for their fields, with the same pattern. **Ask the maintainer once, before W1, to
approve this plan.** Any format question outside it is a stop.

---

## W0. The agent surface, inventoried

**Why.** W1's acceptance says "returns nothing from another slice". That claim is only as good as the list of
things an agent can reach. The surface today includes:

- the eight tools;
- the `after` cursors of `list_entities` and its pages;
- the stored answers of verified queries;
- notes;
- the vocabulary that `check_answerable` matches;
- the usage log;
- every message an evaluation failure carries out.

**Required.** One table in the code, consulted at runtime, classifies every tool argument and every field of every
answer that can carry stored data:

- **scoped:** served under W1's rule;
- **model:** catalog and statements, the same for every caller;
- **refused:** for a scoped principal.

The W1 rule is applied *through* this table, so the table cannot drift from what runs. A test enumerates the
registered tools and their answer fields, and fails on anything unclassified.

**Acceptance.**
- Adding a tool or an answer field without classifying it fails the suite.
- **Red first:** register an unclassified field on purpose and see the test fail.

## W2. Refusals an agent can act on

**Found.** `ProtoConstraintError` carries `constraint`, `meaning`, `entity`, `values` and `describe()`. Other
errors carry a numeric `code` per class and a prose message.

**Required.**
- Every refusal that can reach an agent carries:
  - a **stable, named code for the rule that refused**, not the class;
  - the `field` it concerns, when there is one;
  - a `hint`: one sentence on how to recover.
- For declared rules, the hint is declared with the rule (S1) and catalogued. For built-in refusals (unknown
  attribute, wrong kind, migration not acceptable, proposal limit, scope, budget), the code and hint come from one
  table. A test compares that table against every `raise` reachable from the agent boundary.
- One shape at the agent boundary: `{"code", "rule", "field", "message", "hint", "entity", "values", "retry"}`,
  where `retry` is one of:
  - `never`;
  - `after_change`;
  - `later`, for a conflict.
- **What may carry content.**
  - An *evaluation failure* may fill `entity` and `values`, but only with what the caller's scope reads. Offenders
    from another slice are counted in no figure and named in no field.
  - Every *other* failure stays content-free, as `_boundary` makes it today. It gets a code and a hint, while
    `message`, `entity` and `values` stay withheld.
  - A hint is fixed text per code, or declared text, never built from stored values.
- Scope refusals use new codes under `scope.`. They never reuse `ProtoNotAuthorizedError`'s code.
- Names are perennial (E3): a code is never reused for another rule.
- The long prose messages stay. The structure is added beside them.

**Acceptance.**
- A test enumerates the refusals of the agent interface and fails on one without a code and a hint. **Red first.**
- The D106 refusal (a migration whose conversion fails) answers with a code, the failing records in scope, and the
  hint that names `migrations.dry_run`.
- A test with two slices shows a constraint refusal that names no offender from the other slice.

## W1. Scopes: authorization by indexed keys

**The direction.** A caller sees the slices of a collection that an index already separates. Every check is a
set-membership test on one field, and every scoped read is an index lookup the planner already knows how to make.
Arbitrary per-row predicates are out: they would put a cost on every read path and break maintained aggregates
for scoped callers. They would also open filters as oracles, and force a rule for which grants govern a past read.

**Dimensions in this step:** `company` (a set of values) and `owner` (usually a single value, the principal
itself). Together they cover two cases:

- a salesperson sees their own records, and a manager sees all of them;
- several companies share one database.

Other dimensions (`customer`, `team`) reuse the same mechanism later.

**The model, in four parts.**

1. *Scope keys (declared, model).* A type names its scope keys, each under a dimension name the whole model
   shares.
   - An attribute key must be `Field(indexed=True)`; composition refuses one that is not.
   - A role key (`company` as a reference) is served by the role's inverse from the bound target. Composition
     refuses a role key without an inverse.
   - A type whose records belong to a parent (an order line) declares `scoped_through` a required `one` role. The
     parent's scope governs.
   - A type every caller may read (currencies, products) is declared `shared`.
   - A type that declares none of these is not readable by a scoped caller. This deny-by-default applies to
     scoped callers only.
2. *Bindings (data).* A principal is an entity of a system module (`proto.Principal`). Per dimension, it holds the
   key values it is bound to (`company: {A, B}`, `owner: {itself}`). It also holds its roles. A principal with no
   binding on a dimension is unrestricted on it.
   - The system module is never readable or writable through a scoped session, except through `whoami`. A
     principal cannot widen its own binding. Only an unscoped session writes principals, roles and bindings.
   - The first principal is created by an unscoped session, like any other record. There is no built-in account.
   - The business's own `User` type, when there is one, links to a principal through a role. Authorization then
     stays neutral (S6) and independent of any business model.
3. *Coarse access per role (data).* A role lists the types it may read. There are no levels and no per-row or
   per-attribute entries. (In step 2, a role also lists the intents it may apply.)
4. *Sensitivity (exists).* Unchanged. A role's clearance is the only per-attribute control.

**The one rule.** A record is visible to a caller when:

- its type is readable by one of the caller's roles; and
- for every dimension the caller is bound on that the type declares, the record's key value is in the caller's
  binding.

`scoped_through` asks the same of the parent. Nothing else is evaluated.

**Which model and which bindings govern a past read.** Today's scope declarations and today's bindings govern
every read, `as_of` included. The value tested is the record's own value in the version read.

- A record from before its type declared the key has no value, so the absent-key rule applies.
- One model governs access, so there is no lockout and no leak to decide case by case.

**Where it is enforced.** W0's table lists every field the rule covers.

- *Queries and extents.* The rule is added as an implicit conjunct on the scope key, at every step of the tree
  (`extent`, `via`, aggregates). The planner serves it from the index. There is no new execution path.
- *`get` and navigation.* A membership test on the record read. A record out of scope reads as absent, the same
  answer as a missing one.
- *Maintained aggregates.* They answer a bound caller only when they decompose over the bound keys:
  - `count` and `sum` are summed over the keys;
  - `min` and `max` are taken over the per-key figures when the aggregate stores them per key;
  - every other aggregate is computed by the scoped query.
  - Never refuse, and never return the unscoped figure.
- *Stored answers.* A verified query's recorded answer is never shown to a scoped caller. The query is re-run
  under the scope.
- *History, notes, cursors.* Served inside the slice, as W0 classifies them.
- *Raw mode.* Refused for a scoped principal (`scope.raw_refused`).
- *Writes.* A scoped session cannot write in this step. Every write is refused with `scope.read_only`. Step 2
  opens writes through intents.

**The enforcement boundary.** The rule holds in three places:

- the agent interface;
- the HTTP server (W7);
- a session opened with a principal (`semantic(tr, principal=...)`).

Code that opens the storage, or opens an unscoped session, is trusted and sees everything. Nothing is refused at
commit. The README and the agent interface's documentation say so once, prominently (P2).

A database that declares no scope key and no principal behaves byte for byte as today (S5).

**Authentication.** The server maps a presented key to a principal; the library takes a principal handle. The
model stores a credential's identifier, its expiry and a digest of the secret, never the secret itself.

**`whoami`.** A tool that returns:

- the caller's principal;
- the person who answers for it (W5);
- its roles, and the types they open;
- its bindings;
- the sensitivities withheld from it.

**What this deliberately leaves out.**
- Arbitrary conditions ("only draft orders"). A condition that matters becomes a dimension or a separate type.
- Per-attribute grants per role beyond sensitivity.
- Protection from in-process code.

If a real use case needs more, it is a new brief.

**Edge cases.** The recommended answers are below. Those marked ⚠ could leak across slices; **the implementer
stops and asks before deciding them otherwise.**

- ⚠ *Absent key.* Hidden from every bound caller, unless the type declares `absent: shared`.
- *A key that changes.* The record moves slices. An `as_of` read tests the value of that version.
- ⚠ *A unique key across slices.* A uniqueness refusal reveals that a record exists in another slice. Composition
  refuses a scope key on a type whose unique keys do not include the dimension, unless the type declares
  `unique_across_slices: [key]`. `describe` then lists that key as a known disclosure (S2: declared and stated).
- ⚠ *A reference into another slice.* Navigation reaches absent, and the role's cardinality shown to the caller
  counts it as absent. A required `one` role whose target is out of scope reads as `None`, and `describe` says why.
- *Adding a scope key to a stored type.* A migration that audits every stored record for a value, as `tighten`
  does.
- ⚠ *Timing.* A scoped query must not run measurably slower when the hidden slice is larger. Serving it from the
  index makes that true by construction. The evidence set measures it.

**Delivered in two parts.** Both must pass the leak tests before W7 opens anonymous access.

- *W1a:* principals, bindings, `whoami`, and the rule on `query`, `get`, navigation and `via`.
- *W1b:* aggregates, maintained aggregates, `history`, notes, verified queries and cursors.

**Acceptance.**
- With no scope declared, every existing test passes unchanged, and a fresh database's stored bytes are identical
  to today's (S5).
- For a bound caller, nothing returns anything from another slice: `query`, `get`, navigation, `via`, aggregates,
  maintained aggregates, `history`, notes, verified queries and cursors. Every field W0 marks as scoped is covered.
- `explain` shows the scope key served by its index.
- No filter works as an oracle: counts, refusals and hints are computed inside the slice.
- **Red first:** a test build that drops the scope conjunct from one step (`via`) must fail the leak tests.
- Unbound callers answer the agent experiment's questions the same as today, and their median time does not rise.
- Bindings and scope declarations round-trip in a fresh process, and are neutral data (S6).

## W5. Accountability

**Required.**
- Every commit made through a session opened with a principal records three authenticated fields, beside the
  declared attribution of D75. The session sets them; the caller cannot:
  - `principal`;
  - `answerable`: the person who answered for the principal **as of that commit**, stored as a handle, not
    derived later;
  - `credential`.
- The commits this concerns in step 1:
  - an agent's proposals;
  - a person's acceptances and refusals made through a principal;
  - every write a trusted application makes under a principal.
- The declared `agent`, `on_behalf_of`, `activity` and `source` stay, and stay labelled as declared.
- When a caller declares an `agent` that differs from the authenticated principal, the commit keeps both, and
  `history` shows the mismatch. It is not a refusal: the declaration is the caller's word, now beside a fact.
- `history`, and every answer that shows attribution, distinguish declared from authenticated.
- Changing a principal's answerable person later does not rewrite the past (P1). Test it.

**Acceptance.**
- A query answers "what did agents propose last month, and who answered for each at the time".
- A caller cannot set the authenticated fields: passing them in the attribution is refused with a W2 code.
- A database without principals writes today's attribution byte for byte.

## W7. A public, read-only demonstration over MCP

**Required.**
- The agent server over Streamable HTTP as well as stdio, serving one database per process.
  - A presented key maps to a principal (W1).
  - An anonymous principal exists only when the operator allows it. It has explicit roles, and no write tool is
    offered to it.
- **A budget per call.**
  - Every tool call has an evaluation budget, in records visited and in wall time, beyond which it is refused with
    `budget.exceeded`, `retry: never`. The answer names the budget, not the data.
  - There is also a maximum request size and a per-key rate.
  - The budget is enforced inside the evaluation, not by killing a thread.
- **Read-only storage.** `FileStorage` gains a read-only open, or the decision record shows why a read-only server
  never writes. The container mounts the space read-only as a second barrier.
- **A demonstration database**, built deterministically by a script on the pricing and booked-sales story (D107,
  D109, D111). It holds two companies, so the demonstration also shows scopes.
- **A page of ten questions** that show what only this system answers, each with its expected answer:
  - the price valid in March, as known before and after the correction;
  - booked sales under the previous definition;
  - who changed the definition, and why;
  - a customer's current agreement (lineage), against the agreement a quote was made at;
  - one question whose honest answer is "not answerable for this caller", asked as a principal bound to one
    company.
- Hosting is the maintainer's. Deliver the server mode, the build script, a container file and the questions.

**Acceptance.**
- From a clean machine, one command starts the server.
- An MCP client connected to the URL answers the ten questions as expected.
- Every write tool is absent or refused.
- No path reads a file outside the space.
- A query built to exceed the budget is refused within the budget's time.
- The container runs with the space mounted read-only.

---

## Order of work

1. **The format plan** (one question to the maintainer).
2. **W0 and W2.** They are the same kind of guard, an enumeration test over the agent boundary, and W1 relies on
   both.
3. **W1a with W5.** Principals exist from here on, so attribution can be authenticated as soon as they do.
4. **W1b.**
5. **W7.**

Each item lands as its own change, with its decision record, tutorial page and tests, as D106-D111 did. Stop and
ask the maintainer before:

- a format change outside the agreed plan;
- any ⚠ edge case of W1 decided otherwise than recommended here;
- anything that weakens an existing guarantee. The content-free boundary of `_boundary` is one such guarantee.

## Evidence (E6)

Extend the agent experiment with a set that can fail on each claim of this step.

- **Scopes.**
  - Ask the same questions as callers bound to different companies and owners, plus questions whose honest answer
    is "not answerable for this caller".
  - Score leaks separately from misses. A leak is any run that reveals a value, or the existence of a record, from
    another slice.
  - **One leak fails the step.**
  - The phase is valid only if a planted leak, a build without the scope on one step, was caught first.
  - Timing: the median time of a scoped question must not depend on the size of the hidden slice. Measure it with
    the hidden slice at 1x and at 10x.
- **Refusals.** Tasks that hit a refusal first. Compare recovery with and without `hint` and `field`.
- **Context.** The median context needed to answer the existing questions does not rise. Report it before and
  after, from the usage log.
- Have at least part of the question set written by someone who did not build the interface, and say which part.

Results (2026-12-30): `docs/kit/semantic/agent-ready-evidence.md`. No leak, and the planted leak was caught. The
timing claim fails for a `via` from a shared record (D118's open point). Refusal recovery was not shown, because
the set hits the ceiling. The context claim passed for Sonnet and was too noisy to conclude for Haiku.

## Maintainer decisions (2026-12-29)

1. **Format plan: approved.** One format version (9) for every field of this brief and of step 2, using the
   D111 mark-only-when-used pattern.
2. **Steps 1 and 2: approved.** Step 2 is specified in `2026-12-29-agent-ready-step-2-design.md`. W6, W8 and W9
   stay parked.
3. **Hosting of the demonstration:** not decided. This step delivers the server mode, the build script, the
   container file and the questions, and hosts nothing.

These were settled in the review of 2026-12-28 and are kept as this brief's defaults:

- the dimensions are `company` and `owner`;
- an absent key is hidden;
- a principal lives in a system module and the business `User` links to it.

---

## Backlog: later steps, kept so nothing is lost

Revision 2 of this brief specified each of these items in full, against the tree, but it was never committed.
The entries below keep its decisions; the step that opens one of them writes it out in full again.

**Step 2, acting with a safety net.** It opens when a use case needs an agent to write.

- **W3, a dry run of any write.**
  - `Database.dry_run(fn, ...)` runs everything the commit would, publishes nothing, writes no bytes and consumes
    nothing.
  - Its answer equals the real commit's on the same snapshot.
- **W4, agents act through intents.**
  - `intents(entity)` reports, for each intent, whether it applies.
  - `apply_intent` goes through `SemanticSession.invoke`.
  - An intent declares `agent: never | propose | allowed`, and the default is `never`.
  - A `propose` request is a data record (`proto.IntentRequest`) that a person accepts under their own authority.
    It is not a model statement.
  - Idempotency comes from a unique cell on (principal, key): concurrent retries collide as an ordinary conflict
    (P4), and cluster mode is included.
- **W10, an impact report on every proposal.** It lists the verified queries whose figures move, the rules that
  gain offenders, the scopes that widen, the intents opened to agents, and the records a migration converts. It
  runs within a budget and never reports a partial figure as a full one.

**Parked until a real consumer asks.**

- **W8, committed changes for other systems.** A version does not record its write set. Building W8 starts by
  measuring whether diffing two roots is good enough, before any format change. In the semantic-model-beside-Odoo
  use, the flow that matters is the inverse: taking changes in, not sending them out.
- **W9, packaged extensions (bundles).** A statement counts as already in force when its neutral encoding has the
  same digest. A bundle is accepted in one commit.
- **W6, discovery sized to the context.** Taken in pieces where a step needs one:
  - a cheap first call;
  - a generated capabilities document;
  - figures in marked, regenerated blocks.
