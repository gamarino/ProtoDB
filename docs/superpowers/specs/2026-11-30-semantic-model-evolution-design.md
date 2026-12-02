# Evolving semantic model: design

Status: **approved for implementation by the maintainer** (2026-11-30: "commit, implementar con tests,
actualización de documentación y tutoriales, actualización del README.md, merge y push completo"). The go-ahead
adopts the proposed answer of every question in section 15 (recorded there as rulings Q1-Q9) and the decisions
D74-D84.

**Scope change (2026-11-30, the go-ahead).** The phases are built in sequence without waiting for the gates of
section 3: the maintainer asked for the whole design. Phase 0 is built (questions, modes, repetitions, cost
measures, validated by planted agents) but not run: a real run is several hundred paid language-model sessions
and is the maintainer's call. Its results, when run, still decide whether any phase is revised. Section 16's
cross-language criterion is met in Python with the canonical form; the protoBaseST side is a handoff note, since
protoBaseST is another repository.

Sources:
- the proposal "El modelo semántico de proto_db: una ontología que evoluciona" (claude.ai document, rev 9,
  2026-11-27; "the proposal"), and the review comments anchored in it on 2026-11-30;
- `docs/superpowers/specs/2026-11-15-semantic-model-mvp-design.md` ("the MVP spec"), whose sections 5, 7, 8 and
  11 this design extends;
- `docs/superpowers/specs/2026-11-14-runtime-registry-design.md` (D62, the registry and its load order);
- `docs/superpowers/specs/2026-11-24-precondition-concurrency-model-design.md` (D73, preconditions, P-A..P-G);
- `docs/kit/semantic/agent-experiment.md` (the 2026-11-18 run: 23/24 with the catalog, 24/24 without);
- `docs/design-principles.md` (P1-P7, S1-S7).

**What this design changes in the proposal.** The proposal is kept as the statement of intent. This design
refactors it in four ways:
1. **One primitive instead of six mechanisms.** Meaning statements, rule exceptions, migrations, data modules,
   agent proposals and verified queries become kinds of one record: the *attributed statement about the model*
   (section 4). Each kind adds a behaviour, not a mechanism.
2. **Evidence orders the work.** The experiment comes first, then what the measured evidence supports (query
   completeness and query validation), then the statement primitive (section 3).
3. **One line for rules.** Commit acceptance depends on structural rules only; operational rules never refuse a
   commit and produce reports (section 6).
4. **Safety argued, not assumed.** Every model change is stated against arbitrary concurrency and history
   (sections 4.5, 7.3), reusing what D73 and R37 already guarantee.

**Scope rule.** Phases are gated (section 3). A phase is designed complete before it is built; a phase whose
gate fails is recorded as deferred with its date and reason, never left half built.

## 1. Facts this design builds on

Verified on master 2fee4ed (2026-11-30). File references are to that commit.

| Fact | Where |
|---|---|
| The catalog is the root `__semanticCatalog`, written in the same commit as the data; each version reads with its own catalog | `transactions.py:3811-3834`, `semantic/session.py:100-115` |
| Composition folds code modules in the registry's load order (`_load_order`); the last module that defines a free field wins; structural fields are refused without a migration | `semantic/compose.py:61, 73-78, 379-411, 695-717`, MVP spec section 5 |
| Semantic subtyping uses its own C3 over `supertypes`; the runtime uses another C3 over object parents | `compose.py:455-483`, `resolution.py:772, 804` |
| Loading verifies that the local composition equals the stored catalog | MVP spec section 5, `semantic/store.py:247-254` (R263) |
| The first semantic write records `__currentModules`, `__catalog` and `__semanticCatalog` as ROOT preconditions, so a concurrent install conflicts | `transactions.py:363, 3309-3346` (R37) |
| `caveats`, `examples`, `deprecated` are catalogued, never read; `on_delete` is validated, never applied; `ext` is kept and never interpreted (normative) | `atoms.py:69, 93-100`, `descriptors.py:56-57, 74`, MVP spec section 8 |
| Types and enumeration values are not validated; a rule added later is not checked against existing data *(both enforced since: enumerations D84, value types Task 22e; rules added later are audited, D84)* | `descriptors.py:305-306`, tutorial `06-schema-evolution.md:107-111` |
| Reading an undeclared or unset attribute returns `None` (the evolution signal, R150); writing an undeclared name is refused | `core/dbobject.py:260-265`, `semantic/entities.py:1020-1023, 1094-1097` |
| The engine distinguishes `values.MISSING` from nil internally; user reads collapse both to `None`; `is_missing` is reserved | `values.py:44-64`, `semantic/expressions.py:17-21, 57` |
| The agent query tree has `from, of_type, where, select, aggregate, as_of`; aggregates are `sum` and `count`; no order, limit, group, division, min or max | `semantic/entities.py:161, 1665-1696`, `expressions.py:51-57` |
| Agents never write; four MCP tools: `list_entities`, `describe`, `check_answerable`, `query` | `agent/mcp_server.py:36, 67-88` |
| A relationship instance is an immutable atom without identity | `entities.py:30-36`, `agent/operations.py:40-41` |
| A commit carries no author or attribution | `DatabaseRoot` fields, `transactions.py:525-548` |
| Valid time is designed and deferred | D72 |

## 2. Principles

S1-S7 and P1-P7 hold unchanged. This design adds:

- **E1. One primitive.** Every change to the model or its meaning is an attributed statement, written by an
  ordinary commit. A statement is never edited or deleted; it is superseded or retracted by a later statement.
- **E2. The commit trusts structure only.** A commit is accepted or refused by structural rules alone.
  Operational rules describe, warn and report; they never refuse a commit. A rule that must refuse is
  structural by definition.
- **E3. Names are perennial.** A name in the model is never removed and never reused. Renaming leaves an alias;
  retiring hides the element from current reads and keeps the name taken (Datomic's discipline).
- **E4. Model changes are safe under any schedule.** Every model change holds under arbitrary delay, loss,
  duplication and reordering (P5). It is bound by preconditions (D73, R37), and every read-time conversion is a
  pure function of stored data and catalog versions. No timing assumption enters a safety argument.
- **E5. Absent stays the evolution signal.** Reading an absent attribute keeps returning `None` (R150). Any
  finer distinction is opt-in per attribute and never changes what an existing program reads.
- **E6. Evidence before mechanism.** A phase that claims to help agents is gated by a measurement that can fail.

## 3. Phases and gates

| Phase | Content | Gate to start the next phase |
|---|---|---|
| 0 | The experiment of section 9 | Results published with the self-check; the maintainer reads them and decides which of phases 3-6 proceed |
| 1 | Query completeness (section 8.1) | Every proposal question expressible without a client-side post-step |
| 2 | Query validation with explanation (section 8.2) | Measured in mode C of the experiment |
| 3 | Attribution and the statement primitive: meaning statements only (sections 4, 5) | Composition deterministic across processes and languages (canonical form equal) |
| 4 | Rule kinds, levels, exceptions and reports (section 6) | Reports reproducible from any historical version |
| 5 | Declared migrations (section 7) | Concurrency tests and the read-time conversion property test pass |
| 6 | Data modules and notes (section 10) | Loading rule of section 4.4 verified against code-only databases |
| 7 | ER/UML additions, cut to the ERP example (section 11) | Each addition used by the example |

Phases 1 and 2 touch no format: they extend the expression language and the agent interface. Phase 0 can run in
parallel with phase 1. Tutorials are drafted with each phase, not after it.

## 4. The statement primitive (normative)

### 4.1 Record

A new built-in atom type `proto_db.catalog.Statement` (feature `semantic_evolution`, format version 8, the next free alias, append-only) *(amended 2026-11-30, Task 8: new feature `semantic_evolution` instead of `catalog`, so older readers refuse cleanly)*:

| Field | Encoding | Meaning |
|---|---|---|
| `id` | `str` | unique, generated (`stmt#<32 hex digits>`) |
| `kind` | `str` | one of the kinds of section 4.2 |
| `subject` | `str` | element path: `Type`, `Type.attr`, `Type.role`, `Type.attr=value` (an enumeration value), `Type.constraint`, `module:name` |
| `value` | canonical value, or a ref to a catalog record | what is stated; its shape depends on `kind` (a `Migration` record for `migration`, an Extension record for `data_extension`, section 4.2) |
| `qualifiers` | `@map` str -> canonical value | scope of validity: `unit`, `country`, `period`, free keys allowed |
| `status` | `str` | `proposed`, `accepted`, `superseded`, `retracted` |
| `supersedes` | `str` | id of the statement this one replaces or retracts |
| `reason` | `str` | why (required for `retracted` and `superseded`) |
| `evidence` | `@tup` of `str` | references: URLs, report ids, statement ids |
| `ext` | `@map` | as every record: kept, never interpreted |

*(amended 2026-11-30, pre-flight: section 4.2 makes the `migration` and `data_extension` values catalog records, which a canonical value cannot hold; typing `value` for both from the first published `Statement` vector avoids a later encoding change of a published record)* The `value` field holds either a canonical value or a ref to a catalog record, decided by its stored form.

The author is not a field of the statement. It comes from the attribution of the commit that wrote it
(section 5), so a statement cannot claim an author its commit does not carry.

Statements live in a Dictionary root `__semanticStatements` (id -> Statement), distinct from `__semanticCatalog`.
A statement is written once; a status change is a new statement that `supersedes` it.

### 4.2 Kinds

| Kind | Subject | Value | Behaviour | Phase |
|---|---|---|---|---|
| `definition`, `scope_note`, `example`, `history_note`, `editorial_note` | any element | `@map` lang -> text | replaces the single `meaning` with typed notes (SKOS); `definition` composes into `meaning` for compatibility | 3 |
| `pref_label`, `alt_label`, `hidden_label` | any element | `@map` lang -> text | composes into `label` and `synonyms`; hidden labels match terms but are never shown | 3 |
| `value_meaning` | `Type.attr=value` | `@map` lang -> text | meaning of one enumeration value | 3 |
| `not_to_confuse_with` | any element | element path | read by `describe` and `check_answerable` | 3 |
| `mapping` | any element | `@tup` (relation, external term) with relation `exact`, `close`, `broader`, `narrower` | correspondence with a source system or a standard (SKOS) | 3 |
| `defined_concept` | a new name | expression (MVP expression language) | a classification by predicate; read-only, evaluated like a computed attribute | 3 |
| `rule_level`, `rule_exception` | `Type.constraint` | level, or (entity cell name, reason) | section 6 | 4 |
| `migration` | element path | migration record (section 7) | section 7 | 5 |
| `verified_query` | `Type` or `module:name` | `@map` {question, tree, parameters?} | reused by agents instead of recomposing (section 8.3) | 3 |
| `data_extension` | `Type` | an Extension record | section 10 | 6 |

Every kind is read by something (S2). A kind with no reader is not added.
*(amended 2026-12-01, Task 22g: a `defined_concept`, like every computed attribute, aggregate and rule an install or
a data extension adds, is checked against the kinds the catalog declares when it is written: arithmetic, `sum` and
`avg` over a declared kind other than int or decimal, and `and`/`or`/`not` over one other than bool, are refused.
Recorded in D90.)*

### 4.3 Composition order

The composed catalog is a fold in this order:
1. code modules, in the registry's load order (unchanged, MVP spec section 5);
2. `data_extension` statements, accepted, in commit order;
3. other accepted statements, in commit order: by the database version that wrote them, then by their order
   in that commit.

Commit order is a total order recorded in the history, so every process and every language composes the same
catalog from the same version. A statement composes only into free fields (MVP spec section 5) unless its kind
is `migration`. A qualified statement composes into the qualified view only (section 4.6).

### 4.4 Loading (amends MVP spec section 5, step 4)

Step 4 becomes: **verify that the local composition of the code modules equals the code layer of the stored
catalog.** Layers 2 and 3 are read from the database and need no local code. A difference in the code layer
stays an explicit `ProtoValidationError`.

The stored `SemanticCatalog` gains a field `code_entities` (the code-layer composition), so the verification has
something to compare against; `entities` remains the full composition and a cache, as today.
*(amended 2026-12-01, Task 22g: how strongly the model holds its data (a rule's `enforced` and `level`, a field's
`required`, an end's `cardinality`, a type's `abstract` or `complete`, the enforcement markers) is stored state that
promotions and relaxations change; the code may state each of these as its install stored it or as the model holds
it now, and verifies as the stored item; any other value is refused, naming `promote` or a `relax` migration.
Recorded in D87.)*

### 4.5 Concurrency

A statement write is a write of the root `__semanticStatements`; a statement that changes the in-force set
(an acceptance, a replacement, a retraction) is also a write of `__semanticCatalog` (recomposed), and a proposal
or a withdrawal is not. `__semanticCatalog` is a ROOT precondition of every semantic write already (R37); data
writes do not read `__semanticStatements`. Consequences:
- a statement accepted concurrently with a data write conflicts the data write, which retries against the new
  catalog. This is a conservative failure (P5, P-A);
- a proposal concurrent with a data write does not conflict it: the composed catalog the data write was checked
  against is unchanged;
- two statements written concurrently conflict; one retries. Statements are rare and the coarse unit is
  acceptable. A finer unit (KEY per statement id) is possible later and changes no format.

*(amended 2026-11-30, pre-flight: the text said every statement write rewrites `__semanticCatalog`; a proposal
changes no composition, and rewriting the catalog for it would make every agent proposal conflict every concurrent
data write. Recorded in D74.)*

Composition runs at commit under the root lock, as today (`transactions.py:3814-3834`). That is allowed by P-C
because composition is engine code over catalog records: it never evaluates user code, and it evaluates no
expression (a `defined_concept` or a migration's `conversion` is evaluated on read, never while composing).

### 4.6 Qualifiers

An unqualified read sees the composition of unqualified statements. A read may pass `qualifiers`
(`describe(type, qualifiers={"unit": "collections"})`); statements whose qualifiers are a subset of those
given compose after the unqualified ones, most specific last. Two statements with the same specificity and
different values for the same subject and kind are a conflict that `describe` reports as such, never resolved
silently.

### 4.7 Retraction

Retracting writes a statement with `status` `retracted` and `supersedes` pointing to the retracted one. The
composition without the retracted statement is the previous value. History keeps both, with the reason.

### 4.8 Who accepts

Acceptance is a statement too (`status: accepted`, `supersedes` the proposal). Who may write it is a policy,
not a format question (section 15, Q2). The engine provides a hook, `accept_policy(statement, attribution) ->
bool`, evaluated before the commit. The default policy accepts statements whose attribution has no
`on_behalf_of` (a person), and refuses acceptance by an agent.

Attribution is declared by the writer and not authenticated (section 5). The policy therefore guards against
mistakes, not against an adversary; it becomes a security boundary only with access control (Q9). The MCP server
always writes the agent's own attribution, so an agent using the agent interface cannot accept.

## 5. Attribution (normative)

A new optional field `attribution` on `DatabaseRoot`, a ref to a new record `proto_db.catalog.Attribution` (alias 35, feature `semantic_evolution`, format version 8; the other new record types of this design, `Statement`, `ValidationReport`, `Migration` and `Enumeration`, use the same feature) *(amended 2026-11-30, Task 8: new feature `semantic_evolution` instead of `catalog`, so older readers refuse cleanly)*:

| Field | Meaning (W3C PROV) |
|---|---|
| `agent` | who did it: a user name, a service name or an AI agent name |
| `on_behalf_of` | the agent responsible, when `agent` acts for someone else |
| `activity` | what produced the commit: an intent name, a load name, a migration id |
| `source` | where the data came from: a source system and its reference |

`Transaction(attribution=...)` sets it; absent means unknown, and old versions read as unknown. Because every
entity version belongs to a commit, the origin of any value is found from the version history with no per-field
storage. The declared origin of an attribute (`entered`, `derived`, `imported`, `inferred`) is a statement of
kind `origin` (phase 3), and a coverage report compares what the model expects with what is loaded and from
which source.

Adding a field to `DatabaseRoot` is a format change (section 13, D75).

## 6. Rules (normative)

### 6.1 Two kinds

- **Structural** rules are enforced at commit, as `enforced: true` constraints and cardinality are today. A
  stored entity always satisfies them.
- **Operational** rules never refuse a commit (E2). Their `level` is one of:
  - `described`: catalogued and verbalized only;
  - `warned`: checked on each write of an affected entity; a violation is recorded in the commit's report and
    the commit proceeds;
  - `audited`: also checked over all stored entities by an audit run (section 6.3).

The proposal's levels "verified at write" and "guaranteed for everything stored" are structural: a rule that
refuses is structural by definition.

A constraint's `enforced` field is structural: a module, a data module or a statement changes it only through a
`tighten` or `relax` migration (section 7), never as a free field.
*(amended 2026-11-30, pre-flight: `enforced` was a free constraint field (MVP spec section 5); left free, a later
module could make an operational rule structural with no audit (bypassing section 6.4) or a structural rule
operational with no migration. This amends MVP spec section 5; recorded in D77.)*

### 6.2 Exceptions

A `rule_exception` statement exempts one entity from one operational rule, with a reason. A structural rule
admits no exception: a structural rule with legitimate exceptions is an operational rule.

### 6.3 Reports

An audit run writes a `ValidationReport` record: rule, the database version it checked, entities checked,
entities conforming, exempted, and a bounded sample of violators (cell names). A report is about one version and
never becomes stale: it describes that version for ever. `describe` shows the latest report of each rule and the
version it refers to.

### 6.4 Promotion

Promoting an operational rule to structural is a `migration` of kind `tighten` (section 7). It is accepted only
when an audit report at the version of acceptance shows no violation and no exception, so that "stored entities
satisfy structural rules" stays true. The audit runs in the accepting transaction, and its scans record WHOLE
reads of the audited collections (D73); a write between the audit and the commit conflicts the acceptance, which
reruns the audit.
*(amended 2026-11-30, Task 17: the audit records the cell names and one read per cell, not WHOLE reads)*

### 6.5 Query caveats

A query result whose `where` or `aggregate` reads an attribute governed by an operational rule at a level other
than structural carries `caveats`: the rule, its level and its latest report. Agents receive them with the rows.
*(amended 2026-12-01, Task 22g: "reads" includes the reads of the expression of a computed attribute, an aggregate
or a defined concept the tree reads, so a caveat follows the expression's dependencies, not the tree's words.
Recorded in D88.)*

## 7. Declared migrations (normative)

### 7.1 Record

A `migration` statement's value is a `Migration` record:

| Field | Meaning |
|---|---|
| `op` | `rename`, `change_type`, `relax`, `tighten`, `attribute_to_role`, `relation_to_relationship`, `reclassify`, `retire`, `promote_note` |
| `from`, `to` | the element before and after, as catalog records |
| `conversion` | an Expression: how an old value becomes a new one. Pure, in the expression language (MVP spec section 7) |
| `state` | `declared`, `backfilling`, `complete` |

### 7.2 Names

`rename` keeps the old name as an alias, resolved on read and refused on write after the migration is
`complete`. `retire` hides the element from current reads; history reads at earlier versions still see it. No
migration frees a name (E3).

Both are stored in the catalog: Attribute and Role records gain `aliases` and `retired`, Entity records gain
`retired`, and the `Migration` record refers to catalog records through a new field kind (a ref to a catalog
record). Each is written only when used, under the feature `catalog`.
*(amended 2026-11-30, pre-flight: the format additions of sections 7.1-7.2 were implied but not listed, so a
whitelist of format changes taken from the other sections omitted them.)*
*(amended 2026-11-30, Task 15: under the feature `semantic_evolution` beside `catalog`, not `catalog` alone, as a
Constraint's `level` (D77) and an Attribute's `unknown_allowed` (D83): a reader of format 6 or 7 refuses a record
that carries them instead of reading a renamed element under its old name or a retired one as current. The
`Migration` record is alias 38 under `semantic_evolution` (D78).)*
*(amended 2026-11-30, Task 15 fix round 1: an alias is a name that keeps resolving, everywhere a name is read:
the catalog's expressions, keys and index paths, inverses (composition renames them), and attribute access of
Python code inside a semantic operation (a computed attribute, an invariant, an intent). So no rename of an
element the catalog reads is refused. A retired name read through an entity or an expression is refused naming
the migration (`ProtoValidationError`), never read as absent (R150 holds for real absences); retiring an element
a catalog expression, key, index path or inverse reads is refused at migration time. Attribute and Role records
also gain `storage`, the key a record stores the element under when a migration moved it (section 7.3), under the
same feature. E3 is checked on every path that introduces a name: statements, new subtypes, extensions of a
supertype, extensions of a stored type (D78).)*

### 7.3 Read-time conversion

Declaring a migration rewrites nothing. An entity version written before the migration is converted when read.
Two properties make this safe:
- **Purity.** The conversion is a function of (the stored entity version, the catalog of the version that wrote
  it, the current catalog) only. Every process and every language computes the same result. No clock, no
  process state, no user code outside the expression language.
  *(amended 2026-11-30, pre-flight: `promote_note` (section 10.2) needs the entity's note, which is stored
  outside the entity record.)* The inputs also include the entity's stored notes at the same version as the
  stored entity version; they are stored history like the record, so the function stays pure.
- **The writing catalog is known.** An entity version belongs to a commit, and that commit's version has its own
  catalog. No per-entity model tag is stored. **Verified 2026-11-30:** the version is not reachable (the record
  envelope and its pointer carry none). **Amendment:** a migration applies to a stored record exactly when the
  record is in the migration's `from` shape (table of Task 15); every semantic write converts first, so a converted
  record is never in the `from` shape. The conversion is a function of the stored record, the entity's stored notes
  at the record's version (read by `promote_note` only) and the migration records; no per-record stamp and no
  format change (D78). The `from` shape of a stored record `r` of the migration's type, per op: `rename` (`from.name`
  = a, `to.name` = b), `r` holds a; `change_type` (`from.value_type` = X, `to.value_type` = Y, X != Y), `r`'s value
  of the attribute has kind X; `attribute_to_role`, `r` holds the attribute and not the role;
  `relation_to_relationship`, `r` holds the old end; `promote_note`, the entity has the note (read at `r`'s version)
  and `r` lacks the field; `retire`, `relax`, `tighten`, `reclassify`, no record conversion. E3 makes the rule sound:
  a name is never reused, so a record that holds an old name holds it from before the migration.
  *(amended 2026-11-30, Task 15 fix round 1: the shape of a `change_type` by the value's kind is ambiguous: int ->
  decimal -> int leaves a value written after the second change in the `from` shape of the first. The shape is
  the **storage key** instead: each `change_type` stores the attribute under a fresh key (`name~k`, never reused:
  E3 applied to storage keys), recorded in the element's `storage`; a `rename` moves it to the new name (unless a
  persisted index files records by the old one, when the key stays); a `retire` moves it to `name~retired`. A
  migration applies to `r` exactly when `r` holds its `from` key and the `to` key differs, and writes always use
  the current key, so a value written after a change is never converted by an earlier one. A conversion reads the
  attribute it converts and constants only, and its result must be of the new kind (else `ProtoValidationError`,
  never stored or returned). A `change_type` of a field a persisted index files records by is refused (re-filing
  is not built). D78.)*

### 7.4 Backfill

A backfill rewrites converted entities as ordinary commits in batches. Each batch records its reads as
preconditions (D73), so a concurrent change to an entity conflicts the batch, which retries. A backfill is
resumable from any point and idempotent: a converted entity converts to itself. When none is left to convert, a
statement moves the migration to `complete`.

### 7.5 Proposal before change

A `migration` in `status: proposed` can be dry-run: the conversion is evaluated over a snapshot of a chosen
version, and the result is a report (entities converted, failures, a sample). A dry run writes nothing.

### 7.6 Reclassification

`reclassify` changes an entity's type while keeping its identity and its links. In proto_db's prototype model
this is a change of parent, which the object model supports natively; ER and UML have no equivalent, and the
design says so as a strength.

## 8. Agent interface

### 8.1 Query completeness (phase 1, normative extension of MVP spec section 7)

- Query keys gain `group_by` (a tuple of terms), `order_by` (a tuple of (term, `asc`|`desc`)) and `limit` (an
  `int`).
- Aggregates gain `min`, `max` and `avg`; expressions gain `/` with a defined result for division by zero (an
  error value, never a float infinity) and the reserved `in` and `is_missing`.
- The 2026-11-18 experiment's only error was a sum the agent computed by hand: the engine had `sum` but the
  question needed grouping. The goal of phase 1 is that every question of `docs/kit/semantic/queries.py` is a
  single tree, so the harness's client-side `POST` steps (argmin, argmax, max) can be removed; the done criteria
  check it.

The reads these keys record are those of the scan they perform (WHOLE), as D73 requires for scans.

*(amended 2026-12-01, Task 22e: type-wide queries)* A query's `from` may also be a type's **extent**,
`["extent", <type name>]`: every current entity of the type and of its subtypes, in cell name order. Its cells are
found by the type family's cell prefixes (a record lives in a cell named for its own type or any supertype of it,
R260, under reclassification and multiple inheritance), the family the audits read. It is an origin of the `from`
only (never a term, never the start of a `via`), and it needs the catalog: raw mode refuses it. `of_type`, `where`,
`select`, the aggregates, `group_by`, `order_by`, `limit` and `as_of` apply as for any origin; a term the type
(subtypes included) does not declare is refused before anything is read; `explain` answers
`{"from": ["extent", T], "plan": null, "indexed": [], "residual": [...]}` (an extent is a scan). Through a
transaction it reads the cell names (`CELL_NAMES`) and every cell of the family (`CELL`), as an audit of the family
does, so a concurrent creation of an entity of the type, or a change of a member, conflicts a commit that relied on
it (P5). The agent interface screens it as any origin: the member types are the type and its subtypes, a withheld
attribute is never read, and an extent of a type the catalog of the version read (or the current one) does not
describe as a current type is refused. Without it, every question of "all X" had to start at some entity that
happened to reach every X (D79, Task 22e).

### 8.2 Query validation (phase 2)

A new operation `check_query(tree)` returns either `ok` or a list of diagnostics, each with the path in the tree,
the element involved, what the catalog says about it (meaning, cardinality, unit, rule level) and a suggested
repair. `query` runs it first and returns the diagnostics instead of rows when it fails. Examples:
- summing an attribute whose unit differs across the rows grouped;
- comparing an enumeration attribute with a value it does not declare;
- following a role in the wrong direction or across a `many` end where the question implies one;
- using a computed attribute where its `caveats` apply;
- *(amended 2026-12-01, Task 22h, D93)* comparing two terms whose declared kinds are never equal or ordered (a
  date with a text), or applying arithmetic, `sum`, `avg` or a boolean operator to a declared kind it does not take
  (`wrong_kind`, an error; an `in` among constants of another kind too). Every query over the catalog, a program's
  and the agent's, refuses such a tree before anything is read, whatever is stored.

This is the technique with the only external measured effect (proposal section 7), so it comes before the
statement primitive.

### 8.3 Writes and reuse

- `propose(statement)` is the only agent write. It writes a statement with `status: proposed` and the agent's
  attribution. Acceptance is outside its reach (section 4.8).
- `verified_queries(type)` returns the accepted `verified_query` statements; `query` accepts a reference to one.
  *(Amended 2026-12-01, Task 22f, D86.)* A verified query may declare named parameters, each with a value kind
  (`parameters: {name: kind}`); its tree reads one as `["param", name]`, and a reference binds every declared
  parameter and no other (`{"verified": id, "parameters": {name: value}}`), each value judged as a write of its
  kind is (`accepts_value`, widened).  The bound tree is screened as any other.  Not in the experiment baseline.
- `describe` adds the verbalization of each relation and rule (section 8.4) and the typed notes of section 4.2.

### 8.4 Verbalization

Each relation, role cardinality and rule is rendered as a sentence from fixed templates ("Each Opportunity has
exactly one owner, who is a User"). Templates are per language. The verbalization is derived, never stored: it
cannot disagree with the catalog.

Rules may carry `examples_conforming` and `examples_violating` (canonical values). `verify_model()` evaluates
them; an example that does not behave as stated is a model error, reported like a failing test.

## 9. The experiment (phase 0)

The existing harness (`docs/kit/semantic/agent-experiment.md`) is kept, with its scoring and self-check. It
changes in five ways:
- **Questions that depend on meaning:** the agreed price against the current price; a term whose meaning
  depends on the business unit; a status whose name does not say what it is; a unit or currency absent from the
  field name.
- **A larger schema:** the ERP example (users, groups, persons, opportunities, quotes, orders) with at least 20
  types, so that several paths connect the same entities.
- **Two axes:** question complexity and schema complexity, as in the external study.
- **Three modes:** raw, catalog, catalog with `check_query` (mode C, after phase 2).
- **Repetition and cost:** at least five runs per question and mode and at least two language models; each run
  also reports the number of tool calls and the context size. "Without re-examining everything" is a claim about
  cost, and it is measured.

The experiment is not a comparison with another database. Its results are reported whatever they say; a result
that does not favour the catalog is recorded and decides the gate.

## 10. Data modules and notes (phase 6)

### 10.1 Data modules

A `data_extension` statement carries an Extension record (MVP spec section 8) with only declarative elements:
types, fields, roles, computed attributes and invariants as Expressions. Behaviour (intent implementations)
stays in code. A data module never changes a structural field without a `migration` (MVP spec section 5 holds).

*(amended 2026-11-30, Task 18 and its fix round 1, controller rulings; D76)* What a data module declares is narrowed,
fail closed:
- it extends a type the code declares; a new type is deferred (a type needs its class to create records, D57), so
  "types" above is not built;
- it declares fields, computed attributes (by expression only), roles and **operational** rules; it declares no
  intent, no maintained aggregate, no `default` (code resolves it; an absent data field reads `None`, E5), and no
  field only the composition writes (`aliases`, `retired`, `storage`, `provenance`, `inherited_from`);
- nothing it declares makes the model stricter behind the stored data's back: a new field is never `required`, a
  role it declares is optional at both ends (no cardinality `one` or `1..*`), and a rule it declares is never
  enforced; each of those is a promotion, a `tighten` migration audited over the stored data (section 6.4). So
  "invariants as Expressions" above means operational rules;
- **allowlist**: of an element that already exists when it composes (the code declares it, or an earlier data
  extension did, on the type or a supertype) a data module changes only the descriptive fields `label`, `help`,
  `meaning`, `synonyms`, `examples`, `caveats`, `group`, `order` (of a rule: `meaning`, `message`); every other field
  it states must equal the composed value. In particular a data module never changes the `sensitivity` of an
  element it did not declare (lowering it would turn off the agent interface's screening), nor `certification`,
  `deprecated`, `ext`, or any field a later revision adds. Of a type it states only `meaning`, `label`, `help` and
  `synonyms`;
- it reuses no name a migration made perennial and names no element that layer 3 gives that name (E3); a data
  extension is never retracted nor replaced, since that would free the names it declared;
- the composition (layer 2 of section 4.3) checks all of this itself, so code installed later that disagrees with
  a data extension in force is refused, never read as a corrupt catalog. The conformance vector
  `catalog/data-extensions-canonical.msgpack` fixes the fold byte for byte.

### 10.2 Notes

An entity may carry values under names its type does not declare, in a separate namespace:
- written only through `entity.note(name, value)`; plain attribute writes keep refusing undeclared names;
- read through `entity.notes()`; reading `entity.name` for a note name returns `None`, as for any absent
  attribute (E5);
- never in the catalog record's `ext`, which the MVP spec reserves as uninterpreted.

A usage report counts notes by type and name, with frequency. Promoting a note to a field is a migration of op
`promote_note`.

*(amended 2026-11-30, Task 19; D82)* Notes live in the root `__semanticNotes` (entity cell name -> note name ->
canonical value); the unit of a note write is the entity's key there (the root whole while it does not exist, so two
first notes conflict: P-A, as first audit reports). A note name is refused when the type declares it ("write the
field") and, through the E3 hook of every name-introducing path, when a subtype declares it or a migration keeps it
perennial; a note holds a value, never a link. `promote_note` names a stored field already declared (by code or a data
module) without a default, an enumeration or an index filing by it; its `from` and `to` are that field, and the note
promoted is the one of the field's name at declaration. Backfill writes the field and leaves the note.

## 11. ER and UML additions (phase 7)

In scope, because the ERP example uses them:

| Concept | Design |
|---|---|
| Multiplicity bounds per role | `cardinality` gains `n..m` forms; the four current values stay valid *(amended 2026-11-30, Task 20, ruled by the controller: `n..m` with `m >= 2` and `n..*` with `n >= 2`; `0..0` is refused as meaningless, `1..1` and `0..*` because `one` and `many` already say them)* |
| Named enumeration | an `Enumeration` record with values and `value_meaning` statements; validation is a structural rule when declared so, operational otherwise |
| Abstract types; disjoint and complete generalization | Entity fields `abstract`, `disjoint_with`, `complete` |
| Relationship key | a relationship may declare a key; the relationship atom stays identity-less, the key is enforced at commit |
| Reclassification | section 7.6 |
| Lifecycle | states and transitions declared for one field, enforced as a structural rule on writes |

Out of scope, recorded as deferred: relationships that play roles in other relationships (they need relationship
identity, a format change of their own), weak entities, OCL beyond the expression language, behaviour diagrams,
code generation. The choice between attributes-and-relations and an underlying fact model (proposal section 6)
is kept as today: attributes and relations, with `attribute_to_role` as the declared migration between them.

*(amended 2026-11-30, Task 20 fix round 2, ruled by the controller: nothing stricter takes effect over stored data
without an audit. An install that adds a required field, a `one` or `1..*` end or a bound to a type with stored
entities audits them at `install_module` call time, against the snapshot, with the reads recorded as D73
preconditions, and is refused while any would violate it; the way there is an optional declaration, a backfill
and a `promote`. Making a stored type abstract or complete, or a stored field's enumeration enforced, is only a
`tighten` promotion, audited the same way.)*

*(amended 2026-11-30, Task 22c, by the controller's brief: an enforced invariant that an install adds to a type with
stored entities is a requirement too. It is evaluated over the stored entities at `install_module` call time, against
the snapshot and outside every lock (P-C; it is an expression of the model), with the reads recorded as D73
preconditions, and the install is refused while any entity violates it; the commit checks the installing
transaction's own entities. The way there is an operational declaration (`warned` or `audited`), a correction of
the data and a `promote`.)*

*(amended 2026-11-30, Task 22c fix rounds 2 and 4, ruled by the controller: a structural invariant of a relationship is
enforced on its atoms (`relate`, the commit, the install audit), and, as for relationship keys, an upgrade never makes
stored atoms stricter. It is enforced only when its composed Constraint carries `atoms_enforced`, which an install of
this revision composes from the Module items it writes (`invariants_enforced`) and a `tighten` promotion composes after
auditing the stored atoms. One a catalog stored before then holds reads as described (`not_enforced`) until that
promotion; a `warned` or `audited` rule of a relationship reads as described (`not_checked`), and an audit counts its
atoms.)*

*(amended 2026-11-30, Task 21 fix round 1, ruled by the controller: an upgrade never makes stored data stricter. A
relationship key is enforced only when the composed relationship carries `key_enforced`, which an install of this
revision composes from the Module items it writes (`keys_enforced`, on a module that states a relationship key) and a
`tighten` promotion (`to={"key_enforced": True}`) composes after auditing the stored atoms. A key a catalog stored
before keys were enforced reads as described: `describe` reports it `not_enforced`, an audit (`Relationship.key`)
counts its duplicates, and no commit is refused by it until the promotion, or the audited install of a module that
restates it, enforces it. A key a new install declares on a relationship with stored atoms is audited at
`install_module` call time, as a requirement is.)*

*(amended 2026-11-30, Task 21 fix round 1, ratified by the controller: a lifecycle given to a stored field needs no
install audit. It limits transitions, not states: every stored value is a valid starting point (a value outside the
declared ones has no state and takes any value), so no stored entity can violate it; a writer that read the catalog
before the install conflicts it, R37.)*

*(amended 2026-12-01, Task 22e: a declared value type is a structural rule. A semantic write (create, update, relate)
of a value that is not of the kind a stored field declares is refused (`ProtoConstraintError` named
`<type>.<field>.value_type`, naming the kind of the value and never the value); nil, an unset field and the opt-in
`UNKNOWN` / `NO_VALUE` of section 12 stay allowed where they are today; an `int` written to a `decimal` field, or to a
`float` field that holds it exactly, is widened losslessly and stored as the wider value (controller ruling of
2026-12-01), on every field with a value type, enforced or described, and nothing else converts; one predicate, "a
write would accept it", judges writes and every audit, so a stored `int` in a `decimal` field conforms (fix round 1).
A field a data extension declares is enforced when this revision accepts the extension, its acceptance audited over
the stored entities by the transaction audit; one accepted earlier reads described until promoted. As for keys and relationship invariants, an
upgrade never makes stored data stricter: a field is enforced only when a module of its provenance carries
`value_types_enforced` (one marker per Module record, written by an install of this revision) or its Attribute carries
`value_type_enforced`, which a `tighten` promotion (`to={"value_type_enforced": True}`) composes after auditing the
stored values. A field of a catalog stored before then is described (`describe` states `value_type_enforced: false`)
and refuses nothing until that promotion, refused while a stored entity holds a value of another kind. An install that
enforces a value type over a type with stored entities (a field it adds, or a stored field it restates) audits them at
`install_module` call time, and the commit checks the installing or promoting transaction's own writes. A change of
type remains the `change_type` migration, whose conversion is already held to the new kind.)*

## 12. Absent, unknown and no value (phase 4, opt-in)

The proposal's "unknown" and "no value" are adopted only per attribute, by declaring `unknown_allowed=True`:
- such an attribute may store the canonical values `UNKNOWN` (exists, not known) and `NO_VALUE` (known not to
  exist), a new value kind under the feature `semantic_evolution`, format 8 *(amended 2026-11-30, Task 14:
  `semantic_evolution` instead of `catalog`, so older readers refuse cleanly)*;
- reading it returns those values as distinct singletons, never `None`;
- an attribute that does not declare it behaves exactly as today: absent reads as `None` (E5, R150);
- the expression language implements `is_missing` and adds `is_unknown` and `has_no_value`; aggregates skip
  `UNKNOWN` and report how many they skipped as a caveat.

Whether this is worth its cost is decided by phase 0 (section 15, Q6).

*Amendment (2026-11-30, Task 14, controller ruling; D83):* the two value kinds use the format-8 feature
`semantic_evolution`, **not** `catalog`: a record holding one is version 8, so a reader of format 6 or 7 refuses
it as not supported instead of misreading it; data that does not use them is byte for byte as before. The
expression language stays two-valued at the boolean level, as for MISSING: every comparison with either value is
false, a logic operand that is one counts as false, arithmetic propagates them (`UNKNOWN` over `NO_VALUE` over
MISSING), `sum`, `min`, `max` and `avg` skip both and report how many `UNKNOWN` values they skipped (a skipped
`NO_VALUE` is exact, not a caveat), `order_by` sorts both last and `group_by` keeps each in its own group. A rule
compared against `UNKNOWN` does not hold; a rule that admits it says so with `is_unknown`.

## 13. Decisions to record (proposed)

| D | Content | Phase |
|---|---|---|
| D74 | The attributed statement as the single primitive of model evolution; root `__semanticStatements` | 3 |
| D75 | `DatabaseRoot.attribution` and the `Attribution` record (format change: feature `semantic_evolution`, format 8) *(amended 2026-11-30, Task 8: new feature `semantic_evolution` instead of `catalog`, so older readers refuse cleanly)* | 3 |
| D76 | Composition order: code, data extensions, statements in commit order; loading verifies the code layer only | 3 |
| D77 | Structural and operational rules; levels; exceptions; reports; promotion as a migration | 4 |
| D78 | Declared migrations: pure read-time conversion, resumable backfill, perennial names | 5 |
| D79 | Query keys `group_by`, `order_by`, `limit`; aggregates `min`, `max`, `avg`; division | 1 |
| D80 | `check_query` and diagnostics | 2 |
| D81 | Agents write only `propose`; acceptance policy hook | 3 |
| D82 | Notes as a separate namespace; promotion as a migration | 6 |
| D83 | Opt-in `UNKNOWN` and `NO_VALUE` *(amended 2026-11-30, Task 14: feature `semantic_evolution`, format 8, instead of `catalog`)* | 4 |
| D84 | ER/UML additions of section 11, and what is deferred | 7 |

## 14. Out of scope

Inference beyond classification by predicate (OWL reasoning); export to OWL, SHACL or Apache Ossie (a later,
separate design, after the format is stable); excision or crypto-shredding of personal data (section 15, Q8);
access control per agent (Q9); relationship identity; valid time (D72 stays deferred); translations of labels.

## 15. Open questions for the maintainer

All nine were settled on 2026-11-30 by the go-ahead, which adopted each proposed answer. They are recorded as
rulings (Q1-Q9; see the note below): **Q1** (name: "evolving semantic model"), **Q2** (statements, qualifiers and the default
policy hook of section 4.8; the organizational policy stays the operator's), **Q3** (one linearization
shared by semantic subtyping and runtime resolution, or a recorded reason why not), **Q4** (ROOT unit),
**Q5** (`DatabaseRoot.attribution`), **Q6** (build section 12, opt-in), **Q7** (phases 0 and 1
first), **Q8** (crypto-shredding, designed separately; out of scope here), **Q9** (separate layer, out
of scope here).

*Note (2026-11-30): these rulings were first labelled E1-E9; they are renamed Q1-Q9 to avoid the clash with the design principles E1-E6 of section 2.*

- **Q1. Name.** "Evolving semantic model" rather than "ontology": the design describes, validates, explains and
  classifies by predicate, but does not infer new facts. Proposed: use "evolving semantic model".
- **Q2. Acceptance authority.** Who may accept a statement, and how two units' conflicting definitions are
  resolved. The design gives qualifiers and a policy hook; the policy itself is organizational.
- **Q3. One C3 or two.** Semantic subtyping (`compose.py:455`) and runtime resolution (`resolution.py:772`) each
  have their own C3. Proposed: extract one linearization used by both, or record why they must differ.
- **Q4. Statement unit.** ROOT on `__semanticStatements` (coarse, proposed) or KEY per statement (finer, later).
- **Q5. Attribution as a `DatabaseRoot` field** (proposed) or a separate root keyed by version.
- **Q6. Unknown and no value.** Build section 12, or keep absent-reads-`None` as the only distinction.
- **Q7. Phase order.** Phase 0 and 1 first, as proposed, or meaning statements first as in the proposal.
- **Q8. Erasure in a database that does not forget.** Options: Datomic-style excision (an exception to P1) or
  crypto-shredding (personal fields encrypted with a per-subject key; deleting the key makes them unreadable and
  leaves history structurally intact). Proposed: crypto-shredding, designed separately.
- **Q9. Access control.** Part of the semantic model (sensitivity per field and actor) or a separate layer.

## 16. Done criteria (per phase)

- **Phase 0:** results with the self-check; questions, modes, runs, models and cost reported; the maintainer's
  gate decision recorded.
- **Phase 1:** every question of the kit expressed as one tree; the `POST` steps removed; D73 reads recorded for
  the new keys; tutorial chapter updated.
- **Phase 2:** `check_query` diagnostics covered by tests for each example of section 8.2; mode C measured.
- **Phase 3:** statements composed identically by Python and protoST (canonical form equal byte for byte);
  retraction restores the previous composition; concurrent statement and data writes conflict and retry;
  attribution readable from history.
- **Phase 4:** reports reproducible at any historical version; promotion refused while a violation exists;
  query caveats returned.
- **Phase 5:** a property test that read-time conversion equals backfilled conversion for generated entities; a
  backfill interrupted and resumed converges; renamed names resolve as aliases and are never reused.
- **Phase 6:** a database whose model was extended only by data loads in a process that has the code modules
  only; notes never accepted by plain writes.
- **Phase 7:** each section 11 addition used by the ERP example and covered by tests.

Each phase runs its own tests. The full suite, the audits and the integration run happen once, at the end of
the phase sequence the gates allow.
