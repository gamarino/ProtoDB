# protoBaseST handoff: step 6 of the semantic-model demo

For the agent that works on protoBaseST (the Smalltalk implementation of the ProtoBase format): what to read,
what to implement, what not to, and how acceptance is decided. The normative text is
`docs/source/format-spec.rst`; where this note and the specification differ, the specification wins.

## The goal

Step 6 of the demo: protoBaseST opens a database written by the Python demo (modules `acme_sales` and
`acme_delivery`, orders loaded), describes every entity of its catalog and answers the step-6 queries through
generated accessors, giving the data Python gives.

## Declaration spelling

The semantic brief (block 9) declares an entity in Smalltalk with class-side methods:

    Customer class >> typeName    ^ 'acme.sales.Customer'.
    Customer class >> descriptors ^ { PBField named: 'credit_limit' ... . PBRelation named: 'orders' ... }.

`Customer class >> descriptors` is protoBaseST's declaration spelling. The catalog it produces must reach the
**canonical form** of the Python declaration (block 8): the same `Entity`, `Attribute` and `Role`, byte for
byte ("Composition and the canonical form"; bytes in `tests/conformance/vectors/catalog/canonical.msgpack`).

## What to read

1. `docs/source/format-spec.rst`, "Semantic catalog (format 6)" (the catalog's records, aliases 24 to 34,
   the feature `catalog`, composition, the canonical form), "Entity data" (cells, fields, `one` and `many`
   ends, bound references, entry records, maintained aggregates) and "Constraints".
2. `tests/conformance/README.md`, steps 13 (`catalog_database`) and 14 (`expressions`), and their vectors
   (`vectors/catalog/`, `catalog_model.json`, the `expressions` entries of `manifest.json`).
3. `docs/kit/semantic/queries.py` (the named query trees), `acme_sales.py` and `acme_delivery.py` (the model).
   protoBaseST need not serve MCP; it produces the data below.

## What to implement

- **Reading the catalog types** (`proto_db.catalog.SemanticCatalog` to `IntentRecord`) from a format-6
  database, and the composition of the modules' contributions in load order.
- **The canonical form** of the catalog, byte for byte.
- **`describe`** of every entity, a JSON object of the composed entity: its catalogued elements (`attributes`,
  `roles`, intents, `constraints`, `provenance`), and `kind`, `"entity"` or `"relationship"` (the latter when
  it has `roles`). An expression appears as `{"ast": [...]}`, the tree as nested arrays; a language map as an
  object; values take the forms below. A constraint declared enforced that this revision does not enforce (a
  catalog written by another writer may hold one) carries `"not_enforced"`, the reason as text; it is absent
  otherwise. Likewise a `warned` or `audited` rule that reads another entity, which no commit can check, carries
  `"not_checked"`, the reason as text, and reads as `described` (D77).
- **The step-6 queries** (`widget`, `sold_in_june`, `customer_limits` in `queries.py`) through accessors
  generated from the catalog: starting cells found through the catalog (`list_entities` lists, per type, its
  cells, paged by `limit` and the `next` token), never hard-coded. Each answer has `query`, `rows` and
  `version`; `explain` (plans, index statistics, cost estimates), `terms` and the version's `ref` (a pager
  token) are Python's own output, not defined by the format: neither written nor compared. Compared:
  - `version`: `{"number": n}`, the version number of the database root that was read (an integer);
  - `query`: the tree that was asked, as `queries.py` gives it (copied through unchanged);
  - `rows`: one object per row, `{"entity", "type_name", "values"}`. `entity` is `{"cell": name}` (its cell, `<type>#<32 hex>`) or `null` for a relationship atom, which has no cell; `type_name` the stored type; `values` maps each selected path, or, without `select`, each catalogued attribute and `one`
    role the type has and is allowed to show, to its JSON form. A value the element does not have is left out.
    The JSON forms: a decimal is its decimal text as a string (`"771.00"`: the exponent is kept, so `"2.00"`
    is not `"2"`); an integer or boolean is a JSON number or boolean; text is a string; a date, time or
    datetime is its ISO 8601 text; bytes are `{"bytes": base64}`; a role designating an entity is `{"cell":
    name}`; a version-bound role is `{"entity": {"cell": name}, "version": {"type_name": T, "values": {...}}}`
    with the bound record's own values in these forms; a record held inside another is `{"record": type name}`
    and a collection is `{"collection": "list" | "set", "count": n}`. Personal attributes (customer names) never
    appear in rows;
  - the **order** of `rows` is the order the traversal reaches the members: a `many` end that is a Set is
    walked in the collection's iteration order, a KeyNode tree by `hash_key` (format spec, "Hash keys" and the
    collections chapter), so rows over a Set (`customer_limits`, `widget`) are not in cell-name order; a List end is walked in stored order.
- Reading entities as "Entity data" specifies (cells, parentless records, bound references, absent and nil
  ends as empty, defaults for absent fields, maintained values compared by value).
- The expression vectors follow D28 and R265 (a comparison across kinds is false, an absent root has no
  members); only the agent interface's `query` refuses those two cases (design spec section 11, R283), which the
  step-6 queries never reach.

## What not to implement

- **Writes** of any kind: step 6 only reads.
- **Opcodes** or a bytecode form of expressions beyond evaluating the `expressions` vectors.
- **Intents** (replaying or recording them; `proto_db` itself removed the intents mode before release, D73),
  the intent log, enforcing constraints, and anything the
  specification marks as not specified by this revision.

## Evolving semantic model: format additions

The evolving semantic model (design `docs/superpowers/specs/2026-11-30-semantic-model-evolution-design.md`) adds
to the format. Each addition is listed here as it lands; `format-spec.rst` is normative for each.

| Alias | Type | Where | What a reader does | Decision |
|---|---|---|---|---|
| 35 | `proto_db.catalog.Attribution` | the optional `DatabaseRoot.attribution`, a ref ("Space and database roots") | Read format 8 (the feature `semantic_evolution`, "Evolving semantic model (format 8)"): segments and roots of version 8, and the alias (no parents) with its fields `agent` (required), `on_behalf_of`, `activity`, `source`, each a non-empty string, and `ext`. A `DatabaseRoot` without the key has unknown attribution. Until protoBaseST reads format 8 it refuses a space with an attributed commit (not supported, never corruption); spaces without one, such as step 6's, are unchanged. | D75 |
| 36 | `proto_db.catalog.Statement` | the root `__semanticStatements`, a Dictionary from statement id to Statement ("Statements") | Read the alias (no parents) with its fields `id`, `kind`, `subject`, `value` (a canonical value **or** a ref to a catalog record, told apart by its stored form), `qualifiers`, `status`, `supersedes`, `reason`, `evidence`, `transaction`, `sequence` and `ext`. Compose the statements in force over the code layer in **commit order**, `(transaction, sequence)`, never in id or key order. In force: status `accepted` and not superseded by a statement that retires it; a retraction or a withdrawal always retires its target, an acceptance or a replacement unless it is itself retracted (a retraction or a withdrawal supersedes it), so retracting a replacement restores what it replaced, recursively (one -> two -> three: only three is in force; retract three and two is). Two unqualified statements in force of one subject and one single-valued kind (all but `alt_label`, `hidden_label`, `example`, `not_to_confuse_with`, `mapping`, `verified_query`) with different values are a conflict: none of them composes. Values are compared as values, not as encodings: a map by its keys whatever their order, a sequence element by element, a bool only equal to a bool, numbers by D28 equality (`statements.same_value`). This revision's kind is `definition` (the `und` text, else the text of the smallest language tag, into `meaning`; the statement id appended to the element's `provenance`); on an element the most specific element wins whatever the commit order: a definition of `T.n` reaches a subtype's copy only when no type before `T` in that subtype's linearization redefines `n`'s meaning in code or is the subject of a definition of `n` in force. Three more kinds compose (Task 10, D74's kinds table; the other kinds are read from the statements, never composed): `pref_label` merges its language map into `label` (same reach rule, over code `label` redefinitions and `pref_label` statements), `alt_label` appends its texts, in language-tag order and once each, to `synonyms` of the element and every copy of it, and `defined_concept` (`Type.name`) adds the Attribute `{name, kind: "computed", expression: {ast: value}, provenance: [statement id]}` to the type and each subtype (`inherited_from` the type on a subtype; a type where a module declares the name keeps the module's element), replacing a defined concept of that name; each label statement's id joins `provenance` as a definition's does. Data extensions (Task 18; format-spec "Statements", "Data extensions") compose before every other statement: fold the stored Module items plus one Module item per `data_extension` in force (named by its statement id, depending on every stored module and on the previous data extension, in commit order) with the normative module fold, then put each data extension's `module` (`data:<module>`) before its statement id in every `provenance`; a computed attribute whose provenance starts with `data:` is evaluated from its expression; of an element that already exists a data extension changes only the descriptive fields (format-spec "Data extensions"), and the composition must reach `vectors/catalog/data-extensions-canonical.msgpack` byte for byte from `catalog_model.json` and `data_extensions_model.json` (README step 21). Only the unqualified statements compose into the stored catalog. The stored `SemanticCatalog` gains `code_entities` (the code layer, present only when statements are in force): verify the code layer against the modules and the statements' composition against `entities`. The composition must reach `vectors/catalog/statements-canonical.msgpack` byte for byte from `catalog_model.json` and `statements_model.json` (README step 16). | D74, D76 |
| 37 | `proto_db.catalog.ValidationReport` | the root `__commitReport`, a List of ValidationReport of kind `commit` ("Rule levels and commit reports") | Read the alias (no parents) with its fields `rule` (`Type.constraint`), `kind` (`audit` or `commit`), `version`, `checked`, `conforming`, `exempted` (non-negative ints, `conforming` at most `checked`), `violators` (a tuple of at most 20 cell names, in code-point order; absent when empty) and `ext`. `__commitReport` describes the commit of its version only: absent means that commit violated no warned rule. Also read `Constraint.level` (`described`, `warned` or `audited`, only beside `enforced` false): a Constraint that carries it uses the feature `semantic_evolution` beside `catalog` (decided from the key `level` in its state), so it is version 8. The effective level of a rule is `structural` when enforced, else its `level`, default `described`. Two statement kinds about rules: `rule_level` (value a level) composes into the rule's `level` by the reach rule of `definition`, on rules whose `enforced` is false only, its id joining `provenance`; `rule_exception` (value `(cell name, reason)`, subject the rule where it is declared) is multi-valued and never composes. `enforced` is now structural in the module fold (a redefinition always states it, absent meaning true). A writer evaluates `warned` and `audited` rules at commit, outside the root lock, on the entities it wrote, minus the exempted ones; a reader that does not write needs none of that. Vectors: `vectors/rules/space/` and `vectors/catalog/constraint-level.msgpack` (README step 17). Audits (D77, Task 13): the root `__semanticReports` is a Dictionary from a rule name to its latest `ValidationReport` of kind `audit`, stored under its own `rule`; its `version` is the version the audit read. An audit runs one operational rule over every stored entity named `<type>#...` of the rule's type and its subtypes (the entities a `rule_exception` exempts are counted under `exempted`, not evaluated); a report is a function of its version and never stale. `describe` adds `reports` (constraint name to report), and a query answer adds `caveats` (`{"kind": "rule", "rule", "level", "report", "paths"}`) when it reads an attribute an operational rule reads. `Constraint.examples_conforming` and `examples_violating` (a tuple of maps from an attribute name to a value) are rule examples; a Constraint that carries them, like one that carries `level`, is a version-8 record. Vectors: `vectors/reports/space/` and `vectors/catalog/constraint-examples.msgpack` (README step 18). | D77 |
| 38 | `proto_db.catalog.Migration` | the `value` of a statement of kind `migration` in `__semanticStatements` ("Migrations") | Read the alias (no parents) with its fields `op` (`rename`, `change_type`, `relax`, `tighten`, `attribute_to_role`, `relation_to_relationship`, `reclassify`, `retire`, `promote_note`), `from` and `to` (refs to the element's catalog record before and after, the new field kind `record`), `conversion` (a ref to an Expression) and `state` (`declared`, `backfilling`, `complete`), and `ext`; required `op` and `state`. Also read `aliases` (a tuple of names), `retired` (a bool) and `storage` (a text, the key a record stores the element under when a migration moved it) on an Attribute or a Role, and `retired` on an Entity or a Relationship: a record that carries them uses `semantic_evolution` beside `catalog` (version 8). A migration is multi-valued and composes in commit order at the place of the first acceptance of its chain (a replacement that moves it to `complete` keeps that place): `rename` renames the element and every copy its subtypes inherit and appends the old name to `aliases`, `change_type` sets `value_type`, `retire` sets `retired`, a rename of a role renames the inverses that name it, and the element takes `to.storage` when stated; its id joins `provenance`; a subject resolves by the current name, then by an alias. Refuse to compose an `op` you do not know. An element's storage key is its `storage`, else its `name`. Convert a stored record by the migrations of its type and supertypes in that order, each applied when the record holds the migration's `from` key and the `to` key differs: the value moves to the `to` key, through `conversion` for a `change_type` (evaluated with the stored record as the current element, the converted attribute read under its `from` key; a result not of the new kind, nor nil, is refused). A record holding no `from` key converts to itself. Write under the current keys. A current read hides retired elements and types and refuses a retired name; an alias, and a name whose key moved, read the stored key. Vectors: `vectors/catalog/migrations-canonical.msgpack` and `vectors/catalog/migration-record.msgpack`, over `migrations_model.json` and its `conversions` (README step 20). | D78 |
| -- | value kinds `@unknown`, `@novalue` | the direct value of a record attribute ("Canonical values", "Unknown and no value (format 8)") | Read the tags `{"@unknown": 0}` (`UNKNOWN`: the value exists and is not known) and `{"@novalue": 0}` (`NO_VALUE`: it is known not to exist) as two values distinct from each other, from nil and from MISSING; never read either as nil. A body other than the integer 0, or either tag inside a list, a tuple or a map, is corruption. A record holding one uses the feature `semantic_evolution` (decided from the top-level values of its state), so it is version 8, and its segment and every later root are too: until protoBaseST reads format 8 it refuses such a space (not supported, never corruption); data without them is unchanged. `Attribute.unknown_allowed` (bool, kind `field` only, omitted when false) declares the opt-in; an Attribute that carries it uses `catalog` and `semantic_evolution` (version 8). In the expression language: `is_unknown` and `has_no_value`; every comparison with either value is false, `!=` included; a logic operand that is one counts as false; arithmetic gives `UNKNOWN` over `NO_VALUE` over MISSING; `sum`, `min`, `max`, `avg` skip both and `count` counts them. Index keys read either as MISSING. Vectors: `vectors/unknown/space/`, `values/unknown.msgpack`, `values/novalue.msgpack`, the `invalid` vectors `value-unknown-*` and `value-novalue-*`, and the expression cases (README step 19). | D83 |
| 39 | `proto_db.catalog.Enumeration` | the `enumerations` of the `SemanticCatalog` (a Dictionary by name) and of a `Module` (records in name order) ("Generalization and enumerations") | Read the alias (no parents) with its fields `name`, `values` (a tuple of strings), `enforced` (bool, omitted when false), `meaning`, `provenance` and `ext`; required `name` and `values`. Also read `enumeration` (a text) on an Attribute (it carries the enumeration's `values` too); `abstract`, `complete` (bools, omitted when false) and `disjoint_with` (a tuple of type names) on an Entity, a Relationship or an Extension's entity map; and a bounded `cardinality`/`inverse_cardinality` on a Role (`n..m`, `m >= 2`, or `n..*`, `n >= 2`, beside `one`, `many`, `0..1`, `1..*`). A record that carries any of them uses `semantic_evolution` beside `catalog` (version 8), decided from its bytes. Compose: an enumeration by name in load order (`values`, `enforced` must agree; `meaning` free; the declaring modules in `provenance`); `abstract` and `complete` are a type's own, never inherited; `disjoint_with` is stated at both types in code-point order. A `tighten` migration may state `abstract` or `complete` true (its subject a type) or a narrower `cardinality` (an end): set the field on the type, or the bound on the end, its subtype copies and the inverse end's `inverse_cardinality`; a `tighten` of a field naming a described enumeration (`to` equal to `from`) sets `enforced` on that Enumeration. Read `code_enumerations` (a SemanticCatalog Dictionary, written only when it differs from `enumerations`) as the code layer's enumerations, as `code_entities`. Vectors: `vectors/catalog/uml-canonical.msgpack` over `uml_model.json` and `vectors/catalog/enumeration-record.msgpack` (README step 22). | D84 |
| -- | `key_enforced` of a Relationship, `keys_enforced` of a Module, `transitions` of an Attribute (no new record type) | a composed `Relationship`, a `Module` item, an `Attribute` of kind `field` with `values` ("Generalization and enumerations", "Constraints") | Read `transitions` (a map from a state to a tuple of states, each a declared value; a state that is not a key is final) on an Attribute, `key_enforced` (bool) on a Relationship and `keys_enforced` (bool) on a Module; `key` as before. Each puts the record in `semantic_evolution` beside `catalog` (version 8), decided from its bytes (a key alone stays version 6). A relationship key is enforced only when the relationship is `key_enforced`: composed true when a Module item that states the key carries `keys_enforced` (a writer sets it on each module it installs that states a relationship key; the loading rule compares stored items with the code without it), or by a `tighten` whose `to` states `key_enforced` (subject the relationship), accepted after an audit of the owners. A key without it is described only and refuses nothing: an upgrade never makes stored data stricter. Compose both as structural fields (a later module restates the same value or adds it where there was none); a relationship key names its roles and stored fields, each once, the first a role with an inverse. A writer checks at commit that no atom the commit added to an owner's end holds the key value of another atom of that end (`<relationship>.key`; a role part compares the target's cell name, a field its exact token; a part without a value gives the atom no key), and refuses at the update a change from a state to a value outside its transitions (`<type>.<field>.transitions`); an install that gives a stored relationship a key audits the owners' ends first. Vectors: `vectors/catalog/keys-lifecycles-canonical.msgpack` over `keys_lifecycles_model.json` and `vectors/catalog/lifecycle-attribute-record.msgpack` (README step 23). | D84 (Task 21) |
| -- | the root `__semanticNotes` (no new record type, no new feature) | a Dictionary from an entity's cell name to a Dictionary from note name to a canonical value ("Notes") | A reader that does not write may ignore the root: a note changes no record. A writer stores a note there, never in the entity's record nor in `ext`; refuses a note name the type or a subtype declares, or that a migration keeps perennial, and a handle as a value; removes a note instead of storing nil, and an entity's entry when it holds no note. Compose `promote_note` (its `from` and `to` are the same stored field: only its id joins `provenance`), and convert by it a record that lacks the `to` storage key while the entity's notes at the version read hold `from.name`: the `to` key takes the note's value, through `conversion` when present (evaluated with the note's value under the field's name); a result not of the field's kind, nor nil, is refused. A version a role binds is converted without notes (`promote_note` never applies to it). Vector: `vectors/catalog/promote-note-canonical.msgpack` over `promote_note_model.json` and its `conversions`, each with the entity's `notes` (README step 24). | D82 |
| -- | `hint` of a Constraint (no new record type; format 9, the feature `agent_ready`) | a Constraint record ("Agent-ready catalog fields (format 9)", "Rule hints") | Read format 9: segments and roots of version 9, and `hint` (a non-empty text, omitted when not declared) on a Constraint: one sentence telling a caller how to recover when the rule refuses. A Constraint that carries it uses `agent_ready` beside `catalog` (and beside `semantic_evolution` when it also carries one of that feature's fields), decided from the key `hint` in its state, so it is version 9; one without it is unchanged. Until protoBaseST reads format 9 it refuses a space holding such a record (not supported, never corruption). Compose `hint` as a free field of a rule, like `message` (a later module or a data extension may restate it); `describe` lists it on the rule. A reader that does not write needs nothing else. Vector: `vectors/catalog/constraint-hint-record.msgpack` (README step 27); the invalid vectors of the first unread version are now `root-version-10` and `segment-version-10`. | agent-ready work |

### Types declared by the catalog alone (D110)

A database may hold a type that no code declares: a `data_type` statement (its value an Extension record of a data
module, `data:<module>`, whose entity map states the kind `entity` and the supertypes) composes it in layer 2, in
commit order with the `data_extension` statements, and its records are written under its name like any other. There
is no new record type and no new format version. What protoBaseST needs: when the composed catalog holds a type whose
`provenance` starts with `data:` and the image has no class for it, build its record class from the catalog (its
supertypes' classes as superclasses, its elements from the composed entity) before reading its records, instead of
reading them as opaque atoms; and compose a `data_type` exactly as a `data_extension` (format-spec "Data types"). A
class the image declares itself for such a name must state the same type (the stored catalog wins).

## The output file and acceptance

The expected output is produced by Python:

    python -m proto_db.agent.step6 --path SPACE_DIR --database acme --out expected.json [--canonical canonical.msgpack]

It holds `{"describe": {type name: description}, "queries": {name: {"query", "rows", "version": {"number"}}}}` as UTF-8
JSON. Python writes sorted keys, two-space indentation and a final newline, for humans; that formatting is
**not** compared. The comparison is of the parsed data: the same keys, values with the same JSON types (a
decimal is a string, `1` is not `1.0`) and the same array order. protoBaseST writes any JSON with that content.
A description carries `notes` (`{subject: {kind: value}}`, the statements in force whose kinds do not compose; a
list of values for a multi-valued kind) and `conflicts` (`[{"subject", "kind", "statements"}]`) only when they
are not empty: absent means none, so the demo database, which holds no statements, is described as before
(Task 10, D74).
Make the database with `python docs/kit/semantic/semantic_demo.py --workdir DIR` (the space is `DIR/space`).

Acceptance, in this order:

1. every catalog vector passes in protoBaseST (README steps 13 and 14, plus the earlier steps its reader needs);
2. the cross-language tests pass with protoBaseST's outputs (what they compare: `describe` of every entity, the
   step-6 queries' `query`, `rows` and `version.number`, and the canonical form's bytes), from the repository root:

       PROTODB_ST_STEP6_DB=DIR/space PROTODB_ST_STEP6_OUTPUT=st-step6.json PROTODB_ST_CANONICAL=st-canonical.msgpack \
         python -m pytest tests/conformance/test_catalog_cross_language.py

   (`PROTODB_ST_STEP6_DATABASE` names the database if it is not `acme`.) Without these variables the two
   cross-language tests skip; the file's other tests always run and prove the comparator reports a one-field
   difference, as `path: expected ..., actual ...`;
3. the demo's step 6 runs your command: `PROTOBASEST_STEP6_CMD="<command>" python docs/kit/semantic/semantic_demo.py`
   appends `--path`, `--database` and `--out` to it and compares the file it writes. Without the variable the
   step is printed as "external".
