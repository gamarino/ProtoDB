# Evolving semantic model Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build the evolving semantic model of `proto_db` in the spec's phase order: the agent-experiment harness changes (phase 0, validated by planted agents, not run), query completeness and query validation for agents (phases 1-2), attribution and the attributed statement as the single primitive of model evolution (phase 3), operational rules with reports and the opt-in `UNKNOWN`/`NO_VALUE` (phase 4), declared migrations (phase 5), data modules and notes (phase 6), the ER/UML additions the ERP example uses (phase 7) and one shared C3 linearization (ruling Q3), with tutorials drafted first and made runnable by the task that lands each API.

**Architecture:** Every change to the model is an `proto_db.catalog.Statement` record in the engine-written root `__semanticStatements`, stamped at commit with the version that wrote it and its position in that commit; the stored `__semanticCatalog` keeps the code-layer composition (`code_entities`) beside the full composition (`entities`), recomposed under the root lock by engine code only (P-C). Attribution is an optional `DatabaseRoot` field, so the author of any value is found from history with no per-field storage. Rules split into structural (refuse at commit) and operational (warn, audit, report, never refuse); migrations convert on read by a pure function of the stored record, the entity's stored notes and the migration records (spec 7.3 as amended), and every new record type or value kind is written only when used, so data that uses none stays byte-identical.

**Tech Stack:** Python 3.12-3.14 and 3.14t (free-threaded), pytest, hypothesis (dev extra), the MCP SDK (extra `agent`), Sphinx (`-W`). No new dependency.

**Spec:** `docs/superpowers/specs/2026-11-30-semantic-model-evolution-design.md` (approved 2026-11-30; its Status/Scope-change paragraph and rulings Q1-Q9 of section 15 prevail), extending `docs/superpowers/specs/2026-11-15-semantic-model-mvp-design.md` (sections 5, 7, 8, 11) under `docs/superpowers/specs/2026-11-24-precondition-concurrency-model-design.md` (D73, P-A..P-G).

## Global Constraints

- Worktree `/home/gamarino/Documentos/proyectos/worktrees/protobase-semantic-spec`, branch `docs/semantic-evolution-spec`, base master `2fee4ed`; every command runs from the worktree root.
- Interpreter: `/home/gamarino/Documentos/proyectos/worktrees/protobase-semantic-spec-venv/bin/python` (installed with `-e .[dev,vectors,parquet,agent]`); CI matrix Python 3.12, 3.13, 3.14, 3.14t.
- English everywhere: code, comments, messages, docs, commit messages.
- The product and import name is `proto_db`; the repository is "protoBase"; never write "ProtoDB" or "ProtoBase" as a product name.
- E5 / R150: reading an absent attribute keeps returning `None` for every existing program; any finer distinction is opt-in per attribute (`unknown_allowed=True`).
- `ext` is kept byte for byte and never interpreted; notes never go into `ext`.
- `BUILTIN_TYPE_ALIASES` (`proto_db/core/atom.py:256`) and `CATALOG_TYPES` (`proto_db/storage/format.py:83`) are append-only; this plan appends 35 `proto_db.catalog.Attribution`, 36 `proto_db.catalog.Statement`, 37 `proto_db.catalog.ValidationReport`, 38 `proto_db.catalog.Migration`, 39 `proto_db.catalog.Enumeration`, in that order, each in the task that first writes it.
- E3: nothing in the model is removed or reused; a statement is never edited or deleted; a retired or renamed name stays taken.
- P5: no safety argument depends on time; no test orders events with sleeps or wall clocks (barriers, events, or explicit open-A/open-B/commit-B/commit-A sequences).
- P-C: with the space root held only engine code runs: no `accept_policy`, no expression evaluation, no audit, no conversion, no user callback under the root lock (`Transaction._holding_root_lock()`, `proto_db/transactions.py:4134`).
- Format changes only where the spec says: `DatabaseRoot.attribution` and the `Attribution` record (D75); the `Attribution`, `Statement`, `ValidationReport`, `Migration` and `Enumeration` record types under the new feature `semantic_evolution` (format version 8; aliases 35 to 39) *(amended 2026-11-30, Task 8: new feature `semantic_evolution` instead of `catalog`, so older readers refuse cleanly)*; the `@unknown`/`@novalue` value kinds under the feature `semantic_evolution` (version 8) *(amended 2026-11-30, Task 14, controller ruling: not `catalog`, so a reader of format 6 or 7 refuses them as not supported)*; the catalog-record fields of sections 4.4, 6, 7 (7.1-7.2: `aliases`, `retired`, the field kind `RECORD`), 8.4, 11 and 12 listed in each task's Interfaces; the `Statement.value` field kind `VALUE_OR_RECORD` (spec 4.1, Task 9). Nothing else changes a persisted byte.
- Data written without the new features stays byte-identical to master: after every conformance regeneration, `git status --porcelain tests/conformance/vectors` lists only added files (`??`), never a modified one.
- Each task runs only its own tests and the existing test files of the code it touches; the full suite, the Sphinx build, the tutorial and kit self-checks and the integration pass run once, in Task 24.
- No `rm`, `git clean`, `git stash` without a unique tag, `pkill`; never delete branches or worktrees. The conformance generator (`tests/conformance/generate.py`) is the only tool that rewrites `tests/conformance/vectors/`.
- Phase 0's real run (several hundred paid language-model sessions) is not made; it is the maintainer's call (spec Scope change). The harness is validated by planted agents only.
- Every commit message ends with the line `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.

## Review Focus

1. **A proposal must not rewrite `__semanticCatalog`; an accepted statement must.** If a proposal recomposed the catalog, every agent proposal would conflict every concurrent data write; if an acceptance did not, a data write checked against the old model would commit after the model changed (R37, P-A). Tests `test_a_proposal_does_not_conflict_a_data_write` and `test_an_accepted_statement_conflicts_a_concurrent_data_write` in Task 9.
2. **Commit order, not key order.** Statements live in a Dictionary keyed by random ids; composing in key order would make two processes disagree after a later statement sorts first. Test `test_statements_compose_in_commit_order_not_key_order` in Task 9 forces ids that sort in reverse commit order, across two commits and inside one.
3. **Byte identity of untouched data.** A commit without attribution, a catalog without statements (no `code_entities`), a record without `UNKNOWN`: each must write the bytes master writes. Tests `test_a_commit_without_attribution_writes_the_master_database_root` (Task 8), `test_a_catalog_without_statements_has_no_code_entities` (Task 9), `test_a_record_without_unknown_stays_format_4` (Task 14), plus the regeneration check of every conformance task.
4. **Conversion on write.** After a migration, an update of an entity not yet converted copies the old record forward; if the write does not convert first, the old attribute survives in a post-migration record and the shape rule (Task 15) converts it again or hides the new value. Test `test_an_update_after_a_migration_writes_the_converted_shape` in Task 15 and the property test `test_read_time_conversion_equals_backfill` (interleaved updates) in Task 16.
5. **Promotion races and P-C.** The audit of a promotion must read the whole set of audited entities in the accepting transaction (CELL_NAMES and every cell), so a concurrent violating write conflicts the acceptance, and neither the audit nor `accept_policy` may run under the root lock. Tests `test_promotion_conflicts_with_a_concurrent_violating_write` and `test_promotion_audit_runs_outside_the_root_lock` in Task 17; `test_a_custom_policy_runs_outside_the_root_lock` in Task 9.

---

## Decisions this plan takes where the spec leaves the interface open

These are stated once here and used by every task; each is recorded in the decision entry of the task that lands it.

- **Pending tutorial samples.** No marker exists (`tests/docs/test_markdown_tutorials.py` allows only `python` and `text`). A pending sample is a fenced block of language `python-pending` whose first line is `# pending: Task <N>`; its output, if shown, is a `text` block captioned `Output (pending):` (prose, never compared). Pending blocks are shown, never run, never copied into the generated script, and follow every runnable block of their chapter.
- **Statement ordering fields.** The spec's record table has no field for "the database version that wrote it, then the order in that commit". `Statement` gains `transaction` (int, the version the commit produced, as `IntentRecord.transaction`) and `sequence` (int, position in that commit), both written by the engine under the root lock.
- **Statement lifecycle API.** `propose` writes `proposed`; `accept(id)` writes `accepted` with the proposal's content and `supersedes=id`; `replace(id, value, reason=)` writes `accepted` with a new value superseding an accepted statement; `retract(id, reason=)` writes `retracted`; `withdraw(id, reason=)` writes `superseded` to close a proposal without accepting it; it is allowed only while the statement is still `proposed` (any other status is `ProtoValidationError`). A statement is *in force* when its status is `accepted` and no later statement supersedes it.
- **Who accepts by default.** `accept_policy` guards `accept`, `replace` and `retract` (spec 4.8 guards acceptance; a replacement or a retraction changes the in-force set like one); `default_accept_policy` refuses them when the transaction has no attribution or its attribution has `on_behalf_of`. `withdraw` is not gated by the policy: it accepts nothing and closes only a `proposed` statement. The policy is evaluated when the status-changing call is made, in the transaction, outside the root lock.
- **Which kinds compose into records.** `definition` -> `meaning` (the `und` text, else the text of the smallest language tag); `pref_label` -> `label`; `alt_label` -> `synonyms` (appended, deduplicated); `defined_concept` -> a `computed` attribute added to the type (value type `bool`); `rule_level` -> `Constraint.level`; `migration` -> the structural change of section 7; `data_extension` -> layer 2. The other kinds (`scope_note`, `example`, `history_note`, `editorial_note`, `hidden_label`, `value_meaning`, `not_to_confuse_with`, `mapping`, `origin`, `verified_query`, `rule_exception`) are read from the statements by their readers and never stored in `entities`. Statement ids join the composed element's `provenance` after the modules.
- **Data writes do not read `__semanticStatements`.** A proposal writes only that root; only a change of the in-force set rewrites `__semanticCatalog`, which every semantic write already reads (R37).
- **Division.** `["/", a, b]` is the General Decimal Arithmetic division at `DIVISION_PRECISION = 28` significant digits, `ROUND_HALF_EVEN`; int by int gives a decimal; division by zero raises `ProtoValidationError` (the "error value"), in agent and total rules alike.
- **Query rows with the new keys.** An aggregate row is `{op: value}`; a grouped row is `{"group": [value per group term], op: value}`; an `order_by` item is `[term, "asc" | "desc"]` and in a grouped query its term is one of the group terms or the string `"aggregate"`; `limit` is an int >= 1 applied after ordering; ties keep the `from` order.
- **Diagnostics.** `check_query` runs only in mode C (server flag `--checked`, `operations.query(..., checked=True)`), so mode B stays the 2026-11-18 baseline. A diagnostic has `code`, `severity` (`error` blocks the rows, `warning` rides with them), `path`, `element`, `catalog`, `repair`.
- **Migration applicability (section 7.3 amendment, Task 15).** An entity version does not reach the version that wrote it (its envelope holds `t`, `oid`, `s`, `p`; an `AtomPointer` is a segment and an offset). Instead of a per-record stamp (a format change), a migration applies to a stored record exactly when the record is in the migration's `from` shape (per-op predicates in Task 15); after acceptance every semantic write converts first, so a converted record is never in the `from` shape again. `applies` and `convert` read through a reader at the stored record's version, so conversion is a pure function of (stored record, the entity's stored notes at that version, migration records); only `promote_note` reads the notes. D78 records this.
- **UNKNOWN and NO_VALUE** are codec tags `@unknown` and `@novalue` (body `0`, like `@missing`), allowed only as the direct value of a record attribute that declares `unknown_allowed=True`, never nested; a record holding one is written with the feature `semantic_evolution` (version 8) *(amended 2026-11-30, Task 14: not `catalog`)*.
- **Notes** live in the engine root `__semanticNotes` (Dictionary: entity cell name -> Dictionary note name -> canonical value), outside the entity record, so plain writes, `ext` and every existing read are untouched.
- **Commit reports** of warned rules live in the root `__commitReport` (a `List` of `ValidationReport`, `kind="commit"`), written by the commit whose writes violated and removed by the next commit; audit reports live in `__semanticReports` (Dictionary rule -> latest `ValidationReport`, `kind="audit"`); history keeps every earlier report.
- **Reclassification** moves an entity only to a subtype of the type its cell name prefix names (or back to it), so R260's prefix assumption, which the agent's withholding relies on, stays true.

---

### Task 1: Pending samples, and tutorial drafts for chapters 08-10

**Files:**
- Modify: `tests/docs/test_markdown_tutorials.py`
- Create: `docs/tutorial/semantic-model/08-one-question-one-tree.md`, `docs/tutorial/semantic-model/09-statements-and-attribution.md`, `docs/tutorial/semantic-model/10-rules-and-reports.md`
- Modify: `docs/tutorial/semantic-model/README.md` (chapters list, an "Evolving the model" lead paragraph, reference to the spec)
- Test: `tests/docs/test_markdown_tutorials.py`

**Interfaces:**
- Produces (in `tests/docs/test_markdown_tutorials.py`): `PENDING = "python-pending"`; `PENDING_OUTPUT = "Output (pending):"`; `PENDING_HEADER = re.compile(r"^# pending: Task (\d+)$")`; `pending_blocks(chapter: str) -> list[tuple[int, int]]` (line, task number); `check_languages` accepts `python-pending`; `run_chapter` and `generate_script` skip `python-pending` blocks; a `text` block captioned `Output (pending):` is prose.
- Chapter plan (why one chapter per phase: each landing task removes the pending marks of one chapter from the top, so a chapter never runs a block that depends on an unlanded one). Within a chapter, sections are ordered by landing task, so that un-pending one task's blocks never leaves a runnable block after a pending one (`test_pending_blocks_come_after_every_runnable_block`):
  - `08-one-question-one-tree.md` (phases 1-2): "The sum the agent did by hand" (the 2026-11-18 q-error: rows fetched, summed client-side; why a language that cannot group forces arithmetic outside the engine), "Grouping, ordering, limits" (`group_by`, `order_by`, `limit`, `min`/`max`/`avg`, `/`), "Why division has an error value" (float infinity rejected; exact decimals at 28 digits), "What the reads record" (a `limit` still reads every member, D73), "Asking before answering: check_query" (the four diagnostics; why warnings and errors differ). Samples pending for Task 6 (keys, the first four sections) and Task 7 (diagnostics, the last section).
  - `09-statements-and-attribution.md` (phase 3): "Who changed this?" (obvious: an author column per entity, rejected: per-field storage and a writer can claim anyone; chosen: attribution on the commit), "Six mechanisms or one" (meaning notes, exceptions, migrations, data modules, proposals, verified queries as kinds of one record; invariant: written once, superseded never edited), "Commit order" (why key order fails, why `transaction`/`sequence` make every process compose alike), "Qualifiers" (a term whose meaning depends on the business unit; conflicts reported, never resolved), "Agents propose, people accept" (the policy hook; why it guards mistakes, not adversaries). Samples pending for Tasks 8, 9, 10, 11.
  - `10-rules-and-reports.md` (phase 4): "A rule that refuses is structural" (obvious: one `enforced` flag with exceptions, rejected: a stored entity would then violate a structural rule), "Levels: described, warned, audited", "Exceptions", "A report describes one version forever", "Caveats with the rows", "Unknown and no value, opt-in" (why `None` stays the evolution signal, E5). Samples pending for Tasks 12, 13, 14.

- [ ] **Step 1: Write the failing tests** in `tests/docs/test_markdown_tutorials.py`:

```python
def test_pending_samples_are_shown_not_run():
    text = ("Intro.\n\n```python\nx = 1\nprint(x)\n```\n\nOutput:\n\n```text\n1\n```\n\n"
            "```python-pending\n# pending: Task 6\nprint(undefined_name)\n```\n\nOutput (pending):\n\n```text\n2\n```\n")
    blocks = parse_blocks(text)
    assert [b[1] for b in blocks] == ["python", "text", PENDING, "text"]
    assert blocks[3][2] is None                         # "Output (pending):" is not a compared caption
    assert "undefined_name" not in generate_script_from_text(text, "08-x.md")

@pytest.mark.parametrize("chapter", chapters())
def test_pending_blocks_come_after_every_runnable_block(chapter):
    langs = [b[1] for b in _blocks_of(chapter) if b[1] in ("python", PENDING)]
    assert langs == sorted(langs, key=lambda lang: lang == PENDING)

@pytest.mark.parametrize("chapter", chapters())
def test_a_pending_block_names_its_task(chapter):
    for line, language, _, source in _blocks_of(chapter):
        if language == PENDING:
            assert PENDING_HEADER.match(source.splitlines()[0]), f"{chapter}:{line}"

@pytest.mark.parametrize("chapter", chapters())
def test_no_compared_output_follows_a_pending_block(chapter):
    previous = None
    for _, language, caption, _ in _blocks_of(chapter):
        if caption == "Output:":
            assert previous != PENDING
        if language in ("python", PENDING):
            previous = language
```

  (`generate_script_from_text(text, name)` and `_blocks_of(chapter)` are the two small helpers this step adds: the script generator over a text, and `parse_blocks` of a chapter file.)

- [ ] **Step 2: Run it.** `/home/gamarino/Documentos/proyectos/worktrees/protobase-semantic-spec-venv/bin/python -m pytest -q tests/docs/test_markdown_tutorials.py -p no:cacheprovider -k "pending"` -> FAIL (`NameError: PENDING`).
- [ ] **Step 3: Implement** the constants, helpers and the three skips (`check_languages`, `run_chapter`, `generate_script`); update the module docstring ("How a chapter is read") with the pending rule. Write the three chapters as outlined above: prose complete, every code sample a `python-pending` block naming its landing task, each chapter's first block a setup block pending for that chapter's first landing task (so a chapter becomes runnable with at least two blocks at once). Add the three chapters to `docs/tutorial/semantic-model/README.md`.
- [ ] **Step 4: Run.** `/home/gamarino/Documentos/proyectos/worktrees/protobase-semantic-spec-venv/bin/python -m pytest -q tests/docs/test_markdown_tutorials.py -p no:cacheprovider` -> PASS (existing chapters unchanged; the three new chapters have no runnable block, hence no script).
- [ ] **Step 5: Commit.**
```
git add tests/docs/test_markdown_tutorials.py docs/tutorial/semantic-model/08-one-question-one-tree.md docs/tutorial/semantic-model/09-statements-and-attribution.md docs/tutorial/semantic-model/10-rules-and-reports.md docs/tutorial/semantic-model/README.md
git commit -m "Tutorial: pending samples, and drafts of chapters 08-10 of the evolving semantic model

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

### Task 2: Tutorial drafts for chapters 11-13, the concept page and the principles

**Files:**
- Create: `docs/tutorial/semantic-model/11-migrations.md`, `docs/tutorial/semantic-model/12-data-modules-and-notes.md`, `docs/tutorial/semantic-model/13-richer-models.md`
- Create: `docs/source/semantic-evolution.rst`
- Modify: `docs/source/index.rst` (toctree "Concepts and design": `semantic-evolution` after `concurrency-model`), `docs/design-principles.md` (section "Evolving semantic model (E1-E6)": the six principles of spec section 2, verbatim in meaning), `docs/tutorial/semantic-model/README.md`
- Test: `tests/docs/test_markdown_tutorials.py`

**Interfaces:**
- Chapters (sections ordered by landing task, as in Task 1):
  - `11-migrations.md` (phase 5): "Renaming a field the obvious way" (rewrite every entity in one commit: rejected, a huge transaction conflicting everything, and history readers lose the old name), "Declare and convert on read" (purity: the conversion is a function of the stored record, the entity's stored notes and the migration records only; Task 15), "Names are perennial" (aliases, retire; Task 15), "Backfill" (resumable, idempotent; Task 16), "Dry run" (Task 16), "Reclassification" (identity kept; ER/UML have no equivalent; Task 16), "Promoting a rule" (audit in the accepting transaction, WHOLE reads; Task 17). Samples pending for Tasks 15, 16, 17.
  - `12-data-modules-and-notes.md` (phase 6): "A field the code does not know" (obvious: put it in `ext`, rejected: `ext` is never interpreted), "Data modules: declarations without code" (the loading rule: only the code layer is verified), "Notes: a separate namespace" (why plain writes keep refusing undeclared names; promotion as a migration). Samples pending for Tasks 18, 19.
  - `13-richer-models.md` (phase 7): multiplicity bounds, named enumerations, abstract types and disjoint/complete generalization, relationship keys, lifecycles; what is deferred and why (relationship identity, weak entities). Samples pending for Tasks 20, 21.
- `docs/source/semantic-evolution.rst`: title "The evolving semantic model"; sections "Principles E1-E6", "The statement primitive", "Attribution", "Rules", "Migrations", "Agents", "Data modules and notes", "ER and UML additions", "What is out of scope"; each section that lands in a task (all but "Principles E1-E6" and "What is out of scope", which carry no status line) starts with a status line `Status: designed (spec section N); lands in Task M of the implementation plan.`; a section that lands over several tasks is rewritten by each earlier one to `Status: partly implemented (decisions Dxx); completed in Task M.` and by its last one to `Status: implemented (decisions Dxx).` ("Attribution": Task 8; "Data modules and notes": Tasks 18 then 19); Task 24 checks that neither `Status: designed` nor `partly implemented` remains; no code blocks.

- [ ] **Step 1: Write the failing test**: the index test already requires every chapter in `README.md`; add the three chapter files to the README index list in the test's expectations by adding them to the directory (the existing `test_every_chapter_is_in_its_index` fails until `README.md` links them). Add to `tests/docs/test_markdown_tutorials.py`:

```python
def test_the_evolving_model_chapters_are_numbered_08_to_13():
    names = sorted(n for n in os.listdir(os.path.join(REPO, "docs", "tutorial", "semantic-model")) if CHAPTER.match(n))
    assert [n[:2] for n in names][-6:] == ["08", "09", "10", "11", "12", "13"]
```

- [ ] **Step 2: Run it.** `/home/gamarino/Documentos/proyectos/worktrees/protobase-semantic-spec-venv/bin/python -m pytest -q tests/docs/test_markdown_tutorials.py -p no:cacheprovider -k "numbered or index"` -> FAIL (chapters 11-13 missing).
- [ ] **Step 3: Implement**: write the three chapters, the concept page, the toctree line, the principles section and the README links.
- [ ] **Step 4: Run** the same command plus the whole file: `/home/gamarino/Documentos/proyectos/worktrees/protobase-semantic-spec-venv/bin/python -m pytest -q tests/docs/test_markdown_tutorials.py -p no:cacheprovider` -> PASS.
- [ ] **Step 5: Commit.**
```
git add docs/tutorial/semantic-model/11-migrations.md docs/tutorial/semantic-model/12-data-modules-and-notes.md docs/tutorial/semantic-model/13-richer-models.md docs/tutorial/semantic-model/README.md docs/source/semantic-evolution.rst docs/source/index.rst docs/design-principles.md tests/docs/test_markdown_tutorials.py
git commit -m "Docs: drafts of chapters 11-13, the evolving semantic model page and principles E1-E6

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

### Task 3: Phase 0, the ERP schema of the experiment

**Files:**
- Create: `examples/tutorial/erp_sales.py` (registry module `erp_sales`, `depends=("erp_model",)`)
- Create: `docs/kit/semantic/erp_experiment.py`
- Create: `benchmarks/semantic/questions-erp.json`
- Create: `tests/unit/conftest.py` (shared fixtures `erp_db`, `erp_cells`; later tasks import nothing from it, pytest injects them)
- Modify: `docs/kit/semantic/queries.py` (`ERP_QUESTIONS`, `ERP_POST`, `ERP_MAPPING`)
- Modify: `benchmarks/semantic/agent_experiment.py` (`load_questions` accepts `complexity` and `meaning`)
- Modify: `CHANGELOG.md` (new `## [Unreleased]` section at the top)
- Test: `tests/unit/test_semantic_erp_experiment.py`

**Interfaces:**
- `erp_sales` declares 20 types beside `erp_model`'s six (`erp.Group`, `erp.User`, `erp.Membership`, `erp.Person`, `erp.Opportunity`, `erp.Quote`), 26 in all: `erp.BusinessUnit`, `erp.Country`, `erp.Currency`, `erp.Party` (a plain supertype: Task 20 makes it abstract and complete), `erp.Company` (subtype of `erp.Party`; role `payments` -> `erp.Payment`, `many`), `erp.KeyAccount` and `erp.Distributor` (two subtypes of `erp.Company`: Task 20 declares them disjoint), `erp.Individual` (subtype of `erp.Party`), `erp.Address`, `erp.Product`, `erp.PriceList`, `erp.PriceListItem` (Relationship PriceList-Product, `price` = the current price), `erp.SalesOrder` (`state = Field(Enum("A", "H", "X", "C"))`, meaning in code only: "A active, H on hold for credit, X cancelled, C closed"), `erp.OrderLine` (Relationship SalesOrder-Product, `quantity`, `agreed_price`, unit `currency:order`), `erp.Invoice`, `erp.Payment` (`amount` with unit `currency:currency`, `currency` a `str` field holding an ISO code), `erp.Warehouse`, `erp.StockMove`, `erp.Delivery` (role `packages` -> `erp.Package`, `many`: Task 20 bounds it `1..20`), `erp.Package`. The build creates each order's lines in the order's own commit (Task 20 makes `erp.SalesOrder.lines` `1..*`). At least two role paths connect `erp.SalesOrder` to `erp.Person` (through `contact` and through `opportunity.contact`).
- `docs/kit/semantic/erp_experiment.py`: `DATABASE = "erp"`; `MAPPING = {"erp_model": "erp_model", "erp_sales": "erp_sales"}` (import paths resolved with `examples/tutorial` on `sys.path`); `SEED = 20261130`; `build(space_path: str) -> None` (a `FileStorage` space, deterministic data from `random.Random(SEED)`); `starting_cells(db) -> dict` (cell names by role in the questions, and at least the keys the tests use: `company` (a plain `erp.Company` with payments in two currencies), `key_account` (an `erp.Company#` cell whose record is an `erp.KeyAccount`), `order` (an `erp.SalesOrder` in state `A` with at least one line), `widget` (an `erp.Product` on no line of `order`).
- `benchmarks/semantic/questions-erp.json`: the schema of `benchmarks/semantic/questions.json` plus two keys: `{"about": str, "questions": [{"id": "e01", "question": str, "answer"?: "number"|"date"|"cell" (absent when not answerable), "ground_truth": {"query": <key of queries.ERP_QUESTIONS>, "post"?: <key of queries.ERP_POST>} | "not_answerable", "complexity": 1|2|3, "meaning": null | "agreed_vs_current" | "unit_dependent_term" | "opaque_status" | "implicit_unit"}]}`; at least 16 questions, 4 not answerable, at least one per `meaning` value and per complexity.
- `queries.py`: `ERP_QUESTIONS: dict[str, Callable[[dict], dict]]`, `ERP_POST: dict[str, Callable[[list], Any]]` (removed again in Task 6), `ERP_MAPPING = erp_experiment.MAPPING`.

- [ ] **Step 1: Write the failing tests** (`tests/unit/test_semantic_erp_experiment.py`):

```python
def test_the_erp_schema_has_at_least_20_types(erp_db):
    assert len(semantic(erp_db.new_transaction()).catalog()["entities"]) >= 20

def test_two_role_paths_connect_orders_and_persons(erp_db):
    assert {("contact",), ("opportunity", "contact")} <= set(role_paths(erp_db, "erp.SalesOrder", "erp.Person", depth=2))

def test_the_build_is_deterministic(tmp_path):
    assert ground_truths(build_at(tmp_path / "a")) == ground_truths(build_at(tmp_path / "b"))

def test_every_erp_question_has_its_axes():
    qs = json.load(open("benchmarks/semantic/questions-erp.json"))["questions"]
    assert len(qs) >= 16 and sum(q["ground_truth"] == "not_answerable" for q in qs) >= 4
    assert all(("answer" in q) == (q["ground_truth"] != "not_answerable") for q in qs)
    assert {q["complexity"] for q in qs} == {1, 2, 3}
    assert {q["meaning"] for q in qs} >= {"agreed_vs_current", "unit_dependent_term", "opaque_status", "implicit_unit"}

def test_every_erp_truth_is_non_zero_and_distinct(erp_db):
    truths = [t for t in ground_truths(erp_db).values() if t != "not_answerable"]
    assert all(t not in ("0", "0.00") for t in truths) and len(set(truths)) == len(truths)
```

  (`erp_db` and `erp_cells` are function-scoped fixtures of the new `tests/unit/conftest.py`: a fresh `erp_experiment.build` in the test's `tmp_path` per test, because Tasks 16, 20 and 21 mutate it, and `erp_experiment.starting_cells(erp_db)`; Tasks 7, 16, 20 and 21 use both. `role_paths` and `ground_truths` are helpers of the test file: a breadth-first walk of the catalog's roles, and the experiment's `ground_truth` over `questions-erp.json`.)

- [ ] **Step 2: Run it.** `/home/gamarino/Documentos/proyectos/worktrees/protobase-semantic-spec-venv/bin/python -m pytest -q tests/unit/test_semantic_erp_experiment.py -p no:cacheprovider` -> FAIL (`ModuleNotFoundError: docs.kit.semantic.erp_experiment`).
- [ ] **Step 3: Implement** `erp_sales.py`, `erp_experiment.py`, the questions file and the ground-truth trees (MVP keys plus `ERP_POST`); make `benchmarks/semantic/agent_experiment.load_questions(path)` accept the new fields (`complexity`, `meaning`) and keep refusing a truth it cannot compute; write `tests/unit/conftest.py`. Add `## [Unreleased]` to `CHANGELOG.md` with "Agent experiment: an ERP schema of 26 types and questions that depend on meaning (spec section 9)".
- [ ] **Step 4: Run** the step-2 command plus `tests/unit/test_semantic_agent_experiment.py` -> PASS.
- [ ] **Step 5: Commit.**
```
git add examples/tutorial/erp_sales.py docs/kit/semantic/erp_experiment.py docs/kit/semantic/queries.py benchmarks/semantic/questions-erp.json benchmarks/semantic/agent_experiment.py tests/unit/conftest.py tests/unit/test_semantic_erp_experiment.py CHANGELOG.md
git commit -m "Agent experiment: the ERP schema and its meaning-dependent questions (phase 0)

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

### Task 4: Phase 0, harness repetitions, schemas, cost and combined reports

**Files:**
- Modify: `benchmarks/semantic/agent_experiment.py`, `proto_db/agent/mcp_server.py`, `proto_db/agent/__main__.py`, `tests/support/planted_agent.py` (docstring only: what `--touch-mcp` makes the usage log count), `docs/kit/semantic/agent-experiment.md`, `CHANGELOG.md`
- Test: `tests/unit/test_semantic_agent_experiment.py`

**Interfaces:**
- CLI additions: `--schema acme|erp` (default `acme`), `--repetitions N` (CLI default 5, the protocol of spec section 9; >= 1), `--combine OUT FILE FILE...` (no run; merges reports).
- `run_experiment(..., repetitions: int = 1, schema: str = "acme")`: the API default stays one repetition, so existing callers and `test_the_echo_agent_is_scored_all_correct` (48 runs) are unchanged.
- `write_mcp_config(directory: str, space_path: str, mode: str, *, schema: str = "acme", usage_log: str | None = None) -> str`: the server's `PYTHONPATH` gains `examples/tutorial` for `erp`; with a `usage_log` its args gain `--usage-log <usage_log>`; `None` means not measured (existing callers unchanged). `run_experiment` always passes one log per run.
- `build_server(db, *, raw: bool = False, usage_log: str | None = None)`; `serve(..., usage_log: str | None = None)`; `python -m proto_db.agent ... --usage-log FILE`: one JSON line per tool call, `{"tool": str, "request_bytes": int, "response_bytes": int}` (UTF-8 bytes of the JSON arguments and of the answer).
- Run record gains `repetition` (1-based), `tool_calls` (int, lines of that run's usage log; `null` when not measured), `context_bytes` (int, UTF-8 bytes of the prompt plus every `response_bytes`; `null` when not measured); transcripts are `<mode>-<id>-r<k>.json`.
- `summarize(runs, modes) -> dict` gains per mode `by_question: {id: {"correct": int, "runs": int, "mean_tool_calls": float, "mean_context_bytes": float}}`.
- `combine(paths: list[str], out: str) -> dict`: `{"models": [str], "repetitions": int (minimum over reports), "meets_protocol": bool, "reports": [...], "summary": {model: {mode: ...}}}`; `meets_protocol` is `len(models) >= 2 and repetitions >= 5` (spec section 9).
- `_check(report, base)` expects `questions x modes x repetitions` runs.

- [ ] **Step 1: Write the failing tests** (in `tests/unit/test_semantic_agent_experiment.py`):

```python
def test_each_question_runs_once_per_repetition(world, tmp_path):
    report = _run(world, tmp_path, "echo", repetitions=2, ids=["q01", "q21"])
    assert sorted((r["id"], r["mode"], r["repetition"]) for r in report["runs"]) == \
        [(q, m, k) for q in ("q01", "q21") for m in ("catalog", "raw") for k in (1, 2)]
    assert all(r["correct"] for r in report["runs"])

def test_the_usage_log_counts_tool_calls_and_context(world, tmp_path):
    report = _run(world, tmp_path, "echo", touch=True, ids=["q04"], repetitions=1)
    assert {r["tool_calls"] for r in report["runs"]} == {1}
    assert all(r["context_bytes"] > len(experiment.prompt(r["question"]).encode()) for r in report["runs"])

def test_an_agent_that_calls_nothing_reports_zero_tool_calls(world, tmp_path):
    report = _run(world, tmp_path, "echo", ids=["q04"], repetitions=1)
    assert {r["tool_calls"] for r in report["runs"]} == {0}

def test_combine_reports_the_models_and_the_protocol(world, tmp_path):
    a = _run(world, tmp_path / "a", "echo", ids=["q04"], repetitions=5, model="model-a")
    b = _run(world, tmp_path / "b", "echo", ids=["q04"], repetitions=5, model="model-b")
    assert experiment.combine([a["path"], b["path"]], str(tmp_path / "c.json"))["meets_protocol"] is True
    assert experiment.combine([a["path"]], str(tmp_path / "d.json"))["meets_protocol"] is False

def test_verify_refuses_a_missing_repetition(world, tmp_path):
    report = _run(world, tmp_path, "echo", ids=["q04"], repetitions=2)
    drop_one_run(report["path"])
    assert "run q04 (catalog) repetition 2 is missing" in experiment.verify(report["path"])

def test_the_erp_schema_runs_with_the_echo_agent(erp_world, tmp_path):
    report = _run(erp_world, tmp_path, "echo", schema="erp", repetitions=1)
    assert report["summary"]["catalog"]["correct"] == report["summary"]["catalog"]["runs"]
```

  (`_run` gains `repetitions` (default 1, as the API), `schema`, `model` keyword arguments and returns the report with its `path`; `drop_one_run` edits the JSON file; `erp_world` builds the ERP database once per module.)

- [ ] **Step 2: Run it.** `/home/gamarino/Documentos/proyectos/worktrees/protobase-semantic-spec-venv/bin/python -m pytest -q tests/unit/test_semantic_agent_experiment.py tests/unit/test_agent_operations.py -p no:cacheprovider` -> FAIL (unexpected keyword `repetitions`).
- [ ] **Step 3: Implement** the CLI options, the usage log in the server (a wrapper around each tool function that appends the line), the run fields, the summary, `combine` and `_check`. Update `agent-experiment.md`: Method (schemas, two axes, three modes of which mode C arrives in Task 7, repetitions, models, cost measures and how they are counted on the server side), and a "Phase 0 run" paragraph: "Not made (scope change of 2026-11-30): a real run is the maintainer's call; the gate decision is recorded here when it is made." CHANGELOG entry: "Agent experiment: `--schema`, `--repetitions` (default 5), `--combine`, and `python -m proto_db.agent --usage-log` (tool calls and context bytes counted on the server side)".
- [ ] **Step 4: Run** the step-2 command -> PASS.
- [ ] **Step 5: Commit.**
```
git add benchmarks/semantic/agent_experiment.py proto_db/agent/mcp_server.py proto_db/agent/__main__.py tests/support/planted_agent.py tests/unit/test_semantic_agent_experiment.py docs/kit/semantic/agent-experiment.md CHANGELOG.md
git commit -m "Agent experiment: repetitions, the schema axis, server-side cost measures and combined reports (phase 0)

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

### Task 5: Phase 1, division, `in`, `is_missing` and the `min`/`max`/`avg` aggregates

**Files:**
- Modify: `proto_db/semantic/expressions.py`, `docs/source/format-spec.rst` ("The expression language"), `tests/conformance/generate.py` (`gen_expressions` cases), `tests/conformance/manifest.json`, `tests/conformance/vectors.sha256` (regenerated), `CHANGELOG.md`
- Test: `tests/unit/test_semantic_expressions.py`, `tests/conformance/test_conformance.py`

**Interfaces:**
- `ARITHMETIC = frozenset({"+", "-", "*", "/"})`; `DIVISION_PRECISION = 28`; `AGGREGATES = frozenset({"sum", "count", "min", "max", "avg"})`; `RESERVED = frozenset({"exists", "all", "reach", "valid_at"})`.
- `["/", a, b]`: operands checked as for `+` (R264); MISSING in gives MISSING; `Context(prec=28, rounding=ROUND_HALF_EVEN).divide`; int / int gives a decimal; `b` equal to zero raises `ProtoValidationError("division by zero in '/'")` (no operand value in the message).
- `["in", a, b]`: `b` evaluates to a list or tuple; true when some item `values_equal` `a`; MISSING `a` gives false; any other `b` raises.
- `["is_missing", a]`: true exactly when `a` evaluates to MISSING (nil is not missing).
- `["min" | "max" | "avg", over, term, where?]`: members as for `sum`; a MISSING term contributes nothing; no contributing member gives MISSING; `min`/`max` compare with `order_key` (under agent rules a comparison across type ranks is refused, `check_kinds`); `avg` is the decimal division of the `sum` by the number of contributing members.
- Text form (`parse`): `/` with the precedence of `*`; `in` and `is_missing` stay tree-only.

- [ ] **Step 1: Write the failing tests** (`tests/unit/test_semantic_expressions.py`):

```python
def test_division_is_exact_decimal_at_28_digits():
    assert evaluate(["/", ["const", 29], ["const", 3]], {}) == Decimal("9.666666666666666666666666667")
    assert evaluate(["/", ["const", 6], ["const", 3]], {}) == Decimal("2")

def test_division_by_zero_is_an_error_never_infinity():
    with pytest.raises(ProtoValidationError, match="division by zero"):
        evaluate(["/", ["const", Decimal("1")], ["const", 0]], {})

def test_in_matches_by_values_equal():
    assert evaluate(["in", ["const", 1], ["const", [Decimal("1.0"), 2]]], {}) is True
    assert evaluate(["in", ["attr", "absent"], ["const", [1]]], {}) is False

def test_is_missing_tells_absent_from_nil():
    record = DBObject(nil=None)
    assert evaluate(["is_missing", ["attr", "absent"]], record) is True
    assert evaluate(["is_missing", ["attr", "nil"]], record) is False

def test_min_max_avg_over_members(order_with_lines):        # widget lines priced 10, 9, 10
    assert evaluate(["max", "lines", ["attr", "price"]], order_with_lines) == Decimal("10")
    assert evaluate(["min", "lines", ["attr", "price"]], order_with_lines) == Decimal("9")
    assert evaluate(["avg", "lines", ["attr", "price"]], order_with_lines) == Decimal("9.666666666666666666666666667")

def test_an_aggregate_over_no_members_is_missing(empty_order):
    assert evaluate(["avg", "lines", ["attr", "price"]], empty_order) is MISSING

def test_min_across_ranks_is_refused_under_agent_rules(mixed_order):
    with agent_rules(), pytest.raises(ProtoValidationError, match="different kinds"):
        evaluate(["min", "lines", ["attr", "price"]], mixed_order)

def test_the_reserved_operators_are_four():
    assert RESERVED == frozenset({"exists", "all", "reach", "valid_at"})
```

- [ ] **Step 2: Run it.** `/home/gamarino/Documentos/proyectos/worktrees/protobase-semantic-spec-venv/bin/python -m pytest -q tests/unit/test_semantic_expressions.py -p no:cacheprovider` -> FAIL.
- [ ] **Step 3: Implement** in `expressions.py` (`_children` arities, `_eval`, `_aggregate`, `_arithmetic`, `dependencies`, the parser's `/`); add expression conformance cases (`/` exact, `/` by zero refused, `in`, `is_missing`, `min`/`max`/`avg`) to `gen_expressions`; move the existing case `reserved-operator-not-supported` (`generate.py:1134`, which uses `in`) to a still-reserved operator (`["exists", ...]`), and turn the existing case `division-refused` (`generate.py:1128`) into a supported division (renamed `division-int-by-int`); trim `test_reserved_operators_are_not_supported_and_unknown_ones_invalid` (`test_semantic_expressions.py:127`) to `exists`, `all`, `reach`, `valid_at`; both changes are stated in the commit message (these cases live in `manifest.json`, not under `vectors/`). Run `/home/gamarino/Documentos/proyectos/worktrees/protobase-semantic-spec-venv/bin/python tests/conformance/generate.py`; update the digest of `vectors.sha256` stated in `format-spec.rst` ("Format stability") and the operator table of "The expression language". CHANGELOG entry: "Expressions: `/` (exact decimal, division by zero is an error), `in`, `is_missing`, and the aggregates `min`, `max`, `avg`".
- [ ] **Step 4: Run** `/home/gamarino/Documentos/proyectos/worktrees/protobase-semantic-spec-venv/bin/python -m pytest -q tests/unit/test_semantic_expressions.py tests/conformance/test_conformance.py tests/conformance/test_regeneration.py -p no:cacheprovider` -> PASS; `git status --porcelain tests/conformance/vectors` shows no ` M` line.
- [ ] **Step 5: Commit.**
```
git add proto_db/semantic/expressions.py tests/unit/test_semantic_expressions.py tests/conformance/generate.py tests/conformance/manifest.json tests/conformance/vectors.sha256 tests/conformance/vectors docs/source/format-spec.rst CHANGELOG.md
git commit -m "Expressions: division with an error value, in, is_missing, min, max and avg (phase 1, D79)

The conformance case reserved-operator-not-supported now uses exists (in is supported), division-refused
becomes division-int-by-int, and the reserved-operator unit test lists only the four still reserved.

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

### Task 6: Phase 1, `group_by`, `order_by`, `limit`, and every kit question as one tree

**Files:**
- Modify: `proto_db/semantic/entities.py` (`_QUERY_KEYS`, `check_query`, `Operations._query`, `_check_declared`), `proto_db/agent/operations.py` (`_screen` of the new terms, `_answer` rows), `proto_db/agent/mcp_server.py` (`_QUERY_HELP`), `docs/kit/semantic/queries.py` (`QUESTIONS`, `ERP_QUESTIONS`; `POST`, `ERP_POST` removed), `benchmarks/semantic/questions.json`, `benchmarks/semantic/questions-erp.json` (no `ground_truth.post`), `benchmarks/semantic/agent_experiment.py` (`_answer_of`), `docs/kit/semantic/agent-experiment.md` (questions table: one tree each), `docs/tutorial/semantic-model/08-one-question-one-tree.md` (Task-6 samples un-pended), `examples/tutorial/semantic/08_one_question_one_tree.py` (generated), `docs/decisions.md` (D79), `docs/source/semantic-evolution.rst`, `CHANGELOG.md`
- Create: `tests/unit/test_semantic_query_keys.py`
- Test: `tests/unit/test_semantic_query_keys.py`, `tests/unit/test_semantic_relations.py`, `tests/unit/test_agent_operations.py`, `tests/unit/test_semantic_agent_experiment.py`, `tests/unit/test_semantic_erp_experiment.py`, `tests/docs/test_markdown_tutorials.py`

**Interfaces:**
- Query keys: `{"from", "of_type"?, "where"?, "select"?, "aggregate"?, "group_by"?, "order_by"?, "limit"?, "as_of"?}`; `aggregate` is `["count"]` or `[op, term]` with `op` in `sum|min|max|avg`; `group_by` requires `aggregate`.
- Rows as in "Decisions" above. Ungrouped `order_by` terms are evaluated per member; grouped `order_by` terms are group terms or `"aggregate"`. `check_query` refuses: `group_by` without `aggregate`, an `order_by` direction other than `asc`/`desc`, `"aggregate"` without `group_by`, a grouped `order_by` term not among the group terms, `limit` not an int >= 1.
- Reads (D73): the scan reads every member of the `from` (a CELL per entity read), whatever `limit` keeps.
- Agent interface: `group_by` and `order_by` terms are screened for withheld attributes like `where`; a group value that is a handle is `{"cell": name}` in JSON.
- Harness answer rule (`_answer_of(kind, answer: dict) -> str`): the rows must be exactly one row; kind `cell` answers its `entity.cell`; kinds `number` and `date` answer the row's only value; anything else is `ValueError`.

- [ ] **Step 1: Write the failing tests** (`tests/unit/test_semantic_query_keys.py`, over the `_load` data of `tests/unit/test_agent_operations.py`: Bob limit 1000 with orders 45 and 70, Ann limit 100 with orders 45 and 25; widget lines 2x10, 5x9, 7x10):

```python
def test_group_by_sums_the_orders_of_each_customer(db, cells):
    rows = query(db, {"from": ["via", ["cell", cells["company"]], "orders"], "aggregate": ["sum", ["attr", "total"]],
                      "group_by": [["attr", "customer"]], "order_by": [["aggregate", "desc"]]})["rows"]
    assert rows == [{"group": [cells["bob"]], "sum": Decimal("115")}, {"group": [cells["ann"]], "sum": Decimal("70")}]

def test_order_by_and_limit_name_the_customer_closest_to_its_limit(db, cells):
    rows = query(db, {"from": ["via", ["cell", cells["company"]], "customers"],
                      "order_by": [[["-", ["attr", "credit_limit"], ["attr", "committed"]], "asc"]], "limit": 1})["rows"]
    assert [r.entity for r in rows] == [cells["ann"]]

def test_max_of_an_expression(db, cells):
    assert query(db, {"from": ["via", ["cell", cells["company"]], "customers"],
                      "aggregate": ["max", ["-", ["attr", "credit_limit"], ["attr", "committed"]]]})["rows"] == \
        [{"max": Decimal("885")}]

def test_avg_of_the_widget_prices(db, cells):
    assert query(db, {"from": ["via", ["cell", cells["widget"]], "order_lines"],
                      "aggregate": ["avg", ["attr", "price"]]})["rows"] == [{"avg": Decimal("9.666666666666666666666666667")}]

def test_a_limit_still_reads_every_member(db, cells):
    a = db.new_transaction()
    semantic(a).query({"from": ["via", ["cell", cells["company"]], "customers"],
                       "order_by": [[["attr", "credit_limit"], "asc"]], "limit": 1})
    db.run(lambda tr: semantic(tr).update(cells["bob"], credit_limit=Decimal("2000")))   # not the returned row
    a.set_root_object("touch", 1)
    with pytest.raises(ProtoConflictError):
        a.commit()

def test_group_by_on_a_withheld_attribute_is_refused_to_agents(db, cells):
    with pytest.raises(ProtoValidationError, match="personal"):
        operations.query(db, {"from": ["via", ["cell", cells["company"]], "orders"], "aggregate": ["count"],
                              "group_by": [["attr", "customer", "name"]]})

@pytest.mark.parametrize("bad", [{"limit": 0}, {"order_by": [[["attr", "total"], "up"]]},
                                 {"group_by": [["attr", "customer"]]},
                                 {"aggregate": ["count"], "order_by": [["aggregate", "asc"]]}])
def test_check_query_refuses_malformed_keys(bad):
    with pytest.raises(ProtoValidationError):
        check_query({"from": ["root", "r"], **bad})
```

  and in `tests/unit/test_semantic_agent_experiment.py`:

```python
def test_every_question_is_one_tree():
    assert not hasattr(queries, "POST") and not hasattr(queries, "ERP_POST")
    for path in ("benchmarks/semantic/questions.json", "benchmarks/semantic/questions-erp.json"):
        qs = json.load(open(path))["questions"]
        assert all(q["ground_truth"] == "not_answerable" or set(q["ground_truth"]) == {"query"} for q in qs)

def test_no_tie_decides_an_ordered_answer(world):
    rows = ground_rows(world, "customer_closest_to_limit", limit=None)
    assert order_value(rows[0]) != order_value(rows[1])
```

- [ ] **Step 2: Run it.** `/home/gamarino/Documentos/proyectos/worktrees/protobase-semantic-spec-venv/bin/python -m pytest -q tests/unit/test_semantic_query_keys.py tests/unit/test_semantic_agent_experiment.py -p no:cacheprovider` -> FAIL.
- [ ] **Step 3: Implement** the keys in `entities.py` and `operations.py`; rewrite q02 (`order_by` + `limit` 1), q03 (`max`), q08, q15, q16 (one-row `select`), q09 (`max` of `price`), q19 (`max` of `date`) and the ERP questions as single trees; delete `POST`/`ERP_POST` and the `post` keys inside `ground_truth`; replace the POST tie guard by `test_no_tie_decides_an_ordered_answer` (and delete `test_a_post_step_refuses_a_tie`, recorded in the commit message as superseded by it). Un-pend the Task-6 blocks of chapter 08, run `/home/gamarino/Documentos/proyectos/worktrees/protobase-semantic-spec-venv/bin/python tests/docs/test_markdown_tutorials.py --update docs/tutorial/semantic-model/08-one-question-one-tree.md` and review the prose that quotes a figure, then `... tests/docs/test_markdown_tutorials.py --write-scripts`. Write D79 (format of D73: Context, Decision, Alternatives (client-side post-steps; float division), Consequences, Principles P5, P7, S2), the CHANGELOG entry and the concept-page status.
- [ ] **Step 4: Run** `/home/gamarino/Documentos/proyectos/worktrees/protobase-semantic-spec-venv/bin/python -m pytest -q tests/unit/test_semantic_query_keys.py tests/unit/test_semantic_relations.py tests/unit/test_agent_operations.py tests/unit/test_semantic_agent_experiment.py tests/unit/test_semantic_erp_experiment.py tests/docs/test_markdown_tutorials.py -p no:cacheprovider` -> PASS.
- [ ] **Step 5: Commit.**
```
git add proto_db/semantic/entities.py proto_db/agent/operations.py proto_db/agent/mcp_server.py docs/kit/semantic/queries.py benchmarks/semantic/questions.json benchmarks/semantic/questions-erp.json benchmarks/semantic/agent_experiment.py docs/kit/semantic/agent-experiment.md tests/unit/test_semantic_query_keys.py tests/unit/test_semantic_agent_experiment.py docs/tutorial/semantic-model/08-one-question-one-tree.md examples/tutorial/semantic/08_one_question_one_tree.py docs/decisions.md docs/source/semantic-evolution.rst CHANGELOG.md
git commit -m "Queries: group_by, order_by, limit; every kit question is one tree (phase 1, D79)

test_a_post_step_refuses_a_tie is replaced by test_no_tie_decides_an_ordered_answer:
the POST steps no longer exist (spec section 8.1).

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

### Task 7: Phase 2, `check_query` with diagnostics, and mode C

**Files:**
- Create: `proto_db/semantic/diagnostics.py`, `tests/unit/semantic_modules/acme_caveats.py` (module `acme_caveats`, depends `acme_sales`: `OrderLine.amount` redefined with `caveats="Excludes taxes and discounts"`), `tests/unit/test_semantic_diagnostics.py`
- Modify: `tests/unit/semantic_modules/__init__.py` (`MAPPING`), `tests/support/planted_agent.py` (`--touch-mcp` also prints `tools seen: ...`), `proto_db/agent/operations.py` (`check_query`, `query(..., checked=False)`), `proto_db/agent/mcp_server.py` (`build_server(..., checked=False)`, tool `check_query` in checked mode only), `proto_db/agent/__main__.py` (`--checked`), `benchmarks/semantic/agent_experiment.py` (`MODES = ("catalog", "raw", "checked")`), `docs/kit/semantic/agent-experiment.md`, `docs/tutorial/semantic-model/08-one-question-one-tree.md`, `examples/tutorial/semantic/08_one_question_one_tree.py`, `docs/decisions.md` (D80), `docs/source/semantic-evolution.rst`, `docs/source/api.rst` (`proto_db.semantic.diagnostics`), `CHANGELOG.md`
- Test: `tests/unit/test_semantic_diagnostics.py`, `tests/unit/test_agent_operations.py`, `tests/unit/test_semantic_agent_experiment.py`, `tests/docs/test_markdown_tutorials.py`

**Interfaces:**
- `diagnostics.DIAGNOSTIC_CODES = ("mixed_units", "undeclared_value", "wrong_direction", "many_step", "caveat")`.
- `diagnostics.diagnose(session: SemanticSession, tree: Mapping) -> list[dict]`: each `{"code", "severity", "path", "element", "catalog", "repair"}`; `path` is the slash path of the node in the tree (`"/where/1"`); `element` is `"Type.name"`; `catalog` holds those of `meaning`, `cardinality`, `unit`, `values`, `level`, `caveats` the element has.
  - `mixed_units` (error): a `sum`/`min`/`max`/`avg` term reads an attribute whose `unit` is `<dimension>:<path>`, `<path>` reaches an attribute of the member, and within one group (the whole answer when ungrouped) that attribute takes more than one value; a `<path>` that reaches an entity, not an attribute, gives a `warning` "the unit depends on <path>, which the catalog does not state".
  - `undeclared_value` (error): a comparison or `in` of an attribute with declared `values` against a constant outside them; `repair` lists the declared values.
  - `wrong_direction` (error): a `via` or `attr` step not declared on the current type `T` that is a role of some type `U` whose target is `T`; `repair` names `T`'s inverse role of it.
  - `many_step` (error): an `attr` path step (not the last) through a `many` or `1..*` end; `repair` "use a via over <role>".
  - `caveat` (warning): a term reads an attribute that carries `caveats`.
- `operations.check_query(db, tree: Mapping) -> dict`: `{"ok": bool, "diagnostics": [...]}`; raw mode answers `{"ok": True, "diagnostics": []}`.
- `operations.query(db, tree, *, raw=False, checked=False) -> dict`: with `checked`, errors answer `{"ok": False, "diagnostics": [...], "version": {...}}` without `rows`; warnings add `"diagnostics"` beside the rows.
- `build_server(db, *, raw=False, checked=False, usage_log=None)`; `python -m proto_db.agent ... --checked`; `write_mcp_config` passes `--checked` for mode `checked`.

- [ ] **Step 1: Write the failing tests** (`tests/unit/test_semantic_diagnostics.py`):

```python
def test_a_sum_across_currencies_is_mixed_units(erp_db, erp_cells):
    found = diagnose(semantic(erp_db.new_transaction()),
                     {"from": ["via", ["cell", erp_cells["company"]], "payments"], "aggregate": ["sum", ["attr", "amount"]]})
    assert [(d["code"], d["severity"], d["element"]) for d in found] == [("mixed_units", "error", "erp.Payment.amount")]
    assert diagnose(semantic(erp_db.new_transaction()),
                    {"from": ["via", ["cell", erp_cells["company"]], "payments"], "aggregate": ["sum", ["attr", "amount"]],
                     "group_by": [["attr", "currency"]]}) == []

def test_an_undeclared_enumeration_value(db, cells):
    [d] = diagnose(semantic(db.new_transaction()), {"from": ["via", ["cell", cells["company"]], "orders"],
                                                    "where": ["==", ["attr", "state"], ["const", "closed"]]})
    assert d["code"] == "undeclared_value" and d["catalog"]["values"] == ["open", "confirmed", "cancelled"]
    assert d["path"] == "/where"

def test_a_role_followed_in_the_wrong_direction(db, cells):
    [d] = diagnose(semantic(db.new_transaction()), {"from": ["via", ["cell", cells["bob"]], "customer"]})
    assert d["code"] == "wrong_direction" and "orders" in d["repair"]

def test_a_path_across_a_many_end(db, cells):
    [d] = diagnose(semantic(db.new_transaction()), {"from": ["via", ["cell", cells["company"]], "orders"],
                                                    "where": [">", ["attr", "lines", "quantity"], ["const", 1]]})
    assert d["code"] == "many_step" and d["element"] == "acme.sales.Order.lines"

def test_a_caveat_warns_and_rows_still_come(caveat_db, cells):
    answer = operations.query(caveat_db, {"from": ["via", ["cell", cells["widget"]], "order_lines"],
                                          "aggregate": ["sum", ["attr", "amount"]]}, checked=True)
    assert answer["rows"] == [{"sum": "135"}]
    assert [d["code"] for d in answer["diagnostics"]] == ["caveat"]

def test_a_checked_query_answers_diagnostics_instead_of_rows(db, cells):
    answer = operations.query(db, {"from": ["via", ["cell", cells["company"]], "orders"],
                                   "where": ["==", ["attr", "state"], ["const", "closed"]]}, checked=True)
    assert answer["ok"] is False and "rows" not in answer

def test_catalog_mode_runs_no_diagnostics(db, cells):
    answer = operations.query(db, {"from": ["via", ["cell", cells["company"]], "orders"],
                                   "where": ["==", ["attr", "state"], ["const", "closed"]]})
    assert answer["rows"] == [] and "diagnostics" not in answer
```

  (`erp_db` and `erp_cells` are the function-scoped fixtures of `tests/unit/conftest.py` (Task 3): `erp_cells["company"]` has payments in two currencies through the role `erp.Company.payments`.)

  and in `tests/unit/test_semantic_agent_experiment.py`: `test_the_echo_agent_is_scored_all_correct` parametrized over the three modes, and `test_the_checked_mode_serves_check_query` (the `--touch-mcp` agent also prints `tools seen: <sorted names>` from the client's `list_tools`, and sees `check_query` only in mode `checked`).

- [ ] **Step 2: Run it.** `/home/gamarino/Documentos/proyectos/worktrees/protobase-semantic-spec-venv/bin/python -m pytest -q tests/unit/test_semantic_diagnostics.py tests/unit/test_semantic_agent_experiment.py -p no:cacheprovider` -> FAIL.
- [ ] **Step 3: Implement** `diagnostics.py`, the operations, the server flag, the harness mode; un-pend chapter 08's Task-7 blocks, `--update` its Outputs, `--write-scripts`; D80, CHANGELOG, concept page, api page, `agent-experiment.md` (mode C; "measured" stays open until the run is made).
- [ ] **Step 4: Run** `/home/gamarino/Documentos/proyectos/worktrees/protobase-semantic-spec-venv/bin/python -m pytest -q tests/unit/test_semantic_diagnostics.py tests/unit/test_agent_operations.py tests/unit/test_semantic_agent_experiment.py tests/docs/test_markdown_tutorials.py -p no:cacheprovider` -> PASS.
- [ ] **Step 5: Commit.**
```
git add proto_db/semantic/diagnostics.py tests/support/planted_agent.py proto_db/agent/operations.py proto_db/agent/mcp_server.py proto_db/agent/__main__.py benchmarks/semantic/agent_experiment.py tests/unit/semantic_modules/acme_caveats.py tests/unit/semantic_modules/__init__.py tests/unit/test_semantic_diagnostics.py tests/unit/test_semantic_agent_experiment.py docs/kit/semantic/agent-experiment.md docs/tutorial/semantic-model/08-one-question-one-tree.md examples/tutorial/semantic/08_one_question_one_tree.py docs/decisions.md docs/source/semantic-evolution.rst docs/source/api.rst CHANGELOG.md
git commit -m "Agents: check_query with diagnostics and mode C of the experiment (phase 2, D80)

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

### Task 8: Phase 3, attribution on the commit

**Files:**
- Modify: `proto_db/catalog/atoms.py` (`Attribution`, `CATALOG_RECORD_TYPES`), `proto_db/core/atom.py` (alias 35 and its module in the built-in module map), `proto_db/storage/format.py` (`CATALOG_TYPES` entry 35), `proto_db/transactions.py` (`DatabaseRoot.__init__`/`_absent_attribute`, `HistoryEntry.attribution`, `Snapshot.attribution`, `Database.new_transaction`, `Database.run`, `Transaction.__init__`, the `DatabaseRoot(...)` build at ~4328), `docs/source/format-spec.rst`, `docs/kit/semantic/protoBaseST-handoff.md` (new section "Evolving semantic model: format additions", row for alias 35), `tests/conformance/generate.py` (a commit with attribution in the catalog space), conformance outputs, `docs/tutorial/semantic-model/09-statements-and-attribution.md` (Task-8 blocks), `examples/tutorial/semantic/09_statements_and_attribution.py` (generated), `docs/decisions.md` (D75), `docs/source/semantic-evolution.rst` ("Attribution" status: `implemented (decision D75)`), `CHANGELOG.md`
- Create: `tests/unit/test_attribution.py`
- Test: `tests/unit/test_attribution.py`, `tests/unit/test_catalog_atoms.py`, `tests/unit/test_format_features.py`, `tests/unit/test_transactions.py`, `tests/conformance/test_conformance.py`, `tests/conformance/test_regeneration.py`, `tests/docs/test_markdown_tutorials.py`

**Interfaces:**
- `proto_db.catalog.Attribution` (alias 35): fields `agent`, `on_behalf_of`, `activity`, `source` (each `str`), `ext`; required `agent`.
- `DatabaseRoot(..., attribution: Attribution | None = None)`; absent reads `None`; `HistoryEntry.attribution -> dict | None` and `Snapshot.attribution -> dict | None` (the four fields that are present).
- `Database.new_transaction(*, attribution: Mapping[str, str] | None = None) -> Transaction`; `Database.run(fn, retries=10, backoff=(0.001, 0.2), *, attribution: Mapping[str, str] | None = None)`; a mapping with keys outside the four, without `agent`, or with a value that is not a non-empty `str` is `ProtoValidationError` at the call; `Transaction.attribution -> dict | None`.
- The record is built under the root lock from the checked mapping (engine code only), with the transaction as context; a commit without attribution builds no record and the `DatabaseRoot` payload has exactly master's fields.

- [ ] **Step 1: Write the failing tests** (`tests/unit/test_attribution.py`):

```python
def test_attribution_is_readable_from_history(db):
    db.run(lambda tr: tr.set_root_object("x", 1),
           attribution={"agent": "ann", "activity": "load", "source": "crm:lead/4411"})
    assert db.history()[0].attribution == {"agent": "ann", "activity": "load", "source": "crm:lead/4411"}

def test_no_attribution_reads_as_unknown(db):
    db.run(lambda tr: tr.set_root_object("x", 1))
    assert db.history()[0].attribution is None

def test_a_commit_without_attribution_writes_the_master_database_root(db):
    db.run(lambda tr: tr.set_root_object("x", 1))
    payload = db.history()[0].root.context.storage.get_atom(db.history()[0].root.atom_pointer)
    assert set(decode_state_keys(payload)) == {"objects", "mutables", "previous", "version", "committed_at", "origin"}

@pytest.mark.parametrize("bad", [{}, {"agent": ""}, {"agent": "a", "role": "x"}, {"agent": 3}])
def test_an_attribution_needs_an_agent_and_known_fields(db, bad):
    with pytest.raises(ProtoValidationError):
        db.new_transaction(attribution=bad)

def test_an_attribution_record_uses_the_catalog_feature(db):
    db.run(lambda tr: tr.set_root_object("x", 1), attribution={"agent": "ann"})
    assert stored_version_of(db.history()[0].root.attribution) == 6

def test_a_retried_run_keeps_its_attribution(db):
    db.run(conflicting_once(lambda tr: tr.set_root_object("x", 2)), attribution={"agent": "bot", "on_behalf_of": "ann"})
    assert db.history()[0].attribution == {"agent": "bot", "on_behalf_of": "ann"}

def test_the_alias_of_attribution_is_35():
    assert BUILTIN_TYPE_ALIASES[35] == "proto_db.catalog.Attribution" and CATALOG_TYPES["proto_db.catalog.Attribution"] == 35
```

  (`decode_state_keys`, `stored_version_of` and `conflicting_once` are helpers of the test file: the state map keys of a raw payload, the format version of a stored record, and a function that raises `ProtoConflictError` on its first call.)

- [ ] **Step 2: Run it.** `/home/gamarino/Documentos/proyectos/worktrees/protobase-semantic-spec-venv/bin/python -m pytest -q tests/unit/test_attribution.py -p no:cacheprovider` -> FAIL.
- [ ] **Step 3: Implement** the record, alias, field and API; regenerate the conformance vectors (`... tests/conformance/generate.py`), update the digest in `format-spec.rst`, the "Semantic catalog" chapter (aliases 24 to 35, the `Attribution` table, `DatabaseRoot.attribution` in the root record section), the handoff note, D75, CHANGELOG, the concept page's "Attribution" status; un-pend chapter 09's Task-8 blocks, `--update`, `--write-scripts`.
- [ ] **Step 4: Run** `/home/gamarino/Documentos/proyectos/worktrees/protobase-semantic-spec-venv/bin/python -m pytest -q tests/unit/test_attribution.py tests/unit/test_catalog_atoms.py tests/unit/test_format_features.py tests/unit/test_transactions.py tests/conformance/test_conformance.py tests/conformance/test_regeneration.py tests/docs/test_markdown_tutorials.py -p no:cacheprovider` -> PASS; `git status --porcelain tests/conformance/vectors` has no ` M` line.
- [ ] **Step 5: Commit.**
```
git add proto_db/catalog/atoms.py proto_db/core/atom.py proto_db/storage/format.py proto_db/transactions.py tests/unit/test_attribution.py tests/conformance docs/source/format-spec.rst docs/kit/semantic/protoBaseST-handoff.md docs/tutorial/semantic-model/09-statements-and-attribution.md examples/tutorial/semantic/09_statements_and_attribution.py docs/decisions.md docs/source/semantic-evolution.rst CHANGELOG.md
git commit -m "Attribution: an optional DatabaseRoot field and the Attribution record, alias 35 (phase 3, D75)

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

### Task 9: Phase 3, the statement primitive: record, lifecycle, commit order, loading rule

**Files:**
- Create: `proto_db/semantic/statements.py`, `tests/unit/test_semantic_statements.py`, `tests/concurrency/test_semantic_statements_concurrency.py`, `tests/conformance/statements_model.json`, `tests/support/semantic_statements.py` (shared test helpers: `ann = {"agent": "ann"}`, `MEANING`, `accepted(db, kind, subject, value, *, qualifiers=None, attribution=ann) -> str` (propose, then accept in a second commit; returns the accepting statement's id); later tasks import them with `from tests.support.semantic_statements import ...` and add their own helpers to this module)
- Modify: `proto_db/catalog/atoms.py` (`Statement`, `STATEMENTS_ROOT`, `statements_root`, `SemanticCatalog.code_entities`), `proto_db/catalog/model.py` (`code_entities` in the model, the canonical form), `proto_db/core/atom.py` (alias 36), `proto_db/storage/format.py`, `proto_db/semantic/store.py` (`verified_model`, `checked_stored_model`, `merged_model`), `proto_db/semantic/session.py` (statement methods), `proto_db/transactions.py` (`ObjectSpace(accept_policy=...)`, `Transaction._statements_pending`, `_merged_semantic_catalog`, `_record_statement_roots`), `proto_db/semantic/__init__.py`, `tests/conformance/generate.py` (`gen_statements`: `vectors/catalog/statements-canonical.msgpack`), conformance outputs, `docs/source/format-spec.rst`, `docs/kit/semantic/protoBaseST-handoff.md` (alias 36, `code_entities`, composition order), `docs/tutorial/semantic-model/09-statements-and-attribution.md` (Task-9 blocks), `examples/tutorial/semantic/09_statements_and_attribution.py`, `docs/decisions.md` (D74, D76), `docs/source/semantic-evolution.rst`, `docs/source/api.rst` (`proto_db.semantic.statements`), `CHANGELOG.md`
- Test: the two new files, `tests/unit/test_semantic_catalog_store.py`, `tests/unit/test_semantic_compose.py`, `tests/unit/test_catalog_atoms.py`, `tests/concurrency/test_semantic_install_concurrency.py`, `tests/unit/test_no_user_code_under_lock.py`, `tests/conformance/test_conformance.py`, `tests/conformance/test_regeneration.py`, `tests/docs/test_markdown_tutorials.py`

**Interfaces:**
- `proto_db.catalog.Statement` (alias 36): `id` (str), `kind` (str), `subject` (str), `value` (field kind `VALUE_OR_RECORD`, new in this task: a canonical value, or a ref to a catalog record, for the `Migration` of Task 15 and the `Extension` of Task 18; spec 4.1 as amended), `qualifiers` (`@map` str -> canonical value), `status` (str), `supersedes` (str), `reason` (str), `evidence` (`@tup` of str), `transaction` (int), `sequence` (int), `ext`; required `id`, `kind`, `subject`, `status`, `transaction`, `sequence`.
- `atoms.STATEMENTS_ROOT = "__semanticStatements"` (a Dictionary id -> Statement); `atoms.statements_root(objects) -> Dictionary | None` (another type is `ProtoCorruptionError`).
- `SemanticCatalog.code_entities` (Dictionary, optional): the code-layer composition, written only when it differs from `entities`.
- `statements.STATUSES = ("proposed", "accepted", "superseded", "retracted")`; `statements.STATEMENT_KINDS` (this task: `{"definition"}`; Tasks 10-21 add theirs); `statements.new_statement_id() -> str` (`"stmt#" + uuid4().hex`); `statements.check_statement(model: Mapping, item: Mapping) -> None` (`ProtoValidationError`: unknown kind, subject not in the model, value shape, missing `reason` for `retracted`/`superseded` and for a replacement); `statements.in_force(items: Iterable[Mapping]) -> list[dict]` (sorted by `(transaction, sequence)`); `statements.compose_statements(code_model: Mapping, items: Iterable[Mapping]) -> dict` (the model with `entities` folded, `code_entities` set when they differ); `statements.default_accept_policy(statement: Mapping, attribution: Mapping | None) -> bool`.
- `SemanticSession.propose(kind: str, subject: str, value, *, qualifiers: Mapping | None = None, evidence: Sequence[str] = (), reason: str | None = None) -> str`; `accept(statement_id: str, *, reason: str | None = None) -> str`; `replace(statement_id: str, value, *, reason: str) -> str`; `retract(statement_id: str, *, reason: str) -> str`; `withdraw(statement_id: str, *, reason: str) -> str` (only on a statement still `proposed`, else `ProtoValidationError`; never evaluated by `accept_policy`); `statements(*, subject: str | None = None, kind: str | None = None, status: str | None = None) -> list[dict]` (the stored fields plus the pending ones of this transaction with `transaction: None`).
- `ObjectSpace(..., accept_policy: Callable[[Mapping, Mapping | None], bool] | None = None)` (default `default_accept_policy`); evaluated by `accept`, `replace` and `retract` when called, not by `propose` or `withdraw`; `False` is `ProtoValidationError("the acceptance policy refuses this statement")`.
- Transaction: the first statement call records `Unit(ROOT, "__semanticStatements")`; the first call that changes the in-force set (`accept`, `replace`, `retract`) also records `Unit(ROOT, "__semanticCatalog")`; a proposal or a withdrawal writes only `__semanticStatements` (spec 4.5 as amended); data writes record neither new unit. Under the root lock, `_merged_semantic_catalog` turns `_statements_pending` into `Statement` atoms with `transaction = committed version` and `sequence = position`, sets them in `__semanticStatements`, and recomposes `__semanticCatalog` only when the in-force set changed.
- Loading (`store.verified_model(stored, registry, listed, *, key=None, statements=None)`): each stored Module item equals the code's (unchanged, R263), `compose_modules(items)` equals `code_entities` (or `entities` when absent), and `compose_statements` over the in-force statements equals `entities`; a code difference stays `ProtoValidationError`, a stored inconsistency `ProtoCorruptionError`.

- [ ] **Step 1: Write the failing tests** (`tests/unit/test_semantic_statements.py`; `db` has `acme_sales` installed; `MEANING = "A customer: a company or a person that has placed at least one order"` lives in `tests/support/semantic_statements.py`):

```python
from tests.support.semantic_statements import MEANING, accepted, ann

def test_a_proposal_does_not_change_the_composition(db):
    before = catalog_pointer(db)
    db.run(lambda tr: semantic(tr).propose("definition", "acme.sales.Customer", {"en": MEANING}))
    assert catalog_pointer(db) == before

def test_an_accepted_definition_composes_into_meaning(db):
    sid = db.run(lambda tr: semantic(tr).propose("definition", "acme.sales.Customer", {"en": MEANING}))
    aid = db.run(lambda tr: semantic(tr).accept(sid), attribution=ann)
    d = semantic(db.new_transaction()).describe("acme.sales.Customer")
    assert d["meaning"] == MEANING and d["provenance"][-1] == aid

def test_retraction_restores_the_previous_composition(db):
    before = canonical_of(db)
    aid = accepted(db, "definition", "acme.sales.Customer", {"en": MEANING})
    db.run(lambda tr: semantic(tr).retract(aid, reason="wrong unit"), attribution=ann)
    assert canonical_of(db) == before

def test_statements_compose_in_commit_order_not_key_order(db, monkeypatch):
    ids = iter(["stmt#" + "f" * 32, "stmt#" + "e" * 32, "stmt#" + "1" * 32, "stmt#" + "0" * 32])
    monkeypatch.setattr(statements, "new_statement_id", lambda: next(ids))
    accepted(db, "definition", "acme.sales.Customer", {"en": "first"})
    accepted(db, "definition", "acme.sales.Customer", {"en": "second"})
    assert semantic(db.new_transaction()).describe("acme.sales.Customer")["meaning"] == "second"

def test_two_statements_in_one_commit_compose_by_sequence(db):
    def both(tr):
        s = semantic(tr)
        s.accept(s.propose("definition", "acme.sales.Customer", {"en": "one"}))
        s.accept(s.propose("definition", "acme.sales.Customer", {"en": "two"}))
    db.run(both, attribution=ann)
    assert semantic(db.new_transaction()).describe("acme.sales.Customer")["meaning"] == "two"

def test_the_default_policy_refuses_acceptance_by_an_agent(db):
    sid = db.run(lambda tr: semantic(tr).propose("definition", "acme.sales.Customer", {"en": MEANING}))
    with pytest.raises(ProtoValidationError, match="acceptance policy"):
        db.run(lambda tr: semantic(tr).accept(sid), attribution={"agent": "mcp-agent", "on_behalf_of": "ann"})

def test_acceptance_without_attribution_is_refused(db):
    sid = db.run(lambda tr: semantic(tr).propose("definition", "acme.sales.Customer", {"en": MEANING}))
    with pytest.raises(ProtoValidationError, match="acceptance policy"):
        db.run(lambda tr: semantic(tr).accept(sid))

def test_a_custom_policy_runs_outside_the_root_lock(tmp_space_with_policy):
    seen = tmp_space_with_policy(lambda statement, attribution: not Transaction._holding_root_lock())
    assert seen == [True]

def test_retraction_needs_a_reason(db):
    aid = accepted(db, "definition", "acme.sales.Customer", {"en": MEANING})
    with pytest.raises(ProtoValidationError, match="reason"):
        db.run(lambda tr: semantic(tr).retract(aid, reason=""), attribution=ann)

def test_withdraw_closes_only_a_proposal_and_needs_no_policy(db):
    sid = db.run(lambda tr: semantic(tr).propose("definition", "acme.sales.Customer", {"en": MEANING}))
    db.run(lambda tr: semantic(tr).withdraw(sid, reason="duplicate"),
           attribution={"agent": "mcp-agent", "on_behalf_of": "ann"})
    aid = accepted(db, "definition", "acme.sales.Customer", {"en": MEANING})
    with pytest.raises(ProtoValidationError, match="proposed"):
        db.run(lambda tr: semantic(tr).withdraw(aid, reason="x"), attribution=ann)

def test_loading_verifies_the_code_layer_only(file_db_with_statement):
    path = file_db_with_statement
    with ObjectSpace(FileStorage(path), modules_mapping=MAPPING) as space:
        assert semantic(space.open_database("db").new_transaction()).describe("acme.sales.Customer")["meaning"] == MEANING

def test_a_catalog_without_statements_has_no_code_entities(db):
    assert not semantic_catalog_root(current_objects(db)).has_defined_attr("code_entities")
```

  `tests/concurrency/test_semantic_statements_concurrency.py`:

```python
from tests.support.semantic_statements import MEANING, accepted, ann

def test_an_accepted_statement_conflicts_a_concurrent_data_write(db, cells):
    a = db.new_transaction()
    semantic(a).update(cells["bob"], credit_limit=Decimal("900"))
    accepted(db, "definition", "acme.sales.Customer", {"en": MEANING})
    with pytest.raises(ProtoConflictError):
        a.commit()

def test_a_proposal_does_not_conflict_a_data_write(db, cells):
    a = db.new_transaction()
    semantic(a).update(cells["bob"], credit_limit=Decimal("900"))
    db.run(lambda tr: semantic(tr).propose("definition", "acme.sales.Customer", {"en": MEANING}))
    a.commit()

def test_two_concurrent_statements_conflict_and_one_retries(db):
    a = db.new_transaction(attribution=ann)
    semantic(a).accept(semantic(a).propose("definition", "acme.sales.Customer", {"en": "a"}))
    accepted(db, "definition", "acme.catalog.Product", {"en": "b"})
    with pytest.raises(ProtoConflictError):
        a.commit()
    db.run(lambda tr: semantic(tr).accept(semantic(tr).propose("definition", "acme.sales.Customer", {"en": "a"})),
           attribution=ann)                                   # the retry
    s = semantic(db.new_transaction())
    assert (s.describe("acme.sales.Customer")["meaning"], s.describe("acme.catalog.Product")["meaning"]) == ("a", "b")
```

- [ ] **Step 2: Run it.** `/home/gamarino/Documentos/proyectos/worktrees/protobase-semantic-spec-venv/bin/python -m pytest -q tests/unit/test_semantic_statements.py tests/concurrency/test_semantic_statements_concurrency.py -p no:cacheprovider` -> FAIL.
- [ ] **Step 3: Implement** the record, root, module, session methods, the transaction's pending statements and the merge under the root lock, the loading rule, and the shared helpers module `tests/support/semantic_statements.py`; add `tests/conformance/statements_model.json` (the catalog vector plus two accepted `definition` statements and one retracted) and `gen_statements` writing `vectors/catalog/statements-canonical.msgpack` and `vectors/catalog/statement-record-value.msgpack` (a `Statement` whose `value` is a ref to an `Extension` record: the encoding of `VALUE_OR_RECORD`, written by the generator directly since the kind `data_extension` lands in Task 18), their README rows and manifest entries; regenerate; format-spec ("Statements": the record, the root, composition order of spec 4.3, `code_entities`, loading of 4.4); handoff (protoBaseST composes statements in `(transaction, sequence)` order and must reach `statements-canonical.msgpack` byte for byte); D74 (recording the spec 4.5 amendment: a proposal writes only `__semanticStatements`) and D76; un-pend chapter 09's Task-9 blocks, `--update`, `--write-scripts`.
- [ ] **Step 4: Run** `/home/gamarino/Documentos/proyectos/worktrees/protobase-semantic-spec-venv/bin/python -m pytest -q tests/unit/test_semantic_statements.py tests/concurrency/test_semantic_statements_concurrency.py tests/unit/test_semantic_catalog_store.py tests/unit/test_semantic_compose.py tests/unit/test_catalog_atoms.py tests/concurrency/test_semantic_install_concurrency.py tests/unit/test_no_user_code_under_lock.py tests/conformance/test_conformance.py tests/conformance/test_regeneration.py tests/docs/test_markdown_tutorials.py -p no:cacheprovider` -> PASS; no ` M` under `tests/conformance/vectors`.
- [ ] **Step 5: Commit.**
```
git add proto_db/semantic/statements.py proto_db/catalog/atoms.py proto_db/catalog/model.py proto_db/core/atom.py proto_db/storage/format.py proto_db/semantic/store.py proto_db/semantic/session.py proto_db/semantic/__init__.py proto_db/transactions.py tests/unit/test_semantic_statements.py tests/concurrency/test_semantic_statements_concurrency.py tests/conformance docs/source/format-spec.rst docs/kit/semantic/protoBaseST-handoff.md docs/tutorial/semantic-model/09-statements-and-attribution.md examples/tutorial/semantic/09_statements_and_attribution.py docs/decisions.md docs/source/semantic-evolution.rst docs/source/api.rst tests/support/semantic_statements.py CHANGELOG.md
git commit -m "Statements: the attributed statement, commit-order composition and the code-layer loading rule (phase 3, D74, D76)

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

### Task 10: Phase 3, statement kinds, qualifiers, defined concepts and coverage

**Files:**
- Modify: `proto_db/semantic/statements.py`, `proto_db/semantic/compose.py` (`describe(model, type_name, *, notes=None, conflicts=None)`), `proto_db/semantic/session.py` (`describe(type_name, *, qualifiers=None)`, `coverage`), `proto_db/semantic/entities.py` (catalog-only computed attributes evaluated from their expression in `Operations.attribute` and `_QueryReader.default`), `proto_db/agent/operations.py` (`describe(db, type_name, *, raw=False, qualifiers=None)`, `check_answerable` reads `alt_label` and `hidden_label` and returns `not_to_confuse_with`), `docs/kit/semantic/erp_experiment.py` (accepted qualified `definition` statements of "revenue" per business unit and `value_meaning` of the `erp.SalesOrder.state` values), `docs/tutorial/semantic-model/09-statements-and-attribution.md`, `examples/tutorial/semantic/09_statements_and_attribution.py`, `docs/decisions.md` (D74 completed: the kinds table), `CHANGELOG.md`
- Test: `tests/unit/test_semantic_statement_kinds.py` (new), `tests/unit/test_semantic_statements.py`, `tests/unit/test_agent_operations.py`, `tests/unit/test_semantic_erp_experiment.py`, `tests/unit/test_semantic_relations.py`, `tests/unit/test_semantic_compose.py`, `tests/docs/test_markdown_tutorials.py`

**Interfaces:**
- `STATEMENT_KINDS` adds `scope_note`, `example`, `history_note`, `editorial_note`, `pref_label`, `alt_label`, `hidden_label`, `value_meaning`, `not_to_confuse_with`, `mapping`, `defined_concept`, `origin`, `verified_query`.
- Value shapes: the language kinds and `value_meaning` are a `@map` language tag -> text; `not_to_confuse_with` an element path that resolves; `mapping` a pair `(relation, external term)` with relation in `exact|close|broader|narrower`; `defined_concept` an expression tree (`check_ast`, no `root`/`cell` origins) on subject `Type.name` where `name` is free on the type and its subtypes; `origin` one of `entered|derived|imported|inferred`; `verified_query` a map `{"question": str, "tree": query tree}` (checked by `entities.check_query`) on subject `Type` or `module:name`.
- Subject grammar: `Type`, `Type.name` (attribute, role or intent; a constraint only for `rule_level` and `rule_exception`), `Type.attr=value` (only for `value_meaning`; the value must be declared), `module:name`.
- Qualifiers: `describe(..., qualifiers={...})` composes, after the unqualified statements, those whose qualifiers are a subset of the given ones, by ascending number of qualifier keys, then commit order; two in-force statements of equal specificity, same subject and kind and different values are reported in `describe(...)["conflicts"] = [{"subject", "kind", "statements": [id, id]}]` and neither is applied.
- `describe` adds `notes: {subject: {kind: value}}` (the non-composed kinds in force), and `conflicts` when non-empty.
- `operations.check_answerable(db, terms)` adds `not_to_confuse_with: {element path: [target element paths]}` for the matched elements that carry in-force `not_to_confuse_with` statements, absent when none (spec 4.2: read by `describe` and `check_answerable`).
- `statements.coverage(db, type_name: str) -> dict`: `{"type_name", "entities": int, "attributes": {name: {"declared_origin": str | None, "with_value": int, "sources": {agent or source: int}}}}`; the source of an entity's current version is the attribution of the newest version whose cell value differs from the previous version's (a history walk, O(versions x entities x log n), stated in the docstring).

- [ ] **Step 1: Write the failing tests** (`tests/unit/test_semantic_statement_kinds.py`):

```python
from tests.support.semantic_statements import accepted

def test_a_hidden_label_matches_but_is_never_shown(db):
    accepted(db, "hidden_label", "acme.sales.Customer", {"en": "client"})
    assert operations.check_answerable(db, ["client"])["answerable"] is True
    assert "client" not in json.dumps(operations.describe(db, "acme.sales.Customer"))

def test_check_answerable_names_what_not_to_confuse_with(db):
    accepted(db, "not_to_confuse_with", "acme.sales.Order.total", "acme.sales.OrderLine.amount")
    assert operations.check_answerable(db, ["total"])["not_to_confuse_with"] == \
        {"acme.sales.Order.total": ["acme.sales.OrderLine.amount"]}

def test_alt_labels_become_synonyms(db):
    accepted(db, "alt_label", "acme.sales.Order", {"en": "sales order"})
    assert semantic(db.new_transaction()).describe("acme.sales.Order")["synonyms"] == ["purchase order", "sales order"]

def test_a_qualified_definition_shows_only_with_its_qualifiers(db):
    accepted(db, "definition", "acme.sales.Order.total", {"en": "Collected amount"}, qualifiers={"unit": "collections"})
    s = semantic(db.new_transaction())
    assert element(s.describe("acme.sales.Order"), "total").get("meaning") is None
    assert element(s.describe("acme.sales.Order", qualifiers={"unit": "collections"}), "total")["meaning"] == "Collected amount"

def test_equal_specificity_disagreement_is_reported_never_resolved(db):
    accepted(db, "definition", "acme.sales.Order.total", {"en": "A"}, qualifiers={"unit": "u1"})
    accepted(db, "definition", "acme.sales.Order.total", {"en": "B"}, qualifiers={"country": "AR"})
    d = semantic(db.new_transaction()).describe("acme.sales.Order", qualifiers={"unit": "u1", "country": "AR"})
    assert [c["kind"] for c in d["conflicts"]] == ["definition"] and element(d, "total").get("meaning") is None

def test_a_value_meaning_is_a_note_of_the_value(db):
    accepted(db, "value_meaning", "acme.sales.Order.state=confirmed", {"en": "Accepted by the customer"})
    assert semantic(db.new_transaction()).describe("acme.sales.Order")["notes"]["acme.sales.Order.state=confirmed"] == \
        {"value_meaning": {"en": "Accepted by the customer"}}

def test_a_value_meaning_of_an_undeclared_value_is_refused(db):
    with pytest.raises(ProtoValidationError, match="closed"):
        db.run(lambda tr: semantic(tr).propose("value_meaning", "acme.sales.Order.state=closed", {"en": "x"}))

def test_a_defined_concept_is_queryable(db, cells):
    accepted(db, "defined_concept", "acme.sales.Order.big", [">", ["attr", "total"], ["const", 50]])
    rows = semantic(db.new_transaction()).query({"from": ["via", ["cell", cells["company"]], "orders"],
                                                 "where": ["attr", "big"], "select": ["number"]})["rows"]
    assert rows == [{"number": 3}]

@pytest.mark.parametrize("value", [("same", "x"), ("exact",), "exact"])
def test_a_mapping_has_a_relation_and_a_term(db, value):
    with pytest.raises(ProtoValidationError):
        db.run(lambda tr: semantic(tr).propose("mapping", "acme.sales.Customer", value))

def test_coverage_counts_values_and_their_sources(db):
    load_with(db, attribution={"agent": "import", "source": "crm"})
    accepted(db, "origin", "acme.sales.Customer.credit_limit", "imported")
    c = statements.coverage(db, "acme.sales.Customer")
    assert c["attributes"]["credit_limit"] == {"declared_origin": "imported", "with_value": 2, "sources": {"crm": 2}}
```

- [ ] **Step 2: Run it.** `/home/gamarino/Documentos/proyectos/worktrees/protobase-semantic-spec-venv/bin/python -m pytest -q tests/unit/test_semantic_statement_kinds.py -p no:cacheprovider` -> FAIL.
- [ ] **Step 3: Implement** the kinds, qualifiers, `describe` notes and conflicts, catalog-only computed evaluation, `coverage`, the ERP experiment's statements; complete D74's kinds table; un-pend chapter 09's Task-10 blocks, `--update`, `--write-scripts`.
- [ ] **Step 4: Run** `/home/gamarino/Documentos/proyectos/worktrees/protobase-semantic-spec-venv/bin/python -m pytest -q tests/unit/test_semantic_statement_kinds.py tests/unit/test_semantic_statements.py tests/unit/test_agent_operations.py tests/unit/test_semantic_erp_experiment.py tests/unit/test_semantic_relations.py tests/unit/test_semantic_compose.py tests/docs/test_markdown_tutorials.py -p no:cacheprovider` -> PASS.
- [ ] **Step 5: Commit.**
```
git add proto_db/semantic/statements.py proto_db/semantic/compose.py proto_db/semantic/session.py proto_db/semantic/entities.py proto_db/agent/operations.py docs/kit/semantic/erp_experiment.py tests/unit/test_semantic_statement_kinds.py docs/tutorial/semantic-model/09-statements-and-attribution.md examples/tutorial/semantic/09_statements_and_attribution.py docs/decisions.md CHANGELOG.md
git commit -m "Statements: typed notes, labels, mappings, defined concepts, qualifiers and coverage (phase 3, D74)

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

### Task 11: Phase 3, the agent writes only `propose`; verified queries; verbalization

**Files:**
- Create: `proto_db/semantic/verbalize.py`, `tests/unit/test_semantic_agent_writes.py`
- Modify: `proto_db/agent/operations.py` (`propose`, `verified_queries`, `query` by reference, `describe` adds `verbalization` and `verified_queries`), `proto_db/agent/mcp_server.py` (tools `propose`, `verified_queries`; `_INSTRUCTIONS`: "Agents write only proposals"), `proto_db/agent/__main__.py` (`--agent-name`, `--on-behalf-of`), `proto_db/semantic/session.py` (`verified_queries`), `docs/tutorial/semantic-model/09-statements-and-attribution.md`, `examples/tutorial/semantic/09_statements_and_attribution.py`, `docs/decisions.md` (D81), `docs/source/semantic-evolution.rst`, `docs/source/api.rst` (`proto_db.semantic.verbalize`), `CHANGELOG.md`
- Test: `tests/unit/test_semantic_agent_writes.py`, `tests/unit/test_agent_operations.py`, `tests/unit/test_semantic_agent_experiment.py`, `tests/docs/test_markdown_tutorials.py`

**Interfaces:**
- `verbalize.TEMPLATES = {"en": {...}}`; `verbalize.verbalize(model: Mapping, type_name: str, *, language: str = "en") -> list[str]`; sentences, in element order: a role `"Each {owner} has {quantity} {role}: {a target}."` with quantity `exactly one` (`one`), `at most one` (`0..1`), `any number of` (`many`), `at least one` (`1..*`) (Task 20 adds `from n to m`), owner and target being the type's `label["und"]` or `label["en"]` when present, else the last component of the type name; a constraint `"Rule {name} ({level}): {meaning}."` with level `structural` for an enforced one. Derived on every call, never stored.
- `operations.propose(db, statement: Mapping, *, attribution: Mapping) -> dict` (`{"id": str}`); the statement mapping has `kind`, `subject`, `value` and optional `qualifiers`, `evidence`, `reason`; `status` is always `proposed`.
- `operations.verified_queries(db, type_name: str) -> list[dict]` (`[{"id", "question", "tree"}]`, in force only); `operations.query(db, {"verified": statement_id, "as_of"?: ref}, ...)` runs that tree.
- `build_server(db, *, raw=False, checked=False, usage_log=None, agent_name="mcp-agent", on_behalf_of="operator")`; the server's `propose` writes attribution `{"agent": agent_name, "on_behalf_of": on_behalf_of, "activity": "propose"}`; no tool accepts.
- `SemanticSession.verified_queries(type_name: str) -> list[dict]`.

- [ ] **Step 1: Write the failing tests** (`tests/unit/test_semantic_agent_writes.py`):

```python
from tests.support.semantic_statements import MEANING, accepted

def test_propose_writes_a_proposal_with_the_agents_attribution(db):
    sid = operations.propose(db, {"kind": "definition", "subject": "acme.sales.Customer", "value": {"en": MEANING}},
                             attribution={"agent": "mcp-agent", "on_behalf_of": "operator", "activity": "propose"})["id"]
    [st] = semantic(db.new_transaction()).statements(subject="acme.sales.Customer")
    assert st["id"] == sid and st["status"] == "proposed"
    assert db.history()[0].attribution == {"agent": "mcp-agent", "on_behalf_of": "operator", "activity": "propose"}

def test_an_agent_cannot_accept(db):
    assert {t.name for t in asyncio.run(build_server(db).list_tools())} == \
        {"list_entities", "describe", "check_answerable", "query", "propose", "verified_queries"}

def test_a_verified_query_is_reused_by_reference(db, cells):
    tree = {"from": ["via", ["cell", cells["company"]], "orders"], "aggregate": ["count"]}
    vid = accepted(db, "verified_query", "acme.sales.Order", {"question": "How many orders?", "tree": tree})
    assert operations.query(db, {"verified": vid})["rows"] == [{"count": 4}]
    assert operations.verified_queries(db, "acme.sales.Order") == [{"id": vid, "question": "How many orders?", "tree": tree}]

def test_verbalization_follows_the_catalog(db):
    assert "Each Order has exactly one customer: a Customer." in operations.describe(db, "acme.sales.Order")["verbalization"]
    accepted(db, "pref_label", "acme.sales.Customer", {"und": "Client"})
    assert "Each Order has exactly one customer: a Client." in operations.describe(db, "acme.sales.Order")["verbalization"]

def test_a_rule_is_verbalized_with_its_level(db):
    assert any(s.startswith("Rule invariant_9d9f212a (structural): A customer cannot have open orders")
               for s in operations.describe(db, "acme.sales.Customer")["verbalization"])
```

- [ ] **Step 2: Run it.** `/home/gamarino/Documentos/proyectos/worktrees/protobase-semantic-spec-venv/bin/python -m pytest -q tests/unit/test_semantic_agent_writes.py -p no:cacheprovider` -> FAIL.
- [ ] **Step 3: Implement** `verbalize.py`, the operations, the tools and flags; D81 (Decision: `propose` is the only agent write; the server always writes its own attribution; the policy hook; Consequences: a guard against mistakes, not adversaries, until access control, Q9); un-pend chapter 09's Task-11 blocks, `--update`, `--write-scripts`.
- [ ] **Step 4: Run** `/home/gamarino/Documentos/proyectos/worktrees/protobase-semantic-spec-venv/bin/python -m pytest -q tests/unit/test_semantic_agent_writes.py tests/unit/test_agent_operations.py tests/unit/test_semantic_agent_experiment.py tests/docs/test_markdown_tutorials.py -p no:cacheprovider` -> PASS.
- [ ] **Step 5: Commit.**
```
git add proto_db/semantic/verbalize.py proto_db/agent/operations.py proto_db/agent/mcp_server.py proto_db/agent/__main__.py proto_db/semantic/session.py tests/unit/test_semantic_agent_writes.py docs/tutorial/semantic-model/09-statements-and-attribution.md examples/tutorial/semantic/09_statements_and_attribution.py docs/decisions.md docs/source/semantic-evolution.rst docs/source/api.rst CHANGELOG.md
git commit -m "Agents: propose as the only write, verified queries and verbalization (phase 3, D81)

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

### Task 12: Phase 4, rule levels, exceptions and commit reports

**Files:**
- Create: `proto_db/semantic/rules.py`, `tests/unit/semantic_modules/acme_rules.py` (module `acme_rules`, depends `acme_sales`: on `acme.sales.Customer`, `Invariant("credit_limit <= 5000", name="limit_cap", meaning="A credit limit above 5000 needs a second approval", enforced=False, level="warned")`; on `acme.catalog.Product`, `Invariant("list_price > 0", name="positive_price", meaning="A product has a positive list price", enforced=False, level="audited")`), `tests/unit/test_semantic_rules.py`
- Modify: `tests/unit/semantic_modules/__init__.py`, `proto_db/catalog/atoms.py` (`ValidationReport`, `COMMIT_REPORT_ROOT`, `Constraint.level`), `proto_db/catalog/model.py`, `proto_db/core/atom.py` (alias 37), `proto_db/storage/format.py`, `proto_db/semantic/descriptors.py` (`Invariant(..., level=None)`), `proto_db/semantic/compose.py` (`level` in `_FREE_CONSTRAINT`; `enforced` moved out of it (`compose.py:76`), so it becomes a structural field), `proto_db/semantic/verbalize.py` (the rule sentence reads `rules.effective_level` instead of computing the level itself), `tests/support/semantic_statements.py` (adds `spy_on_evaluation(monkeypatch) -> list[bool]`: one entry per rule evaluation, whether the root lock was held), `proto_db/semantic/statements.py` (kinds `rule_level`, `rule_exception`), `proto_db/semantic/constraints.py` (`check_commit` collects warned violations), `proto_db/transactions.py` (the commit report written and the previous one removed under the root lock, from data computed in `_check_semantic_commit`), `proto_db/semantic/session.py` (`commit_report`), conformance generator and outputs, `docs/source/format-spec.rst`, `docs/kit/semantic/protoBaseST-handoff.md`, `docs/tutorial/semantic-model/10-rules-and-reports.md`, `examples/tutorial/semantic/10_rules_and_reports.py` (generated), `docs/decisions.md` (D77, first part), `docs/source/api.rst` (`proto_db.semantic.rules`), `CHANGELOG.md`
- Test: `tests/unit/test_semantic_rules.py`, `tests/unit/test_semantic_constraints.py`, `tests/unit/test_semantic_descriptors.py`, `tests/unit/test_semantic_compose.py`, `tests/unit/test_transactions.py`, `tests/unit/test_semantic_agent_writes.py`, `tests/unit/test_catalog_atoms.py`, `tests/unit/test_no_user_code_under_lock.py`, `tests/conformance/test_conformance.py`, `tests/conformance/test_regeneration.py`, `tests/docs/test_markdown_tutorials.py`

**Interfaces:**
- `rules.LEVELS = ("described", "warned", "audited")`; `rules.REPORT_SAMPLE = 20`; `rules.effective_level(constraint: Mapping) -> str` (`"structural"` when enforced, else `level`, default `"described"`); `rules.exempted(items: Iterable[Mapping], rule: str) -> frozenset[str]` (cell names exempted by in-force `rule_exception` statements).
- `Constraint.level` (str, optional; only when `enforced` is false; a free field); `Invariant(..., enforced=False, level="warned")`; `level` with `enforced=True` is `ProtoValidationError`.
- `Constraint.enforced` becomes structural (amends MVP spec section 5, spec 6.1 as amended): a module that changes it on an existing constraint is `ProtoValidationError` like any structural change; it changes only through a `tighten` (Task 17) or `relax` (Task 16) migration.
- `rule_level` value: one of `LEVELS`, on an operational constraint only (a structural subject is `ProtoValidationError`: a structural rule changes level only through a migration); `rule_exception` value: the pair `(cell name, reason)` on an operational constraint only ("a structural rule admits no exception").
- `proto_db.catalog.ValidationReport` (alias 37): `rule` (str `Type.constraint`), `kind` (`audit` | `commit`), `version` (int), `checked`, `conforming`, `exempted` (int), `violators` (`@tup` of cell names, at most `REPORT_SAMPLE`), `ext`; required all but `violators` and `ext`.
- `atoms.COMMIT_REPORT_ROOT = "__commitReport"`: a `List` of `ValidationReport` (`kind="commit"`, `version` = the committed version) of the warned rules violated by that commit's semantic writes; absent when none; the next commit that has none removes it.
- Warned rules are evaluated in `_check_semantic_commit` (outside the root lock) on the touched entities of their type, skipping exempted cells; the commit proceeds.
- `SemanticSession.commit_report() -> list[dict]` (the reports of the commit that wrote the session's version).

- [ ] **Step 1: Write the failing tests** (`tests/unit/test_semantic_rules.py`, `db` with `acme_rules` installed):

```python
def test_a_warned_rule_never_refuses_and_reports_the_violation(db, cells):
    db.run(lambda tr: semantic(tr).update(cells["bob"], credit_limit=Decimal("9000")))
    [report] = semantic(db.snapshot_at(db.history()[0])).commit_report()
    assert report == {"rule": "acme.sales.Customer.limit_cap", "kind": "commit", "version": db.history()[0].version,
                      "checked": 1, "conforming": 0, "exempted": 0, "violators": [cells["bob"].name]}

def test_the_next_commit_drops_the_commit_report(db, cells):
    db.run(lambda tr: semantic(tr).update(cells["bob"], credit_limit=Decimal("9000")))
    db.run(lambda tr: tr.set_root_object("x", 1))
    assert semantic(db.new_transaction()).commit_report() == []
    assert len(semantic(db.snapshot_at(db.history()[1])).commit_report()) == 1

def test_a_described_rule_is_never_checked(db, cells):
    accepted(db, "rule_level", "acme.sales.Customer.limit_cap", "described")
    db.run(lambda tr: semantic(tr).update(cells["bob"], credit_limit=Decimal("9000")))
    assert semantic(db.new_transaction()).commit_report() == []

def test_an_exception_exempts_one_entity(db, cells):
    accepted(db, "rule_exception", "acme.sales.Customer.limit_cap", (cells["bob"].name, "board approval 2026-11"))
    db.run(lambda tr: semantic(tr).update(cells["bob"], credit_limit=Decimal("9000")))
    assert semantic(db.new_transaction()).commit_report() == []

def test_a_structural_rule_admits_no_exception_and_no_level(db, cells):
    for kind, value in (("rule_exception", (cells["bob"].name, "x")), ("rule_level", "warned")):
        with pytest.raises(ProtoValidationError, match="structural"):
            db.run(lambda tr: semantic(tr).propose(kind, "acme.sales.Customer.invariant_9d9f212a", value))

def test_a_level_on_an_enforced_invariant_is_refused():
    with pytest.raises(ProtoValidationError):
        Invariant("x > 0", meaning="m", enforced=True, level="warned")

def test_warned_rules_run_outside_the_root_lock(db, cells, monkeypatch):
    seen = spy_on_evaluation(monkeypatch)
    db.run(lambda tr: semantic(tr).update(cells["bob"], credit_limit=Decimal("9000")))
    assert seen and not any(seen)

def test_a_module_cannot_change_enforced(db):
    with pytest.raises(ProtoValidationError, match="enforced"):
        install_variant(db, "acme_rules", "acme.sales.Customer", "limit_cap", enforced=True)
```

  (`from tests.support.semantic_statements import accepted, spy_on_evaluation`; `install_variant` is a helper of the test file: installs the named module with one constraint redeclared with the given fields.)

- [ ] **Step 2: Run it.** `/home/gamarino/Documentos/proyectos/worktrees/protobase-semantic-spec-venv/bin/python -m pytest -q tests/unit/test_semantic_rules.py -p no:cacheprovider` -> FAIL.
- [ ] **Step 3: Implement** the record (alias 37), the field, the declarations, the kinds, the warned check and the commit report root; `enforced` out of `_FREE_CONSTRAINT` (an existing test that changes `enforced` freely is updated and named in the commit message); `verbalize` on `rules.effective_level`; `spy_on_evaluation` in the support module; regenerate conformance; format-spec, handoff, D77 (levels, exceptions, commit reports; `enforced` structural, amending MVP spec section 5); un-pend chapter 10's Task-12 blocks, `--update`, `--write-scripts`.
- [ ] **Step 4: Run** `/home/gamarino/Documentos/proyectos/worktrees/protobase-semantic-spec-venv/bin/python -m pytest -q tests/unit/test_semantic_rules.py tests/unit/test_semantic_constraints.py tests/unit/test_semantic_descriptors.py tests/unit/test_semantic_compose.py tests/unit/test_transactions.py tests/unit/test_semantic_agent_writes.py tests/unit/test_catalog_atoms.py tests/unit/test_no_user_code_under_lock.py tests/conformance/test_conformance.py tests/conformance/test_regeneration.py tests/docs/test_markdown_tutorials.py -p no:cacheprovider` -> PASS; no ` M` under `tests/conformance/vectors`.
- [ ] **Step 5: Commit.**
```
git add proto_db/semantic/rules.py proto_db/catalog/atoms.py proto_db/catalog/model.py proto_db/core/atom.py proto_db/storage/format.py proto_db/semantic/descriptors.py proto_db/semantic/compose.py proto_db/semantic/verbalize.py proto_db/semantic/statements.py proto_db/semantic/constraints.py proto_db/transactions.py proto_db/semantic/session.py tests/support/semantic_statements.py tests/unit/test_semantic_compose.py tests/unit/semantic_modules/acme_rules.py tests/unit/semantic_modules/__init__.py tests/unit/test_semantic_rules.py tests/conformance docs/source/format-spec.rst docs/kit/semantic/protoBaseST-handoff.md docs/tutorial/semantic-model/10-rules-and-reports.md examples/tutorial/semantic/10_rules_and_reports.py docs/decisions.md docs/source/api.rst CHANGELOG.md
git commit -m "Rules: operational levels, exceptions and commit reports, ValidationReport alias 37 (phase 4, D77)

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

### Task 13: Phase 4, audits, reports in `describe`, query caveats and model examples

**Files:**
- Modify: `proto_db/semantic/rules.py`, `proto_db/catalog/atoms.py` (`REPORTS_ROOT`; `Constraint.examples_conforming`, `Constraint.examples_violating`), `proto_db/catalog/model.py`, `proto_db/semantic/descriptors.py` (`Invariant(..., examples_conforming=(), examples_violating=())`), `proto_db/semantic/compose.py` (both free), `proto_db/semantic/session.py` (`audit`, `reports`, `verify_model`; `describe` adds `reports`), `proto_db/semantic/entities.py` (`caveats` in the answer), `proto_db/agent/operations.py` (caveats to JSON), `tests/support/semantic_statements.py` (adds `zero_priced(db, n) -> list[str]`: creates `n` products with `list_price` 0 in one commit, returns their cell names), conformance generator and outputs, `docs/source/format-spec.rst`, `docs/kit/semantic/protoBaseST-handoff.md`, `docs/tutorial/semantic-model/10-rules-and-reports.md`, `examples/tutorial/semantic/10_rules_and_reports.py`, `docs/decisions.md` (D77 completed), `docs/source/semantic-evolution.rst`, `CHANGELOG.md`
- Test: `tests/unit/test_semantic_audits.py` (new), `tests/unit/test_semantic_rules.py`, `tests/unit/test_agent_operations.py`, `tests/unit/test_semantic_compose.py`, `tests/unit/test_semantic_descriptors.py`, `tests/unit/test_semantic_relations.py`, `tests/conformance/test_conformance.py`, `tests/conformance/test_regeneration.py`, `tests/docs/test_markdown_tutorials.py`

**Interfaces:**
- `atoms.REPORTS_ROOT = "__semanticReports"`: a Dictionary rule -> its latest `ValidationReport` (`kind="audit"`).
- `rules.audit(session: SemanticSession, rule: str) -> dict` (in a transaction): reads `mutable_names()` (CELL_NAMES) and every cell named `<type>#...` of the rule's type and its subtypes (CELL each), evaluates the rule on each, writes the report under `rule` (KEY unit); `version` is the version the transaction read. `rules.audit_at(snapshot, rule: str) -> dict`: the same counts over a snapshot, writing nothing. `SemanticSession.audit(rule) -> dict`, `SemanticSession.reports() -> dict[str, dict]`.
- `describe(...)["reports"] = {constraint name: report}` for the constraints that have one.
- Query answer `caveats: [{"kind": "rule", "rule": str, "level": str, "report": dict | None, "paths": [str]}]` when `where`, `aggregate`, `group_by` or `order_by` reads an attribute that an operational rule's expression reads (`dependencies`); `paths` are the slash paths in the tree (as Task 7's diagnostics) of the terms that read it; rule caveats in rule-name order, before the caveats of other kinds (Task 14 adds `kind: "skipped_unknown"`); absent when empty.
- `Constraint.examples_conforming` / `examples_violating`: `@tup` of `@map` attribute name -> canonical value; `SemanticSession.verify_model() -> list[dict]` with one `{"rule", "example", "expected": "conforming" | "violating", "got": bool}` per example that does not behave as stated (each example evaluated as a record of the rule's type, without the database).

- [ ] **Step 1: Write the failing tests** (`tests/unit/test_semantic_audits.py`):

```python
from tests.support.semantic_statements import zero_priced

def test_an_audit_counts_and_samples(db, cells):
    zero_priced(db, 25)                              # 25 products with list_price 0, plus widget and gadget
    report = db.run(lambda tr: semantic(tr).audit("acme.catalog.Product.positive_price"))
    assert (report["checked"], report["conforming"], report["exempted"]) == (27, 2, 0)
    assert len(report["violators"]) == REPORT_SAMPLE == 20

def test_a_report_is_reproducible_at_its_version(db, cells):
    zero_priced(db, 3)
    report = db.run(lambda tr: semantic(tr).audit("acme.catalog.Product.positive_price"))
    zero_priced(db, 4)
    entry = next(e for e in db.history() if e.version == report["version"])
    assert rules.audit_at(db.snapshot_at(entry), "acme.catalog.Product.positive_price") == report

def test_an_audit_conflicts_with_a_concurrent_new_entity(db, cells):
    a = db.new_transaction()
    semantic(a).audit("acme.catalog.Product.positive_price")
    zero_priced(db, 1)
    with pytest.raises(ProtoConflictError):
        a.commit()

def test_describe_shows_the_latest_report_and_its_version(db):
    report = db.run(lambda tr: semantic(tr).audit("acme.catalog.Product.positive_price"))
    assert semantic(db.new_transaction()).describe("acme.catalog.Product")["reports"]["positive_price"] == report

def test_query_caveats_name_the_rule_its_level_and_report(db, cells):
    answer = operations.query(db, {"from": ["via", ["cell", cells["company"]], "products"],
                                   "aggregate": ["sum", ["attr", "list_price"]]})
    assert answer["caveats"] == [{"kind": "rule", "rule": "acme.catalog.Product.positive_price", "level": "audited",
                                  "report": None, "paths": ["/aggregate/1"]}]

def test_verify_model_reports_an_example_that_misbehaves(examples_db):
    assert semantic(examples_db.new_transaction()).verify_model() == \
        [{"rule": "acme.catalog.Product.positive_price", "example": {"list_price": Decimal("0")}, "expected": "conforming", "got": False}]
```

- [ ] **Step 2: Run it.** `/home/gamarino/Documentos/proyectos/worktrees/protobase-semantic-spec-venv/bin/python -m pytest -q tests/unit/test_semantic_audits.py -p no:cacheprovider` -> FAIL.
- [ ] **Step 3: Implement**, with `zero_priced` in the support module; regenerate conformance; format-spec ("Reports", the two Constraint fields), handoff, D77 completed (reports about one version, never stale; caveats), concept page; un-pend chapter 10's Task-13 blocks, `--update`, `--write-scripts`.
- [ ] **Step 4: Run** `/home/gamarino/Documentos/proyectos/worktrees/protobase-semantic-spec-venv/bin/python -m pytest -q tests/unit/test_semantic_audits.py tests/unit/test_semantic_rules.py tests/unit/test_agent_operations.py tests/unit/test_semantic_compose.py tests/unit/test_semantic_descriptors.py tests/unit/test_semantic_relations.py tests/conformance/test_conformance.py tests/conformance/test_regeneration.py tests/docs/test_markdown_tutorials.py -p no:cacheprovider` -> PASS; `git status --porcelain tests/conformance/vectors` has no ` M` line.
- [ ] **Step 5: Commit.**
```
git add proto_db/semantic/rules.py proto_db/catalog/atoms.py proto_db/catalog/model.py proto_db/semantic/descriptors.py proto_db/semantic/compose.py proto_db/semantic/session.py proto_db/semantic/entities.py proto_db/agent/operations.py tests/support/semantic_statements.py tests/unit/test_semantic_audits.py tests/conformance docs/source/format-spec.rst docs/kit/semantic/protoBaseST-handoff.md docs/tutorial/semantic-model/10-rules-and-reports.md examples/tutorial/semantic/10_rules_and_reports.py docs/decisions.md docs/source/semantic-evolution.rst CHANGELOG.md
git commit -m "Rules: audits, reports reproducible at their version, query caveats and model examples (phase 4, D77)

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

### Task 14: Phase 4, opt-in `UNKNOWN` and `NO_VALUE`

**Files:**
- Create: `tests/unit/semantic_modules/acme_unknown.py`
- Modify: `tests/unit/semantic_modules/__init__.py` (`MAPPING` += `acme_unknown`), `proto_db/__init__.py` (exports `UNKNOWN`, `NO_VALUE`), `proto_db/values.py` (`UNKNOWN`, `NO_VALUE`, `canonical`), `proto_db/core/codec.py` (tags `@unknown`, `@novalue`), `proto_db/storage/format.py` (`payload_features`: a record whose state holds one uses `catalog`), `proto_db/core/dbobject.py` (declared features of a record holding one), `proto_db/catalog/atoms.py` (`Attribute.unknown_allowed`), `proto_db/catalog/model.py`, `proto_db/semantic/descriptors.py` (`Field(..., unknown_allowed=False)`), `proto_db/semantic/entities.py` (write check, read), `proto_db/semantic/expressions.py` (`is_unknown`, `has_no_value`, propagation, aggregates skip), `proto_db/agent/operations.py` (`to_json`: `{"unknown": true}` / `{"no_value": true}`; skipped counts as a caveat), conformance generator (`vectors/values/unknown.msgpack`, `novalue.msgpack`) and outputs, `docs/source/format-spec.rst` (value kinds), `docs/kit/semantic/protoBaseST-handoff.md`, `docs/tutorial/semantic-model/10-rules-and-reports.md`, `examples/tutorial/semantic/10_rules_and_reports.py`, `docs/decisions.md` (D83), `docs/source/semantic-evolution.rst`, `CHANGELOG.md`
- Test: `tests/unit/test_semantic_unknown.py` (new), `tests/unit/test_codec.py`, `tests/unit/test_format_features.py`, `tests/unit/test_semantic_expressions.py`, `tests/unit/test_semantic_relations.py`, `tests/unit/test_semantic_descriptors.py`, `tests/unit/test_dbobject_parents.py`, `tests/unit/test_values.py`, `tests/property/test_codec_roundtrip.py`, `tests/conformance/test_conformance.py`, `tests/conformance/test_regeneration.py`, `tests/docs/test_markdown_tutorials.py`

**Interfaces:**
- `proto_db.values.UNKNOWN`, `proto_db.values.NO_VALUE`: process singletons (`repr` `UNKNOWN` / `NO_VALUE`, pickled by name), equal only to themselves, distinct from `None` and `MISSING`, exported by `proto_db`.
- Codec: `{"@unknown": 0}` and `{"@novalue": 0}`; `canonical` accepts them only as the direct value of a record attribute (inside a list, tuple or map is `ProtoValidationError`).
- A record whose state holds one is written with the feature `catalog` (version 6); `payload_features` detects it from the top-level attribute values of the state map (O(attributes)); every other record keeps its version byte for byte.
- `Attribute.unknown_allowed` (bool, default false, omitted at default); `Field(..., unknown_allowed=True)`; a semantic write of either value to an attribute without it is `ProtoValidationError`; reading returns the singleton, never `None`.
- Expressions: `["is_unknown", a]`, `["has_no_value", a]`; arithmetic with `UNKNOWN` gives `UNKNOWN`, with `NO_VALUE` (and no `UNKNOWN`) gives `NO_VALUE`; a comparison with either is false; `sum`/`min`/`max`/`avg` skip both; `count` counts members; the query answer adds the caveat `{"kind": "skipped_unknown", "skipped": n, "path": <slash path of the term in the tree>}` when `n > 0`, after the rule caveats of Task 13, in path order.

- [ ] **Step 1: Write the failing tests** (`tests/unit/test_semantic_unknown.py`, module `acme_unknown` in `tests/unit/semantic_modules/acme_unknown.py`: `acme.sales.Customer` gains `tax_id = Field(str, unknown_allowed=True)` and `score = Field(int, unknown_allowed=True)`; `db_with_unknown_limits` sets `score` 3 and 4 on two customers and `UNKNOWN` on the third):

```python
def test_absent_still_reads_none_without_the_opt_in(db, cells):
    assert semantic(db.new_transaction()).get(cells["bob"]).credit_limit is not None
    assert semantic(db.new_transaction()).get(cells["bob"]).record.undeclared_name is None

def test_unknown_and_no_value_read_as_themselves(db, cells):
    db.run(lambda tr: semantic(tr).update(cells["bob"], tax_id=UNKNOWN))
    db.run(lambda tr: semantic(tr).update(cells["ann"], tax_id=NO_VALUE))
    s = semantic(db.new_transaction())
    assert s.get(cells["bob"]).tax_id is UNKNOWN and s.get(cells["ann"]).tax_id is NO_VALUE

def test_unknown_without_the_opt_in_is_refused(db, cells):
    with pytest.raises(ProtoValidationError, match="unknown_allowed"):
        db.run(lambda tr: semantic(tr).update(cells["bob"], credit_limit=UNKNOWN))

def test_a_record_without_unknown_stays_format_4(db, cells):
    assert stored_version(semantic(db.new_transaction()).get(cells["ann"]).record) == 4

def test_a_record_holding_unknown_is_version_6(db, cells):
    db.run(lambda tr: semantic(tr).update(cells["bob"], tax_id=UNKNOWN))
    assert stored_version(semantic(db.new_transaction()).get(cells["bob"]).record) == 6

def test_unknown_inside_a_container_is_refused():
    with pytest.raises(ProtoValidationError):
        canonical([UNKNOWN])

def test_a_sum_skips_unknown_and_says_how_many(db_with_unknown_limits, cells):
    answer = semantic(db_with_unknown_limits.new_transaction()).query(
        {"from": ["via", ["cell", cells["company"]], "customers"], "aggregate": ["sum", ["attr", "score"]]})
    assert answer["rows"] == [{"sum": 7}]
    assert answer["caveats"] == [{"kind": "skipped_unknown", "skipped": 1, "path": "/aggregate/1"}]

def test_is_unknown_and_has_no_value():
    assert evaluate(["is_unknown", ["const", UNKNOWN]], {}) is True
    assert evaluate(["has_no_value", ["const", UNKNOWN]], {}) is False
```

- [ ] **Step 2: Run it.** `/home/gamarino/Documentos/proyectos/worktrees/protobase-semantic-spec-venv/bin/python -m pytest -q tests/unit/test_semantic_unknown.py -p no:cacheprovider` -> FAIL.
- [ ] **Step 3: Implement**; add the two value vectors; regenerate; format-spec (value kinds table, the feature rule), handoff, D83 (Alternatives: one `None` for all, kept as the default; a per-attribute ternary everywhere, rejected by E5); un-pend chapter 10's Task-14 blocks, `--update`, `--write-scripts`.
- [ ] **Step 4: Run** `/home/gamarino/Documentos/proyectos/worktrees/protobase-semantic-spec-venv/bin/python -m pytest -q tests/unit/test_semantic_unknown.py tests/unit/test_codec.py tests/unit/test_format_features.py tests/unit/test_semantic_expressions.py tests/unit/test_semantic_relations.py tests/unit/test_semantic_descriptors.py tests/unit/test_dbobject_parents.py tests/unit/test_values.py tests/property/test_codec_roundtrip.py tests/conformance/test_conformance.py tests/conformance/test_regeneration.py tests/docs/test_markdown_tutorials.py -p no:cacheprovider` -> PASS; no ` M` under `tests/conformance/vectors`.
- [ ] **Step 5: Commit.**
```
git add proto_db/values.py proto_db/core/codec.py proto_db/storage/format.py proto_db/core/dbobject.py proto_db/catalog/atoms.py proto_db/catalog/model.py proto_db/semantic/descriptors.py proto_db/semantic/entities.py proto_db/semantic/expressions.py proto_db/agent/operations.py proto_db/__init__.py tests/unit/semantic_modules/acme_unknown.py tests/unit/semantic_modules/__init__.py tests/unit/test_semantic_unknown.py tests/conformance docs/source/format-spec.rst docs/kit/semantic/protoBaseST-handoff.md docs/tutorial/semantic-model/10-rules-and-reports.md examples/tutorial/semantic/10_rules_and_reports.py docs/decisions.md docs/source/semantic-evolution.rst CHANGELOG.md
git commit -m "Values: opt-in UNKNOWN and NO_VALUE under the feature catalog (phase 4, D83)

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

### Task 15: Phase 5, the section 7.3 verification, the Migration record and read-time conversion

**Files:**
- Create: `proto_db/semantic/migrations.py`, `tests/unit/test_semantic_migrations.py`, `tests/unit/semantic_modules/acme_qty.py`
- Modify: `tests/unit/semantic_modules/__init__.py` (`MAPPING` += `acme_qty`), `tests/support/semantic_statements.py` (adds `renamed(db, subject, new_name) -> str`: declares and accepts a `rename`, returns the accepted statement's id; Task 16 uses it), `docs/superpowers/specs/2026-11-30-semantic-model-evolution-design.md` (section 7.3 amendment, dated), `proto_db/catalog/atoms.py` (`Migration`; `Attribute.aliases`, `Attribute.retired`, `Role.aliases`, `Role.retired`, `Entity.retired`; field kind `RECORD`), `proto_db/catalog/model.py`, `proto_db/core/atom.py` (alias 38), `proto_db/storage/format.py`, `proto_db/semantic/statements.py` (kind `migration`, composition of `rename`, `change_type`, `retire`; E3 check), `proto_db/semantic/compose.py` (a module element named like a retired or aliased name is refused), `proto_db/semantic/entities.py` (conversion in `Operations.record`, `version_of` and the query's member reads; conversion before every write in `update`, `link`, `relate`; alias resolution in reads and writes), `proto_db/semantic/session.py` (`declare_migration`; `describe` adds `migrations`), conformance generator and outputs, `docs/source/format-spec.rst`, `docs/kit/semantic/protoBaseST-handoff.md`, `docs/tutorial/semantic-model/11-migrations.md`, `examples/tutorial/semantic/11_migrations.py` (generated), `docs/decisions.md` (D78, first part), `docs/source/api.rst` (`proto_db.semantic.migrations`), `CHANGELOG.md`
- Test: `tests/unit/test_semantic_migrations.py`, `tests/unit/test_semantic_relations.py`, `tests/unit/test_semantic_compose.py`, `tests/unit/test_semantic_history_verifier.py`, `tests/conformance/test_conformance.py`, `tests/conformance/test_regeneration.py`, `tests/docs/test_markdown_tutorials.py`

**Interfaces:**
- Step 1's finding and the amendment (written into spec 7.3 in this task): an entity version does not reach the version that wrote it, so applicability is decided by shape. Per op, a stored record `r` of the migration's type is in the `from` shape when:
  - `rename` (`from.name` = a, `to.name` = b): `r` holds `a`;
  - `change_type` (`from.value_type` = X, `to.value_type` = Y, X != Y): `r`'s value of the attribute has kind X;
  - `attribute_to_role`: `r` holds the attribute and not the role;
  - `relation_to_relationship`: `r` holds the old end;
  - `promote_note` (Task 19): the entity has the note (read through the reader at `r`'s version) and `r` lacks the field;
  - `retire`, `relax`, `tighten`, `reclassify`: no record conversion.
- `proto_db.catalog.Migration` (alias 38): `op` (str), `from` (ref to an Attribute, Role, Entity or Constraint record), `to` (ref, same types), `conversion` (ref to an Expression whose current element is the stored record), `state` (`declared` | `backfilling` | `complete`), `ext`; required `op`, `state`; `from`, `to` and `conversion` use the new field kind `RECORD` (a ref to a catalog record). A `migration` statement's `value` is a ref to its `Migration` record through Task 9's `VALUE_OR_RECORD`; `Statement` is not retyped.
- `migrations.MIGRATION_OPS = ("rename", "change_type", "relax", "tighten", "attribute_to_role", "relation_to_relationship", "reclassify", "retire", "promote_note")`; `migrations.MIGRATION_STATES = ("declared", "backfilling", "complete")`; `migrations.applies(migration: Mapping, record, reader: Reader) -> bool`; `migrations.convert(record, migrations: Sequence[Mapping], reader: Reader) -> DBObject` (pure; the same record when none applies; the migrations of the record's type in commit order); in both, `reader` reads at the stored record's version, so the only inputs are the stored record, the entity's stored notes at that version and the migration records; `migrations.aliases_of(model: Mapping, type_name: str) -> dict[str, str]`.
- `SemanticSession.declare_migration(op: str, subject: str, *, to: Mapping | None = None, conversion=None, reason: str | None = None) -> str` (a `proposed` statement of kind `migration`; `accept` makes it compose); `describe(...)["migrations"] = [{"id", "op", "state", "from", "to"}]`.
- Composition: `rename` renames the element and appends the old name to its `aliases`; `change_type` sets `value_type`; `retire` sets `retired` (hidden from current `describe`, `list_entities`, queries and writes, which refuse it like an undeclared name; a snapshot of an earlier version still sees it). A module, data module or statement that declares an element named like a retired or aliased name is `ProtoValidationError` (E3).
- Aliases: a read of an alias reads the new name; a write of an alias writes the new name while the migration is not `complete`, and is `ProtoValidationError` after.

- [ ] **Step 1: Write the verification test first** (it passes: it records what the code is):

```python
def test_the_writing_version_is_not_reachable_from_an_entity_version(db, cells):
    record = semantic(db.new_transaction()).get(cells["bob"]).record
    payload = record.context.storage.get_atom(record.atom_pointer)
    assert set(payload) <= {"t", "oid", "s", "p"}
    assert [f.name for f in dataclasses.fields(AtomPointer)] == ["segment", "offset"]
```

  Run `/home/gamarino/Documentos/proyectos/worktrees/protobase-semantic-spec-venv/bin/python -m pytest -q tests/unit/test_semantic_migrations.py -p no:cacheprovider -k writing_version` -> PASS. Then edit spec section 7.3: replace the "To verify before phase 5" sentence by "**Verified 2026-11-30:** the version is not reachable (the record envelope and its pointer carry none). **Amendment:** a migration applies to a stored record exactly when the record is in the migration's `from` shape (table of Task 15); every semantic write converts first, so a converted record is never in the `from` shape. The conversion is a function of the stored record, the entity's stored notes at the record's version (read by `promote_note` only) and the migration records; no per-record stamp and no format change (D78)." (This keeps the pre-flight amendment of the Purity bullet, which already names the notes.) Commit the test and the amendment alone:
```
git add tests/unit/test_semantic_migrations.py docs/superpowers/specs/2026-11-30-semantic-model-evolution-design.md
git commit -m "Spec 7.3: the writing version is not reachable; migrations apply by shape (amendment before phase 5)

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```
- [ ] **Step 2: Write the failing tests** (same file; module `acme_qty` in `tests/unit/semantic_modules/acme_qty.py` declares `acme.inv.Item` with `qty = Field(int)` and `label = Field(str)`):

```python
from tests.support.semantic_statements import accepted, renamed

def test_rename_reads_old_records_under_the_new_name(db, items):
    renamed(db, "acme.inv.Item.label", "title")
    v = semantic(db.new_transaction()).get(items[0])
    assert v.title == "first" and v.label == "first"             # the alias reads the new name

def test_an_alias_is_written_until_complete_then_refused(db, items):
    sid = renamed(db, "acme.inv.Item.label", "title")
    db.run(lambda tr: semantic(tr).update(items[0], label="again"))
    assert semantic(db.new_transaction()).get(items[0]).title == "again"
    complete(db, sid)
    with pytest.raises(ProtoValidationError, match="alias"):
        db.run(lambda tr: semantic(tr).update(items[0], label="refused"))

def test_a_renamed_name_is_never_reused(db, items):
    renamed(db, "acme.inv.Item.label", "title")
    with pytest.raises(ProtoValidationError, match="perennial"):
        accepted(db, "defined_concept", "acme.inv.Item.label", ["const", True])

def test_change_type_converts_on_read(db, items):
    changed_type(db, "acme.inv.Item.qty", "decimal", conversion=["*", ["attr", "qty"], ["const", Decimal("1.000")]])
    assert semantic(db.new_transaction()).get(items[0]).qty == Decimal("3.000")

def test_retire_hides_from_current_reads_and_history_still_sees(db, items):
    before = db.history()[0]
    retired(db, "acme.inv.Item.label")
    assert "label" not in names(semantic(db.new_transaction()).describe("acme.inv.Item"))
    assert "label" in names(semantic(db.snapshot_at(before)).describe("acme.inv.Item"))

def test_conversion_is_pure(db, items):
    changed_type(db, "acme.inv.Item.qty", "decimal", conversion=["*", ["attr", "qty"], ["const", Decimal("1.000")]])
    s = semantic(db.new_transaction())
    by_hand = migrations.convert(raw(db, items[0]), stored_migrations(db, "acme.inv.Item"), reader(s))
    assert s.get(items[0]).qty == by_hand.qty == Decimal("3.000")

def test_an_update_after_a_migration_writes_the_converted_shape(db, items):
    renamed(db, "acme.inv.Item.label", "title")
    db.run(lambda tr: semantic(tr).update(items[0], qty=4))
    record = semantic(db.new_transaction()).get(items[0]).record
    assert record.has_defined_attr("title") and not record.has_defined_attr("label")

def test_conversion_is_idempotent(db, items):
    renamed(db, "acme.inv.Item.label", "title")
    s = semantic(db.new_transaction())
    once = migrations.convert(raw(db, items[0]), s._migrations("acme.inv.Item"), reader(s))
    assert migrations.convert(once, s._migrations("acme.inv.Item"), reader(s)) is once
```

  (`raw(db, cell)` is the stored record with no conversion; `stored_migrations(db, type_name)` reads the in-force `Migration` records straight from `__semanticStatements`, not through the session, so `test_conversion_is_pure` compares the session's read with `convert` over the stored inputs only.)

- [ ] **Step 3: Run it.** `/home/gamarino/Documentos/proyectos/worktrees/protobase-semantic-spec-venv/bin/python -m pytest -q tests/unit/test_semantic_migrations.py -p no:cacheprovider` -> FAIL.
- [ ] **Step 4: Implement** the record (alias 38), the module, the composition, aliases, retire, E3 check and conversion on read and before write, and `renamed` in the support module; regenerate conformance; format-spec ("Migrations"), handoff, D78 (Decision: declared migrations, pure read-time conversion by shape, perennial names; Alternatives: per-record catalog stamp, rejected as a format change the shape rule makes unnecessary; rewrite at declaration, rejected); un-pend chapter 11's Task-15 blocks, `--update`, `--write-scripts`.
- [ ] **Step 5: Run** `/home/gamarino/Documentos/proyectos/worktrees/protobase-semantic-spec-venv/bin/python -m pytest -q tests/unit/test_semantic_migrations.py tests/unit/test_semantic_relations.py tests/unit/test_semantic_compose.py tests/unit/test_semantic_history_verifier.py tests/conformance/test_conformance.py tests/conformance/test_regeneration.py tests/docs/test_markdown_tutorials.py -p no:cacheprovider` -> PASS; no ` M` under `tests/conformance/vectors`.
- [ ] **Step 6: Commit.**
```
git add proto_db/semantic/migrations.py proto_db/catalog/atoms.py proto_db/catalog/model.py proto_db/core/atom.py proto_db/storage/format.py proto_db/semantic/statements.py proto_db/semantic/compose.py proto_db/semantic/entities.py proto_db/semantic/session.py tests/support/semantic_statements.py tests/unit/semantic_modules/acme_qty.py tests/unit/semantic_modules/__init__.py tests/unit/test_semantic_migrations.py tests/conformance docs/source/format-spec.rst docs/kit/semantic/protoBaseST-handoff.md docs/tutorial/semantic-model/11-migrations.md examples/tutorial/semantic/11_migrations.py docs/decisions.md docs/source/api.rst CHANGELOG.md
git commit -m "Migrations: the Migration record (alias 38), aliases, retire and read-time conversion by shape (phase 5, D78)

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

### Task 16: Phase 5, backfill, dry run and the structural operations

**Files:**
- Modify: `proto_db/semantic/migrations.py` (`backfill`, `dry_run`, `attribute_to_role`, `relation_to_relationship`, `relax`, `reclassify`), `proto_db/semantic/session.py` (`reclassify`), `proto_db/semantic/statements.py` (composition of `relax`, `attribute_to_role`, `relation_to_relationship`), `proto_db/semantic/entities.py` (transient relationship atoms on read), `docs/tutorial/semantic-model/11-migrations.md`, `examples/tutorial/semantic/11_migrations.py`, `docs/decisions.md` (D78 continued), `CHANGELOG.md`
- Create: `tests/property/test_semantic_migration_property.py`, `tests/unit/test_semantic_backfill.py`
- Test: both new files, `tests/unit/test_semantic_migrations.py`, `tests/unit/test_semantic_relations.py`, `tests/unit/test_agent_operations.py`, `tests/docs/test_markdown_tutorials.py`

**Interfaces:**
- `migrations.backfill(db, statement_id: str, *, attribution: Mapping[str, str], batch: int = 100, on_batch: Callable[[int], None] | None = None, _before_commit: Callable[[], None] | None = None) -> dict`: `{"converted": int, "remaining": int, "state": str}`; `attribution` is passed to every `db.run` of the backfill (the state changes replace an accepted statement, so `accept_policy` evaluates them, spec 4.8, 7.4); `_before_commit` is test-only: called in each batch's transaction just before it commits; each batch is one `db.run` that reads (CELL) and rewrites up to `batch` entities still in the `from` shape, in cell-name order; the first batch replaces the migration statement with state `backfilling`; when none remains, a final `db.run` replaces it with state `complete`; restartable at any point (it recomputes what remains); `on_batch` is called after each committed batch (tests interrupt through it).
- `migrations.dry_run(db, statement_id: str, *, as_of=None, sample: int = 20) -> dict`: `{"version": int, "converted": int, "failures": [{"cell", "error"}], "sample": [{"cell", "before", "after"}]}` over a snapshot; writes nothing; accepts a `proposed` migration.
- `attribute_to_role`: `conversion` evaluates to a cell name or a handle of the role's target; `relation_to_relationship`: `to` is a Relationship type and its role names, `conversion` a map field -> expression over the old member; on read the old end's members appear as transient relationship atoms (identity-less, never stored until backfill).
- `relax`: `to` is the element with a looser structural field (`required` false, a wider cardinality, `enforced` false with a `level`); no conversion.
- `SemanticSession.reclassify(handle, type_name: str) -> None`: writes the entity's record as `type_name`, keeping cell and links; allowed only when `type_name` is the cell prefix type or one of its subtypes (else `ProtoValidationError` naming R260), and refused into a type `disjoint_with` the current one (Task 20 adds the check).

- [ ] **Step 1: Write the failing tests**:

```python
# tests/property/test_semantic_migration_property.py
from tests.support.semantic_statements import ann

@given(st.lists(st.tuples(st.integers(-10**6, 10**6), st.text(max_size=8)), min_size=1, max_size=30),
       st.lists(st.integers(0, 29), max_size=10))
@settings(max_examples=60, deadline=None)
def test_read_time_conversion_equals_backfill(rows, updated):
    db, items = fresh_items(rows)
    renamed_and_changed(db)                         # rename label->title, change_type qty int->decimal
    for i in updated:
        if i < len(items):
            db.run(lambda tr, h=items[i]: semantic(tr).update(h, title="u"))
    read = [values_of(semantic(db.new_transaction()).get(h)) for h in items]
    migrations.backfill(db, last_migration(db), attribution=ann, batch=7)
    assert [values_of(semantic(db.new_transaction()).get(h)) for h in items] == read

# tests/unit/test_semantic_backfill.py
from tests.support.semantic_statements import ann, renamed

def test_an_interrupted_backfill_resumes_and_converges(db, many_items):
    sid = renamed(db, "acme.inv.Item.label", "title")
    with pytest.raises(Interrupted):
        migrations.backfill(db, sid, attribution=ann, batch=5, on_batch=interrupt_after(1))
    assert migrations.backfill(db, sid, attribution=ann, batch=5) == {"converted": 15, "remaining": 0, "state": "complete"}

def test_a_backfill_on_behalf_of_someone_is_refused(db, many_items):
    sid = renamed(db, "acme.inv.Item.label", "title")
    with pytest.raises(ProtoValidationError, match="acceptance policy"):
        migrations.backfill(db, sid, attribution={"agent": "bot", "on_behalf_of": "ann"}, batch=5)

def test_a_backfill_batch_conflicts_with_a_concurrent_change_and_retries(db, many_items):
    sid = renamed(db, "acme.inv.Item.label", "title")
    result = migrations.backfill(db, sid, attribution=ann, batch=20, _before_commit=concurrent_update(db, many_items[0]))
    assert result["remaining"] == 0 and semantic(db.new_transaction()).get(many_items[0]).title == "concurrent"

def test_a_dry_run_writes_nothing(db, items):
    sid = db.run(lambda tr: semantic(tr).declare_migration("rename", "acme.inv.Item.label", to={"name": "title"}))
    version = db.history()[0].version
    report = migrations.dry_run(db, sid)
    assert report["converted"] == 2 and report["failures"] == [] and db.history()[0].version == version

def test_attribute_to_role_links_the_target(db, items_with_owner_names):
    item, owner_cell = items_with_owner_names[0]
    role_migrated(db, "acme.inv.Item.owner_name", to={"name": "owner", "target": "acme.sales.Customer"},
                  conversion=["attr", "owner_name"])
    assert semantic(db.new_transaction()).get(item).owner.name == owner_cell

def test_relation_to_relationship_reads_transient_atoms(db, cells):
    before = old_end_targets(db, cells["bob"])
    relationship_migrated(db)                       # the old end becomes a Relationship with field `since`
    atoms = relationship_atoms(db, cells["bob"])
    assert sorted(a["target"] for a in atoms) == sorted(before) and {a["since"] for a in atoms} == {"2026-11-30"}
    assert stored_relationship_atoms(db) == 0       # transient until backfill

def test_reclassify_keeps_identity_and_links(erp_db, erp_cells):
    links = linked_cells(erp_db, erp_cells["company"])
    erp_db.run(lambda tr: semantic(tr).reclassify(erp_cells["company"], "erp.KeyAccount"))
    v = semantic(erp_db.new_transaction()).get(erp_cells["company"])
    assert type_name_of(v.record) == "erp.KeyAccount" and linked_cells(erp_db, erp_cells["company"]) == links
def test_reclassify_above_the_cell_type_is_refused(erp_db, erp_cells):
    with pytest.raises(ProtoValidationError, match="R260"):
        erp_db.run(lambda tr: semantic(tr).reclassify(erp_cells["key_account"], "erp.Party"))
```

  (`_before_commit` is the test-only keyword of the `backfill` interface; `role_migrated`, `relationship_migrated` (declare, then accept with `ann`), `old_end_targets`, `relationship_atoms` (the members read through the new role, as dicts), `stored_relationship_atoms`, `linked_cells` and `type_name_of` are helpers of the test file; `items_with_owner_names` yields `(item cell, customer cell name held in owner_name)` pairs; `erp_db`/`erp_cells` come from `tests/unit/conftest.py` (Task 3), a fresh database per test.)

- [ ] **Step 2: Run it.** `/home/gamarino/Documentos/proyectos/worktrees/protobase-semantic-spec-venv/bin/python -m pytest -q tests/property/test_semantic_migration_property.py tests/unit/test_semantic_backfill.py -p no:cacheprovider` -> FAIL.
- [ ] **Step 3: Implement**; D78 continued (backfill resumable and idempotent; reclassification as a change of parent restricted to the cell type's subtypes); un-pend chapter 11's Task-16 blocks, `--update`, `--write-scripts`.
- [ ] **Step 4: Run** `/home/gamarino/Documentos/proyectos/worktrees/protobase-semantic-spec-venv/bin/python -m pytest -q tests/property/test_semantic_migration_property.py tests/unit/test_semantic_backfill.py tests/unit/test_semantic_migrations.py tests/unit/test_semantic_relations.py tests/unit/test_agent_operations.py tests/docs/test_markdown_tutorials.py -p no:cacheprovider` -> PASS.
- [ ] **Step 5: Commit.**
```
git add proto_db/semantic/migrations.py proto_db/semantic/session.py proto_db/semantic/statements.py proto_db/semantic/entities.py tests/property/test_semantic_migration_property.py tests/unit/test_semantic_backfill.py docs/tutorial/semantic-model/11-migrations.md examples/tutorial/semantic/11_migrations.py docs/decisions.md CHANGELOG.md
git commit -m "Migrations: resumable backfill, dry run, relation and role conversions, reclassification (phase 5, D78)

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

### Task 17: Phase 5, promotion of an operational rule (`tighten`)

**Files:**
- Modify: `proto_db/semantic/migrations.py` (`promote`), `proto_db/semantic/session.py` (`promote`), `proto_db/semantic/statements.py` (composition of `tighten`: `enforced` true, `level` removed; `required` true for a field), `docs/tutorial/semantic-model/11-migrations.md`, `examples/tutorial/semantic/11_migrations.py`, `docs/decisions.md` (D77 and D78 completed: promotion), `docs/source/semantic-evolution.rst`, `CHANGELOG.md`
- Create: `tests/unit/test_semantic_promotion.py`, `tests/concurrency/test_semantic_promotion_concurrency.py`
- Test: both new files, `tests/unit/test_semantic_audits.py`, `tests/unit/test_semantic_rules.py`, `tests/unit/test_no_user_code_under_lock.py`, `tests/docs/test_markdown_tutorials.py`

**Interfaces:**
- `SemanticSession.promote(rule: str, *, reason: str) -> str` (= `migrations.promote(session, rule, reason=reason)`): in the calling transaction, runs `rules.audit` (CELL_NAMES and every cell of the type), refuses with `ProtoValidationError` naming the number of violators and of in-force exceptions when either is non-zero, else writes a `proposed` `migration` statement (op `tighten`, `from` the operational constraint, `to` the same with `enforced` true) and its acceptance (`supersedes` the proposal, subject to `accept_policy`) in the same commit, at sequences n and n+1, as `test_two_statements_in_one_commit_compose_by_sequence` exercises (spec 4.8: an acceptance always supersedes a proposal); the audit report is written in the same commit.
- The same for a field: `promote("Type.attr", ...)` tightens `required` after checking that every entity holds the attribute.

- [ ] **Step 1: Write the failing tests**:

```python
# tests/unit/test_semantic_promotion.py (db with acme_rules)
from tests.support.semantic_statements import accepted, ann, spy_on_evaluation, zero_priced

def test_promotion_is_refused_while_a_violation_exists(db, cells):
    zero_priced(db, 1)
    with pytest.raises(ProtoValidationError, match="1 violator"):
        db.run(lambda tr: semantic(tr).promote("acme.catalog.Product.positive_price", reason="clean"), attribution=ann)

def test_promotion_is_refused_while_an_exception_is_in_force(db, cells):
    accepted(db, "rule_exception", "acme.catalog.Product.positive_price", (cells["widget"].name, "legacy"))
    with pytest.raises(ProtoValidationError, match="1 exception"):
        db.run(lambda tr: semantic(tr).promote("acme.catalog.Product.positive_price", reason="clean"), attribution=ann)

def test_after_promotion_the_rule_refuses_commits(db, cells):
    db.run(lambda tr: semantic(tr).promote("acme.catalog.Product.positive_price", reason="clean"), attribution=ann)
    with pytest.raises(ProtoConstraintError):
        db.run(lambda tr: semantic(tr).update(cells["widget"], list_price=Decimal("0")))

def test_promotion_writes_a_proposal_and_its_acceptance(db):
    db.run(lambda tr: semantic(tr).promote("acme.catalog.Product.positive_price", reason="clean"), attribution=ann)
    [p, a] = sorted(semantic(db.new_transaction()).statements(kind="migration"), key=lambda st: st["sequence"])
    assert (p["status"], a["status"], a["supersedes"], a["transaction"]) == ("proposed", "accepted", p["id"], p["transaction"])

def test_promotion_audit_runs_outside_the_root_lock(db, monkeypatch):
    seen = spy_on_evaluation(monkeypatch)
    db.run(lambda tr: semantic(tr).promote("acme.catalog.Product.positive_price", reason="clean"), attribution=ann)
    assert seen and not any(seen)

# tests/concurrency/test_semantic_promotion_concurrency.py
from tests.support.semantic_statements import ann

def test_promotion_conflicts_with_a_concurrent_violating_write(db, cells):
    a = db.new_transaction(attribution=ann)
    semantic(a).promote("acme.catalog.Product.positive_price", reason="clean")
    db.run(lambda tr: semantic(tr).update(cells["gadget"], list_price=Decimal("0")))
    with pytest.raises(ProtoConflictError):
        a.commit()
    with pytest.raises(ProtoValidationError, match="1 violator"):
        db.run(lambda tr: semantic(tr).promote("acme.catalog.Product.positive_price", reason="clean"), attribution=ann)
```

- [ ] **Step 2: Run it.** `/home/gamarino/Documentos/proyectos/worktrees/protobase-semantic-spec-venv/bin/python -m pytest -q tests/unit/test_semantic_promotion.py tests/concurrency/test_semantic_promotion_concurrency.py -p no:cacheprovider` -> FAIL.
- [ ] **Step 3: Implement**; complete D77 (promotion as a migration of kind `tighten`) and D78; un-pend chapter 11's Task-17 blocks, `--update`, `--write-scripts`.
- [ ] **Step 4: Run** `/home/gamarino/Documentos/proyectos/worktrees/protobase-semantic-spec-venv/bin/python -m pytest -q tests/unit/test_semantic_promotion.py tests/concurrency/test_semantic_promotion_concurrency.py tests/unit/test_semantic_audits.py tests/unit/test_semantic_rules.py tests/unit/test_no_user_code_under_lock.py tests/docs/test_markdown_tutorials.py -p no:cacheprovider` -> PASS.
- [ ] **Step 5: Commit.**
```
git add proto_db/semantic/migrations.py proto_db/semantic/session.py proto_db/semantic/statements.py tests/unit/test_semantic_promotion.py tests/concurrency/test_semantic_promotion_concurrency.py docs/tutorial/semantic-model/11-migrations.md examples/tutorial/semantic/11_migrations.py docs/decisions.md docs/source/semantic-evolution.rst CHANGELOG.md
git commit -m "Rules: promotion to structural as a tighten migration, audited in the accepting transaction (phases 4-5, D77, D78)

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

### Task 18: Phase 6, data modules

**Files:**
- Modify: `proto_db/semantic/statements.py` (kind `data_extension`: an `Extension` record whose elements are Attribute (`field`, `computed`), Role and Constraint records; an Intent element is `ProtoValidationError`; layer 2 of the composition order), `proto_db/semantic/session.py` (`extend`), `proto_db/semantic/store.py` (the code layer excludes layer 2), `tests/support/semantic_statements.py` (adds `accepted_extension(db, type_name, *, elements, attribution=ann) -> str`; Task 19 uses it), `docs/tutorial/semantic-model/12-data-modules-and-notes.md`, `examples/tutorial/semantic/12_data_modules_and_notes.py` (generated), `docs/source/semantic-evolution.rst` ("Data modules and notes": `Status: partly implemented (decision D76); completed in Task 19.`), `CHANGELOG.md`
- Create: `tests/unit/test_semantic_data_modules.py`
- Test: `tests/unit/test_semantic_data_modules.py`, `tests/unit/test_semantic_statements.py`, `tests/unit/test_semantic_catalog_store.py`, `tests/docs/test_markdown_tutorials.py`

**Interfaces:**
- `SemanticSession.extend(type_name: str, *, elements: Sequence[Mapping], entity: Mapping | None = None, module: str = "data") -> str`: a `proposed` `data_extension` statement whose value is a ref to an `Extension` record (Task 9's `VALUE_OR_RECORD`; `Statement` is not retyped) (`module` = `"data:" + module`, `extends` = `type_name`); elements in the neutral model's item form; a structural change of an existing element is refused as for a code module (MVP spec section 5) unless a `migration` says so.
- Composition order (spec 4.3): code modules, then accepted `data_extension` statements in commit order, then the other statements; the element's `provenance` lists `data:<module>` then statement ids.
- A data-declared field is written and read through the session like a code field; a data-declared computed attribute is evaluated from its expression (Task 10's catalog-only path).

- [ ] **Step 1: Write the failing tests**:

```python
from tests.support.semantic_statements import accepted, accepted_extension

def test_a_data_module_adds_a_field_and_a_computed(db, cells):
    accepted_extension(db, "acme.sales.Customer", elements=[
        {"name": "segment", "kind": "field", "value_type": "str", "meaning": "The sales segment"},
        {"name": "headroom", "kind": "computed", "value_type": "decimal",
         "expression": {"ast": ["-", ["attr", "credit_limit"], ["attr", "committed"]]}}])
    db.run(lambda tr: semantic(tr).update(cells["ann"], segment="retail"))
    v = semantic(db.new_transaction()).get(cells["ann"])
    assert (v.segment, v.headroom) == ("retail", Decimal("30"))

def test_a_data_module_cannot_change_a_structural_field(db):
    with pytest.raises(ProtoValidationError, match="value_type"):
        accepted_extension(db, "acme.sales.Customer", elements=[{"name": "credit_limit", "kind": "field", "value_type": "int"}])

def test_a_data_module_declares_no_behaviour(db):
    with pytest.raises(ProtoValidationError, match="intent"):
        accepted_extension(db, "acme.sales.Order", elements=[{"name": "ship", "meaning": "Ship it"}])

def test_data_extensions_compose_before_other_statements(db):
    segment = {"name": "segment", "kind": "field", "value_type": "str"}
    accepted_extension(db, "acme.sales.Customer", elements=[{**segment, "meaning": "first extension"}])
    accepted(db, "definition", "acme.sales.Customer.segment", {"en": "statement"})
    accepted_extension(db, "acme.sales.Customer", elements=[{**segment, "meaning": "later extension"}])   # layer 2 still
    assert element(semantic(db.new_transaction()).describe("acme.sales.Customer"), "segment")["meaning"] == "statement"

def test_a_database_extended_by_data_loads_with_the_code_modules_only(tmp_path):
    path = build_file_db_with_data_extension(tmp_path)         # FileStorage, acme_sales + one data_extension
    out = run_python(["-c", OPEN_AND_WRITE_SEGMENT, str(path)])  # fresh interpreter, MAPPING only
    assert out.returncode == 0 and out.stdout.strip() == "retail"
```

  (`OPEN_AND_WRITE_SEGMENT` is a module-level script string: open the space with `tests.unit.semantic_modules.MAPPING`, create a customer with `segment="retail"` in a transaction, commit, read it back and print it.)

- [ ] **Step 2: Run it.** `/home/gamarino/Documentos/proyectos/worktrees/protobase-semantic-spec-venv/bin/python -m pytest -q tests/unit/test_semantic_data_modules.py -p no:cacheprovider` -> FAIL.
- [ ] **Step 3: Implement**, with `accepted_extension` in the support module; un-pend chapter 12's Task-18 blocks, `--update`, `--write-scripts`; concept page (partly implemented); CHANGELOG.
- [ ] **Step 4: Run** `/home/gamarino/Documentos/proyectos/worktrees/protobase-semantic-spec-venv/bin/python -m pytest -q tests/unit/test_semantic_data_modules.py tests/unit/test_semantic_statements.py tests/unit/test_semantic_catalog_store.py tests/docs/test_markdown_tutorials.py -p no:cacheprovider` -> PASS.
- [ ] **Step 5: Commit.**
```
git add proto_db/semantic/statements.py proto_db/semantic/session.py proto_db/semantic/store.py tests/support/semantic_statements.py tests/unit/test_semantic_data_modules.py docs/tutorial/semantic-model/12-data-modules-and-notes.md examples/tutorial/semantic/12_data_modules_and_notes.py docs/source/semantic-evolution.rst CHANGELOG.md
git commit -m "Data modules: declarative extensions as statements, loaded without code (phase 6, D76)

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

### Task 19: Phase 6, notes and their promotion

**Files:**
- Create: `proto_db/semantic/notes.py`, `tests/unit/test_semantic_notes.py`
- Modify: `proto_db/catalog/atoms.py` (`NOTES_ROOT = "__semanticNotes"`, `notes_root`), `proto_db/semantic/entities.py` (`Version.note`, `Version.notes`), `proto_db/semantic/session.py` (`note`, `notes`, `notes_usage`), `proto_db/semantic/migrations.py` (`promote_note` conversion and its shape rule), `docs/source/format-spec.rst` (the root), `docs/kit/semantic/protoBaseST-handoff.md`, `docs/tutorial/semantic-model/12-data-modules-and-notes.md`, `examples/tutorial/semantic/12_data_modules_and_notes.py`, `docs/decisions.md` (D82), `docs/source/api.rst` (`proto_db.semantic.notes`), `docs/source/semantic-evolution.rst` ("Data modules and notes": `Status: implemented (decisions D76, D82).`), `CHANGELOG.md`
- Test: `tests/unit/test_semantic_notes.py`, `tests/unit/test_semantic_relations.py`, `tests/unit/test_semantic_migrations.py`, `tests/unit/test_catalog_atoms.py`, `tests/docs/test_markdown_tutorials.py`

**Interfaces:**
- Root `__semanticNotes`: a Dictionary from entity cell name to a Dictionary from note name to canonical value; the unit of a note write is the entity's KEY.
- `SemanticSession.note(handle, name: str, value) -> None`; `SemanticSession.notes(handle) -> dict`; `Version.note(name: str, value) -> None` and `Version.notes() -> dict` delegate to them (`version["note"]` still reads an attribute named `note`); a note name declared by the type is `ProtoValidationError` ("write the field").
- `SemanticSession.notes_usage(type_name: str | None = None) -> dict[str, dict[str, int]]`: type name -> note name -> number of entities carrying it.
- `promote_note`: `to` is a field of the type; conversion reads the note (`["attr", "@note", name]` is not used: the migration's `conversion` evaluates over a record view where the note is visible under its name); applies when the entity has the note and its record lacks the field, both read through the reader at the record's version (Task 15's `applies(migration, record, reader)`; spec 7.3 as amended names the stored notes as an input); backfill writes the field and leaves the note (notes are history too).

- [ ] **Step 1: Write the failing tests**:

```python
from tests.support.semantic_statements import accepted_extension

def test_a_plain_write_of_an_undeclared_name_is_still_refused(db, cells):
    with pytest.raises(ProtoValidationError):
        db.run(lambda tr: semantic(tr).update(cells["bob"], favourite_colour="blue"))

def test_a_note_is_read_through_notes_and_its_name_reads_none(db, cells):
    db.run(lambda tr: semantic(tr).get(cells["bob"]).note("favourite_colour", "blue"))
    v = semantic(db.new_transaction()).get(cells["bob"])
    assert v.notes() == {"favourite_colour": "blue"} and v.favourite_colour is None

def test_notes_never_touch_the_record_or_ext(db, cells):
    before = semantic(db.new_transaction()).get(cells["bob"]).record.atom_pointer
    db.run(lambda tr: semantic(tr).note(cells["bob"], "favourite_colour", "blue"))
    assert semantic(db.new_transaction()).get(cells["bob"]).record.atom_pointer == before

def test_notes_usage_counts_by_type_and_name(db, cells):
    for who in ("bob", "ann"):
        db.run(lambda tr, h=cells[who]: semantic(tr).note(h, "favourite_colour", "blue"))
    assert semantic(db.new_transaction()).notes_usage() == {"acme.sales.Customer": {"favourite_colour": 2}}

def test_notes_on_two_entities_do_not_conflict(db, cells):
    a = db.new_transaction()
    semantic(a).note(cells["bob"], "x", 1)
    db.run(lambda tr: semantic(tr).note(cells["ann"], "x", 2))
    a.commit()

def test_a_note_is_promoted_to_a_field_by_a_migration(db, cells):
    db.run(lambda tr: semantic(tr).note(cells["bob"], "segment", "retail"))
    accepted_extension(db, "acme.sales.Customer", elements=[{"name": "segment", "kind": "field", "value_type": "str"}])
    promoted_note(db, "acme.sales.Customer", "segment")
    assert semantic(db.new_transaction()).get(cells["bob"]).segment == "retail"
```

- [ ] **Step 2: Run it.** `/home/gamarino/Documentos/proyectos/worktrees/protobase-semantic-spec-venv/bin/python -m pytest -q tests/unit/test_semantic_notes.py -p no:cacheprovider` -> FAIL.
- [ ] **Step 3: Implement**; format-spec (the root), handoff, concept page status, D82 (Alternatives: `ext`, rejected as never interpreted; undeclared own attributes, rejected because plain writes refuse them and reads would stop being `None`); un-pend chapter 12's Task-19 blocks, `--update`, `--write-scripts`.
- [ ] **Step 4: Run** `/home/gamarino/Documentos/proyectos/worktrees/protobase-semantic-spec-venv/bin/python -m pytest -q tests/unit/test_semantic_notes.py tests/unit/test_semantic_relations.py tests/unit/test_semantic_migrations.py tests/unit/test_catalog_atoms.py tests/docs/test_markdown_tutorials.py -p no:cacheprovider` -> PASS.
- [ ] **Step 5: Commit.**
```
git add proto_db/semantic/notes.py proto_db/catalog/atoms.py proto_db/semantic/entities.py proto_db/semantic/session.py proto_db/semantic/migrations.py tests/unit/test_semantic_notes.py docs/source/format-spec.rst docs/kit/semantic/protoBaseST-handoff.md docs/tutorial/semantic-model/12-data-modules-and-notes.md examples/tutorial/semantic/12_data_modules_and_notes.py docs/decisions.md docs/source/api.rst docs/source/semantic-evolution.rst CHANGELOG.md
git commit -m "Notes: a separate namespace, a usage report and promotion as a migration (phase 6, D82)

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

### Task 20: Phase 7, multiplicity bounds, named enumerations, abstract types and generalization

**Files:**
- Modify: `proto_db/catalog/atoms.py` (`Enumeration` alias 39; `SemanticCatalog.enumerations`; `Attribute.enumeration`; `Entity`/`Relationship` `abstract`, `disjoint_with`, `complete`), `proto_db/catalog/model.py` (cardinality `n..m`), `proto_db/core/atom.py` (alias 39), `proto_db/storage/format.py`, `proto_db/core/dbobject.py` (`SEMANTIC_DUNDERS` += `__abstract__`, `__disjoint_with__`, `__complete__`), `proto_db/semantic/descriptors.py` (`Enum(*values, name=None, enforced=False)`; `Relation(..., cardinality="many-to-2..5")` forms), `proto_db/semantic/compose.py`, `proto_db/semantic/constraints.py` (bounds at commit; enforced enumeration on write), `proto_db/semantic/entities.py` (create of an abstract or complete supertype refused), `proto_db/semantic/migrations.py` (`reclassify` into a disjoint type refused), `proto_db/semantic/verbalize.py` (`from n to m`), `examples/tutorial/erp_sales.py` (no new type: Task 3 declared them all; this task adds only the new declarations: `erp.Party` abstract and complete, `erp.Company`/`erp.Individual` disjoint, `erp.KeyAccount`/`erp.Distributor` disjoint; `erp.OrderState` enforced enumeration; `erp.SalesOrder.lines` `1..*` (Task 3's build already creates each order's lines in the order's commit); `erp.Delivery.packages` `1..20`), conformance generator and outputs, `docs/source/format-spec.rst`, `docs/kit/semantic/protoBaseST-handoff.md`, `docs/tutorial/semantic-model/13-richer-models.md`, `examples/tutorial/semantic/13_richer_models.py` (generated), `CHANGELOG.md`
- Create: `tests/unit/test_semantic_uml.py`
- Test: `tests/unit/test_semantic_uml.py`, `tests/unit/test_semantic_compose.py`, `tests/unit/test_semantic_constraints.py`, `tests/unit/test_semantic_descriptors.py`, `tests/unit/test_semantic_relations.py`, `tests/unit/test_semantic_erp_experiment.py`, `tests/conformance/test_conformance.py`, `tests/conformance/test_regeneration.py`, `tests/docs/test_markdown_tutorials.py`

**Interfaces:**
- Cardinality ends: `one`, `many`, `0..1`, `1..*` (unchanged) and `n..m` with `0 <= n <= m` integers or `n..*` with `n >= 2`; a pair form joins two ends with `-to-`; checked at commit like `one` and `1..*` (a count outside the bounds is `ProtoConstraintError` naming the role and the bounds).
- `proto_db.catalog.Enumeration` (alias 39): `name`, `values` (`@tup` of str), `enforced` (bool, default false), `meaning`, `provenance`, `ext`; required `name`, `values`. `SemanticCatalog.enumerations` (Dictionary name -> Enumeration, written only when one exists); `Attribute.enumeration` (str) names it and `values` keeps the copy (MVP readers keep working). An enforced enumeration refuses a write of an undeclared value (structural); a non-enforced one is an operational rule of level `described`.
- `Entity.abstract` (bool), `Entity.disjoint_with` (`@tup` of type names, symmetric after composition), `Entity.complete` (bool: every instance is an instance of a subtype); creating an entity of an abstract or complete type is `ProtoValidationError`; reclassification into a type disjoint with the current one is `ProtoValidationError`.

- [ ] **Step 1: Write the failing tests** (`tests/unit/test_semantic_uml.py`, over the ERP; `erp_db`/`erp_cells` are the function-scoped fixtures of `tests/unit/conftest.py`, Task 3):

```python
def test_bounds_are_checked_at_commit(erp_db, erp_cells):
    with pytest.raises(ProtoConstraintError, match="1..20"):
        erp_db.run(lambda tr: delivery_with_packages(tr, erp_cells, 21))

def test_the_four_cardinalities_stay_valid(acme_db):
    assert {e.get("cardinality") for e in semantic(acme_db.new_transaction()).describe("acme.sales.Order")["attributes"]} >= {"one", "many"}

def test_an_enforced_enumeration_refuses_an_undeclared_value(erp_db, erp_cells):
    with pytest.raises(ProtoValidationError, match="erp.OrderState"):
        erp_db.run(lambda tr: semantic(tr).update(erp_cells["order"], state="Z"))

def test_an_abstract_type_has_no_direct_instances(erp_db):
    with pytest.raises(ProtoValidationError, match="abstract"):
        erp_db.run(lambda tr: semantic(tr).create("erp.Party", name="x"))

def test_disjoint_types_refuse_reclassification_between_them(erp_db, erp_cells):
    # two disjoint subtypes of the cell's own type, so Task 16's R260 rule allows the move and disjointness refuses it
    with pytest.raises(ProtoValidationError, match="disjoint"):
        erp_db.run(lambda tr: semantic(tr).reclassify(erp_cells["key_account"], "erp.Distributor"))

def test_bounds_are_verbalized(erp_db):
    assert "Each Delivery has from 1 to 20 packages: a Package." in \
        operations.describe(erp_db, "erp.Delivery")["verbalization"]
```

- [ ] **Step 2: Run it.** `/home/gamarino/Documentos/proyectos/worktrees/protobase-semantic-spec-venv/bin/python -m pytest -q tests/unit/test_semantic_uml.py -p no:cacheprovider` -> FAIL.
- [ ] **Step 3: Implement**; regenerate conformance; format-spec, handoff; un-pend chapter 13's Task-20 blocks, `--update`, `--write-scripts`.
- [ ] **Step 4: Run** `/home/gamarino/Documentos/proyectos/worktrees/protobase-semantic-spec-venv/bin/python -m pytest -q tests/unit/test_semantic_uml.py tests/unit/test_semantic_compose.py tests/unit/test_semantic_constraints.py tests/unit/test_semantic_descriptors.py tests/unit/test_semantic_relations.py tests/unit/test_semantic_erp_experiment.py tests/conformance/test_conformance.py tests/conformance/test_regeneration.py tests/docs/test_markdown_tutorials.py -p no:cacheprovider` -> PASS; no ` M` under `tests/conformance/vectors`.
- [ ] **Step 5: Commit.**
```
git add proto_db/catalog/atoms.py proto_db/catalog/model.py proto_db/core/atom.py proto_db/storage/format.py proto_db/core/dbobject.py proto_db/semantic/descriptors.py proto_db/semantic/compose.py proto_db/semantic/constraints.py proto_db/semantic/entities.py proto_db/semantic/migrations.py proto_db/semantic/verbalize.py examples/tutorial/erp_sales.py tests/unit/test_semantic_uml.py tests/conformance docs/source/format-spec.rst docs/kit/semantic/protoBaseST-handoff.md docs/tutorial/semantic-model/13-richer-models.md examples/tutorial/semantic/13_richer_models.py CHANGELOG.md
git commit -m "Model: multiplicity bounds, named enumerations (alias 39), abstract and disjoint/complete types (phase 7, D84)

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

### Task 21: Phase 7, relationship keys and lifecycles

**Files:**
- Modify: `proto_db/catalog/atoms.py` (`Attribute.transitions`), `proto_db/catalog/model.py`, `proto_db/semantic/descriptors.py` (`Field(..., transitions=None)`), `proto_db/semantic/constraints.py` (relationship key at commit; transitions on update), `proto_db/semantic/compose.py`, `proto_db/semantic/verbalize.py` (a lifecycle sentence), `examples/tutorial/erp_sales.py` (`erp.OrderLine.__key__ = ("order", "product")`; `erp.SalesOrder.state` transitions `{"A": ["H", "X", "C"], "H": ["A", "X"]}`), conformance generator and outputs, `docs/source/format-spec.rst`, `docs/kit/semantic/protoBaseST-handoff.md`, `docs/tutorial/semantic-model/13-richer-models.md`, `examples/tutorial/semantic/13_richer_models.py`, `docs/decisions.md` (D84, with the deferred list of spec section 11), `docs/source/semantic-evolution.rst`, `tests/concurrency/conftest.py` (re-exports `erp_db`, `erp_cells`), `CHANGELOG.md`
- Test: `tests/unit/test_semantic_uml.py`, `tests/unit/test_semantic_constraints.py`, `tests/unit/test_semantic_compose.py`, `tests/unit/test_semantic_descriptors.py`, `tests/concurrency/test_semantic_statements_concurrency.py`, `tests/unit/test_semantic_erp_experiment.py`, `tests/conformance/test_conformance.py`, `tests/conformance/test_regeneration.py`, `tests/docs/test_markdown_tutorials.py`

**Interfaces:**
- A Relationship's `key` (names of its roles and attributes) is unique among the atoms of that type held by the end of the key's first role on its target; checked at commit for every relationship atom the commit created, reading that end (the owner cell, CELL); a duplicate is `ProtoConstraintError` naming the key and the owner's key. The atom stays identity-less.
- `Attribute.transitions`: `@map` from a state to a `@tup` of states (each a declared value); an update from `s` to `t` with `s` in the map and `t` not in `transitions[s]` is `ProtoConstraintError` (structural, refused at the operation); a state that is not a key of the map is final; creation may set any declared value.

- [ ] **Step 1: Write the failing tests** (in `tests/unit/test_semantic_uml.py` and `tests/concurrency/test_semantic_statements_concurrency.py`; `erp_db` is function-scoped (`tests/unit/conftest.py`, Task 3), so the two lifecycle tests each start from `order` in state `A`; the concurrency file, outside `tests/unit`, gets the same two fixtures from the existing `tests/concurrency/conftest.py`, which gains `from tests.unit.conftest import erp_cells, erp_db`):

```python
def test_a_relationship_key_refuses_a_second_line_for_one_product(erp_db, erp_cells):
    with pytest.raises(ProtoConstraintError, match="order, product"):
        erp_db.run(lambda tr: two_lines_same_product(tr, erp_cells))

def test_two_concurrent_lines_for_one_product_conflict(erp_db, erp_cells):
    a = erp_db.new_transaction()
    line(a, erp_cells, "widget")
    erp_db.run(lambda tr: line(tr, erp_cells, "widget"))
    with pytest.raises(ProtoConflictError):
        a.commit()

def test_a_lifecycle_refuses_an_undeclared_transition(erp_db, erp_cells):
    erp_db.run(lambda tr: semantic(tr).update(erp_cells["order"], state="X"))
    with pytest.raises(ProtoConstraintError, match="X -> A"):
        erp_db.run(lambda tr: semantic(tr).update(erp_cells["order"], state="A"))

def test_a_lifecycle_allows_a_declared_transition(erp_db, erp_cells):
    erp_db.run(lambda tr: semantic(tr).update(erp_cells["order"], state="H"))
    assert semantic(erp_db.new_transaction()).get(erp_cells["order"]).state == "H"
```

- [ ] **Step 2: Run it.** `/home/gamarino/Documentos/proyectos/worktrees/protobase-semantic-spec-venv/bin/python -m pytest -q tests/unit/test_semantic_uml.py tests/concurrency/test_semantic_statements_concurrency.py -p no:cacheprovider` -> FAIL.
- [ ] **Step 3: Implement**; regenerate conformance; format-spec, handoff, D84 (Decision: the six additions; Deferred, each with its reason: relationships playing roles in other relationships (relationship identity, a format change), weak entities, OCL beyond the expression language, behaviour diagrams, code generation; attributes-and-relations kept, `attribute_to_role` the migration between them); un-pend chapter 13's Task-21 blocks, `--update`, `--write-scripts`.
- [ ] **Step 4: Run** `/home/gamarino/Documentos/proyectos/worktrees/protobase-semantic-spec-venv/bin/python -m pytest -q tests/unit/test_semantic_uml.py tests/unit/test_semantic_constraints.py tests/unit/test_semantic_compose.py tests/unit/test_semantic_descriptors.py tests/concurrency/test_semantic_statements_concurrency.py tests/unit/test_semantic_erp_experiment.py tests/conformance/test_conformance.py tests/conformance/test_regeneration.py tests/docs/test_markdown_tutorials.py -p no:cacheprovider` -> PASS; `git status --porcelain tests/conformance/vectors` has no ` M` line.
- [ ] **Step 5: Commit.**
```
git add proto_db/catalog/atoms.py proto_db/catalog/model.py proto_db/semantic/descriptors.py proto_db/semantic/constraints.py proto_db/semantic/compose.py proto_db/semantic/verbalize.py examples/tutorial/erp_sales.py tests/unit/test_semantic_uml.py tests/concurrency/test_semantic_statements_concurrency.py tests/concurrency/conftest.py tests/conformance docs/source/format-spec.rst docs/kit/semantic/protoBaseST-handoff.md docs/tutorial/semantic-model/13-richer-models.md examples/tutorial/semantic/13_richer_models.py docs/decisions.md docs/source/semantic-evolution.rst CHANGELOG.md
git commit -m "Model: relationship keys and lifecycles in the ERP example (phase 7, D84)

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

### Task 22: Ruling Q3, one linearization

**Files:**
- Modify: `proto_db/resolution.py` (`c3_merge` public; `_merge` delegates), `proto_db/semantic/compose.py` (`_c3` merges with `c3_merge`), `docs/decisions.md` (amend D63 or D70 with ruling Q3: one C3 merge shared), `docs/source/design-guide/registry.rst` (one sentence: the semantic layer's supertypes and the runtime's parents linearize with the same merge)
- Create: `tests/unit/test_one_linearization.py`
- Test: `tests/unit/test_one_linearization.py`, `tests/unit/test_resolution.py`, `tests/unit/test_registry_resolution.py`, `tests/unit/test_semantic_compose.py`, `tests/unit/test_semantic_classes.py`

**Interfaces:**
- `resolution.c3_merge(sequences: Sequence[Sequence[Hashable]], fail: Callable[[list], Exception]) -> list`: the C3 merge of `sequences` (each a list of node keys, own head first); raises `fail(heads)` when no head is free. `resolution._merge(sequences, reps)` calls it with the existing `ProtoValidationError` message; `compose._c3` calls it with the existing "have no C3 linearization" message. Error messages and every existing order are unchanged.

- [ ] **Step 1: Write the failing tests** (`tests/unit/test_one_linearization.py`):

```python
def test_both_layers_share_one_merge():
    assert compose._c3.__globals__["c3_merge"] is resolution.c3_merge

@pytest.mark.parametrize("modules,type_name", [(("acme_diamond",), "acme.diamond.D"),
                                               (("acme_sales", "acme_rush"), "acme.sales.RushOrder")])
def test_the_semantic_and_runtime_orders_agree(space, modules, type_name):
    db = installed(space, modules)
    tr = db.new_transaction()
    model = semantic(tr).catalog()
    record = sample_entity(tr, type_name).record
    runtime = [n for n in resolution.linearize(record, tr.registry) if type(n) is str and n in model["entities"]]
    assert runtime == compose.linearization(model, type_name)

def test_a_failed_merge_raises_what_the_caller_names():
    with pytest.raises(KeyError):
        resolution.c3_merge([["a", "b"], ["b", "a"]], fail=lambda heads: KeyError(heads))
```

  (`acme_diamond` is the existing fixture module with the diamond `A`, `B(A)`, `C(A)`, `D(B, C)`; `installed` installs the listed modules, adding their declared dependencies.)

- [ ] **Step 2: Run it.** `/home/gamarino/Documentos/proyectos/worktrees/protobase-semantic-spec-venv/bin/python -m pytest -q tests/unit/test_one_linearization.py -p no:cacheprovider` -> FAIL (`AttributeError: c3_merge`).
- [ ] **Step 3: Implement** the extraction. If `test_the_semantic_and_runtime_orders_agree` fails for a reason that is not the merge (the two layers linearize different graphs), do not force it: record in D63's amendment why the graphs differ, keep the shared merge, and mark that parametrization `xfail(strict=True, reason=<the recorded reason>)` (ruling Q3 allows "or a recorded reason").
- [ ] **Step 4: Run** `/home/gamarino/Documentos/proyectos/worktrees/protobase-semantic-spec-venv/bin/python -m pytest -q tests/unit/test_one_linearization.py tests/unit/test_resolution.py tests/unit/test_registry_resolution.py tests/unit/test_semantic_compose.py tests/unit/test_semantic_classes.py -p no:cacheprovider` -> PASS.
- [ ] **Step 5: Commit.**
```
git add proto_db/resolution.py proto_db/semantic/compose.py tests/unit/test_one_linearization.py docs/decisions.md docs/source/design-guide/registry.rst
git commit -m "Resolution: one C3 merge for semantic subtyping and runtime parents (ruling Q3)

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

### Task 22b: Tutorial — the model as the source of truth

Added 2026-11-30 at the maintainer's request (after Task 19 was dispatched):
"make sure the tutorial is very clear on the concepts; fill it with all the examples it needs, so that the
reader really learns the goal of the ontology and, fundamentally, learns to treat it as the source of truth."

Runs after Task 22 (every feature landed, every sample runnable) and before Task 23 (README).

#### Scope

`docs/tutorial/semantic-model/` — README and chapters 01-13 — plus whatever new chapters this brief adds.
Code changes only where a sample exposes a real bug (report it; do not paper over it in prose).

#### Requirements

1. **A conceptual opening** (new chapter `00-why-a-model.md`, linked first from the README):
   - The problem: the truth about a business (what "revenue" means, who a key account is, which rules hold)
     is scattered across code, comments, wikis, report SQL, agent prompts and people's heads, and the copies
     drift. Show one concrete drift story with the ERP example.
   - What an ontology is here, in plain terms: concepts (entity types), relations, attributes with meaning
     and units, rules with levels, provenance (who stated what, when, on whose behalf), history.
   - What "source of truth" means precisely in proto_db: meaning and rules live in the model; code, queries,
     agents, reports and interfaces derive from it and are checked against it; data are facts checked by
     the model's structural rules at commit. Say what it is NOT authoritative for (attribution is declared,
     not authenticated; advisory/operational rules report, they do not refuse; facts outside any rule).
   - The habit the whole tutorial trains: **to answer a question about the business, ask the model first**
     (`describe`, verbalization, coverage, `check_answerable`, history as of a version) — not the code, not
     a colleague, not a copy.
2. **Every chapter** follows the same shape:
   - the concept first, in two or three paragraphs, tied back to the source-of-truth idea;
   - several worked examples on the running ERP example (more than one per concept: the simple case, a
     realistic case, an edge case), every one a runnable sample with its real output;
   - an "ask the model" example: the question a person or an agent has, answered from the model;
   - a "the copy that drifts" box: the tempting way of keeping this truth outside the model, what goes
     wrong, and how the model prevents it — shown with a runnable sample where possible;
   - two or three exercises with worked solutions (collapsed or at the end of the chapter);
   - course-material style: show the obvious solution that fails, then the reasoning that leads to the
     design (the maintainer teaches with this material).
3. **A capstone chapter** (`14-one-truth-many-consumers.md`): change one business definition once (e.g. what
   counts as revenue, or the level of a rule) and show every consumer follow — queries, the agent interface,
   verbalization, commit reports, audits — then ask history what the definition was before the change, and
   who changed it and why (attribution, statements). End with a checklist "is my model the source of truth?".
4. **Terminology**: one glossary (`glossary.md`) of every term the tutorial uses (statement, accept, propose,
   replace, retract, qualifier, specificity, rule level, structural/operational/advisory, caveat, audit,
   migration, alias, retire, data module, layer, E1-E6...), each with a one-line definition and the chapter
   that teaches it; chapters link terms to it on first use.
5. All samples runnable and checked by `tests/docs/test_markdown_tutorials.py`; outputs regenerated from the
   real code; no `python-pending` blocks left anywhere.
6. Professional English. Product name `proto_db`.

#### Review

Two reviews: the usual task review, plus a **learner review** — a fresh reviewer who has not seen the spec
reads the tutorial in order as a newcomer, and reports every place where a concept is used before it is
explained, an example does not show what the prose claims, or the source-of-truth idea is not carried.

#### Priority (maintainer, 2026-11-30)

"It matters more that it is understood and gains traction" — understanding and adoption outrank schedule.
Consequences:
- No word or example budget: add what understanding needs; cut what does not serve it.
- Learner review by two personas, separately: (a) a Python developer new to proto_db; (b) someone who builds
  AI agents / data products and cares about "one definition everyone uses". Both must be able to state, in
  their own words after reading, what the model is and why it is the source of truth.
- Fix rounds continue until both learner reviews find no blocking confusion (the usual cap does not apply
  to clarity findings; it still applies to code findings).
- Task 23 (README) carries the same priority: the first screen must show, in a runnable 5-minute example,
  one definition changed once and every consumer following it — the hook that earns traction — and link
  chapter 00.

### Task 23: README

*(added 2026-11-30 at the maintainer's request: understanding and traction outrank schedule. Task 23 then leads the README with a runnable five-minute source-of-truth example and links chapter 00.)*


**Files:**
- Modify: `README.md` (the semantic-model tutorial list at lines ~81-88 gains chapters 08-13; a short section "An evolving semantic model" after the semantic-model paragraph near line 153: statements written by ordinary commits, attribution, structural versus operational rules, migrations converted on read, agents that propose and check their queries; links to `docs/source/semantic-evolution.rst`, the spec and `docs/kit/semantic/agent-experiment.md`)
- Test: `tests/docs/test_markdown_tutorials.py` (`test_relative_links_resolve[README.md]`)

**Interfaces:** none (documentation).

- [ ] **Step 1: Write the failing test** in `tests/docs/test_markdown_tutorials.py`:

```python
def test_the_readme_links_every_evolving_model_chapter():
    readme = open(os.path.join(REPO, "README.md"), encoding="utf-8").read()
    for name in sorted(os.listdir(os.path.join(REPO, "docs", "tutorial", "semantic-model"))):
        if CHAPTER.match(name):
            assert f"docs/tutorial/semantic-model/{name}" in readme, name
    assert "docs/source/semantic-evolution.rst" in readme
```

- [ ] **Step 2: Run it.** `/home/gamarino/Documentos/proyectos/worktrees/protobase-semantic-spec-venv/bin/python -m pytest -q tests/docs/test_markdown_tutorials.py -p no:cacheprovider -k "readme or README"` -> FAIL.
- [ ] **Step 3: Implement** the README changes (product name `proto_db`; no figure that a test or a cited result does not back).
- [ ] **Step 4: Run** the same command -> PASS.
- [ ] **Step 5: Commit.**
```
git add README.md tests/docs/test_markdown_tutorials.py
git commit -m "README: the evolving semantic model and links to tutorial chapters 08-13

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

### Task 24: Final verification, integration fixes and the whole-branch consistency check

**Files:**
- Modify: whatever the runs below show broken (each fix in its own commit naming the failing test); `tests/docs/test_markdown_tutorials.py` (`test_no_pending_samples_remain`, `test_every_concept_section_is_implemented`); `docs/superpowers/plans/2026-11-30-semantic-model-evolution.md` (a "Review" section: done-criteria table with evidence)
- Test: everything

**Interfaces:** none.

- [ ] **Step 1: Write the last failing-if-incomplete test** in `tests/docs/test_markdown_tutorials.py`:

```python
def test_no_pending_samples_remain():
    assert [(c, line) for c in chapters() for line, _ in pending_blocks(c)] == []

def test_every_concept_section_is_implemented():
    page = open(os.path.join(REPO, "docs", "source", "semantic-evolution.rst"), encoding="utf-8").read()
    assert "Status: designed" not in page and "partly implemented" not in page
```

  Run `/home/gamarino/Documentos/proyectos/worktrees/protobase-semantic-spec-venv/bin/python -m pytest -q tests/docs/test_markdown_tutorials.py -p no:cacheprovider -k "no_pending or concept_section"` -> PASS (every landing task removed its marks and rewrote its status line); a FAIL names the task that left one, which is fixed before going on.
- [ ] **Step 2: Full suite.** `/home/gamarino/Documentos/proyectos/worktrees/protobase-semantic-spec-venv/bin/python -m pytest -q -rfEs -p no:cacheprovider` -> PASS (no unexpected skip: every skip line is read and justified in the Review section).
- [ ] **Step 3: Sphinx.** `/home/gamarino/Documentos/proyectos/worktrees/protobase-semantic-spec-venv/bin/python -m sphinx -W -b html docs/source /tmp/claude-sphinx-semantic-evolution-$(date +%s%N)` -> exit 0 (a fresh output directory each run).
- [ ] **Step 4: Tutorial and kit self-checks.** `for f in examples/tutorial/semantic/*.py; do /home/gamarino/Documentos/proyectos/worktrees/protobase-semantic-spec-venv/bin/python "$f" || exit 1; done` -> every script prints `<name>: OK`; `/home/gamarino/Documentos/proyectos/worktrees/protobase-semantic-spec-venv/bin/python docs/kit/semantic/semantic_demo.py` -> exit 0; `/home/gamarino/Documentos/proyectos/worktrees/protobase-semantic-spec-venv/bin/python -m pytest -q tests/docs tests/integration/test_examples.py -p no:cacheprovider` -> PASS.
- [ ] **Step 5: Integration pass.** In one fresh `FileStorage` space, in one script under the scratchpad (not committed): install `erp_model` and `erp_sales`; load with attribution; accept a qualified definition, a rule level, a rule exception; run an audit; declare, dry-run, accept and backfill a rename; add a data extension and a note and promote it; reclassify an entity; reopen the space in a fresh interpreter with the code modules only; run every `ERP_QUESTIONS` tree through `operations.query(..., checked=True)`; print and compare the canonical form before and after reopening (equal). Any failure becomes a regression test in the owning task's test file before it is fixed.
- [ ] **Step 6: Consistency check**, recorded in a "Review" section appended to this plan:
  - `docs/decisions.md` has D74-D84, each in D73's format (Context, Decision, Alternatives, Consequences, Principles) and each citing its spec section; D63/D70 carries the Q3 amendment.
  - `CHANGELOG.md` `## [Unreleased]` lists every user-visible change of Tasks 3-22 once.
  - `BUILTIN_TYPE_ALIASES[35:40]` equals `("proto_db.catalog.Attribution", "proto_db.catalog.Statement", "proto_db.catalog.ValidationReport", "proto_db.catalog.Migration", "proto_db.catalog.Enumeration")`, and `format-spec.rst`, `CATALOG_TYPES`, `tests/conformance/manifest.json` and the handoff note say the same.
  - `git diff 2fee4ed --stat -- tests/conformance/vectors` shows only added files.
  - Spec section 16, one row each, with the test that shows it or the reason it is open: Phase 0 (harness built and validated by planted agents: Task 4 tests; run and gate decision: open, the maintainer's call); Phase 1 (`test_every_question_is_one_tree`, `test_a_limit_still_reads_every_member`, chapter 08); Phase 2 (`tests/unit/test_semantic_diagnostics.py`, one test per example of 8.2; mode C measured: open, needs the run); Phase 3 (`statements-canonical.msgpack` and the handoff note for protoBaseST; `test_retraction_restores_the_previous_composition`; the three statement concurrency tests; `test_attribution_is_readable_from_history`); Phase 4 (`test_a_report_is_reproducible_at_its_version`, `test_promotion_is_refused_while_a_violation_exists`, `test_query_caveats_name_the_rule_its_level_and_report`); Phase 5 (`test_read_time_conversion_equals_backfill`, `test_an_interrupted_backfill_resumes_and_converges`, `test_a_renamed_name_is_never_reused`); Phase 6 (`test_a_database_extended_by_data_loads_with_the_code_modules_only`, `test_a_plain_write_of_an_undeclared_name_is_still_refused`); Phase 7 (`tests/unit/test_semantic_uml.py`, each addition used by `examples/tutorial/erp_sales.py`).
  - `grep -rn "ProtoDB\|ProtoBase" --include="*.py" --include="*.md" --include="*.rst" proto_db docs README.md CHANGELOG.md examples` shows no new product-name use (repository mentions of "protoBase"/"protoBaseST" only).
- [ ] **Step 7: Commit** the review section and any last fix.
```
git add docs/superpowers/plans/2026-11-30-semantic-model-evolution.md tests/docs/test_markdown_tutorials.py
git commit -m "Evolving semantic model: final verification and the done-criteria review

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

## Review (Task 24, 2026-12-02)

What was run, what passed, what is open, and what was not verified. Every command ran in the foreground, each
call under 170 s, with `-p no:cacheprovider`; the full suite was therefore split into chunks.

### Full suite, chunked

Collected: 9828 tests (1459 outside `tests/unit`, 8369 in it). Result: **9806 passed, 0 failed, 10 skipped,
12 xfailed** at `f30be8e`, with the two chunks that failed there (`u08`, `u16`) rerun green after their fixes
(`6412314`, `a2df598`). After `d64e484` (decision log and CHANGELOG only), `tests/docs` (150 passed, 2 skipped),
`tests/static` with `tests/contracts` (75 passed) and `tests/integration/test_examples.py` without its slow test
(53 passed) were rerun green.

- Outside `tests/unit`: `tests/conformance tests/contracts tests/crash tests/static` (819 passed, 3 skipped);
  `tests/docs` (150 passed, 2 skipped); `tests/integration` without `test_tutorial_scripts_share_one_directory`
  (76 passed) and that test alone (1 passed, 154 s); `tests/perf tests/property` (97 passed); `tests/concurrency`
  in thirteen chunks by file (the semantic files, 38 passed; the non-cluster files in five chunks after two
  165 s timeouts of larger chunks; `test_cluster_bounded_failures.py` in three chunks of 20 node ids after two
  timeouts; `test_cluster_overlapped_append.py` in two; `test_cluster_pipelined_permits.py` 29 passed, 6 xfailed;
  the other cluster files in three chunks). A chunk that timed out was not counted; its files were rerun in the
  smaller chunks.
- `tests/unit`: 24 chunks by file, about 300 tests each, every file in exactly one chunk; two tests ran alone
  (`test_index_contract.py`, 1775 tests, 160 s; `test_a_partial_run_never_meets_the_protocol`, 114 s).
- Failures found and fixed: `test_unique_index_retry_succeeds_once_the_duplicate_is_gone` (its `started` wrapper
  refused the `attribution` keyword; `6412314`); `test_semantic_catalog_merge_runs_no_user_code` (it asserted that
  nothing reads the stored modules' contributions outside the lock, which the install audit does by design;
  `a2df598`). Both were test defects, not product defects.
- Two commands (the first `tests/docs` run and a chained `u08`+`u09` call) exceeded the call limit and were moved
  to the background by the harness; both completed green and are recorded with their results, but they did not
  meet the foreground rule. No chunk was chained after that.

Skips (10), each justified: `test_catalog_cross_language` (2: the protoBaseST checkout is not configured in this
environment); `test_regeneration` (opt-in environment variable); `tests/docs/test_kit.py` (2: the exercise is
built with `git archive` and the test requires `.git` to be a directory, while in a worktree it is a file; the
exercise was therefore not verified here); `test_arrow.py` (not a free-threaded build);
`test_lock_timeout_validation.py` (documents a default); `test_vector_index` (3: `hnswlib` not installed).
Xfails (12), all strict planted mutations that must fail: `test_cluster_pipelined_permits` (6, P1v/V2'),
`test_atom_residency` (5), `test_cluster_permit_incarnations` (1, ruling R79). `test_cluster_safety` emits a
`UserWarning` reporting three final-commit retries (`ProtoTimeoutError`); the test passes.

### Documentation and self-checks

- Sphinx: `python -m sphinx -W -b html docs/source <fresh directory>` exited 0.
- Every `examples/tutorial/semantic/*.py` (20 scripts) printed `<name>: OK`; `docs/kit/semantic/semantic_demo.py`
  exited 0 ("every check passed (36 checks)").
- The step 1 tests (`test_no_pending_samples_remain`, `test_every_concept_section_is_implemented`) are in
  `tests/docs/test_markdown_tutorials.py` and pass; they scan for the pending marks, since the pending-block
  mechanism was removed earlier in the branch.

### Integration pass

A scratch script (not committed), one fresh `FileStorage` space: install `erp_model`, `erp_sales` and the
tutorial's `erp_rules` (the ERP modules alone declare no non-structural rule to level or exempt); load with
attribution (read back from `history`); accept the ERP's qualified definitions, a `rule_level` (`audited`) and a
`rule_exception` of `erp.Opportunity.amount_cap`; audit it (5 checked, 1 exempted, no violator); declare,
dry-run (6 converted, no failure), accept and backfill (batch 2, state `complete`) a rename of
`erp.Opportunity.title`; accept a data extension, write a note, declare and promote it (the value reads as the
field); reclassify the plain company to `erp.KeyAccount`. A fresh interpreter with the code modules only then
reopened the space. Before and after: the canonical form was equal byte for byte (59568 bytes), and all 17
`ERP_QUESTIONS` trees ran through `operations.query(..., checked=True)` with `ok` true and equal answers
(seven carry the expected `mixed_units` warning). No failure was found, so no regression test came from it.

### Ledger items (addendum 1-10)

1. Test pins current (format 8, protocol 17, 40 aliases, invalid vector names): verified, no change.
2. Indexed ends after a migration: a real defect, fixed in `499b429` (the planner read records by the query's
   name, missing atoms written before a rename and fields an index files under the old key); tests in
   `test_semantic_migrations.py`. Cost: a condition on a renamed or retyped relationship field is never answered
   from an index; an index declared later on an existing end is not built (the query scans, correctly).
3. A target removed before an `attribute_to_role` backfill: documented (D78, chapter 11) with a test (`a7e3cfe`).
4. A `promote_note` conformance vector: added (`f1b6d7b`); the format-spec digest updated.
5. D84's two key-check limits: stated (`49c130a`); the claim that migration-converted atoms count as added and
   fail safe was read from the code, **not verified by a test**.
6. Design principles page: E1-E6 added (`b62b253`).
7. M6 kept (it patches `store.check_expressions`; `mock.patch.object` fails loudly on a rename); M7 pinned
   (`b4dc9ba`); 22d wording fixed (`f523ca0`); the extent's coarse cost and precondition documented only
   (`646b64b`), not changed; install reading the family once was already in D84; 22k label fixed (`00e4cf2`);
   22m periods (`5db08f9`).
8. **Open (concern).** The baseline instructions, tool names, the other tool texts and the baseline
   `describe`/`list_entities` output match master. The baseline `query` tool description does not: the branch
   adds the phase 1 operators (`group_by`, `order_by`, `limit`, `min`/`max`/`avg`, `/`, `in`, `is_missing`), so
   its hash (pinned `2c973e74…`) and the tool-list hash (pinned `97529e0d…`) differ from master's (`6972220f…`,
   `f5aaeb14…`). Whether the experiment's baseline should advertise phase 1 operators is a design decision; it
   was not changed.
9. The migration suites ran in the full suite: green.
10. README snippets: a shell block is shown, never run (`f30be8e`).

### Consistency check

- D74-D102 all present with Context, Decision, Alternatives, Consequences and Principles and a source in the
  heading (spec section, ruling or review); D100-D102 had no entry labelled Consequences and now do (`d64e484`).
  D70 carries the Q3 amendment (spec section 15).
- CHANGELOG `[Unreleased]`: covers Tasks 3-22m; a duplicated `### Added` heading was merged, and this task's two
  user-visible changes were added (`d64e484`).
- Aliases 35-39 (`Attribution`, `Statement`, `ValidationReport`, `Migration`, `Enumeration`): equal in
  `BUILTIN_TYPE_ALIASES[35:40]`, `format.SEMANTIC_EVOLUTION_TYPES` (not `CATALOG_TYPES`, which stops at 34, by
  D75's design so that these records use the feature `semantic_evolution`), `format-spec.rst`, `manifest.json`
  and the protoBaseST handoff note.
- Vectors since `2fee4ed`: 63 files; added files except 30. The brief expected only
  `statement-record-value.msgpack` to change (it is added since the base, so it shows as added). The others are
  Task 8's documented consequences of protocol 16 to 17 and format 7 to 8: 28 frames and invalid messages differ
  in one byte each (the protocol version), and `invalid/root-version-8.bin`, `invalid/segment-version-8.bin` were
  renamed to `-9` by the generator (the first unread version). No hand edit.
- Product name: no new "ProtoDB"/"ProtoBase" product-name use. The matches are the existing `ProtoDBError`
  class and the README clone URL, which is the repository's real remote (`github.com/gamarino/ProtoDB`).

### Spec section 16, done criteria

| Phase | Criterion | Evidence or why open |
|-------|-----------|----------------------|
| 0 | results with the self-check; cost; gate decision | **Open.** The harness is built and validated by planted agents (`test_semantic_agent_experiment.py`, `test_every_question_is_one_tree`); the paid run and the maintainer's gate decision are the maintainer's call (plan, Scope). |
| 1 | every kit question one tree; `POST` removed; D73 reads; chapter | `test_every_question_is_one_tree`, `test_a_limit_still_reads_every_member` (`test_semantic_query_keys.py`), chapter 02a. |
| 2 | diagnostics per section 8.2 example; mode C measured | Diagnostics: `test_semantic_diagnostics.py`. **Mode C not measured** (needs the paid run). |
| 3 | Python/protoST byte-equal; retraction; concurrent conflict; attribution | `test_retraction_restores_the_previous_composition`, `test_semantic_statements_concurrency.py` (8 tests), `test_attribution_is_readable_from_history`, vector `statements-canonical.msgpack`. **The protoST side is not verified here**: `test_catalog_cross_language` skips without the protoBaseST checkout. |
| 4 | reports reproducible; promotion refused on violation; caveats | `test_a_report_is_reproducible_at_its_version`, `test_promotion_is_refused_while_a_violation_exists`, `test_query_caveats_name_the_rule_its_level_and_report`. |
| 5 | conversion = backfill (property); resume converges; names never reused | `test_read_time_conversion_equals_backfill` (property), `test_an_interrupted_backfill_resumes_and_converges`, `test_a_renamed_name_is_never_reused`. |
| 6 | extended by data, loads with code modules only; notes never by plain writes | `test_a_database_extended_by_data_loads_with_the_code_modules_only`, `test_a_plain_write_of_an_undeclared_name_is_still_refused`; the integration pass above. |
| 7 | each section 11 addition in the ERP example and tested | `test_semantic_uml.py`, the ERP tutorial modules and chapter 13. Not re-audited addition by addition in this task. |
