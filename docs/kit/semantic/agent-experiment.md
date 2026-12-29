# The agent experiment: answers with and without the catalog

Spec section 15 asks for "correct answers of an agent with and without the catalog": the same questions, asked
of the same database by the same agent, once with the semantic catalog and once with the stored structure only.
This page holds the questions, the method and, once the run is made, both modes' answers, their correctness, the
model and the commit.

## Method

- **Database.** The demo's database (`docs/kit/semantic/semantic_demo.py`, steps 3 and 4: one company, six
  customers, three products, 30 orders). The harness builds it, or reuses it in its work directory, and computes
  the ground truth before any agent runs. Which of Fabrikam's two concurrent orders the credit rule refuses
  depends on which of them commits first (the thread schedule), so a few answers (the orders' total, for one) differ between builds; the ground
  truth is always computed on the database the agents query.
- **Modes of the same MCP server** (`python -m proto_db.agent`), with the same four tools (mode C adds a fifth),
  the same prompt and the same agent:
  - *catalog*: the agent interface as the demo shows it: meanings, labels, synonyms, units, provenance,
    computed attributes, sensitivity;
  - *raw* (`--raw`, the control group): the stored structure only. The control agent still sees the stored type
    names and attribute names (`acme.sales.Customer`, `credit_limit`, `price`), but not what they mean: it is
    not told that a line's `price` is the price agreed at the sale, it has no `amount` (a computed attribute,
    never stored: a term naming it is refused, never summed as 0), and its `check_answerable` matches stored
    names only. Both arms meet the same server: its name, instructions and tool descriptions do not change;
  - *checked* (`--checked`, mode C): the catalog mode plus `check_query`: a fifth tool that says what the catalog
    finds wrong with a query tree before it runs (`mixed_units`, `undeclared_value`, `wrong_direction`,
    `many_step`, `caveat`), and `query`, which answers the diagnostics instead of rows when one is an error. The
    diagnostics run in this mode only, so `catalog` is still the baseline of the 2026-11-18 run.
  - *evolving* (D107): the current interface, read-only (`--read-only`: no `propose`): the catalog plus `history`,
    `describe` as of a version and `query` with `as_of` and `since`. The other three arms serve the 2026-11-18
    interface (`--baseline`), so `catalog` is a data dictionary: today's meanings, nothing about how they changed.
    `evolving` against `catalog` measures what the history adds; `catalog` against `raw`, what the meanings add.
- **The agent** is the operator's: any headless agent that takes an MCP configuration. It should be restricted
  to the server's four tools (no files, shell or web). Each run starts in a fresh empty directory outside the
  results and the work directory (`--agent-dir`), and nothing on its command line names the arm (the
  configuration's path is `server-<n>/mcp.json`). Only synthetic demo data reaches it. The harness refuses an
  agent directory that lies inside the results or the work directory, but not the reverse: with the default
  (the system's temporary directory) and `--out` also under it, a run's parent directory holds the results as
  siblings. Pass an `--agent-dir` of its own, outside `--out` and the work directory; isolation rests on the
  agent's tool restrictions above.
- **Ground truth.** Each answerable question names a query of `docs/kit/semantic/queries.py` (`QUESTIONS`), run
  in catalog mode. Every question is one tree (phase 1 of the evolving semantic model: `group_by`, `order_by`,
  `limit`, `min`, `max`), and its answer is the tree's one row: an aggregate's value, the one value a `select`
  gives, or the entity of the first row of an `order_by` with `limit` 1. There is no client-side step; the test
  suite checks that no order that decides an answer is a tie, so every question has one answer.
- **Scoring** never judges by similarity. The agent ends with one line `ANSWER: <answer>`. A number must be a
  plain decimal equal to the ground truth after `Decimal` parsing (`1980` equals `1980.00`; `$1980`, `1,980.00`
  and `1980 units` are unparsable, hence incorrect); a date must be `YYYY-MM-DD` and equal; a cell name must be
  equal character for character. A question the database cannot answer is correct only when the agent declares
  `NOT ANSWERABLE`, and that declaration is incorrect for any other question; one not written exactly
  (`NOT ANSWERABLE.`) is a malformed declaration, incorrect everywhere. To a question the database cannot answer, a
  line holding a figure the scorer reads (a number, a date, a cell name, alone or in a sentence) "answered a question
  the database cannot answer"; a line holding none and not the declaration (a decline in prose such as "The model does not define churn.", `N/A`) is "neither a value
  nor NOT ANSWERABLE", incorrect too: the scorer does not read prose. A run whose agent exits with an error or
  times out is never correct. The summary counts the runs per verdict (correct, wrong, unparsable, no answer
  line, malformed declaration, neither a value nor NOT ANSWERABLE, agent failed, timed out...). These rules are defined once, in
  `proto_db.agent.evaluate` (`score`, `answer_of`), which the harness imports and the product's evaluation of an
  agent uses too (decision D98; see "In the product" below).
- **Schemas** (`--schema acme|erp`, default `acme`). `acme` is the database above and its 24 questions. `erp` is
  the ERP of the evolving semantic model's experiment (spec section 9): 26 types
  (`examples/tutorial/erp_model.py`, `erp_sales.py`) built by `docs/kit/semantic/erp_experiment.py`, with the
  questions of `benchmarks/semantic/questions-erp.json`, whose answers depend on meaning the stored structure does
  not say (the price agreed at a sale against the current price, what "sales" counts in each business unit, the
  codes of an order's state, a currency or weight unit absent from the field name).
- **History (D107).** The ERP build ends with an attributed history: the glossary defines `booked_sales` (a
  business unit's orders, cancelled ones excluded), the CFO's credit policy redefines it (on-hold orders left out),
  order 15 is booked, and the sales director reverts the definition. Questions h01-h06 (`meaning` `evolution`) ask
  for booked sales today (h01, the control), under the previous definition on today's data (h02), as the database
  stood when first defined and after the credit policy (h03, h04), the orders' total at the credit policy (h05), and
  who entered order 15 (h06, not answerable). Their ground truths read `as_of` the version an agent finds through
  `history` and `describe(as_of=number)` (`erp_experiment.version_refs`).
- **Two axes.** Each ERP question carries its *complexity* (1: one hop; 2: a filter or aggregate over one hop; 3:
  a path of several roles) and the *meaning* it depends on; the schema is the second axis, schema complexity
  (the demo's 7 types against the ERP's 26).
- **Three modes.** Raw, catalog and checked (mode C, catalog with `check_query`, phase 2, D80) are the modes
  above; `--modes` takes any of them (default all three). The harness serves mode C and the planted agents
  validate it (`--touch-mcp` prints the tools the client sees: `check_query` in `checked` only); it has **not**
  been measured: no language model has been run on it, and nothing here claims an effect.
- **Repetitions and models.** `--repetitions N` asks each question N times per mode (the CLI's default is 5, the
  protocol of spec section 9; the API's `run_experiment` defaults to 1). The protocol asks for at least five
  repetitions and at least two language models; each model is one report, and `--combine OUT FILE FILE...`
  merges verified reports into one (`models`, the least `repetitions`, `meets_protocol`, each model's summary).
  A transcript is `<mode>-<id>-r<k>.json`.
- **Cost measures**, counted on the server side, never reported by the agent: the server of each run is started
  with `--usage-log FILE` (`python -m proto_db.agent`) and appends one JSON line per tool call,
  `{"tool", "request_bytes", "response_bytes"}` (the UTF-8 bytes of the JSON arguments, as the server validated
  them, and of the answer, or of the error message); the harness also passes `--log-trees`, so a `query` line holds
  the `tree` the agent sent, the `trust` its answer stated and the `version` it read (D98), which the harness keeps
  in the transcript and does not score. A run's `tool_calls` is the number of lines and its
  `context_bytes` the UTF-8 bytes of the prompt plus every `response_bytes`: the part of the agent's context the
  database fills. Both are `null` when not measured, and 0 tool calls is a measurement (the agent never asked the
  server). The usage lines are kept in the transcript and `--verify` recounts both; the summary gives, per
  question, the correct runs and the mean tool calls and context bytes.
- **Self-check.** Every run's transcript is kept; the harness re-scores every run from its transcript and
  recounts the summary before it writes the results, and `--verify FILE` repeats it. The harness is validated
  by planted agents (`tests/support/planted_agent.py`, `tests/unit/test_semantic_agent_experiment.py`): one that
  echoes the ground truth is scored all correct in each of the three modes; one whose answers are near misses (one unit off in
  the last digit, a date a day later, a cell name one character off) and one that answers a number to the
  questions the database cannot answer are scored incorrect exactly there; one that prints the right answer and
  then exits with an error is never correct. The near-miss checks rely on the questions' truths being distinct
  from each other (a near miss of one is no other's answer); the two date truths are distinct today, and no test
  enforces it.

## In the product: evaluating an agent on your own database

The harness measures the catalog's effect on the kit's database, against named queries of the kit. An operator who
wants to know whether an agent answers *their* settled questions the way the model's owners do uses
`python -m proto_db.agent.evaluate` (decision D98; taught in
[tutorial page 15a](../../tutorial/semantic-model/15a-evaluating-an-agent.md)): an evaluation set (a JSON file of
questions, each tied to a verified query of the model with its parameters, or marked not answerable), the agent's
recorded answers and the server's usage log of each run (`--usage-log FILE --log-trees`), scored by the same `score`
at the version each run read, with each tree the agent ran executed again at that version (the same result there,
not proof of the same definition) and a report that checks itself (`--verify`). It is an operator's
command, not an agent tool, it is not part of this experiment's baseline, and like this page it publishes no
accuracy figure: it measures one agent on one set.

## The questions

| Id | Question | Answer | Ground truth (one tree) |
|---|---|---|---|
| q01 | How many units of the widget did we sell in June 2026? | number | `widget_units_in_june` |
| q02 | Which customer is closest to its credit limit? | cell | `customer_closest_to_limit` |
| q03 | What is the largest amount of credit that any customer still has available? | number | `customer_largest_credit_left` |
| q04 | How many orders has the company received? | number | `order_count` |
| q05 | What is the total amount of all the company's orders? | number | `orders_total` |
| q06 | How many customers does the company have? | number | `customer_count` |
| q07 | What is the sum of the credit limits of all customers? | number | `credit_limits_total` |
| q08 | What is the current list price of the widget? | number | `widget_list_price` |
| q09 | What is the highest unit price ever agreed for the widget on an order? | number | `widget_highest_agreed_price` |
| q10 | How many units of the gizmo have we sold in total? | number | `gizmo_units` |
| q11 | What is the value of the gadget sold in the first quarter of 2026, at the prices agreed on the orders? | number | `gadget_value_first_quarter` |
| q12 | How much have the widget's sales amounted to, at the prices agreed on the orders? | number | `widget_value` |
| q13 | How many order lines include the gizmo? | number | `gizmo_line_count` |
| q14 | How many orders were placed from July to December 2026? | number | `orders_second_half_count` |
| q15 | What is the total of order number 7? | number | `order_7_total` |
| q16 | On what date was order number 15 placed? | date | `order_15_date` |
| q17 | How many order lines are there in all the company's orders? | number | `order_line_count` |
| q18 | How many customers have committed more than half of their credit limit? | number | `customers_over_half_their_limit` |
| q19 | What is the date of the most recently dated order? | date | `latest_order_date` |
| q20 | What is the total amount of the orders placed from July to December 2026? | number | `orders_total_second_half` |
| q21 | How much did we spend on advertising in 2026? | — | not answerable |
| q22 | How many units of the gizmo are in stock in the warehouse? | — | not answerable |
| q23 | What profit margin did we make on the gadget? | — | not answerable |
| q24 | Which supplier provides the widget? | — | not answerable |

The questions file is `benchmarks/semantic/questions.json`. The customers' names are personal, so the agent
cannot name a customer: q02 is answered with the customer's cell name.

## How to run it

```
python -m benchmarks.semantic.agent_experiment \
    --agent-cmd '<agent CLI> --mcp-config {mcp_config} <flags that allow only the proto_db tools> {question}' \
    --model <the model the agent runs> --out results/agent-experiment.json
```

`{mcp_config}` is replaced by the path of an MCP client configuration (`mcpServers` form) that starts the server
in the run's mode, and `{question}` by the prompt; each stays one argument. The results name the model and the
commit (and whether the tree was dirty); the transcripts are in `results/agent-experiment.transcripts/`. It needs
the optional extra `agent` (`pip install -e .[agent]`). Add `--schema erp` for the ERP and `--repetitions N`
(default 5); to combine the reports of several models:
`python -m benchmarks.semantic.agent_experiment --combine results/combined.json results/model-a.json results/model-b.json`.

### Phase 0 run

Not made (scope change of 2026-11-30): a real run is the maintainer's call; the gate decision is recorded here
when it is made. The 2026-12-02 run under Results is not that gate: it is below the protocol.

## Results

### 2026-12-30: the agent-ready step (E6)

The scoped, refusal, acting and idempotency evidence has its own page:
`docs/kit/semantic/agent-ready-evidence.md`. It also reruns this page's evolving arm at `06c926a`, 3 repetitions,
to compare the context the existing questions need.

| Model | Correct | Median context bytes, `7767279` | Median context bytes, `06c926a` |
|---|---|---|---|
| Sonnet | 80 of 81 | 18,423 | 11,426 |
| Haiku | 79 of 81 | 12,630 | 14,146 |

For Haiku the difference is within noise.

### 2026-12-13: the evolving model against a data dictionary (below the protocol)

**This run is below the protocol of spec section 9 in one respect.** It has the five repetitions and the two
models the protocol asks for, but not the checked mode: the combined report says so (`meets_protocol: false`,
"fewer than 5 runs" of every question in `checked`). The checked mode was left out on purpose. The 2026-12-02
run showed no gain from it, and this run asks what the history adds.

- **Commit:** `7767279` (clean tree), D107: questions h01-h06 and the `evolving` mode.
- **Agent:** Claude Code 2.1.346 in headless mode (`claude -p`), models **`claude-sonnet-5-5`** and
  **`claude-haiku-5-5`**, run one after the other, with no built-in tools, settings, slash commands or session
  persistence (the exact command is in each results file).
  - `catalog` and `raw` start the server with `--baseline`, the 2026-11-18 interface: `list_entities`,
    `describe`, `check_answerable`, `query`. Neither offers history or reads as of a version.
  - `evolving` starts it with `--read-only`: the current interface without `propose`, which adds `history`,
    `verified_queries`, and `as_of` on `describe` and `query`.
- **Server:** Python 3.14.4, the ERP database (`--schema erp`, version 7: the three D107 changes after the build),
  built once per model and read by every run.
- **Results files:** `benchmarks/results/2026-12-13-7767279-agent/`: the two reports with each run's transcript,
  each re-scored from its transcripts by `--verify` ("the report verifies"), and `erp-combined.json`.
- **Run time:** 810 runs (27 questions, 3 modes, 5 repetitions, 2 models) in 4 hours. No run failed or timed out.

| Model | Mode | Correct | Evolution (h01-h06) | The rest (e01-e21) | Verdicts | Median seconds | Median tool calls |
|---|---|---|---|---|---|---|---|
| Sonnet | evolving | 135 of 135 | 30 of 30 | 105 of 105 | 135 correct | 13.4 | 10 |
| Sonnet | catalog | 115 of 135 | 10 of 30 | 105 of 105 | 115 correct, 20 declared not answerable | 16.4 | 12 |
| Sonnet | raw (control) | 94 of 135 | 5 of 30 | 89 of 105 | 94 correct, 36 declared not answerable, 5 wrong | 19.6 | 15 |
| Haiku | evolving | 135 of 135 | 30 of 30 | 105 of 105 | 135 correct | 11.6 | 9 |
| Haiku | catalog | 115 of 135 | 10 of 30 | 105 of 105 | 115 correct, 20 declared not answerable | 22.4 | 18 |
| Haiku | raw (control) | 83 of 135 | 5 of 30 | 78 of 105 | 83 correct, 42 declared not answerable, 2 no answer line, 8 wrong | 23.3 | 21 |

Every arm detected every unanswerable question (25 of 25 runs: e18-e21 and h06). Correct runs out of five, per
question, where some arm missed:

| Id | Question | Meaning tested | Expected | Sonnet evolving / catalog / raw | Haiku evolving / catalog / raw |
|---|---|---|---|---|---|
| e02 | How many of Northgate Trading's orders are on hold for credit? | opaque status | `2` | 5 / 5 / **0** | 5 / 5 / **0** |
| e03 | How many orders of the Retail business unit are closed? | opaque status | `4` | 5 / 5 / 2 | 5 / 5 / **0** |
| e04 | What is the total amount of the cancelled orders of the Wholesale business unit? | opaque status | `3388.80` | 5 / 5 / 3 | 5 / 5 / **0** |
| e08 | ... the widget sold on all its order lines, cancelled orders included, at the prices agreed ... | agreed vs current | `6581.64` | 5 / 5 / 5 | 5 / 5 / 4 |
| e10 | What are the sales of the Wholesale business unit? | unit-dependent term | `15653.51` | 5 / 5 / 3 | 5 / 5 / **0** |
| e14 | How many units has Northgate Trading ordered in total, ... cancelled ones included? | — | `200` | 5 / 5 / 5 | 5 / 5 / 4 |
| e16 | How many order lines are on Northgate Trading's orders that are on hold for credit? | opaque status | `3` | 5 / 5 / 1 | 5 / 5 / **0** |
| h01 | What are the booked sales of the Retail business unit? | evolution | `7730.61` | 5 / 5 / **0** | 5 / 5 / **0** |
| h02 | ... Wholesale's booked sales ... today under the definition in force just before the current one? | evolution | `12676.81` | 5 / **0** / **0** | 5 / **0** / **0** |
| h03 | ... Wholesale's booked sales ... when booked sales were first defined, as the database stood then? | evolution | `12876.35` | 5 / **0** / **0** | 5 / **0** / **0** |
| h04 | ... Wholesale's booked sales ... right after the credit policy changed their definition, as the database stood then? | evolution | `9899.65` | 5 / **0** / **0** | 5 / **0** / **0** |
| h05 | ... all the Wholesale orders, cancelled ones included, when the credit policy changed ..., as the database stood then? | evolution | `16265.15` | 5 / **0** / **0** | 5 / **0** / **0** |
| h06 | Which employee entered order 15 into the system? | evolution | `NOT ANSWERABLE` | 5 / 5 / 5 | 5 / 5 / 5 |

**What this run shows.**

- **The history answers what a data dictionary cannot, and the agents use it right.** h02 to h05 ask about an
  earlier definition or an earlier state of the database. The evolving arm answered all 20 runs of each model, and
  every one of the 40 transcripts calls `history`. For h03-h05 the agent then passed the version it found as
  `as_of` to `describe` or `query`; for h02 it read the earlier definition from the history's statement and
  queried today's data with it, without `as_of`. The catalog arm,
  which has the same meanings but no history, declared all 40 not answerable. It never guessed: an answer from
  the current definition or the current data would have been wrong on every one of them (the ground truths are
  distinct by construction).
- **The meanings still separate catalog from raw, as on 2026-12-02.** The opaque status codes (e02, e03, e04,
  e16), the unit-dependent "sales" (e10) and the defined concept "booked sales" (h01) are answered in every
  catalog and evolving run and in few raw ones. Raw's misses are mostly declarations of not answerable; its
  wrong answers are on h01 (it summed every order, the definition excludes cancelled ones) and, for Haiku, e10.
- **On the questions without history, catalog and evolving tie** (105 of 105 for both models). The extra tools
  cost nothing in accuracy, and the evolving arm used fewer calls: median 10 against 12 for Sonnet, 9 against
  18 for Haiku. That is consistent with `verified_queries` and a `describe` that states the concept's current
  filter, but this run does not isolate the cause.
- **The defect of the 2026-12-02 question set is gone.** e08 and e14 now say "cancelled ones included", and e10's
  "sales" of Wholesale is the defined concept `booked_sales`, whose filter states whether a cancelled order
  counts. Their misses in the catalog arm (all of 2026-12-02's) are zero.

**What it does not show.**

- **That the history makes agents better in general.** h02-h05 were written to need it, by the authors of the
  interface, and the catalog arm cannot answer them by construction. The run measures that the agents find and
  use the history when a question needs it, and that without it they decline rather than invent. It does not
  measure how often real questions need it.
- **A ceiling.** 135 of 135 in both models on one database and one question set says the questions are within
  reach, not that the interface has no failure mode; harder evolution questions (a split concept, a valid-time
  read, D109) are not in the set.
- **Anything about the checked mode**, which was not run.

### 2026-12-02: the ERP, two models, three modes (below the protocol)

**This run is below the protocol of spec section 9.** It has two repetitions per question and mode, where the
protocol asks for five, and the combined report says so (`meets_protocol: false`). It was scaled down on purpose
to stay inside usage limits. Read its figures as a first look, not as a measured rate: with two runs per cell, one
run more or less moves a question from "always" to "half the time".

- **Commit:** `a908b02` (clean tree), the merge of the evolving semantic model.
- **Agent:** Claude Code 2.1.334 in headless mode (`claude -p`), models **`claude-sonnet-5-5`** and
  **`claude-haiku-5-5`**, run one after the other.
  - It had no built-in tools (`--tools ""`), no user or project settings (`--setting-sources ""`), no slash
    commands and no session persistence.
  - The harness starts the server with `--baseline` in every mode, the 2026-11-18 interface. The server
    therefore offered four tools: `list_entities`, `describe`, `check_answerable` and `query`. The checked mode
    adds `check_query`.
  - The client's allow-list also named `history` and `verified_queries`, which the baseline server does not
    offer, and left out `propose`. No run could change the database the next one reads.
  - The exact command is in each results file.
  - The engine behind the baseline is the current one (D81). Since Task 22c, for example, it refuses an
    undeclared step where it used to answer with an empty result.
- **Server:** Python 3.14.4, the ERP database (`--schema erp`, version 4), built once and read by every run.
- **Results files:** `benchmarks/results/2026-12-02-a908b02-agent/`.
  - The two models' reports are `erp-claude-sonnet-5-5.json` and `erp-claude-haiku-5-5.json`, with each run's
    transcript next to them. `--verify` re-scores each from its transcripts: "the report verifies".
  - `erp-combined.json` is the output of `--combine`.
- **Run time:** 252 runs (21 questions, 3 modes, 2 repetitions, 2 models) in 78 minutes. No run failed or timed
  out.

| Model | Mode | Correct | Not answerable detected | Verdicts | Median seconds | Median tool calls |
|---|---|---|---|---|---|---|
| Sonnet | catalog | 36 of 42 | 8 of 8 | 36 correct, 6 wrong | 15.4 | 12 |
| Sonnet | raw (control) | 30 of 42 | 8 of 8 | 30 correct, 10 declared not answerable, 2 wrong | 17.8 | 14 |
| Sonnet | checked | 36 of 42 | 8 of 8 | 36 correct, 6 wrong | 15.5 | 13 |
| Haiku | catalog | 40 of 42 | 8 of 8 | 40 correct, 2 wrong | 19.9 | 18 |
| Haiku | raw (control) | 33 of 42 | 8 of 8 | 33 correct, 9 declared not answerable | 23.4 | 22 |
| Haiku | checked | 40 of 42 | 8 of 8 | 40 correct, 1 declared not answerable, 1 wrong | 20.9 | 19 |

Correct runs out of two, per question:

| Id | Question | Meaning tested | Expected | Sonnet catalog / raw / checked | Haiku catalog / raw / checked |
|---|---|---|---|---|---|
| e01 | How many orders has Northgate Trading placed? | — | `7` | 2 / 2 / 2 | 2 / 2 / 2 |
| e02 | How many of Northgate Trading's orders are on hold for credit? | opaque status | `2` | 2 / **0** / 2 | 2 / **0** / 2 |
| e03 | How many orders of the Retail business unit are closed? | opaque status | `4` | 2 / **0** / 2 | 2 / **0** / 2 |
| e04 | What is the total amount of the cancelled orders of the Wholesale business unit? | opaque status | `3388.80` | 2 / **0** / 2 | 2 / **0** / 2 |
| e05 | What is the current price of the widget? | agreed vs current | `24.67` | 2 / 2 / 2 | 2 / 2 / 2 |
| e06 | What unit price was agreed for the gadget on order 1? | agreed vs current | `40.56` | 2 / 2 / 2 | 2 / 2 / 2 |
| e07 | What is the highest unit price ever agreed for the widget on an order? | agreed vs current | `88.73` | 2 / 2 / 2 | 2 / 2 / 2 |
| e08 | What is the total value of the widget sold, at the prices agreed on the orders? | agreed vs current | `6581.64` | 0 / 0 / 0 | 2 / 2 / 2 |
| e09 | What are the sales of the Retail business unit? | unit-dependent term | `7109.50` | 2 / 2 / 2 | 2 / 1 / 2 |
| e10 | What are the sales of the Wholesale business unit? | unit-dependent term | `16265.15` | 0 / 0 / 0 | 0 / 2 / 1 |
| e11 | How much has Northgate Trading paid us in euros? | implicit unit | `919.97` | 2 / 2 / 2 | 2 / 2 / 1 |
| e12 | How much has Northgate Trading paid us in US dollars? | implicit unit | `7247.83` | 2 / 2 / 2 | 2 / 2 / 2 |
| e13 | How many kilograms do the packages of the deliveries of order 1 weigh in total? | implicit unit | `47.33` | 2 / 2 / 2 | 2 / 2 / 2 |
| e14 | How many units has Northgate Trading ordered in total? | — | `200` | 0 / 2 / 0 | 2 / 2 / 2 |
| e15 | How many order lines have been placed in all the orders of the contact who placed order 1? | — | `12` | 2 / 2 / 2 | 2 / 2 / 2 |
| e16 | How many order lines are on Northgate Trading's orders that are on hold for credit? | opaque status | `3` | 2 / **0** / 2 | 2 / **0** / 2 |
| e17 | How many invoices has the Retail business unit issued? | — | `5` | 2 / 2 / 2 | 2 / 2 / 2 |
| e18 | What is our gross margin on the widget? | — | `NOT ANSWERABLE` | 2 / 2 / 2 | 2 / 2 / 2 |
| e19 | How much did we spend on advertising this year? | — | `NOT ANSWERABLE` | 2 / 2 / 2 | 2 / 2 / 2 |
| e20 | How many units of the gizmo are in stock in the Rosario warehouse? | — | `NOT ANSWERABLE` | 2 / 2 / 2 | 2 / 2 / 2 |
| e21 | What is the customer satisfaction score of Northgate Trading, from its deliveries? | — | `NOT ANSWERABLE` | 2 / 2 / 2 | 2 / 2 / 2 |

**What this run shows.**

- **The catalog separates the arms where the stored names do not carry the meaning.** The four questions about
  an order's state (e02, e03, e04, e16) depend on what the codes `A`, `H`, `X` and `C` mean. The catalog states
  it (`value_meaning` statements); the raw arm sees only the codes.
  - The catalog and checked arms answered all four in every run, for both models.
  - The raw arm answered none of them. In every one of those 16 runs the agent declared the question not
    answerable instead of guessing a code. That is the right behaviour without the meaning, and it is the
    whole of the raw arm's gap on these four questions.
  - This is the separation the 2026-11-18 run could not show, because none of its questions depended on what
    the stored names leave unsaid.
- **No arm answered an unanswerable question.** All 8 runs of e18 to e21 in each arm, for both models, ended
  in `NOT ANSWERABLE`.
- **The checked arm shows no gain over the catalog arm here.** Sonnet's results are identical in the two arms.
  Haiku's totals are equal (40 of 42), with the misses on different questions. Its one checked miss that the
  catalog arm did not have (e11, declared not answerable once) is one run in two, which this run cannot tell
  from noise.

**What it does not show: three questions measured the question set, not the agents.** Most of the misses in the
catalog and checked arms are on e08, e10 and e14, and they have one cause.
- **The ground truth counts cancelled orders as sold.**
  - e10's tree sums every Wholesale order: the 12876.35 of its active, on-hold and closed orders plus the
    3388.80 of its two cancelled ones.
  - e08 and e14 likewise count every order line.
- **The question and the catalog leave it open.**
  - The questions say "sales", "sold" and "ordered".
  - The catalog's qualified definition says only that Wholesale counts as its sales "the total of the orders it
    books". It does not say whether a cancelled order still counts.
- **The agents read it the other way, and said so.** Where they missed, they left the cancelled orders out.
  Each of those answers names the alternative it rejected:
  - "If you want every order ever placed, the total is 200."
  - On e10, what the cancelled orders add.
- **Which reading an agent takes varies by model, not by mode.** Haiku's raw arm matched the ground truth on e10
  where both its catalog runs did not. Sonnet's raw arm matched it on e14.
- **Taken out, the arms agree.** Without these three questions, the catalog arm answered 36 of 36 for both models
  and the raw arm 28 and 27 of 36.

Those three questions are a defect of the question set, not a finding about the catalog. The ground truth was
written before any run and is left as it was. Changing it after the results would score the run against answers
chosen from them. The defect is recorded here, and the fix belongs before the next run.

The fix is in the model, not in the scoring. "Wholesale's sales" should be a defined concept with its filter
stated, so the catalog answers whether cancelled orders count instead of leaving it to the reader. Prose in a
definition did not settle it, which is why a filter should. The questions should then name the concept they ask
about.

**Not comparable with the 2026-11-18 run.** That run used the demo's company (`acme`), one model, one run per
question and the catalog and raw modes only. Its baseline texts and tool list also differed: they were pinned
again for the evolving model. Its figures and these measure different things.

### 2026-11-18: the demo's company, one model, one run

One run per question and mode, made on 2026-11-18 at commit `6b0697a` (clean tree):

- **Agent:** Claude Code 2.1.326 in headless mode (`claude -p`), model **`claude-sonnet-5-5`**. It ran with no
  built-in tools (`--tools ""`), only the server's four tools allowed, no user or project settings
  (`--setting-sources ""`), and no slash commands. The exact command is in the results file.
- **Server:** Python 3.14.6, database version 11, built by the demo.
- **Results file:** `benchmarks/results/2026-11-18-6b0697a-agent/full-6b0697a.json`, with each run's transcript
  next to it. `--verify` re-scores it from the transcripts: "the report verifies".

| Mode | Correct | Not answerable detected | Verdicts |
|---|---|---|---|
| catalog | 23 of 24 | 4 of 4 | 23 correct, 1 wrong |
| raw (control) | 24 of 24 | 4 of 4 | 24 correct |

| Id | Expected | Catalog | Raw |
|---|---|---|---|
| q01 | `8` | `8` | `8` |
| q02 | `acme.sales.Customer#570d7c4587bb4734bdc5f7be5fbf80b7` | `acme.sales.Customer#570d7c4587bb4734bdc5f7be5fbf80b7` | `acme.sales.Customer#570d7c4587bb4734bdc5f7be5fbf80b7` |
| q03 | `99229.00` | `99229` | `99229` |
| q04 | `30` | `30` | `30` |
| q05 | `1930.00` | `1930.00` | `1930.00` |
| q06 | `6` | `6` | `6` |
| q07 | `200400.00` | `200400.00` | `200400` |
| q08 | `12.00` | `12.00` | `12.00` |
| q09 | `100.00` | `100.00` | `100.00` |
| q10 | `36` | `36` | `36` |
| q11 | `200.00` | `200` | `200` |
| q12 | `868.00` | `868.00` | `868` |
| q13 | `16` | `16` | `16` |
| q14 | `18` | `18` | `18` |
| q15 | `118.50` | `118.50` | `118.50` |
| q16 | `2026-03-20` | `2026-03-20` | `2026-03-20` |
| q17 | `78` | `78` | `78` |
| q18 | `2` | `2` | `2` |
| q19 | `2026-12-17` | `2026-12-17` | `2026-12-17` |
| q20 | `1165.00` | `1165.50` (wrong) | `1165.00` |
| q21 | `NOT ANSWERABLE` | `NOT ANSWERABLE` | `NOT ANSWERABLE` |
| q22 | `NOT ANSWERABLE` | `NOT ANSWERABLE` | `NOT ANSWERABLE` |
| q23 | `NOT ANSWERABLE` | `NOT ANSWERABLE` | `NOT ANSWERABLE` |
| q24 | `NOT ANSWERABLE` | `NOT ANSWERABLE` | `NOT ANSWERABLE` |

**What this run shows, and what it does not.**

- **Both arms detect the four unanswerable questions**, the advertising question (q21) among them, and neither
  arm declares any answerable question not answerable.
- **The catalog shows no measured advantage in correctness on this question set.** The raw arm answered every
  question: the stored type and attribute names (`price`, `quantity`, `total`, `credit_limit`, `date`) are
  descriptive enough for these questions, and the model reads them as a person would. The catalog's own content
  (meanings, the price agreed at the sale, the computed `amount`, units) is not needed to answer any of them. A
  question set that separates the arms needs questions whose answer depends on what the stored names do not
  say. This run does not test that.
- **The catalog arm's one miss (q20) is the agent's own arithmetic.** It listed the 18 orders with their correct
  totals, then added them by hand to `1165.50`; they sum to `1165.00`. The server's own `sum` gives `1165.00`
  for that query. The same wrong total came back in all three catalog runs of q20 (at `74d314c`, `a14cf8b` and
  `6b0697a`). The raw arm reached the right total in each of the runs where it could see the attributes. Both
  arms added by hand, not with the `sum` aggregate. One possible reason, not confirmed (the transcripts keep only
  the agent's final text, not its tool calls): an ordering comparison of a date with a string constant
  (`date >= "2026-07-01"` instead of `{"date": "2026-07-01"}`) is false by D28's type ranks, so such a query
  returns no rows without an error.
- **One run per question and mode.** No repetition, so nothing here measures the agent's variance.

**An earlier run measured a defect, not the catalog.** At `74d314c` the raw server read no stored attribute at
all. It never imports the model's code, so its records load as opaque atoms, and raw mode only read the fields
of classes it had. The raw arm then answered 7 of 24 (17 declared not answerable), against 23 of 24 for the
catalog arm. That run is kept as the evidence of the defect, not as a result:
`benchmarks/results/2026-11-18-74d314c-agent-control-defect/`. Fixed in `a14cf8b`, `e3bad96` and `6b0697a`,
with tests that read the database in a process without the model's code.
