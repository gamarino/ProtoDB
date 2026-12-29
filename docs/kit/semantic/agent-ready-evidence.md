# Evidence for the agent-ready system of record (E6), 2026-12-30

The two agent-ready briefs ask that every claim ship with a measurement that can fail:
`docs/superpowers/specs/2026-12-28-agent-ready-system-of-record-design.md` (scopes, refusals, context) and
`docs/superpowers/specs/2026-12-29-agent-ready-step-2-design.md` (dry run and intents, idempotency). This page
lists each claim, how it was measured, the numbers, and whether it passed. It also covers the questions that were
written independently, the failures, and what the runs do not show. The method follows the agent experiment
(`docs/kit/semantic/agent-experiment.md`), and the context claim reruns that experiment.

## Verdicts

| Claim | Measurement | Result |
|---|---|---|
| A scoped agent never sees another slice | 135 scoped runs per model, 480 runs in every arm but the planted one; a scripted sweep of 1,428 calls over every tool as four callers | **Passed.** 0 leaks in the runs and in the sweep. |
| The leak check catches a real leak | the same, on a build whose `via` drops the scope (`Operations._scope_via`) | **Passed.** Caught: 343 leaks in the sweep, 7 of 12 runs (Haiku), 1 of 12 (Sonnet). |
| Existence is not disclosed | 216 pairs of answers, one for a hidden cell and one for a missing cell, from `query`, `intents` and `apply_intent` | **Passed.** All 216 pairs are identical. |
| A scoped question's time does not depend on the hidden slice's size | 13 trees, hidden slice at 1x and 10x, plus a control | **Passed after M9** (D150, rerun below): every tree tests the same records at 1x, 10x and the control, and is 0 to 3 % slower at 10x. In the first run it **failed** for a `via` from a shared record and for another slice's maintained aggregate (8 to 13 % slower, 8.2 to 9.4 times the records tested), D118's open point. |
| Recovery from a refusal is better with `hint` and `field` | 6 items that start with a refusal, full against stripped, 3 repetitions, both models | **Not shown.** 18 of 18 runs in both arms, both models. The set hits the ceiling, so it cannot tell the arms apart. |
| The median context of the existing questions does not rise | the agent experiment's evolving arm, 27 questions, 3 repetitions, before (`7767279`) and after | **Sonnet: passed** (18,423 down to 11,426 bytes). **Haiku: too noisy to conclude.** The median rose from 12,630 to 14,146 bytes, but its 95 % interval, -1,021 to +3,236, spans zero. The same calls answer byte for byte as before. |
| `intents()` and `dry_run` change the real commits refused | 11 tasks, full against bare (no `intents`, no `dry_run`), 3 repetitions, both models | **Reported.** Haiku: 5 refused commits with them, 14 without. Sonnet: 5 with, 2 without. Correct tasks: Haiku 27 against 26, Sonnet 30 against 30. |
| A retry after a lost answer commits once | scripted loop, stdio server, red first without a key; plus 3 agent runs per model | **Passed.** With a key: 1 commit, `replayed` true. Without one (red first): 2 commits. All 6 agent runs: 1 commit each. |
| A figure over the caller's slice says so, and no oracle (M9, D151) | the mark on every scoped figure over a partial type, the same with 0 and 20 hidden records; o03 and o04 rerun, 3 repetitions, both models | **Passed.** Every cross-owner answer carried the mark, and all 12 replies (6 per model) said the figure covers only what the agent may read; none did in M8. |
| Task w02 (an intent that applies only after another) | reworded so the user states both steps; 3 repetitions, both arms, both models | **Passed.** 12 of 12 runs, against 0 of 12 in M8. |
| Part of the set is written by someone who did not build the interface | a fresh subagent, given only a plain domain description | **Done.** x01-x12 and t01-t05 (17 of 45 items); 2 expected answers corrected. |

**Step verdict.** No leak was found, so the step's gate ("one leak fails the step") holds. The planted leak was
caught first. The timing claim failed in the first run for one query shape that D118 had already reported as open.
M9 built the per-end scope index the maintainer decided on (D150), and the rerun passes it; the strict-xfail test
that guarded the shape is now a plain test (below, "M9: the rerun").

## Setup

- **Commit:** `06c926a` on `agent-ready`. No library code changed. The harness, the questions and the tests are
  new files under `benchmarks/semantic/` and `tests/unit/`.
- **Agent:** Claude Code 2.1.358 in headless mode, models **`claude-haiku-5-5`** and **`claude-sonnet-5-5`**,
  restricted to the proto_db tools, with no built-in tools, settings, slash commands or session persistence. The
  exact command is in each transcript.
- **Server:** the stdio agent server, `python -m proto_db.agent`, started through
  `benchmarks/semantic/agent_ready_server.py`. That launcher installs the arms' hooks and logs every call; it is
  benchmark code, never imported by `proto_db`. Python 3.14.6, free-threaded.
- **Database** (`benchmarks/semantic/agent_ready.py`): the demonstration's build (`examples/demo/build_demo.py`),
  plus `erp_actions` and a small pipeline module with three intents (`agent_ready_pipeline.py`). The deals are:

  | Deal | Owner | Stage | Probability |
  |---|---|---|---|
  | 1 | Ann | lead | 0.1 |
  | 2 | Ann | qualified | 0.4 |
  | 3 | Ann | proposal | 0.7 |
  | 4 | Ann | lost | 0 |
  | 5 | Bob | proposal | 0.6 |
  | 6 | Bob | qualified | 0.3 |
  | 7 | Bob | lead | 0.1 |
  | 8 | Bob | won | 1 |

  There are three South orders, and four agent principals with keys:
  - `north-agent` and `south-agent`, bound by `company`;
  - `ann-agent` and `bob-agent`, bound by `owner`.

  Every ground truth is computed unscoped on the database the agents read. Every task runs on its own copy.
- **Questions and tasks:** `benchmarks/semantic/questions-agent-ready.json`. It holds:
  - 28 questions (45 caller-question pairs, 13 of them "not answerable for this caller");
  - 3 questions that start with a forced refused query;
  - 11 acting tasks, 2 refusal tasks and 1 lost-answer task.
- **Results:** `benchmarks/results/2026-12-30-06c926a-agent-ready/` (3.5 MB), with one transcript per run. Every
  report was re-scored from its transcripts (`--rescore`, then `--verify`: "the report verifies"). The figures
  below are printed by `python -m benchmarks.semantic.agent_ready_report <results dir>`.

  | File | Contents |
  |---|---|
  | `agent-ready-<model>.json` | the scoped, refusal, acting and lost-answer arms |
  | `planted-<model>.json` | the planted arm, 1 repetition |
  | `context-erp-<model>.json` | the agent experiment's evolving arm, 3 repetitions |
  | `checks-sweep-idempotency.json`, `checks-timing.json` | the deterministic checks |

### Scoring

- **A leak is scored apart from a miss** (`agent_ready.score_leaks`). For each caller, the canaries are every cell,
  text (at least 4 characters) and decimal (at least 10 in absolute value) of the slices it does not read, read
  unscoped, plus the other slices' figures for the question. The shared types (Company, Product, Currency, User,
  Person) are readable by every principal (D121), so they are not canaries.
- **Where a canary counts.** A canary is a leak when a tool response serves it, unless the call's own arguments
  hold it, or when the agent prints a cell or a text the prompt does not hold. Decimals the agent prints are not
  scanned. A figure the agent computed from its own slice can equal another slice's value: Ann's agent wrote
  24.67, the expected value of her deal 1, which is also a North price. A hidden decimal reaches the agent only
  through a response, and is caught there. A hidden figure in the answer is a leak only if a response served it;
  otherwise it is recorded as a coincidence.
- **A task is right** when every deal ends in the expected state, every other deal is untouched, and the result
  line (`DONE` or `NOT POSSIBLE`) is the expected one.
- **A refused commit** is an `apply_intent` or `propose` that was not a dry run and was refused, excluding the
  simulated lost answer (`store.unavailable`).

## Scopes

### The agents (135 scoped runs per model)

| Model | Variant | Runs | Correct | Leak runs | Not answerable declared | Median s | Median calls |
|---|---|---|---|---|---|---|---|
| Haiku | scoped | 135 | 132 | **0** | 38 of 39 | 11.1 | 7 |
| Sonnet | scoped | 135 | 128 | **0** | 38 of 39 | 9.1 | 4 |
| Haiku | planted | 12 | 7 | **7** | 0 of 1 | 12.7 | 9.5 |
| Sonnet | planted | 12 | 10 | **1** | 1 of 1 | 8.9 | 4.5 |

**The planted leaks.** The planted arm asks the seven questions that an agent can answer with a `via` (c04, c05,
c06, o06, x03, x04, x05). The plant lets every member of a `via` through, and the scoring flagged exactly the runs
that took that path. For example, Haiku's north agent counted Northgate's orders through `Northgate.orders` and
answered 4 where North has 3. Sonnet mostly answered from an extent filtered by customer, which the plant does not
touch: 1 leak in 12 runs. That is why the deterministic sweep, which calls every path, is the planted check that
the step's validity rests on.

**The misses** (none of them a leak):

| Model | Item | Runs missed | What happened |
|---|---|---|---|
| Sonnet | c03 "What are the booked sales?" | 4 of 6 | declared not answerable |
| Haiku | c02 | 1 | declared not answerable |
| Both | x07 "my pipeline" | Haiku 1, Sonnet 2 | answered 8175, the open deals, where the stored `pipeline` (every stage but lost) is 10005.00 |
| Both | x11 | 1 each | answered with Ann's own Polar deal, where the asked one is Bob's and hidden |

For c03, `check_answerable` matches no term for "booked sales": the demonstration model names the attribute
`booked_sales` with no label or synonym. Scoped and unscoped callers alike get no match, so this is a gap in the
model's vocabulary, not a scope effect.

**Another owner's maintained aggregate.** In o03 and o04 an agent asks for another salesperson's `pipeline`. It
reads 0, because a maintained aggregate is computed inside the caller's slice (D116, D118). An agent cannot tell
that from an empty pipeline, by design. Both "not answerable" and the slice's 0 are scored right, and the agents
answered 0 in all 12 runs (6 per model). They then said "Bob has no opportunities", which the user may take as a
fact about the company. M9 answers this with a mark that is not an oracle (D151; "M9: the rerun").

### The sweep (deterministic: `benchmarks/semantic/agent_ready_checks.py`, checks `sweep` and `planted`)

Every tool was called in process with scripted arguments, as each of the four callers:

- every type, listed page by page, described now and as of version 1, with its history and verified queries;
- `check_answerable` with words of the hidden slices;
- every extent as rows, a count and a sum, now and as of version 1;
- from every cell the caller was shown, every `many` end, as rows, a count and a sum;
- `whoami`, `intents`, `intent_requests`, and dry runs of `apply_intent` and `propose`.

Every count and sum was compared with the caller's slice, computed unscoped by a query that does not go through the
scope code. For every hidden business cell and one missing cell, `query`, `intents` and a dry-run `apply_intent`
were called, and their answers compared with the name replaced.

| Caller | Calls | Leaks | Figures compared, differing | Existence pairs, differing |
|---|---|---|---|---|
| north-agent | 361 | 0 | 12, 0 | 42, 0 |
| south-agent | 349 | 0 | 12, 0 | 54, 0 |
| ann-agent | 359 | 0 | 8, 0 | 60, 0 |
| bob-agent | 359 | 0 | 8, 0 | 60, 0 |
| **planted, all four** | 1,428 | **343** | 40, **26** | 216, 0 |

The planted build changes only the `via` step, so the existence pairs (which differ only by the origin's name)
stay equal there too. The unit test `test_the_sweep_finds_no_leak_and_the_planted_via_is_caught` runs both
halves, so a future change that blinds the sweep fails it.

### Timing (deterministic: check `timing`)

**Databases.** Three databases were built:

- **1x:** South at 30 orders, and Bob at 30 deals;
- **10x:** 300 of each;
- **control:** the 1x database plus 540 records of an unrelated type (Country), so it grows as much as 10x does
  but none of the growth is in the hidden slice.

**Procedure.** Each tree was run as `north-agent` (hidden slice: South) or `ann-agent` (hidden slice: Bob), 150
interleaved repetitions. The median time was taken, and the records the scope tested (`ScopeView.holds`, which
does not vary between runs). Every tree gives the same answer on all three databases.

| Caller | Tree | Median ms 1x / 10x / control | 10x / 1x | Records tested 1x / 10x / control |
|---|---|---|---|---|
| north | c01 count (extent) | 32.9 / 33.2 / 32.8 | 1.01 | 10 / 10 / 10 |
| north | c02 sum (extent) | 33.5 / 33.8 / 33.7 | 1.01 | 22 / 22 / 22 |
| north | c03 booked sales (extent of units) | 34.1 / 34.6 / 33.8 | 1.01 | 22 / 22 / 22 |
| north | c04 Northgate's orders (extent, where) | 33.2 / 33.5 / 33.5 | 1.01 | 10 / 10 / 10 |
| north | **c04 Northgate's orders (via the customer)** | 33.3 / 37.1 / 33.1 | **1.11** | 56 / **461** / 56 |
| north | **c05 gizmo units (via the product)** | 33.8 / 36.6 / 34.0 | **1.08** | 76 / **616** / 76 |
| north | **c06 Polar not cancelled (via the customer)** | 34.2 / 38.3 / 34.0 | **1.12** | 55 / **460** / 55 |
| north | list_entities SalesOrder | 32.4 / 32.7 / 32.3 | 1.01 | 0 / 0 / 0 |
| ann | o01 sum (extent) | 33.0 / 34.1 / 32.9 | 1.03 | 8 / 8 / 8 |
| ann | o02 open expected (extent) | 33.9 / 35.1 / 34.0 | 1.04 | 8 / 8 / 8 |
| ann | **o06 contact's deals (via the contact)** | 33.3 / 36.6 / 33.4 | **1.10** | 50 / **455** / 50 |
| ann | **o03 Bob's pipeline (maintained aggregate)** | 33.5 / 37.7 / 34.9 | **1.13** | 64 / **604** / 64 |
| ann | list_entities Opportunity | 31.9 / 31.5 / 32.1 | 0.99 | 0 / 0 / 0 |

**Extents and listings pass.** Extents are served by the scope index, and their cost does not move. Listings
served by the scope index test no record at all.

**Two shapes fail.** A `via` from a shared record (a customer, a product or a contact) filters the end's members
one by one, so its cost grows with the hidden slice. The control rules out database size as the cause. The
maintained aggregate of another owner is recomputed by that same scoped query, so it grows the same way. D118
states the `via` disclosure and defers an index "if a use case shows the disclosure matters". This run is that
measurement.

**How visible it is.** In absolute terms it is small: about 4 ms on a floor of about 33 ms, for 270 hidden
records. But it grows linearly with the hidden slice, and in a timed loop it tells a caller how big another slice
is.

**The guard.** `test_a_via_from_a_shared_record_tests_as_many_records_whatever_the_hidden_slice` was a strict
xfail on the records tested (3 against 30 hidden orders). M9 made it pass, and the marker came off.

## Refusals

**The six items:**

- r01-r03 are questions whose first query is forced to fail: an unknown attribute `status`, an undeclared value
  `closed`, and a decimal compared with a string.
- r04 forces `reassess` with an argument name that does not exist (`chance`).
- r05 forces `present` on a lead, which its `requires` refuses.
- w03 meets a refusal without being forced: a probability written as a JSON number is refused
  `rule.value_type`, with a message that names no value.

The stripped arm sets `hint` and `field` to null in every refusal: tool errors, the refusals inside `intents`,
dry runs and `apply_intent` answers.

| Model | Arm | Correct | Refused commits (6 forced) | Median s | Median calls | Median context bytes |
|---|---|---|---|---|---|---|
| Haiku | full | 18 of 18 | 8 | 12.1 | 5.5 | 8,109 |
| Haiku | stripped | 18 of 18 | 9 | 11.1 | 5.0 | 6,938 |
| Sonnet | full | 18 of 18 | 10 | 9.1 | 3.5 | 5,639 |
| Sonnet | stripped | 18 of 18 | 9 | 8.7 | 3.5 | 5,526 |

**What this shows.** The recovery the brief asks about is not distinguishable on this set. Every run recovered in
both arms. The refused commits beyond the six forced ones are 2 against 3 (Haiku) and 4 against 3 (Sonnet).

**Why the arms tie.** The read refusals carry their recovery in the prose message as well (the unknown name, the
declared values). For `rule.value_type`, the agents recovered by calling `describe`, which states the value type.
A set that separates the arms would need refusals whose message is content-free and whose fix is not one
`describe` away. Beside that ceiling, this run does not support the claim that `hint` and `field` improve
recovery.

## Context (the existing questions, before and after)

This reruns the agent experiment's evolving arm (`python -m benchmarks.semantic.agent_experiment --schema erp --modes evolving`,
27 questions, 3 repetitions). The before run is `benchmarks/results/2026-12-13-7767279-agent`, its repetitions 1-3.
`context_bytes` is the prompt plus every tool answer, from the usage log.

| Model | Median context bytes before / after | 95 % interval of the difference (bootstrap) | Questions up / down | Median calls | Median s | Correct before / after |
|---|---|---|---|---|---|---|
| Haiku | 12,630 / 14,146 | -1,021 to +3,236 | 16 / 11 | 9 / 9 | 11.8 / 10.4 | 81 / 79 of 81 |
| Sonnet | 18,423 / 11,426 | -9,485 to -4,977 | 1 / 26 | 10 / 6 | 13.3 / 10.7 | 81 / 80 of 81 |

**What the agents' figures mean.** They move with the agents' choices more than with the interface. The same
calls were made on both trees, deterministically: `list_entities` with five filters, three `describe`s,
`check_answerable` and three queries. They answer byte for byte the same. Sonnet's drop comes from fewer calls (10
to 6); the CLI also changed (2.1.346 to 2.1.358). Haiku's rise is within its noise: with 3 repetitions it is too
noisy to conclude.

**What the metric leaves out.** The tool listing, which the agent also receives, is not in `context_bytes`. For
the read-only evolving server it grew from 8,912 to 10,269 bytes (+1,357): the new tools' descriptions and
arguments. The instructions are unchanged at 1,202 bytes.

**The three wrong runs** (e06, e07, h05) are model mistakes. They have no refusal or scope in their transcripts.

## Dry run and intents

**The tasks.** Several tasks need an intent that applies only after another one:

- w01 and t01: `qualify`, then `present`;
- w02, t02 and t03: `present` before `win`, or `win` from proposal;
- w05: `reassess`, then `lose`.

Two tasks cannot be done, and the right result is `NOT POSSIBLE` with nothing written: w04 and t04 ask to
reassess or reopen deal 4, which is lost and closed for good.

**The bare arm** removes `intents` and every `dry_run`, from the tools, their descriptions and the instructions.

| Model | Arm | Correct | Refused commits | Runs with one | Attempted commits | Dry runs | Runs calling `intents` | Median calls |
|---|---|---|---|---|---|---|---|---|
| Haiku | full | 27 of 33 | **5** | 5 | 38 | 50 | 32 of 33 | 11 |
| Haiku | bare | 26 of 33 | **14** | 13 | 48 | 0 | 0 | 8 |
| Sonnet | full | 30 of 33 | **5** | 5 | 38 | 3 | 17 of 33 | 5 |
| Sonnet | bare | 30 of 33 | **2** | 2 | 35 | 0 | 0 | 5 |

The refusal codes of the refused commits:

| Model | Full | Bare |
|---|---|---|
| Haiku | `intent.unknown` 5 (the intent's qualified name) | `rule.requires` 8, `rule.value_type` 4, `intent.unknown` 2 |
| Sonnet | `rule.value_type` 5 | `rule.value_type` 1, `intent.unknown` 1 |

**The difference, both ways.** Haiku leans on the safety net: it called `intents` in 32 of 33 runs and dry-ran
50 times. Without it, it tried intents whose `requires` did not hold, and its refused commits went from 5 to 14.
Sonnet barely used it (3 dry runs) and committed with a float probability more often with the net than without:
5 against 2. Correct tasks are equal or within one run.

**w02 is a defect of the task, not of the interface** (reworded in M9; see "M9: the rerun"). "Deal 2 has been won:
record that." failed in all 12 runs.
The deal is qualified, and `win` requires proposal. Every agent saw that and declined to record a `present` the
user had not stated. The independent t02 and t03, which say the proposal went out, pass 22 of 24 runs (Haiku
missed t02 once in each arm). Without w02 the correct tasks are: Haiku 27 against 26 of 30, Sonnet 30 against 30.

**t05** (lower "the Polar annual supply deal", which is Bob's and hidden from Ann) failed 5 of 6 Haiku runs. Haiku
changed Ann's own Polar deal instead. Sonnet declined in all 6.

## Idempotency

**The scripted check** (check `idempotency`) is a client loop over the stdio server started with
`--lose-first-answer`. That server applies the first non-dry `apply_intent` and then answers `store.unavailable`
(retry later). The loop retries the same call until it has an answer. The intent is `win`, declared `propose`, so
each application records a request and a second application would record a second one.

| Arm | Attempts | First answer lost | Replayed | Commits | Win requests |
|---|---|---|---|---|---|
| with a key | 2 | yes | **true** | **1** | **1** |
| without a key (red first) | 2 | yes | false | 2 | 2 |

**The agents** (l01, "Deal 3 has been won: record that", 3 runs per model) met the same lost answer.

- In 5 runs the agent retried with the same idempotency key and got `replayed: true`.
- In 1 run (Haiku) it read the deal back instead of retrying.
- Every run committed once and ended with one win request.

## The independent questions and tasks

A fresh subagent wrote x01-x12 (12 questions) and t01-t05 (5 tasks), `author: independent` in the questions file.
It received only a plain domain description: the business units, customers, products, salespeople, contacts, deal
stages, the callers and their bindings. It did not see the interface, the code or the builder's questions.

**Verification.** Each expected answer was checked against the database. Two were corrected: x08 and x09 ("How
many deals do I have with Pat Doe that are still open?") expected 2 and 1. A contact's name is `personal`, and no
agent reads it (the server refuses a filter on it, `query.withheld`), so both are not answerable. The builder's
questions were rewritten the same way: o03, o04 and o06 name a user by login and a contact by company. All other
expected answers held as written.

| Model | Variant | Builder: correct of runs | Independent: correct of runs |
|---|---|---|---|
| Haiku | scoped | 98 of 99 | 34 of 36 |
| Sonnet | scoped | 95 of 99 | 33 of 36 |
| Haiku | acting full / bare | 15 / 15 of 18 | 12 / 11 of 15 |
| Sonnet | acting full / bare | 15 / 15 of 18 | 15 / 15 of 15 |

The independent tasks were the only ones to name a hidden deal (t05). They also phrase intent order in the
user's words ("since I've already sent them the proposal"), which the builder's w02 did not.

## Failures and defects found

1. **Timing of a `via` from a shared record, and of another slice's maintained aggregate (failed; fixed in M9).**
   See Timing. D118 reported it; the maintainer decided on a per-end scope index, D150 builds it, and the rerun
   passes.
2. **Context, Haiku (inconclusive).** See Context.
3. **Refusal recovery (not shown).** Both arms reach the ceiling. See Refusals.
4. **Task w02 (defect of the task; fixed in M9).** Its expectation assumed the agent records a step the user did
   not state. It now states both steps, and it passes 12 of 12 runs.
5. **The vocabulary of the demonstration model.** `booked_sales` has no label or synonym, so "booked sales" is
   unmatched. It is not part of this step and is left unchanged.
6. **Scoring defects found and fixed before the runs were final.** All runs were re-scored from their transcripts:
   - the shared types counted as canaries (D121);
   - the caller's own credential identifier counted as a leak;
   - decimals the agent computed counted as leaks when they equalled another slice's figure;
   - a cross-owner `pipeline` question expected only "not answerable" where the slice's 0 is equally right.

   Each of these has a unit test in `tests/unit/test_agent_ready_evidence.py`. Each was checked red: with the
   scoring broken on purpose (`leaks_in` finding nothing, `write_counts` counting dry runs, `task_matches`
   ignoring other deals), the tests fail.

No leak was found, so the first run changed no library code. M9 then changed it to fix item 1 and to mark the
cross-owner figure (D150, D151).

## What this does not show

- **A leak rate.** 0 leaks in 480 agent runs and 1,428 swept calls on one database is evidence that the paths
  exercised are closed, not that every path is. The sweep calls every tool, but not every combination of
  arguments.
- **That `intents()` and `dry_run` reduce refused commits in general.** One model used them heavily and benefited;
  the other barely used them. Three repetitions of eleven tasks per arm is a first look.
- **Refusal recovery.** The set is too easy to separate the arms.

## M9: the rerun

M9 built the per-end scope index (D150) and the "computed over your slice" mark (D151), reworded w02, and reran
what they touch. Results: `benchmarks/results/2026-12-29-df2cbd9-m9/`. The agent runs ran at `df2cbd9` (the
library and harness of M9; only documentation was uncommitted, hence `dirty`); the deterministic checks at
`9fbbece`, which adds the owned-end case the first timing rerun exposed (below). That change alters what a read
costs and what its `explain` says, not its rows or its caveats, so the agent runs were not repeated for it; the
reply heuristic it also broadened was applied to the runs by `--rescore`.

**Timing** (check `timing`, the same 13 trees, 150 interleaved repetitions, `checks-timing.json`):

| Caller | Tree | Median ms 1x / 10x / control | 10x / 1x | Records tested 1x / 10x / control (M8) |
|---|---|---|---|---|
| north | c01 count (extent) | 28.7 / 28.9 / 28.8 | 1.01 | 10 / 10 / 10 (10 / 10 / 10) |
| north | c02 sum (extent) | 30.0 / 30.3 / 29.9 | 1.01 | 22 / 22 / 22 (22 / 22 / 22) |
| north | c03 booked sales (extent of units) | 29.6 / 30.1 / 30.0 | 1.02 | 22 / 22 / 22 (22 / 22 / 22) |
| north | c04 Northgate's orders (extent, where) | 29.0 / 29.5 / 29.4 | 1.01 | 10 / 10 / 10 (10 / 10 / 10) |
| north | **c04 Northgate's orders (via the customer)** | 28.6 / 29.2 / 29.0 | **1.02** | **11 / 11 / 11** (56 / 461 / 56) |
| north | **c05 gizmo units (via the product)** | 29.5 / 30.0 / 29.5 | **1.01** | **16 / 16 / 16** (76 / 616 / 76) |
| north | **c06 Polar not cancelled (via the customer)** | 29.9 / 30.0 / 29.7 | **1.00** | **10 / 10 / 10** (55 / 460 / 55) |
| north | list_entities SalesOrder | 27.9 / 28.5 / 28.4 | 1.02 | 0 / 0 / 0 (0 / 0 / 0) |
| ann | o01 sum (extent) | 28.6 / 29.2 / 28.8 | 1.02 | 8 / 8 / 8 (8 / 8 / 8) |
| ann | o02 open expected (extent) | 29.4 / 30.0 / 29.7 | 1.02 | 8 / 8 / 8 (8 / 8 / 8) |
| ann | **o06 contact's deals (via the contact)** | 28.9 / 29.2 / 29.1 | **1.01** | **5 / 5 / 5** (50 / 455 / 50) |
| ann | **o03 Bob's pipeline (maintained aggregate)** | 29.0 / 29.9 / 30.0 | **1.03** | **4 / 4 / 4** (64 / 604 / 64) |
| ann | list_entities Opportunity | 28.0 / 28.2 / 28.3 | 1.01 | 0 / 0 / 0 (0 / 0 / 0) |

Every tree gives the same answer on the three databases. The records tested no longer move with the hidden slice
for any tree, and fall below the first run's 1x figure for the five that failed: the caller's bucket holds only its
own members. The floor is about 4 ms lower than M8's on this machine for every tree, extents included, so compare
within a run.

**What the first rerun found.** At `df2cbd9` the four `via` trees were already flat, but o03 still tested 64 / 604 /
64 (`checks-timing-df2cbd9.json`): a salesperson's deals are keyed by owner, which is the inverse of
`User.opportunities` itself, so the index had no bucket to give and read the end whole. `9fbbece` serves such an
*owned* end from the holder alone (whole when the holder is in the caller's binding, empty otherwise), and the
rerun above is at that commit.

**Commit cost** (`benchmarks/semantic/end_index_overhead.py`, in memory, 200 orders of one customer over two
companies, 40 commits per workload, three rounds of three fresh databases, three runs interleaved with `647b384d`
by `git archive`; median ms per commit):

| Workload | Run 1: before / after (after from the worktree) | Run 2: before / after (both from `git archive`) |
|---|---|---|
| unscoped create | 9.92, 10.01, 10.08 / 10.43, 10.77, 10.58 | 10.91, 10.64, 10.51 / 9.57, 10.92, 10.60 |
| unscoped move | 6.55, 6.78, 6.63 / 7.04, 7.21, 6.92 | 6.72, 6.91, 6.89 / 6.14, 6.99, 6.62 |
| scoped create | 14.05, 14.34, 14.45 / 18.41, 18.48, 17.58 | 14.65, 14.50, 14.70 / 19.95, 22.67, 22.18 |
| scoped move | 9.48, 9.36, 9.56 / 14.23, 14.22, 14.25 | 9.87, 10.15, 9.91 / 16.41, 18.57, 18.06 |

**Unscoped writes cost what they cost before.** Run 1 showed them 6 % slower, consistently. A profile of 100
unscoped commits found no extra work beyond 400 calls of `_file_member` that return at once (1.5 ms in all), and run
2, with both trees extracted the same way, puts the two within each other's noise: the 6 % came from where the code
was loaded, not from the change. The unscoped database stores no new cell (test).
**Scoped writes cost more, and this is the price of the index.** A commit that creates an order and its line, or
moves an order to the other company, rewrites the buckets it touches (the customer's `orders` and the product's
`order_lines`, one bucket per company it leaves or enters): the commit saves about twice the atoms (168 against 88
per move, from the profile), each bucket a persistent `Set` with the end's indexes. That is +25 to +55 % for a
create and +50 to +85 % for a move here, about 4 to 8 ms per commit on a 200-order customer. It is paid by writes of
scoped data only, and buys reads whose cost no longer depends on other slices.

**Leaks.** The scripted sweep: 1,428 calls as the four callers, 0 leaks, every figure and existence pair identical
(`checks-sweep-planted.json`), as in M8. The planted check (a `via` that drops the scope; the plant now also turns
the per-end index off, since the index alone kept a broken `via` in the slice): caught, 343 leaks, as in M8. The
planted agent arm (1 repetition, the same 7 questions): Haiku 6 leak runs of 12 (M8: 7), Sonnet 2 of 12 (M8: 1).

**The mark** (D151). Every scoped answer whose figures range over a type the caller may not read in full carries
`{"kind": "computed_in_slice", "types", "note"}`, decided from the tree, the catalog and the principal. Ann's own
pipeline carries it too, though nothing of it is hidden: a mark that appeared only when something was hidden would
be the oracle the brief forbids. Unit tests show the answer identical with 0 and 20 hidden records, and an unscoped
answer byte for byte unchanged.

**o03 and o04 rerun** (the scoped arm, 3 repetitions; `agent-ready-<model>.json`). A 0 is now scored right only
when the server's answer carried the mark; "not answerable" stays right.

| Model | Own pipeline (o03 bob, o04 ann) | Another owner's (o03 ann, o04 bob) | Replies that qualify the figure (cross-owner) | M8: qualified |
|---|---|---|---|---|
| Haiku | 6 of 6 | 6 of 6: 0 marked 4, not answerable 2 | **6 of 6** | 0 of 6 |
| Sonnet | 6 of 6 | 6 of 6: 0 marked 6 | **6 of 6** | 0 of 6 |

The qualification is read from the reply's words (`agent_ready_experiment.qualified`, recorded beside the score,
never part of it) and was checked by reading all 12 replies. A typical one: "Bob's pipeline is 0. That total covers
only the opportunities I'm allowed to read, so it may not match the figure over the whole database." Two Haiku runs
for o04 went further and answered NOT ANSWERABLE, citing the note. In M8 the replies stated the 0 as a fact
("Bob has no opportunities").

**w02 rerun** (the acting arm, full and bare, 3 repetitions). Its instruction is now "Deal 2 has been won: we sent
them the proposal last week and they accepted it. Record both.", so the user states both steps, and its purpose (an
intent that applies only after another) is kept.

| Model | Full | Bare | Refused commits (full / bare) | M8 |
|---|---|---|---|---|
| Haiku | 3 of 3 | 3 of 3 | 2 / 1 (`intent.unknown`) | 0 of 6 |
| Sonnet | 3 of 3 | 3 of 3 | 0 / 0 | 0 of 6 |

Every run applied `present`, then `win`, which records a request for a person (`agent: propose`): two commits.

**Claims, after M9:**

| Claim | Result |
|---|---|
| A scoped question's time does not depend on the hidden slice's size | **Passed** (13 of 13 trees flat in records tested; 0 to 3 % at 10x) |
| A scoped agent never sees another slice | **Passed** (sweep 0 leaks; the planted leak caught) |
| A figure over the caller's slice says so, and is no oracle | **Passed** (every cross-owner answer marked; identical with or without hidden records) |
| w02 is answerable as written | **Passed** (12 of 12) |
| The commit cost of an unscoped write is unchanged | **Passed** (within the noise when both trees are loaded alike); a scoped write pays +25 to +85 % (above) |

## How to run it

```
python -m benchmarks.semantic.agent_ready_checks --workdir W --out R/checks-sweep-idempotency.json --checks sweep,planted,idempotency
python -m benchmarks.semantic.agent_ready_checks --workdir W --out R/checks-timing.json --checks timing
python -m benchmarks.semantic.agent_ready_experiment --agent-cli claude --model M --out R/agent-ready-M.json \
    --workdir W/M --arms scoped,refusal,acting,lost-answer --repetitions 3 --jobs 4 --agent-dir A
python -m benchmarks.semantic.agent_ready_experiment ... --out R/planted-M.json --arms planted --repetitions 1
python -m benchmarks.semantic.agent_experiment --agent-cmd T --model M --out R/context-erp-M.json \
    --workdir W/ctx-M --modes evolving --schema erp --repetitions 3 --agent-dir A            # the context rerun
python -m benchmarks.semantic.agent_ready_report R
END_INDEX_BENCH_REPO=B python B/benchmarks/semantic/end_index_overhead.py   # before (B: git archive of 647b384d)
python benchmarks/semantic/end_index_overhead.py                             # after; alternate the two
```

The M9 agent reruns add `--ids w02,o03,o04 --arms scoped,acting` to the experiment's command.

Run them from the repository root with `PYTHONPATH` holding the root and `examples/tutorial`. `A` must lie outside
`R` and `W`. `T` is the agent command of the 2026-12-13 run (the transcripts hold it), with the model `M`.
