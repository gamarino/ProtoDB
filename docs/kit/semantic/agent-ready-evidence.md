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
| A scoped question's time does not depend on the hidden slice's size | 13 trees, hidden slice at 1x and 10x, plus a control | **Failed** for a `via` from a shared record, and for another slice's maintained aggregate: 8 to 13 % slower, 8.2 to 9.4 times the records tested. **Passed** for extents and listings. The `via` case is D118's known open point. |
| Recovery from a refusal is better with `hint` and `field` | 6 items that start with a refusal, full against stripped, 3 repetitions, both models | **Not shown.** 18 of 18 runs in both arms, both models. The set hits the ceiling, so it cannot tell the arms apart. |
| The median context of the existing questions does not rise | the agent experiment's evolving arm, 27 questions, 3 repetitions, before (`7767279`) and after | **Sonnet: passed** (18,423 down to 11,426 bytes). **Haiku: too noisy to conclude.** The median rose from 12,630 to 14,146 bytes, but its 95 % interval, -1,021 to +3,236, spans zero. The same calls answer byte for byte as before. |
| `intents()` and `dry_run` change the real commits refused | 11 tasks, full against bare (no `intents`, no `dry_run`), 3 repetitions, both models | **Reported.** Haiku: 5 refused commits with them, 14 without. Sonnet: 5 with, 2 without. Correct tasks: Haiku 27 against 26, Sonnet 30 against 30. |
| A retry after a lost answer commits once | scripted loop, stdio server, red first without a key; plus 3 agent runs per model | **Passed.** With a key: 1 commit, `replayed` true. Without one (red first): 2 commits. All 6 agent runs: 1 commit each. |
| Part of the set is written by someone who did not build the interface | a fresh subagent, given only a plain domain description | **Done.** x01-x12 and t01-t05 (17 of 45 items); 2 expected answers corrected. |

**Step verdict.** No leak was found, so the step's gate ("one leak fails the step") holds. The planted leak was
caught first. The timing claim fails for one query shape that D118 had already reported as open. Fixing it needs
a per-end scope index, a design and format decision that the brief leaves to the maintainer, so this run does not
make it. A strict-xfail test guards that shape (below).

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
fact about the company. This is reported, not decided: it is what hiding existence implies. A caveat in the
answer would have to avoid becoming an oracle.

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

**The guard.** `test_a_via_from_a_shared_record_tests_as_many_records_whatever_the_hidden_slice` is a strict
xfail on the records tested (3 against 30 hidden orders). It turns red the day the `via` stops depending on the
hidden slice, so that day the marker comes off.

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

**w02 is a defect of the task, not of the interface.** "Deal 2 has been won: record that." failed in all 12 runs.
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

1. **Timing of a `via` from a shared record, and of another slice's maintained aggregate (failed, open).** See
   Timing. D118 already reports it; it needs a maintainer decision on a per-end scope index. The strict-xfail test
   records it.
2. **Context, Haiku (inconclusive).** See Context.
3. **Refusal recovery (not shown).** Both arms reach the ceiling. See Refusals.
4. **Task w02 (defect of the task).** Its expectation assumes the agent records a step the user did not state.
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

No leak was found, so no library code was changed.

## What this does not show

- **A leak rate.** 0 leaks in 480 agent runs and 1,428 swept calls on one database is evidence that the paths
  exercised are closed, not that every path is. The sweep calls every tool, but not every combination of
  arguments.
- **That `intents()` and `dry_run` reduce refused commits in general.** One model used them heavily and benefited;
  the other barely used them. Three repetitions of eleven tasks per arm is a first look.
- **Refusal recovery.** The set is too easy to separate the arms.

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
```

Run them from the repository root with `PYTHONPATH` holding the root and `examples/tutorial`. `A` must lie outside
`R` and `W`. `T` is the agent command of the 2026-12-13 run (the transcripts hold it), with the model `M`.
