# Second review round: chapters 6 to 11, the queries tutorial and the semantic limits (December 2026)

The second learner review of the [tutorial immersion design](../../superpowers/specs/2026-12-29-tutorial-immersion-design.md)
(section 8 named it as the next step), made by the method of the
[first round](2026-12-complete-tutorial.md). **The maintainer has not reviewed the chapters;** the readers were
played by fresh subagents with no other context. No outside reader has reviewed them yet.

## Protocol

Four fresh subagents were dispatched in parallel. Each was given the pages and a persona, not the writers' opinions.
The rules were the first round's: read the pages in order; read no source code, spec, design document, test or
decision log; modify nothing; a chapter's script may be run. The experts could also write scratch programs that use
only the API the pages show, to test a claim. Each reported: (1) every place it could not follow, quoting the
sentence; (2) every term needed before it was explained; (3) what it could do at the end; (4) the chapter's central
questions, answered in its own words; (5) the exercises: could it solve them, and do the solutions answer them;
(6) the "What this does not do" sections: what is unclear, wrong or missing; (7) where prior knowledge helped or
misled; (8) any statement it believes is wrong.

| Reader | Persona | Pages |
| --- | --- | --- |
| A | Newcomer: a Python programmer who knows SQL (PostgreSQL) and an ORM, has never used an object database, a cluster, consensus or vector search | Complete tutorial, chapters 6 to 11, with the glossary and "Coming from SQL" |
| B | Expert: a database engineer who knows PostgreSQL internals, ZODB, Raft and Paxos, vector indexes | Complete tutorial, chapters 6 to 11, with the glossary and "Coming from ZODB" |
| C | Newcomer: a SQL and ORM programmer who has written ordinary queries and never designed an index | Queries tutorial (README, chapters 1 to 7); then, as a second task, the semantic tutorial's README, each chapter's opening and its "What this does not do" section (findings S1 to S51) |
| D | Expert: query planning and execution, LINQ, isolation and phantoms; for the second task widened to semantic layers, knowledge graphs, temporal databases and MCP | Queries tutorial; then the same semantic sections as C (findings S1 to S44) |

They read the chapters at commit `f65c78b` (the queries tutorial and chapters 6 to 11), and at `40cc700` for the
semantic sections. Their reports are below, verbatim.

## How the findings were resolved

The 490 findings (A 134, B 92, C 70 and S1 to S51, D 99 and S1 to S44) were resolved by six writers, one per group
of chapters, each played by a fresh subagent working from the reports. Each writer checked every claim against the
code before changing the text (reading `proto_db/` and the decision log, and running scratch programs), reproduced
every measurement a reviewer quoted before relying on it, and recorded a disposition for each finding: **Fixed**,
**Answered** (the text already answered it, or now does), **Declined** (with the reason) or **No change asked**
(findings that report what the reader could do or where prior knowledge helped). Edits to pages shared by several
chapters (the glossary, the two comparison pages, the READMEs) were proposed by the writers and applied once. No
library code was changed; behaviours that surprised the readers are stated in the chapters' limits.

Across the six groups: nearly every finding was fixed; a handful were answered by text that already said it; four
were declined in part (a fourth exercise where the chapter shape allows three, a tie case that would need new data,
an exercise that would need pinned network timing, and `hnsw`'s tuning parameters, left to the reference), each with
a smaller fix instead.

## What the review found beyond the text

Checking the findings against the code found statements the chapters made that were wrong, and behaviours of the
code that a reader would not expect. Each is now stated where it belongs; none was fixed in the library in this
round, and they are listed for the maintainer:

- **Structural rules are checked on writes through the semantic session only.** A raw `tr.set_mutable` of an
  entity's cell commits a probability of 2 and a number written as a word (decisions D77 and D84 say raw writes
  stay outside every semantic check), and `audit` refuses a structural rule, so only a query finds what such a
  write left. Several pages said "on every path that writes"; they are corrected (semantic chapter 4 states the
  limit once, with a run).
- **A directory without `space.root` opens as an empty space**, and `FileStorage` creates a missing directory, while
  `verify` refuses such a directory (complete chapter 7).
- **`flush` durability after a power loss can leave the whole space unopenable**, not only lose recent commits: the
  nearest PostgreSQL setting is `fsync = off`, not `synchronous_commit` (chapter 7, glossary).
- **The module load order was described wrongly.** The rule is: place the modules one at a time, each time the one
  whose name sorts first among those whose dependencies are placed; "the name that sorts last wins" was false
  (chapter 8). **Queries and indexes do not see values inherited from parents or defaults** (decision D62).
- **Installed modules cannot change their declarations** (ruling R263, "module evolution is designed, not built"):
  semantic chapter 5 said the opposite and is corrected; chapter 6 gives the rollout.
- **A vector search conflicts with every concurrent write to its collection; a filtered `ivf_flat` search stays
  approximate; zero vectors are accepted under cosine; a wrong-dimension query gets a misleading message** (chapter 9).
- **A cluster with its object store down keeps acknowledging commits and reports healthy**, with an unbounded local
  backlog unless `backlog_limit_bytes` is set; a check-then-act on a linearizable read is a race (chapter 10).
- **Queries:** `!=` and `~(==)` differ on absent attributes; ranges never cross value kinds; adding `order_by` on an
  indexed attribute widens a lookup to a whole-collection read; a filtered pager reads its whole result when created
  and when resumed; the planner sorts above an `IndexRange` already in key order (queries chapters 1 to 7).
- **Semantic:** a `change_type` whose conversion changes values leaves a maintained aggregate over the field stale,
  backfill included (chapter 11); two conflicting defined concepts make the attribute vanish with a refusal that does
  not say why (chapter 9); a lineage role read with no date uses the process's clock, and the query's caveat says
  `valid_time_unrestricted` (chapter 13a); an entity's `__key__` is not a uniqueness rule (chapter 1a); there is no
  erasure of personal data (chapters 1a and 2).
- `docs/source/query-planner.rst` said a vector search raises when no index can restrict it; only a custom index
  that cannot filter its own search does. Corrected.

## Disposition of the findings

Each writer's record, as written, with the reviewer's finding numbers. "Shared pages" proposals were applied to the
glossary, `coming-from-sql.md`, `coming-from-zodb.md`, `docs/tutorial/README.md` and the repository README.

### Disposition W1: chapters 6 (time) and 7 (durability and operations)

Files changed: `docs/tutorial/06-time.md`, `docs/tutorial/07-durability-and-operations.md`, their Outputs
(`--update`), and the generated scripts (`--write-scripts`, which rewrites every script). Scratch programs that
verified the claims: `<scratch>/w1/t1.py`, `t2.py`, `t3.py`.

#### Review A (newcomer), findings 1 to 50, 111, 122, 123, 127, 128, 129

| # | Finding | Disposition | Where |
|---|---|---|---|
| 1 | Pipeline tuple fields never named | Fixed: "Each tuple is `(stage, count, total amount)`" | ch6 Example 1, after the output |
| 2 | `previous`/`changed_by` read as a database feature | Fixed: said up front that they are `erp_app` fields filled by `advance` | ch6 Example 2, lead-in |
| 3 | "The chain has no gap" overstated | Fixed: the chain is as complete as its writers; only the history has no gap | ch6 The copy that drifts, closing paragraphs |
| 4 | `HistoryEntry.get_mutable` first seen in a hint | Fixed: a paragraph on what an entry reads itself and when to open a snapshot; hint points back to it | ch6 Ask the database; Exercise 3 |
| 5 | "which is what Ann wanted" unclear | Fixed: explains the stored reference is the month's end and the storing commit is bookkeeping | ch6 Solution 2 |
| 6 | A `with` block that writes nothing adds no version: unstated | Fixed (verified, t1.py): sentence after the 87/92 output | ch6 Example 3, end |
| 7 | "attribution" not shown nor in the glossary | Fixed: term bolded and linked, a runnable block gives one, "declared, not checked"; glossary row | ch6 Ask the database; Shared pages |
| 8 | valid / transaction time not in the glossary | Fixed: linked in the limit; two glossary rows | ch6 What this does not do; Shared pages |
| 9 | `HistoryEntry` named late | No change asked | |
| 10 | Could not record who made a commit | Fixed by 7; the other "could not" items are now limits (13, 14) | ch6 |
| 11, 12 | Own-words summary; exercises solvable | No change asked (the remarks on 5 and 4 are resolved there) | |
| 13 | Uniqueness, source and clock of `committed_at` | Fixed (verified in `transactions.py`: `max(now, previous)` under the lock; D-log line 204): a paragraph making "ordered in time" a rule, ties, clock set back, several machines | ch6 Ask the database |
| 14 | Cost of `changes_of` | Fixed: limit "Auditing a record reads every version" | ch6 What this does not do |
| 15 | `changes_of` sees only compared attributes | Fixed: "every committed change of the attributes it compares" and the same limit | ch6 drift; limits |
| 16 | "not checked at its commit" relies on ch5 | No change asked (the bullet was made concrete for B10) | |
| 17 | "open" included lost deals | Fixed: `OPEN = ["lead", "qualified", "proposal"]`, `F.stage.in_(OPEN)` and pager `["stage", "in", OPEN]`; figures now 958, 918, 913 | ch6 The problem, Example 3 |
| 18 | Duplicates claimed, not shown | Fixed: the problem says when each happens; Example 3 says it shows the skips | ch6 The problem, Example 3 lead-in |
| 19 | Two SQL spellings of as-of | Fixed in the glossary row (Shared pages) | glossary |
| 20 | Epoch against version unclear | Fixed (verified, t1.py: two databases; 160 threaded commits raised the epoch by 42): paragraph "The epoch is not the version of chapter 6", group commit | ch7 Example 1 |
| 21 | Step 3 contradicts chapter 5 | Fixed (verified in `_standalone_round`): four steps, lock then check and reapply, then durable, then root | ch7 Example 1, commit steps |
| 22 | Why `none` does not survive a kill | Fixed (verified in `file.py`): every mode hands records to the OS before the root; `none` forces nothing, not promised, not crash-tested | ch7 after the mode table |
| 23 | Does a `flush` power loss leave the space unusable? | Fixed: own paragraph: the whole space refuses to open until restored; no older version opens | ch7 after the mode table; limits; take-aways |
| 24 | "advisory lock" unexplained | Fixed: explained and linked; glossary row | ch7 Example 2; Shared pages |
| 25 | "canonical encoding" unexplained | Fixed: the one exact byte form; what it catches | ch7 Ask the database |
| 26 | 13 collections cannot be checked | Fixed (verified, t3.py: 10 internal dictionaries and 3 sets): what `collections` counts | ch7 Ask the database |
| 27 | "opaque atom" unexplained | Fixed: "its stored fields without the class" | ch7 Ask the database |
| 28 | Segment version against appends | Fixed (verified in `_reserve`, R151): a record needing a higher version starts a new segment | ch7 Format versions |
| 29 | Version-7 sentence hard to parse | Fixed: three short sentences | ch7 Format versions |
| 30 | Release-notes material, "this tree" | Fixed: the rule first, details marked as those of `2.0.0rc6`, "this tree" removed | ch7 Format versions |
| 31 | "closed" undefined | Fixed: no process has it open; stop every program, nothing in the directory tells | ch7 The copy that drifts |
| 32 | "segment" used before explained | Fixed: named in "Its name"; glossary row | ch7 The problem; Shared pages |
| 33, 34 | root record, epoch not in the glossary | Fixed: glossary rows; epoch linked where defined | Shared pages; ch7 |
| 35 | advisory lock, canonical encoding, opaque atom | Fixed by 24, 25, 27 (inline; only advisory lock gets a row) | ch7 |
| 36 | `ProtoNotSupportedError` unexplained | Fixed: what it is, in the upgrade list | ch7 Format versions |
| 37, 38 | What I could do; own words | No change asked (their gaps are 22, 23, 31 and the new limits) | |
| 39 | Exception class not named in Exercise 1 | Fixed: the question names `ProtoValidationError` (chapter 1) | ch7 Exercise 1 |
| 40 | Exercise 2 | No change asked | |
| 41 | `backup_is_good` creates a directory, raises for no `erp` | Fixed (reproduced, t1.py): checks `space.root` first, catches `ProtoDBError`, adds a freshness check; applied to a typo path that it reports `False` and does not create | ch7 Exercise 3 |
| 42 | Growth rate of the directory | Fixed: points to chapter 6's figures (about 14 KB per edit, about 1 KB per tiny commit) | ch7 limits; ch6 limits |
| 43 | Missing `space.root` opens empty | Fixed: new first-position limit, with the remedy; see Code defects | ch7 What this does not do |
| 44 | Network file systems | Fixed: limit "Local disks, as tested" (Linux CI only; NFS/SMB untested; Windows has no directory fsync) | ch7 limits |
| 45 | Full disk | Fixed (reproduced ENOSPC with an `_fs` that fails writes, t2.py): limit "A full disk, a failed write" | ch7 limits |
| 46 | No encryption at rest | Fixed: limit | ch7 limits |
| 47 | Segments accumulate | Fixed (measured: 3 reopen-and-commit cycles left 4 segments): in "No compaction" | ch7 limits |
| 48 | "A damaged file never looks empty" against missing root | Fixed: "A damaged root record is refused"; the missing case sent to the limit | ch7 Example 3 |
| 49 | coming-from-sql.md says Smalltalk cannot open the format | Verified against protoBaseST's README (0.6.0 reads 2 to 8, writes as rc6): chapter 7 is right; edit under Shared pages | coming-from-sql.md |
| 50 | Step 3 against chapter 5 | Fixed by 21 | ch7 |
| 111 | Epoch, version, label | Fixed for chapter 7 by 20 (epoch per space, version per database, group commit). Chapter 10's "`committed_epoch` ... the newest version" is chapter 10's text: for the W of chapter 10 | ch7 Example 1 |
| 122, 123 | Prior knowledge helped | No change asked | |
| 127 | Expected "who" to be automatic | Fixed by 7 and 3: "who" is only what was stored or declared, and an attribution is shown | ch6 |
| 128 | `synchronous_commit` misleads | Fixed: the SQL box now says the weaker modes are closer to `fsync = off`; glossary row edit | ch7 The problem; Shared pages |
| 129 | "no write-ahead log" against chapter 10's voter log | Fixed: one sentence in the SQL box | ch7 The problem |

#### Review B (expert), findings 1 to 29 and 85

| # | Finding | Disposition | Where |
|---|---|---|---|
| 1 | `committed_at` monotonic? whose clock? | Fixed by A13 | ch6 Ask the database |
| 2 | Entry reads against snapshot | Fixed by A4, plus which modules a value read from an entry uses (docstring of `HistoryEntry.get_mutable`); cost not claimed (not measured) | ch6 Ask the database |
| 3 | "growth to what changed" hand-waves | Fixed (measured, t1.py: 12.7 to 13.8 KB per `advance`, 1.1 KB for a one-root commit; erp.rst measures 14,476 bytes per edit): the limit states the model and figures | ch6 What this does not do |
| 4 | `changes_of` scope and cost | Fixed by A14, A15 | ch6 |
| 5 | Drift comparison rigged; `with_` carries `changed_by` | Fixed (reproduced, t1.py: "carried: ann"): drift paragraph names cutting and misattribution | ch6 The copy that drifts |
| 6 | "keeps only its current state" overstated | Fixed: MVCC versions are cleaned up and not queryable; temporal tables named; glossary rows for history and snapshot reference | ch6 The problem; Shared pages |
| 7 | Duplicates not shown; keyset omitted | Fixed by A18, plus a keyset sentence | ch6 The problem |
| 8 | Report consistent but out of date | Fixed: sentence after the pager output | ch6 Example 3 |
| 9 | ZODB "The same idea" understates | Edit under Shared pages (coming-from-zodb.md) | coming-from-zodb.md |
| 10 | No exercise of snapshot-read write skew; token in another process | Fixed: the limit now describes the write skew concretely (reproduced, t2.py: a commit from a stale snapshot succeeds). Declined: a fourth exercise (5.1 asks for two or three). The cross-process resume was verified (t2.py), so the claim stands | ch6 What this does not do |
| 11 | Not a tamper-evident log | Fixed: new limit | ch6 limits |
| 12 | Crypto-shredding is not a remedy | Fixed: new limit "No erasure" with what encryption costs | ch6 limits |
| 13 | Step 3 against chapter 5 | Fixed by A21 (reapplied records are flushed with the rest before the root) | ch7 |
| 14 | `none` and a process kill | Fixed by A22 | ch7 |
| 15 | fsync cost, group commit | Fixed: per-process group commit stated (durability.rst, D52); figures left to the linked pages | ch7 after the mode table |
| 16 | Segments without bound | Fixed by A47 | ch7 limits |
| 17 | canonical encoding, opaque atom, epoch/version | Fixed by A25, A27, A20; `SEGMENT_HEADER_SIZE` and the features dictionary are read in code and the prose explains the features | ch7 |
| 18 | Missing `space.root` silently empty | Fixed by A43; Code defects | ch7 limits |
| 19 | `flush` power loss loses the whole space | Fixed by A23, and "never for a load into a space that already holds data" | ch7 |
| 20 | `synchronous_commit` analogy wrong | Fixed by A128 | ch7; glossary |
| 21 | Journal-replay rhetoric unfair | Fixed: the WAL is "well proven"; the difference stated without the "nobody watching" line | ch7 The problem |
| 22 | CRC32 "never" overstated | Fixed: limit "A checksum is not a seal"; take-away reworded | ch7 limits, take-aways |
| 23 | ZODB repair tools omitted | Edit under Shared pages | coming-from-zodb.md |
| 24 | `backup_is_good` accepts stale backups | Fixed: `newest_version` argument; read-only open leaves files unchanged (verified, t1.py), said in the text | ch7 Exercise 3; The copy that drifts |
| 25 | EIO/ENOSPC, unknown outcome on one node | Fixed by A45, with the rename/directory-fsync outcome (from `_publish`) | ch7 limits |
| 26 | Supported file systems | Fixed by A44 | ch7 limits |
| 27 | PITR, incremental backup, "closed" | Fixed: limit "No backup tool, no point-in-time restore"; "closed" by A31 | ch7 |
| 28 | verify cost, live safety | Fixed (t3.py: three `verify` runs beside a writer of 150 commits, no failure): "reads one published root ... can run beside writers; time grows with the whole history" | ch7 Ask the database |
| 29 | Format section dated; no rolling upgrade | Fixed by A30, and "There is no rolling upgrade" (verified: `protocol.py` refuses any `v` other than 17) | ch7 Format versions |
| 85 | `committed_at` across machines | Fixed by A13: each version carries the committing machine's time, ordered, as accurate as the clocks | ch6 Ask the database |

#### Code defects found

1. **A directory without `space.root` opens as an empty space, and `FileStorage` creates a missing directory.**
   Reproduction (`w1/t1.py`): seed a `FileStorage` space, copy it, delete the copy's `space.root`;
   `ObjectSpace(FileStorage(copy)).list_databases()` answers `[]`, `open_database("erp")` raises
   `ProtoValidationError: Database 'erp' does not exist`; `verify(copy)` raises `_NoRoot` ("holds no space.root:
   not a file-storage space"), so the two entry points disagree. `FileStorage("nonexist")` creates the directory.
   Review B reports, measured, that `new_database` then succeeds and `verify` reports no failure with the old
   segments orphaned. This is documented behaviour (`FileStorage` docstring: "A missing `space.root` is an empty
   space"; durability.rst), but it is a trap for operators. Documented in chapter 7's "What this does not do";
   library unchanged.
2. Not a defect, a note: in `none` mode a process kill has in practice left a sound space (records are written
   to the OS before the root in every mode), while the documented contract is "not promised". The chapter says
   both.


### Disposition W2: chapters 8 (extensible models) and 9 (vector search)

Files changed: `docs/tutorial/08-extensible-models.md`, `docs/tutorial/09-vector-search.md`, and the generated
`examples/tutorial/08_extensible_models.py` and `09_vector_search.py`; `--write-scripts` rewrote every script.
Scratch programs: `<scratch>/w2/` (`p8.py`, `p8b.py`, `p8c.py`, `t_with2.py`,
`p9.py`, `p9b.py`, `p9c.py`), plus the reviewers' `t_order.py`, `t_vec.py`, `t_with.py`, which I re-ran.

#### Review A (newcomer), findings 51 to 80, 124, 125, 130, 131

| # | Finding | Disposition | Where |
| --- | --- | --- | --- |
| 51 | How a record is linked to a registry name | Fixed. A parent may be a record or a registry name; a semantic record has its kind's name as an implicit last parent that is never stored; a plain `new_object` with no name parent never consults the registry. Checked with `p8.py`. | ch8 example 2, paragraph after the `erp_labels` source |
| 52 | "another language maps each module name" | Fixed. Says that protoBaseST needs its own code for each module, written by whoever ports it, and that nothing checks it gives the same answers. | ch8 example 2, after the first Output |
| 53, 60 | Which "stored catalog", and which differences are caught | Fixed. The semantic declarations are compared, and the refusal names the element (`p8c.py`). Methods and data defaults are not compared (`p8b.py`), so different code under one name goes undetected. | ch8 What this does not do, "The code is not in the database" |
| 54 | How a fleet of processes learns it must reload | Fixed. A transaction that was already running keeps its registry and still commits. A new one refuses every lookup that reaches the registry. Nothing notifies the process. Gives the three deployment steps. Checked with `p8.py`. | ch8 example 3, paragraph after the Output |
| 55 | `registry.key` | Fixed. Short note on what the name means. | ch8 Ask the database |
| 56 | Terms missing from the glossary | Fixed for "registry name", "recall" and "metric" (rows below). Declined for "extension", "chain" and "tie": ordinary words, explained where used. `_super` is code, explained in example 2. | Shared pages |
| 57 | "element", "value type", "cardinality", "binding" | Fixed. Rewritten in plain words (field, relation, the type of a field's values, how many records, which kind a role refers to). | ch8 What this does not do, "A module cannot change structure" |
| 58 | "catalog objects" | Fixed. Explained in the Depth line. | ch8 Depth |
| 59 | What I could and could not do | No change asked. The open items are resolved under 54 and 62. Whether a method may write is the semantic model tutorial's subject (intents). | |
| 61 | Exercises | No change asked. | |
| 62 | Queries and indexes ignore inherited values and defaults | Fixed. New limit, a sentence in example 1, and exercise 3 now runs the query and shows `[]` for a record that answers "USD". Checked against decision D62: this is by design. | ch8 example 1, exercise 3, What this does not do (first bullet), take-away 1 |
| 63 | Different code goes undetected; cost of a lookup; running processes | Fixed. 53 covers the code. The cost of a lookup is a new limit: not measured in this release, D62. 54 covers running processes. | ch8 What this does not do |
| 64 | "As-of reads use the modules of their time" overstates it | Fixed. Heading renamed "As-of reads, and the modules of their time", section text says "by default today's modules", and so does the SQL box. The README chapter lists still use the old phrase (see Shared pages). | ch8 SQL box, As-of section |
| 65 | "No record was rewritten" was not measured | Fixed. Example 2 prints `same stored record: True` (the record's oid before and after the install). | ch8 example 2 |
| 66 | "ranks every vector and re-scores the candidates" | Fixed. Screen first, then exact re-score, so the answer equals brute force. | ch9 example 2 |
| 67 | `validate` was never introduced | Fixed. Removed. The accounting is shown by the counts instead (600 valid + 3 invalid = 603). | ch9 example 3 |
| 68 | "A vector search reads the whole collection" | Fixed. Says plainly that it conflicts with any concurrent write to the collection (unit WHOLE, measured with `p9.py`), and gives the workaround. | ch9 Choosing a backend (new bullet), What this does not do |
| 69 | "free-threaded CPython", GIL | Fixed. Both explained. | ch9 Choosing a backend, `hnsw` bullet |
| 70 | k-means, backend, metric, recall | Fixed. k-means explained in plain words. Glossary rows proposed for metric and recall. | ch9 Choosing a backend; Shared pages |
| 71 | What I could and could not do | No change asked. Open items handled: changing the metric (new sentence: remove the index, add a new one), cost (75), filters (74), training (76). | ch9 What this does not do |
| 72 | Own words | No change asked. | |
| 73 | Exercise 2 never shows the minimum | Fixed. The loop tries 1, 2, 3, ... and stops at the first enough. The answer is now 5, after 4 gives 98.7%. | ch9 exercise 2 |
| 74 | Filters with `ivf_flat` | Fixed. With a filter it widens its search until k elements match (code, and `t_vec.py`: k=50 returned 50), but the answer is still approximate. The same holds for `hnsw` (from the code). | ch9 `ivf_flat` bullet, What this does not do |
| 75 | Cost of the per-version snapshot | Fixed. Cost grows with the number of vectors. A commit that does not touch the collection does not rebuild it (`p9c.py`). One measurement given: about 40 ms for 20,000 vectors of 8 numbers, then 1-2 ms. | ch9 What this does not do, `exact` bullet |
| 76 | When `ivf_flat` trains | Fixed. Trains when it first holds `nlist` vectors, then at `retrain_growth` times (4) its trained size; the write that crosses the mark pays. Checked with `p9b.py`. | ch9 `ivf_flat` bullet |
| 77 | Storage, and history keeping old embeddings | Fixed. Measured about 7 KB per 768-float embedding version with FileStorage (`p9c.py`). A model change adds a second full copy. | ch9 What this does not do |
| 78 | No text index | Fixed. New limit, with a link to the trigram custom index tutorial. | ch9 What this does not do |
| 79 | Misleading wrong-dimension message | Fixed in the chapter. It now prints the head of the message, and the prose says the advice is generic and that a metric mismatch gets the same message. Also reported as a code defect. | ch9 example 3 |
| 80 | "the third index kind of chapter 4" | Fixed. Now "a third index kind, beside the two of chapter 4". | ch9 Its name |
| 124, 125 | Prior knowledge helped | No change asked. | |
| 130 | Odoo habits mislead (stored defaults, worker reload) | Fixed by 62 and 54, and the SQL box now names both differences. | ch8 SQL box |
| 131 | pgvector post-filtering habit | Fixed by 74. The SQL box now contrasts it with pgvector's post-filter. | ch9 SQL box |

#### Review B (expert), findings 30 to 60

| # | Finding | Disposition | Where |
| --- | --- | --- | --- |
| 30 | Which registry names are consulted; mixed parents; parent data hides methods | Fixed, with A51. Says that names take their place in C3 like records, and that a parent record's plain `label` hides the kind's method (measured, `p8.py`). | ch8 example 2 |
| 31 | `_super()` and C3 across names | Fixed. `_super()` goes to the older extensions of the same name first, then follows the next names in C3 order (resolution.py docstring). | ch8 example 2, after the second Output |
| 32 | What "differently" means | Fixed, with A53. | ch8 What this does not do |
| 33 | Scope of `with snapshot:` | Fixed. What counts is where the attribute is looked up, not where the record was read. The scope is the context (contextvars): another thread sees today's modules, unless it was started inside the block. Checked with `t_with.py` and `t_with2.py`. | ch8 As-of section |
| 34 | Terms | Answered or fixed. "Semantic session" is taught in ch3 (line 324). "descriptor" is defined in Ask the database. "catalog" is now spelled out in the limit. "intents" is in ch11, not mine. | ch8 |
| 35 | Load-order rule and "name that sorts last wins" are wrong | Fixed. Verified against `registry._load_order` and its docstring (rulings R253-R255): a topological sort that places, each time, the ready module whose name sorts first. The code does what it documents; the chapter was wrong. Corrected in the plain-words rule, Ask the database, the limit and the take-away. New runnable block: `erp_audit` (depends on `erp_finance`) wins over `erp_export`, which sorts after it. Glossary row fix proposed. Reproduced with the reviewer's `t_order.py`. | ch8 The problem, Ask the database, What this does not do, take-away; Shared pages |
| 36 | SQL box contradicts the take-away | Fixed, with A64. | ch8 SQL box |
| 37 | The modules of their time are names, the code is today's | Fixed. New paragraph in the As-of section. An edit to coming-from-zodb is proposed. | ch8 As-of section; Shared pages |
| 38 | Queries ignore parents and defaults | Fixed, with A62. Reproduced: attribute access gives ARS, ARS, USD, but `where(F.currency == "ARS")` gives only the record that holds it itself, and "USD" gives `[]`. Decision D62 records this as intended, so it is not a code defect. | ch8 |
| 39 | A miss returning `None`; misses in a stale process | Fixed. `None` does not tell a missing attribute from a stored `None` (`in` does). In a stale process every lookup that reaches the registry, a miss included, is refused (measured). | ch8 example 1, example 3 |
| 40 | Odoo analogy stretched | Fixed. The SQL box now lists four differences: no stored change, worker reload, C3 at lookup, as-of by request. | ch8 SQL box |
| 41 | Exercise 1 helper ignores own and parent values | Fixed. The question says the record holds neither name and has no parent record. The solution says the helper reads the registry only. | ch8 exercise 1 |
| 42 | Deploying module code; `importlib.reload` hazard | Fixed. Limit: track code versions, `reload` leaves old objects in use, restart is safer. | ch8 What this does not do |
| 43 | Other processes' running transactions | Fixed, with A54. Measured: they keep their registry and commit. | ch8 example 3 |
| 44 | IVF training | Fixed, with A76. | ch9 |
| 45 | Snapshot rebuild per version | Fixed, with A75. Checked: a commit that does not change the collection does not rebuild. | ch9 |
| 46 | `hnsw` | Fixed: graph rebuilt per process for each new version (code), approximate, GIL re-enabled for the whole process, its own random choices. Declined: its parameters and recall, which belong in the reference (linked). | ch9 `hnsw` bullet, limits |
| 47 | Precision of the numpy screen | Fixed. Screened in floating point with a margin, then the candidates are re-scored exactly (code: float64, `_SCREEN_MARGIN`, "equals brute force bit for bit"). | ch9 example 2 |
| 48 | Threshold meaning per metric | Fixed. For `l2` the threshold is a greatest distance (2 = 2 checked), for `ip` a least score. | ch9 example 2 |
| 49 | "0 unrelated"; thresholds across models | Fixed. | ch9 Its name |
| 50 | Terms | Fixed, with A67, A69, A70, A66. | ch9 |
| 51 | Ties | Fixed. Measured: ten equal vectors came back in a different order in two builds. The code breaks a tie by the element's internal member key: stable within one version, not by number, can differ between builds. | ch9 example 2, limits, take-away |
| 52 | Zero vectors | Fixed. New limit (measured: valid, scores 0, a zero query returns arbitrary tied deals). Reported below. | ch9 What this does not do |
| 53 | Error message, `near(metric=...)` | Fixed, with A79. `metric=` is now named in the limit. | ch9 example 3, limits |
| 54 | Filtered IVF is approximate, widens | Fixed, with A74. | ch9 |
| 55 | Vector search conflicts (unit WHOLE) | Fixed, with A68. Measured: an insert and an attribute update both conflicted a search-then-write transaction. | ch9 |
| 56 | Recall measured with stored vectors is biased | Fixed. `recall` now uses 30 held-out query vectors from a separate seeded generator. Figures updated: 162/300 at nprobe 1; exercise answer is 5 groups. | ch9 Choosing a backend, exercise 2 |
| 57 | pgvector comparison overstated | Fixed. PostgreSQL snapshots also see their own version. The real differences are: any past version can be searched, and filters are searched together with the vector (pgvector filters after the index scan; 0.8 added iterative scans). Glossary row proposed. | ch9 SQL box; Shared pages |
| 58 | Exercise 2 minimum | Fixed, with A73. | ch9 |
| 59 | Storage cost with history | Fixed, with A77. | ch9 |
| 60 | Missing limits | Fixed. All listed: conflicts, filtered IVF, ties, zero vectors, one latency figure with a link to performance. | ch9 What this does not do |

Totals: 65 findings (34 from A, 31 from B). Fixed 58. Answered 1 (B34, which also has small fixes). No change
asked 6 (A59, A61, A71, A72, A124, A125). Declined 0 as whole findings; part of A56 and part of B46 were
declined, with the reasons given.

#### Code defects found

1. **Misleading error for a wrong-dimension or wrong-metric vector query** (minor, message only).
   `from_collection(c).where(F.vec.near((1.0, 2.0), k=3)).to_list()` on a collection with an 8-dimension
   `VectorIndex` on `vec` raises `ProtoNotSupportedError: No index supports the 'near[]' term in Term(...), and a
   'near[]' term cannot be evaluated by a filter; add a vector index on its path`. An index exists on that path.
   The message names neither the dimension mismatch nor (for `near(..., metric="l2")` against a cosine index) the
   metric mismatch. Reproduced in `<scratch>/t_vec.py` (lines "full wrong-dim
   msg" and "metric mismatch"). Documented in chapter 9, example 3 and its limits.
2. **Zero vectors are accepted under the cosine metric** (surprising behaviour, documented in the code as
   "0.0 when either vector is zero"). A stored `(0.0,) * 8` counts as a valid vector (`vectors: 601, invalid: 0`).
   A zero query vector is not refused: it returns `k` deals that all tie at score 0, ordered by internal identity.
   Cosine is undefined for a zero vector, so refusing it, or counting it invalid like NaN, would be expected.
   Reproduced in `t_vec.py` ("zero vector index", "zero query"). Documented in chapter 9's limits.
3. Not a defect, for the record: ties are broken by the element's internal member key, so two collections with
   the same data can order a tie differently (`t_vec.py`, "ties"; the order varies from run to run). This is as
   documented in `vector_backends.py`; the chapter now says it.

Checked and found not to be defects: B35 (the load order is the documented rule R253-R255; the chapter was
wrong) and B38 (queries read own attributes only, by design: decision D62, Consequences).


### Disposition W3: chapters 10 (cluster) and 11 (where next)

Files changed: `docs/tutorial/10-cluster.md`, `docs/tutorial/11-where-next.md`, `examples/tutorial/10_cluster.py`
(regenerated; only line-number comments changed, no code changed). `--write-scripts` rewrote every script, as the
brief allows.

Facts checked before writing (scratch programs in `<scratch>/w3/`):
`probe.py` (read-your-writes 30 of 30; first commit after stopping the owner 0.90 s with `lease_duration=0.9`;
last voter's local read works after two voters stop; a commit then raises `ProtoTimeoutError` after
`lock_timeout`; two members give voters `('a','b')`, majority 2); `probe2.py` (object store down: 20 of 20 commits
acknowledged, persisted epoch lags, `healthy` stays True, catches up; fresh empty directories over the closed
cluster's store refound and read the newest value); `probe3.py` (500 barriers: about 1,560 bytes each in the object
store, 500 versions, database of 50 roots). From the code: `MAX_MEMBERS = 1 << RANK_BITS` (4,096),
`_voter_set` (odd, at least 3, `voters=`), `TieredStorage` docstring (durability mode governs only writes off the
commit path; acceptance = root + records in one synced entry), no TLS or authentication in `transport.py`,
`committed_at = max(_utc_now(), previous)` on the building node (`transactions.py:4686`), `_confirm_build` publishes
nothing, `_observe_committed` only moves the committed root forward, epoch = base epoch + 1
(`transactions.py:2407`), protocol version check (`protocol.py:305`).

#### Review A (newcomer), findings 81 to 116, 126, 132 to 134

| # | Finding | Disposition | Where |
| --- | --- | --- | --- |
| 81 | "Database people know this as Paxos" | Fixed: addressed to readers who know consensus protocols, with where the likeness stops. | ch10 "Terms are ballots", last paragraph |
| 82 | "closed" undefined; liveness rule mixed with safety | Fixed: "closed" defined; the busy rule stated as liveness only. | ch10 "Terms are ballots" |
| 83 | Acceptance clauses unclear | Fixed: the four conditions as a list, with the cross-term case. | ch10 "The commit point" |
| 84 | Which members keep durable copies | Fixed: `f` data replicas, `f + 1` copies, not configurable separately. | ch10 "The commit point" |
| 85 | Per-commit cost understated | Fixed: permission round trip stated, then the majority round trip(s). | ch10 "Write permissions", "The commit point" (last paragraph) |
| 86 | "Empty commit" vs a write-nothing transaction | Fixed: the confirmation is the space's own step, publishes nothing, adds no version. | ch10 "A node that restarts" |
| 87 | Disk-loss rejoin unclear | Fixed: what the node does, what the operator does, needs both other voters. | ch10 "A node that restarts", second paragraph |
| 88 | `FAST` timers, `ship_interval`, `lock_timeout`, cache unexplained | Fixed: each named in one clause; local directory contents and memory cache. | ch10 Example 1, text after the Output |
| 89 | What `none` gives up; production mode | Fixed: mode governs only off-path writes; keep the default `fsync`. | ch10 Example 1 |
| 90 | 12 bits = 4,096 members | Fixed (verified `MAX_MEMBERS`). | ch10 "Members, voters and majorities"; limits |
| 91 | "object store" undefined | Fixed: defined in the opening paragraph; glossary row proposed. | ch10 opening; Shared pages |
| 92 | "network partition" | Fixed: explained in a clause. | ch10 "The problem" |
| 93 | "liveness" | Fixed: liveness and safety defined in plain words. | ch10 "The idea, in plain words" |
| 94 | Bolded terms missing from glossary | Fixed in part: rows proposed for term, learner, barrier commit, object store, persister, acceptor log, liveness, data replica; "label" and "rank" not proposed because chapters 2 and 8 use them as ordinary words (the guard would fail). | Shared pages |
| 95 | Which log, after chapter 7's "no WAL" | Fixed: the acceptor log, and why a single machine needs none. | ch10 "Terms are ballots" |
| 96 | References to D5, P4, D-LIVE-2 | Answered: kept as citations; each sentence states the rule itself. | ch10 |
| 97 | What I could and could not do | No change asked (deployment gaps resolved under 102 to 105). | |
| 98 | Own words | No change asked. | |
| 99 | Ex. 1 cannot be shown by 20 samples | Fixed: "explain why, and check it on 20 reads"; solution says the explanation is the answer. | ch10 Exercise 1 |
| 100 | Do surviving voters serve reads? | Fixed: surviving voters and learners keep serving local reads (checked). | ch10 limits, second bullet |
| 101 | "Not faster" is honest | No change asked. | |
| 102 | Object store required; unreachable behaviour | Fixed: new limit bullet, measured outage behaviour, `backlog_limit_bytes`. | ch10 limits; opening |
| 103 | Transport security | Fixed: no authentication or encryption, failure model, private network or tunnel. | ch10 limits |
| 104 | 4,096 members and fixed list | Fixed. | ch10 limits, first bullet |
| 105 | WAN latency | Fixed: round trips set the commit rate between distant offices. | ch10 "The commit point"; limits |
| 106 | Barrier storage consequence | Fixed: measured 1.5 KB per barrier, about 860,000 versions and over 1 GB a day at 10/s. | ch10 Example 2 |
| 107 | Sample caption contradicts sample | Fixed: caption now "anywhere from none to all", with the range seen (3 to 10). | ch10 Example 2 caption |
| 108 | Two members are an even voter set | Fixed: stated, with zero tolerance. | ch10 "Members, voters and majorities" |
| 109 | "Never backwards" vs the failed confirmation | Fixed: the claim now holds only when the confirmation succeeds; why it may be older otherwise. | ch10 "A node that restarts"; "The copy that drifts" |
| 110 | Glossary "fencing" definition wrong | Fixed via Shared pages. | glossary.md (coordinator) |
| 111 | Epoch, version, label | Fixed: why label first, epoch rises along the committed chain; epoch vs database `version`. | ch10 "Terms are ballots"; "Ask the database" |
| 112 | "No server in the middle" | Fixed: the shared object store named in the opening. | ch10 opening |
| 113 | Change the Markdown or the script? | Fixed: copy the script, change the copy, run it. | ch11 "Check what you have learnt" |
| 114 | "every output" too strong | Fixed: every `Output`; `Sample output` shown, not compared. | ch11 "The examples" |
| 115 | Local clone: no rendered `.rst` | Fixed: points to the Sphinx command and the built index. | ch11 "The topic tutorials" |
| 116 | No real check offered | Fixed: ten questions, one per chapter. | ch11 "Check what you have learnt" |
| 126 | Prior knowledge helped | No change asked. | |
| 132 | Owner read is not free | Fixed: one sentence in the SQL bridge. | ch10 "If you know SQL or an ORM" |
| 133 | Losing a majority's logs vs replica promotion | Fixed: the contrast with a SQL operator's expectation stated. | ch10 limits, second bullet |
| 134 | Scripts all OK; only the caption differs | Fixed by reference to 107. | |

#### Review B (expert), findings 61 to 92

| # | Finding | Disposition | Where |
| --- | --- | --- | --- |
| 61 | How many durable copies | Fixed, as A84. | ch10 "The commit point" |
| 62 | Are records forced under `none`; production mode | Fixed, as A89: records ride in the synced acceptance in every mode. | ch10 Example 1 |
| 63 | Wiped voter: argument, two losses | Fixed, as A87: ballot of its own, one log lost at a time; deep argument linked via the protocol page. | ch10 "A node that restarts" |
| 64 | Restart paragraph contradictions | Fixed, as A86 and A109. | ch10 "A node that restarts" |
| 65 | Timers; `persist_lag`; persister stop; refound | Fixed: timers explained; stopped persister stops only uploads; why a first start refounds; store outage bullet. | ch10 Example 1; "Ask the database"; limits |
| 66 | `V` configurable; adding nodes; voter set shift | Fixed: `voters=`, 3 or 5, learners add no tolerance, name voters explicitly. | ch10 "Members, voters and majorities" |
| 67 | "Lease" in another sense | Fixed: sentence contrasting Raft/Spanner leader leases; glossary edit proposed. | ch10 "The lease"; Shared pages |
| 68 | "Fenced node" vs fencing token | Fixed: sentence that the name is unrelated to the token (the code's flag keeps its name). | ch10 "Fencing" |
| 69 | "Committed" defined with a timer | Fixed: "chosen" (majority accepted, durable whatever the timing) separated from the reported outcome. | ch10 "The commit point" |
| 70 | Not "one decision" | Fixed: two decisions in the opening. | ch10 opening |
| 71 | Resolution procedure incomplete | Fixed: linearizable read, the procedure, and why a committed barrier makes the answer final (reasoned from the protocol's chain invariants S3/S4, not measured). | ch10 "Three outcomes" |
| 72 | Epoch vs version | Fixed, as A111. | ch10 "Ask the database" |
| 73 | Sample contradicts text | Fixed, as A107; "most local reads miss it in this setup" added. | ch10 Example 2 |
| 74 | Linearizable read for check-then-act teaches a race | Fixed: commit a claim, act after it returns; linearizable read only for fresh display. | ch10 Example 2, Example 3, "The copy that drifts", takeaways |
| 75 | Failover stall | Fixed: stall about `lease_duration` (2 s default), reproduced 0.90 s. | ch10 SQL bridge; "The lease" |
| 76 | Commit cost and parallelism | Fixed, as A85; rounds are sequenced, throughput from grouping. | ch10 "Write permissions"; "The commit point" |
| 77 | Object store in the middle | Fixed, as A102. | ch10 opening; limits |
| 78 | Where Raft/Paxos analogies stretch | Fixed: one paragraph on what is unlike Raft. | ch10 "Terms are ballots" |
| 79 | Glossary "read from the primary" | Fixed via Shared pages. | glossary.md (coordinator) |
| 80 | No exercise tests safety | Declined in part: a pause or partition exercise needs fault injection whose timing a checked Output cannot pin (the protocol's tests cover these schedules); Ex. 1 reworded (A99) and Ex. 2 now draws the cost conclusion. | ch10 Exercises 1 and 2 |
| 81 | Session guarantees | Fixed: read-your-writes (checked 30 of 30), monotonic per node, nothing across nodes. | ch10 Example 2 |
| 82 | Security and failure model | Fixed, as A103. | ch10 limits |
| 83 | Barrier cost unquantified; concurrent barriers | Fixed, as A106; barriers do not conflict once the root exists. | ch10 Example 2 |
| 84 | Cluster disaster recovery | Fixed: refound from the object store (checked), `force_rejoin()` what it does and loses, replacing a machine. | ch10 "Ask the database"; limits |
| 85 | Timestamps across machines (chapter 10 side) | Fixed: `committed_at` is the building node's wall clock; keep clocks synchronised. | ch10 limits |
| 86 | "the GIL and acknowledgements" | Fixed: chapter 11's table says what it is; chapter 10 limit points to the section. | ch11 table; ch10 limits |
| 87 | No "before production" summary | Fixed: short "Before production" section with pointers. | ch11 |
| 88 | Glossary mappings that mislead | Fixed for chapter 10's (lease, linearizable read, fencing) via Shared pages; the others (durability mode, history, snapshot reference, nearest neighbour, load order) belong to the chapter 6 to 9 agents. | Shared pages |
| 89 | Capacity model | Answered briefly: growth, no compaction, barrier cost, full disk undocumented, with pointers; no capacity model written (outside a tutorial). | ch11 "Before production" |
| 90 | Operational figures and monitoring | Answered briefly: `stats()`, `verify`, performance page; no new figures measured. | ch11 "Before production" |
| 91 | Access control and data protection | Answered: no authentication, access control or encryption, at rest or on the wire. | ch11 "Before production" |
| 92 | Changing code and formats across a fleet | Answered: one-way formats, upgrade together, same module code, runbooks to write, with links. | ch11 "Before production" |

#### Code defects found

None. Two behaviours worth knowing, documented in chapter 10's limits, not defects:

- With the object store unreachable, commits keep being acknowledged and `healthy` stays True; only the persisted
  epoch lags, and the local backlog is unbounded unless `backlog_limit_bytes` is set. Reproduce:
  `PYTHONPATH=. python <scratch>/w3/probe2.py` (a `MemoryObjectStore` subclass
  raising `TransientObjectStoreError` while `down`).
- After losing two of three voters, a commit fails only after `lock_timeout` with `ProtoTimeoutError`, and the
  surviving voter's first snapshot logs a failed confirmation and reads its last known committed root.
  Reproduce: `probe.py` in the same directory.


### Disposition of findings, worker W4 (queries tutorial: README, chapters 1 to 4)

Files changed: `docs/tutorial/queries/README.md`, `01-building-queries.md`, `02-aggregates-and-joins.md`,
`03-indexes-and-the-planner.md`, `04-pagination.md`, and their scripts under `examples/tutorial/queries/`
(regenerated with `--write-scripts`). Every new claim about behaviour was checked first, with scratch programs in
`<scratch>/w4/` (`p1.py` to `p7.py`), against the code in `proto_db/query/`
(`planner.py`, `plans.py`, `linq.py`, `pager.py`, `cache.py`), `proto_db/indexing/keyed.py`, `proto_db/values.py`
and `docs/decisions.md` (D56).

Decision on finding C1 (no glossary for the queries tutorial): **each term is explained in plain words where it
is first used**, and the README gains a "Terms" section: it points to the glossary for the shared terms and
lists, for each term of this tutorial alone, the chapter that explains it. No glossary rows are proposed: the
queries terms (access path, estimate, cost, term, token, rank, list form, keyset pagination, and so on) are not
taught by chapters 1 to 10 of the complete tutorial, and the terms the two tutorials share (planner, query plan,
full scan, residual filter, index group, pager) are already in the glossary.

#### Reviewer C (newcomer), findings 1 to 44, 69, 70

| # | Finding | Disposition | Where |
| --- | --- | --- | --- |
| 1 | No glossary for the queries terms | Fixed: terms explained at first use, plus a "Terms" index (decision above). | README "Terms"; ch1 to 4 |
| 2 | `plan_of` shows only the first child | Fixed for ch1 to 4: the limit is stated where `plan_of` and `show` meet. The ch5 vector case (47) is the other agent's. | ch3 "Reading `explain()`" |
| 3 | Leaked transactions | Fixed in ch3 (the small collection's reader is now aborted). The leaks in ch5 and ch6 are the other agent's (see "For the agent of chapters 5 to 7"). | ch3 "Chosen by cost" |
| 4 | The seed's rules are never stated | Fixed: stage, owner, amount and contact rules stated; ch2 exercise 1 says why its totals equal the per-stage ones. | ch1 and ch2 "The data"; ch2 exercise 1 |
| 5 | Ch6 and ch7 probes mutate the data | Not in my files; a sentence for ch6 is proposed below. | report only |
| 6 | "For whom" omits complete chapters 5 to 7 | Fixed: which chapter needs which complete chapter. Ch4 no longer links the Time chapter (exercise 3 shows the drift). | README "For whom"; ch4 "Offset windows" |
| 7 | Reader's path skips chapter 4 | Fixed: the SQL path is now 1, 3, 4, then 7, and says that pitfall 5 assumes 6. | README "A reader's path" |
| 8 | "Stored records themselves, not copies" | Fixed: it is the very object `get_at` returns, with nothing to save back (checked with `is`). | ch1 "If you know SQL" |
| 9 | Where `MISSING`/`None`/types sort; reversed NULL order | Fixed: ranks named, plus a run example and the NULLS FIRST/LAST contrast. | ch1 "Order and window", "Absent and `None`" |
| 10 | When an iterable is copied | Fixed: at `from_collection`, so a rerun sees the copy (checked). | ch1 "Plain Python data" |
| 11 | `Filter` against `PythonFilter` | Fixed: one paragraph. | ch1 "Conditions the planner cannot read" |
| 12 | Are `F` comparisons tokenisable? | Fixed: a pager takes only the list form; an `F` condition is refused with `ProtoValidationError` (checked). | ch1 "The idea"; ch4 "A pager" |
| 13 | `count(predicate)` cost | Fixed: the predicate is a `where`, so a lambda there is a `PythonFilter` (checked in `linq.py`). | ch1 "Running a query" |
| 14, 15 | "Pager token", "list form" used before chapter 4 | Fixed: both explained in plain words at first use. | ch1 "Conditions the planner cannot read", "The idea" |
| 16 | The query result cache is never explained | Fixed: it is opt-in (`query.cached(space.query_cache)`), pagers use it, and it is keyed by stored versions. | ch1 "What this does not do" |
| 17 | Monday's plan is never shown | Fixed: exercise 2 prints `Sort <- Filter <- IndexRange`, with one sentence. | ch1 exercise 2 |
| 18 | `!=` and absent values | Fixed: `fax != 0` is 0 and `~(fax == 0)` is 1000 (run), plus a checked table. | ch1 "Conditions", "Absent and `None`" |
| 19 | Unchecked attribute names are clear | No change asked. | |
| 20 | Why `Project`, why no index for the grouping | Fixed: `group_by` never reads an index to group; the `Project` renames the fields (checked: `GroupBy <- IndexLookup` with a `where`). | ch2 "Grouping and aggregating" |
| 21 | "Here" refers to the second query | Fixed: the sentence moved after the code and names deals 486 and 243. | ch2 "Grouping and aggregating" |
| 22 | Two different `.name`s | Fixed: `d.owner.name` is the handle's cell name, `"user:cy"`, read without the cell. | ch2 "Joins" |
| 23 | The left join shows no unmatched row | Fixed: the example joins with a list of the sales team, so deal 242 (Cy's) pairs with `MISSING`. | ch2 "Joins" |
| 24 | Default `kind` | Fixed: `"inner"` stated. | ch2 "Joins" |
| 25 | Put the smaller side on the right yourself | Fixed: no join reordering, stated in the box, the section and the limits. Ch7 is the other agent's. | ch2 box, "Joins", "What this does not do" |
| 26 | `by_company` never introduced | Fixed: the data block prints the persons' indexes. | ch2 "The data" |
| 27 | `order_by` with a callable | Fixed: one sentence. | ch2 exercise 3 |
| 28 | Do `group_by` and `join` materialise? | Fixed: both work in memory with no bound or spill (checked in `plans.py`). | ch2 "What this does not do" |
| 29 | Which front ends? | Fixed: `from_collection`, the pager's list form, and the semantic model's queries (built on `from_collection`). | ch3 opening |
| 30 | Cost is never defined | Fixed: the formula per node, with 6.0 = 3 + 3 and 1004.0 = 1,000 + 3 + 1 (from the `estimate` methods). | ch3 "Chosen by cost" |
| 31 | The losing alternative is never shown | Fixed: the 2,000 of the filtered scan, and 334 against 668 for the two index candidates (checked). | ch3 "Chosen by cost", "Reading `explain()`" |
| 32 | `Sort` over an `IndexRange` on the same key | Fixed: `IndexRange` does yield in key order (ch2 is right), but the planner does not track it and adds a `Sort`. "Ordered reads" now shows when it walks the index instead. | ch3 "Reading `explain()`", "Ordered reads" |
| 33 | `unorderable` against "one total order" | Fixed: lists, dictionaries and NaN; no order or range condition matches them (from `range.py`/`equality.py`). | ch3 "The ERP's indexes" |
| 34 | A range estimate called exact | Fixed: the range estimate is keys times the average per key, exact here because every amount differs. | ch3 box, "The alternatives", "What this does not do" |
| 35 | `explain()` is itself a read | Fixed: it declares what the query would, inside a writing transaction (checked: lookup committed, scan conflicted WHOLE). The ch7 checklist needs a word (below). | ch3 "Reading `explain()`" |
| 36 | *term* and the presence tests | Fixed: *term* defined; `is_none`/`not_none` named. | ch3 "The alternatives it compared" |
| 37 | No `EXPLAIN ANALYZE` | Fixed in ch3; ch7's analogy is the other agent's. | ch3 box, "What this does not do" |
| 38 | Can a pager take `F` conditions? | Fixed (as 12). | ch4 "A pager" |
| 39 | Keyset does not fit Ann's order | Fixed: new "Keyset pagination" section, a range condition on the amount index, answered by rank (checked), with the tie rule. | ch4 "Keyset pagination" |
| 40 | `advance` signature | Fixed: explained at first use. | ch4 "The data" |
| 41 | Does a deep offset jump or walk? | Fixed: it seeks by rank over an unfiltered index walk (`by_rank`), and reads the rows before it otherwise (checked). | ch4 "Offset windows" |
| 42 | Time chapter link; *rank* undefined | Fixed: link replaced; *rank* defined. | ch4 "Offset windows" |
| 43 | Laziness of `keys(after=)` | Fixed: stated in the section. | ch4 "Keyset pagination" |
| 44 | Token lifetime; pager cost; pager declarations | Fixed: (a) no reclamation in this release (D56), survives a restart (checked); (b) "What a pager costs" with measured figures and `by_rank`; (c) a pager declares the whole collection (checked). | ch4 "A pager", "Which to use", "What this does not do" |
| 69 | Consolidated contradictions | Fixed for my chapters: 32, 33, 34, 35. Items 46, 53, 56, 58, 63 and 65 are in chapters 5 to 7 (other agent). | ch3 |
| 70 | Scripts matched the chapters | No change asked. | |

#### Reviewer D (expert), findings 1 to 50 and 92 to 99

| # | Finding | Disposition | Where |
| --- | --- | --- | --- |
| 1 | "Declares" unexplained in the README | Fixed: one clause. | README opening |
| 2 | The web path promises a page cost | Fixed: chapter 4 now gives it. | ch4 "What a pager costs" |
| 3 | LINQ never mentioned | Fixed: an "If you know LINQ" box (why `F` exists). | ch1 "The problem" |
| 4 | "Paged" is overstated | Fixed: the pager takes the conditions as lists; `Queryable.pager` pages a query in process, without a token (checked). | ch1 "The idea"; ch4 "What this does not do" |
| 5 | `!=` against `~(==)` | Fixed (as C18). | ch1 |
| 6 | Ordered comparisons stay inside a type | Fixed: `F.v < 10` never matches `None` or `True` (run). | ch1 "Order and window" |
| 7 | No NULLS FIRST/LAST, no collation | Fixed: run example and a limit. | ch1 "Order and window", "What this does not do" |
| 8 | NaN | Fixed: raises `ProtoValidationError`; `UNKNOWN`/`NO_VALUE` explained (semantic-model value kinds, `values.py`). | ch1 "What this does not do" |
| 9 | `PythonFilter` against `Filter` | Fixed (as C11). | ch1 |
| 10 | Query result cache | Fixed (as C16). What a cached result declares belongs in ch6 (below). | ch1 |
| 11 | When the iterable is copied | Fixed (as C10). | ch1 |
| 12 | `is_true`/`not_true` | Fixed: in the checked table (`not_true` is false for an absent attribute, true for `None`). | ch1 "Absent and `None`" |
| 13 | `first()` on an empty result | Fixed: `ProtoUserError` (checked). | ch1 "Running a query" |
| 14 | No exercise on `MISSING` | Answered: a run example and a checked table in the section; the exercises stay at three. | ch1 "Absent and `None`" |
| 15 | Missing limits; no pushdown after `select` | Fixed: limits on NULL semantics, NaN and pushdown. | ch1 "What this does not do" |
| 16 | Item order "from the range index" | Fixed (as C21 and C32). | ch2, ch3 |
| 17 | Aggregates over absent values | Fixed: run example; `count` is `COUNT(*)`, the others skip both. | ch2 "Absent values in groups and joins" |
| 18 | `MISSING` and `None` group apart | Fixed: same section (run). | ch2 |
| 19 | `None` joins `None` | Fixed: same section, with the LINQ note. | ch2 |
| 20 | "Current" as of what? | Fixed: the value as the transaction sees it, base plus own writes (`MutableObject.get`). | ch2 "Following relations" |
| 21 | N+1 and escalation | Fixed: one sentence, pointing to ch6. | ch2 "Following relations" |
| 22 | Join limits | Fixed: no reordering, no index join, no non-equi or full outer join, memory. | ch2 "What this does not do" |
| 23 | `group_by` memory | Fixed. | ch2 "What this does not do" |
| 24 | First-seen order depends on the plan | Fixed. | ch2 "Grouping and aggregating" |
| 25 | No exercise on `kind="left"` | Fixed: the section's left join now shows the unmatched case (exercises unchanged). | ch2 "Joins" |
| 26 | "Front end" unnamed | Fixed (as C29). | ch3 |
| 27 | Cost unit and formula | Fixed (as C30, C31). | ch3 |
| 28 | Residuals are a fixed one half | Fixed: box rewritten (one half per residual; PostgreSQL's default is smaller). | ch3 box, "What this does not do" |
| 29 | Fewest rows or lowest cost? | Fixed: lowest estimated cost, with both figures. | ch3 "Chosen by cost", "Reading `explain()`" |
| 30 | `Sort` over `IndexRange` | Fixed (as C32). | ch3 |
| 31 | `order_by`/`take` change the access path | Fixed: two more plans in "Ordered reads" (`Limit <- Filter <- IndexOrderedScan`, `Sort <- IndexRange`). | ch3 "Ordered reads" |
| 32 | The `Limit` limitation is not shown | Fixed: restated accurately (the sort-or-walk choice ignores the window). | ch3 "Ordered reads", "What this does not do" |
| 33 | No `EXPLAIN ANALYZE` | Fixed (as C37). | ch3 |
| 34 | Unorderable keys | Fixed (as C33). | ch3 |
| 35 | `True != 1` unlike Python | Fixed in ch1 (run) and in "The invariant". | ch1, ch3 |
| 36 | Order of ties is the plan's | Fixed: the invariant says it and recommends a unique last key. | ch3 "The invariant" |
| 37 | A unique index write declares its group | Fixed (checked: unique conflicts on `INDEX_GROUP`, non-unique commits). | ch3 "Unique indexes" |
| 38 | Exercise 2 uses a key with no ties | Declined: titles are unique in the seed, and a tie case needs new data; the invariant now states the tie rule instead. | ch3 "The invariant" |
| 39 | `Union` unnamed; negation never a range | Fixed: both shown in the loop (run) and listed in the limits. | ch3 "The alternatives", "What this does not do" |
| 40 | `OFFSET` cost differs | Fixed (as C41). | ch4 box, "Offset windows" |
| 41 | Keyset in a narrow sense | Fixed (as C39). | ch4 |
| 42 | What keyset guarantees | Fixed: pages from different versions; no repeats, no skips of rows present throughout. | ch4 "Keyset pagination" |
| 43 | Cost of a filtered pager | Fixed: reproduced (15,010 objects at creation, 15,014 on a cold resume, 10,008 for a scan) and stated. | ch4 "What a pager costs" |
| 44 | Token lifetime | Fixed (as C44a). | ch4 "A pager" |
| 45 | What "now" means for a stale token | Fixed: the causes, why it is refused, and the unique last key. | ch4 "What this does not do" |
| 46 | List-form operators | Fixed: implicit and, `"|"`, `"!"`, operator strings (an `or` checked). | ch4 "A pager" |
| 47 | Closer SQL equivalents | Fixed: `WITH HOLD` and `pg_export_snapshot`. | ch4 box |
| 48 | What windows, walks and pagers declare | Fixed: each case stated (checked: walk to the end is an open range, pager and positional access WHOLE). | ch4 "Which to use" |
| 49 | Exercises 1 and 2 show no concurrency | Fixed: exercise 1 adds a key between pages; exercise 2 loses a lead before the resume and compares with a new pager. | ch4 exercises 1, 2 |
| 50 | Missing pager limits | Fixed: root name only, no lambda/join/`group_by`, `Queryable.pager` without a token. | ch4 "What this does not do" |
| 92 | Where the analogies hold | No change asked. | |
| 93 | Stretched analogies | Fixed for ch1 to 4 (NULL, COUNT, OFFSET, keyset); the others are in ch5 to 7 (other agent). | ch1, ch2, ch4 |
| 94 | LINQ comparison | Fixed: ch1 box; LINQ's null join in ch2. | ch1, ch2 |
| 95 | Planner rules in one place | Fixed: a table of access paths, the cost formula, the pushdown limit, and the link to the reference page. | ch3 |
| 96 | Node, cost shape and declared unit together | Fixed for reads and declarations: a table in ch3. Atom counts per node belong to ch7. | ch3 "The alternatives it compared" |
| 97 | End `order_by` with a unique key | Fixed. | ch3 "The invariant"; ch4 limits, keyset |
| 98 | Null-handling reference | Fixed: a checked table in ch1, and the grouping, join and aggregate rules in ch2. | ch1, ch2 |
| 99 | Operational limits | Fixed: memory of joins and groups (ch2), pager materialisation and token lifetime (ch4), unregistered extractor (ch3, corrected). | ch2, ch3, ch4 |

Totals: C, 46 findings: 43 Fixed, 2 No change asked (19, 70), 1 handed over to the agent of chapters 5 to 7
(5). D, 58 findings: 55 Fixed (93 fixed for chapters 1 to 4, the rest handed over), 1 Answered (14), 1 Declined
(38), 1 No change asked (92).

#### Code defects found

None in `proto_db/`. Two behaviours contradicted the chapters. They are now documented, and neither is a
defect:

1. **Unregistered extractor.** Chapter 3 said a process that has not registered the function "cannot use the
   index". In fact, a lookup the index answers still works from the stored keys. Anything that must compute a
   key raises `ProtoValidationError`: a write to the collection, or a condition the index cannot answer.
   Reproduction (`w4/p4.py`, `w4/p5.py`): add `EqualityIndex("by_band", KeySpec.extractor("band_x"))` in a
   `FileStorage`, close it, call `unregister_extractor("band_x")`, and reopen. Then
   `where(F["@band_x"] == 9).count()` gives 108 (`IndexLookup`), `where(F["@band_x"] > 8)` raises, and
   `deals.set_at(5, ...)` raises.
2. **The planner does not track that an `IndexRange` is already in key order.** It puts a `Sort` above it
   (`where(F.amount >= 9000).order_by(F.amount)` is `Sort <- IndexRange`). With a `take` and no residual, the
   `Limit` still seeks by rank (`by_rank: True`). This is a missed optimisation, not a wrong answer, and it is
   documented in chapter 3.

#### For the agent of chapters 5 to 7 (sentences I could not write there)

- Ch7 checklist: "`explain()` every query that runs often" should add "in a transaction that only reads". Inside
  a transaction that writes, `explain()` declares what the query would: a scan's `explain()` declares the whole
  collection, and a lookup's `explain()` declares its groups (C35, C58; checked in `w4/p2.py`).
- Ch6: a result served from the query result cache declares the same reads as running the query
  (`proto_db/query/cache.py` docstring, R22; D10).
- Ch6 table: a pager (`Transaction.pager` calls `record_whole`), `key_at_position`, and an ordered index walk
  (keyset by amount included) declare `WHOLE` (checked in `w4/p2.py`). Ch3 and ch4 now say so.
- C5: in ch6 and ch7, a sentence noting that each probe commits its change, so the data drifts from probe to
  probe.
- C3: the transactions left open in ch5 and ch6 (`tr.database.new_transaction().get_root_object(...)`).


### Disposition W5: queries chapters 5, 6, 7

Files changed: `docs/tutorial/queries/05-range-vector-and-custom-indexes.md`, `06-queries-under-concurrency.md`,
`07-performance-pitfalls.md`, and the regenerated `examples/tutorial/queries/*.py` (`--write-scripts` rewrote
every script). Scratch probes: `<scratch>/w5/p5.py`, `p_conc.py`, `p_nn.py`,
`p7.py`, `p7b.py`, `p7c.py`, `p_open.py`. I also re-ran the reviewers' `probe_vec.py`, `probe_conc*.py`,
`probe_mixed.py` and `probe_pager.py`, and their figures reproduced.

#### Reviewer C (newcomer), findings 45 to 68, and 69 for my chapters

| # | Finding | Disposition | Where |
|---|---|---|---|
| 45 | The prefix bound fails for an empty prefix and for U+10FFFF | Fixed: exercise 2's `title_prefix` now handles the empty prefix, a trailing U+10FFFF and the surrogate gap (U+D800 is refused by storage, which I measured), and prints the empty-prefix case. "A prefix is a range" points to it | ch5 "A prefix is a range", exercise 2 |
| 46 | `near` with unindexed conditions works, but the text says it is refused | Fixed: the vector index checks the conditions itself. The refusal list is now exact: negated `near`; `near` under `|`/`~` with a Python predicate; `near` on a computed value; a custom index without `supports_filtered`. Checked in `planner.py`, `plans.VectorSearch` and `indexing/vector.py` | ch5 "Vector queries", "What this does not do" |
| 47 | The plan does not show the extra condition; `VectorSearch`/`VectorExact` and the exact backend's cost are not explained | Fixed: a new output line prints `explain()["where"]`, and the prose names both nodes and says the exact backend compares the probe with every vector | ch5 "Vector queries" |
| 48 | The custom-index concurrency paragraph is opaque | Fixed: rewritten in plain words (two writers of different keys both commit, unless the index does not opt in), and the underscore attribute is called the documented contract | ch5 "An `Index` subclass" |
| 49 | "One step" is never shown to be cheaper | Fixed: the planner's estimated costs are printed, 41 against 334 | ch5 "An index over a computed key" |
| 50 | Composite-index expectations (leading column, range on the second) | Fixed: an equality tuple key answers only the whole tuple. A new `RangeIndex` example over `(stage, amount)` shows a range inside one stage (54) and the leading element alone (333). It also shows the planner does not use the tuple index for the two plain conditions. Limits rewritten | ch5 new block, "What this does not do" |
| 51 | Missing comma | Fixed | ch6 "The problem" |
| 52 | Cy's amount change is never probed | Fixed: a new first probe, "a qualified deal's amount", commits | ch6 "Equality lookups declare a group" |
| 53 | "Scans declare the whole collection" against a window that declares `RANGE`; key order is unstated | Fixed: the section names the window exception, and says a query with no `order_by` over a Dictionary comes out in key order | ch6 "Scans ...", "Windows ..." |
| 54 | "Ordered scan" is ambiguous | Fixed: it means `IndexOrderedScan`. A new example shows a lookup plus `order_by(amount)` declaring `WHOLE`, and `order_by(number)` (a `Sort <- IndexLookup`) keeping its group. A table row was added | ch6 "The plan decides" |
| 55 | "A read the model does not list": which list? | Fixed: the table now covers the model's list. It says the list is closed and links "Reads" in `concurrency-model.rst` | ch6 "What to take from it" |
| 56 | The `!=` rule has no reason and qualifies "the plan decides" | Fixed: the reason is given (the complement includes groups no element has yet, and no unit names "every key but one"). `not_none()` is added, measured `WHOLE`, and "the plan decides" now says "within the rules of the model" | ch6 "The plan decides" |
| 57 | Probe label "key 1099 too" | Fixed: now "1100 get_at, new key 5001" | ch6 "Reads that declare more" |
| 58 | `explain()` in a writing transaction vs ch7's checklist; what an index plan's `explain()` declares | Fixed: `explain()` of an index plan records nothing (measured). Ch6 says to look at plans in a read-only transaction or a Snapshot, and ch7's checklist says the same | ch6 bullets, ch7 checklist |
| 59 | Exercise 3 never shows the conflict without the snapshot | Fixed: the solution first counts through the transaction and conflicts on `INDEX_GROUP 'lead'`, then commits from the snapshot | ch6 exercise 3 |
| 60 | Pager, `key_at_position` and `position_of` are missing; does `in_` count per value? | Fixed: table rows were added (pager and `key_at_position` measured `WHOLE`). The escalation bullet says an `in_` counts one group per value (1,100 values measured `WHOLE`) | ch6 table, bullets |
| 61 | The opening's slow screen is never identified or solved | Fixed: the problem is now the screen's title-prefix search. Pitfall 1 shows why it is slow, exercise 2 is "the screen next to it", and exercise 3 fixes the search | ch7 "The problem", exercises 2 and 3 |
| 62 | "Predict" is asserted, not shown | Fixed: a new block measures a 1,000-opportunity space (scan 2,007 against 10,007, lookup 16 at both sizes) and states 2n + 7 | ch7 Pitfall 1 |
| 63 | "Pitfall 3" shows cheap counts | Fixed: renamed "listing to count". It adds `len(...to_list())` of the lookup (1,676 atoms against 9) | ch7 Pitfall 3 |
| 64 | The 7 extra atoms are not explained | Fixed: they are the seven any query decodes first (the count with no condition in pitfall 3). Each element is a tree node plus a record | ch7 Pitfall 1 |
| 65 | Pitfall 6's title against its text; is a pager the fix? | Fixed: renamed "deep offsets over a sort or a filter". It adds the filtered deep offset (9,113 atoms against 120). It says when a pager seeks by rank and when it computes the whole result, and that the suite's pager was indexed and unfiltered | ch7 Pitfall 6 |
| 66 | *Atom* is used before it is defined | Fixed: defined in the first paragraph | ch7 intro |
| 67 | Missing pitfalls: `group_by`, join, residual filter, select/distinct | Fixed: a new limits bullet. A `group_by` over the collection plans `GroupBy <- CollectionScan` (10,009 atoms, measured). The residual filter is pitfall 6's case. The query result cache stays on the performance page (finding 16 belongs to ch1-4) | ch7 "What this does not do" |
| 68 | Release labels inconsistent; samples are stale | Fixed: every sample was re-measured on this tree (`2.0.0rc7.dev0`, same machine), and the text says atom counts are checked by the tests and times are not | ch7 intro, Samples, limits |
| 69 (46, 53, 56, 35/58, 63, 65) | Consolidated inconsistencies | Fixed, see 46, 53, 56, 58, 63, 65 | as above |

#### Reviewer D (expert), findings 51 to 91

| # | Finding | Disposition | Where |
|---|---|---|---|
| 51, 52 | Ranges do not cross type ranks; date/datetime ranks | Fixed: a range compares one kind only. Date, naive datetime and aware datetime are three kinds (measured in `p5.py`). Links decision D17 | ch5 "Range bounds" |
| 53 | Prefix function and "next string" wording | Fixed, see C45. The wording is now "the smallest string that sorts after all of them" | ch5 idea, exercise 2 |
| 54 | `LIKE 'x%'` needs the C collation or `text_pattern_ops` | Fixed | ch5 "If you know SQL" |
| 55 | Composite-index claims | Fixed, see C50 (a, b, c, d all addressed) | ch5 |
| 56 | When `near` is refused | Fixed, see C46 | ch5 |
| 57 | Chained `where` with `near`; no post-filter | Fixed: two `where`s are one condition, and to post-filter you filter the list in Python | ch5 "Vector queries", limits |
| 58 | `near` inside `|` | Fixed: it keeps set meaning (nearest plus the other branch, measured). Threshold-only `near` post-filters (plan `Filter`, measured) | ch5 limits |
| 59 | Filtered search on approximate backends | Fixed: one sentence from `vector_backends.py` and the decisions (ivf_flat widens its probes, hnsw widens its candidates and ends exact) | ch5 "Vector queries" |
| 60 | Custom-index concurrency terms | Fixed, see C48 | ch5 |
| 61 | "Exactly" means "after recheck" | Fixed: the table cell compares it to PostgreSQL's recheck | ch5 hooks table |
| 62 | No exercise on the computed key | Declined: the chapter keeps three exercises. The new tuple-range block does the work an exercise would | none |
| 63 | Limits list; impurity breaks index = scan | Fixed: the limits cover 51/55/56/57/59, and the impure-extractor bullet says index and scan can disagree | ch5 limits |
| 64 | SSI is the wrong mechanism name | Fixed: the text names backward validation of reads (FoundationDB analogue), says it gives more refusals than SSI, and cites `max_pred_locks_per_transaction` for escalation | ch6 "If you know SQL" |
| 65 | Why read-only is safe | Fixed: one sentence (writers are validated against the newest version, so history is serial) | ch6 "If you know SQL" |
| 66 | The group-content reason is false for a count | Fixed: the unit is the group's members whatever the operator consumed, and a changed lead is a new record. Stricter than needed, and safe | ch6 after the first probe |
| 67 | A range declares the condition's interval | Fixed: prose reworded, and a new probe moves a deal to 20,000 (above every amount) and conflicts | ch6 "Range scans" |
| 68, 69 | Ordered scan missing from the table; `order_by` widens a lookup to `WHOLE` | Fixed, see C54 | ch6 |
| 70 | Other `WHOLE` shapes | Fixed: table rows for `first()`/`count()` with no condition, a window reaching the end, an exhausted walk, `key_at_position`, `position_of`, pager, vector search (measured `WHOLE`), and over 1,024 units | ch6 table |
| 71 | The counted-window explanation is too general | Fixed: the count of a window comes from the collection's size (`Limit.exact_rows` reads `collection.count`), and the size is a whole read | ch6 "Windows" |
| 72 | A key range covers content | Fixed: the paragraph says so for key 3 and the walk's key 995 | ch6 "Windows" |
| 73 | An exhausted `keys(after=k)` declares to the end | Fixed in prose and table (measured `high=None`) | ch6 |
| 74 | Reason for `!=` | Fixed, see C56. A `RangeIndex` answering `!=` was planned as a scan, so it cannot be shown; `not_none()` under an `IndexRange` is `WHOLE` (measured) | ch6 |
| 75 | Escalation counts writes | Fixed (writes included; verified, 1,025 writes plus a group read conflicts `WHOLE`, 1,000 do not) | ch6 bullets, limits |
| 76 | Write skew | Fixed: named and described in the Snapshot limit. The reviewer's on-call probe reproduced: through the transaction, one doctor stays; through snapshots, none | ch6 limits |
| 77 | No introspection; no read-only declaration | Fixed: a limits bullet says no call exists, and to protect a key you read it with `get_at` | ch6 limits |
| 78 | Query cache and handle reads | Fixed: two rows from `concurrency-model.rst` after the table | ch6 "What to take from it" |
| 79 | No exercise for "the plan decides" | Fixed as a section example, not an exercise (the `order_by` block) | ch6 "The plan decides" |
| 80 | Missing limits | Fixed: ordered walks, pager, vector search, writes in escalation, write skew, no introspection, and adding a sort index widening declarations | ch6 limits |
| 81 | `EXPLAIN (ANALYZE, BUFFERS)` syntax; no per-node figures | Fixed | ch7 "If you know SQL" |
| 82 | "Cold" means the process cache only | Fixed | ch7 "Its name" |
| 83 | Tree shape | Fixed: the text says the collections are balanced binary trees with one element per node (`avl.py`), not B-trees | ch7 "If you know SQL" |
| 84 | Filtered deep offset | Fixed, see C65 (9,113 atoms reproduced) | ch7 Pitfall 6 |
| 85 | Filtered pager materialises | Fixed: a pager without rank access computes the whole result at creation and on a cold resume (the reviewer measured 15,009/15,014 and I reproduced it; the chapter states it without a figure, citing `query-planner.rst`) | ch7 Pitfall 6 |
| 86 | The claim is about reads | Fixed: limits bullet (CPU after decoding is not measured) | ch7 limits |
| 87 | Update with an unchanged index key | Fixed: a new line updates only the title (17,910 against 19,601 bytes), with an explanation and a HOT comparison | ch7 Pitfall 4 |
| 88 | Single sample; stale release | Fixed: three runs on this tree give ranges in the prose | ch7 Pitfall 4, intro |
| 89 | Pitfall 5 has no figure; its list omits ordered walks and pagers | Fixed | ch7 Pitfall 5 |
| 90 | No diagnostic exercise | Answered by a text change, not an exercise: pitfall 6 now shows an expensive plan with an index present, and the checklist names it | ch7 Pitfall 6, checklist |
| 91 | Missing limits | Fixed, see 84 to 87 and C67. The concurrency cost of sort indexes is in ch6's limits | ch7, ch6 |

#### Requests from W4 (handover)

| Request | Disposition |
|---|---|
| ch7 checklist: `explain()` "in a transaction that only reads" | Fixed (checklist, first bullet) |
| ch6: what a cached result declares; pager and `key_at_position` are whole | Fixed (rows after the table; table row; measured) |
| C5: chapters 6 and 7 say their probes change shared data | Fixed: ch6 "The probe" says changes stay, and ch7 "The space" says which blocks write |
| C3: chapters 5 and 6 leave transactions open | Fixed: ch5 reopens `tr` before reading the notes and rereads them in exercise 3. Ch6 has a `latest(root)` helper that reads through a Snapshot and aborts its transaction, replacing every `db.new_transaction().get_root_object(...)` left open |

#### Code defects found

None. Every surprising behaviour I checked is the documented model: ordered walks, pagers and vector searches declare `WHOLE` (`concurrency-model.rst`, "Reads"); a counted window reads the collection's size; `!=`/`not_none()` are `WHOLE`. One documentation inconsistency outside my files, for the coordinator: `docs/source/query-planner.rst`, "Vector search", says the planner "raises `ProtoNotSupportedError` if no index can restrict its search". That is true only for an index without `supports_filtered`; the built-in `VectorIndex` restricts by any condition. The sentence misled both reviewers.


### Disposition W6: the semantic model tutorial's limits

Files edited (all under `docs/tutorial/semantic-model/`): `README.md`, `00`, `01`, `01a`, `02`, `02a`, `03`, `04`,
`05`, `06`, `07`, `08`, `09`, `10`, `11`, `12`, `13`, `13a`, `14`, `14a`, `15` (one bullet in its limits),
`15a` (one bullet's sentences in its limits), `glossary.md`. Code changed only in chapter 4 (a new block in "What is
not checked"); its Output was written by `--update`, and `--write-scripts` regenerated the scripts.

Scratch programs (all in `<scratch>/`): `sem_probe.py` and `sem_probe2.py` (the
reviewer's, rerun: same results), `w6_v1.py` to `w6_v9.py`, `w6up/run.py` with module versions `w6up/v1` to `v4`,
scratch modules in `w6mods/`.

#### Reviewer C (newcomer), semantic limits

| # | Finding | Disposition | Where |
| --- | --- | --- | --- |
| C-S1 | "Checked on every path that writes" is false for raw writes | Fixed (reproduced with `sem_probe.py`; D-S1 same): the claim is now "every write through the semantic session", and the limit is stated once, with a run, where structural rules are taught | README; 00 item 3 and exercise 3; 04 opening, box and "What is not checked" (new bullet and a block: raw write commits probability 2, a query with the opposite condition finds it, `audit` refuses a structural rule, `update` repairs); 01 table; 01a; 06 (3 places); 10; 11; 13 (3 places); glossary `structural rule`, `lifecycle` |
| C-S2 | Limits that only point to decisions | Fixed for the two named: 08 says in words which units are "not checked"; 13a says what each of D108/D109/D111 covers and links the log | 08, 13a |
| C-S3 | `supersede` has two meanings | Fixed: the entry gives both senses | glossary `supersede` |
| C-S4 | "atom" has no glossary entry | Fixed: new entry (taught in 13, where it is first defined); 03 and 10 now say "records" instead of using it early; 13a credits chapter 13's word | glossary `atom`; 03; 10; 13a |
| C-S5 | Catalogued but inert declarations | Fixed: `describe` lists `on_delete` and an entity's `key` with no enforcement flag (verified, `w6_v1.py`); both chapters say so; 13 collects the gaps | 02, 01a, 13 |
| C-S6 | "the three rows of the sample" unclear | Fixed: names the `coverage` sample and its rows | 00 limits |
| C-S7 | No advice for copies the database cannot find | Fixed: keep a list of copies and check each on a schedule | 00 limits |
| C-S8 | Strict reader: missing feature or ruled out? | Fixed: the plain read cannot refuse by design; an opt-in strict reader is what is missing | 01a (two places); glossary `checked read` |
| C-S9 | No uniqueness for an entity key | Fixed: stated plainly, with the recipe verified in `w6_v1.py`/`w6_v7.py` (query and create in one transaction; a concurrent creation conflicts on the cell names, `db.run` retries) and its price | 01a limits; 01; glossary `key`; 13 |
| C-S10 | Does the "lent twice" recipe read another entity? | Fixed: one sentence (the count is the book's own) | 01a |
| C-S11 | Can a personal field be inferred by `where`/`group_by`? | Fixed: verified refused for where, order, group, aggregate, and dropped from `select` | 01a; glossary `sensitivity` |
| C-S12 | "nil" | Fixed: replaced by `None` in a rewritten sentence | 01 |
| C-S13 | Dense list of checks naming later concepts | Fixed: paragraph rewritten in plain words; points to chapter 4 for the rest | 01 |
| C-S14 | No erasure of personal data | Fixed: stated (no purge; verified in D53 "kept forever" and complete tutorial ch. 6) with what to do (keep it outside, or encrypt with an external key) | 01a; 02; glossary `sensitivity` |
| C-S15 | "Nothing would" keep two relations in step | Fixed: such a rule is refused at install even at warned/audited level (verified, `w6_v2.py`); model one relation | 02 |
| C-S16 | 2a's list lacks HAVING, offset, one aggregate | Fixed: list completed (also conditional/text/date functions, quantifiers; the "has none" count verified in `w6_v8.py`) | 02a |
| C-S17 | Two query languages differ silently | Fixed: a paragraph says how the tree differs from `from_collection` | 02a |
| C-S18 | Joins on values: how over existing data | Fixed: points to `attribute_to_role` | 02a |
| C-S19 | Float fields in computed attributes | Fixed: refused at install (verified, `w6_v1.py`) | 03 |
| C-S20 | Cost of an unmaintained aggregate | Fixed: computed at each read over every member | 03 |
| C-S21 | "The kit" unexplained | Fixed: named and linked | 04 |
| C-S22 | Cross-entity rule refusal absent from 04 | Fixed: new bullet (message verified, `w6_v2.py`) | 04 |
| C-S23 | 04's "not checked" list incomplete | Fixed: raw writes, cross-entity rules and operational rules added; "nothing else" qualified | 04 |
| C-S24 | No alternative for silent behaviour and redefinitions | Fixed: declare the value; detect a redefinition with `since` (`definition_changed`); a business-owned formula belongs in a change of meaning | 05 |
| C-S25 | "Changes of meaning are always attributed" vs module installs | Fixed: qualified (a module records only provenance; a commit may be unattributed) | README; 00 item 4 and opening; 09 opening; glossary `statement` |
| C-S26 | "beyond restating a stored level, above" | Fixed: says which level and which section | 06 |
| C-S27 | 06's advice contradicts 11's migrations | Fixed: a structural change is a declared migration or a new element | 06 |
| C-S28 | What a running process sees after an install | Fixed: its semantic reads and writes are refused naming `reload_registry` (verified, `w6_v5.py`) | 06 |
| C-S29 | "Never old data through today's rules" overclaims | Fixed: "today's declarations", and Python code runs as today | 07 opening |
| C-S30 | Lineage role read at the wall clock | Fixed: stated where lineage is taught and where versions are reread; clock is UTC (read from `entities._now`); reproduced with `sem_probe2.py` | 13a; 07; 08; glossary `lineage` |
| C-S31 | `ref` not a credential: what instead | Fixed: give the rows and the version number | 07 |
| C-S32 | "a name that is not a path" | Fixed (with C-S2) | 08 |
| C-S33 | Paging and top-k under writes | Fixed: page by value with `where`; a snapshot query conflicts with nothing (verified, `w6_v8.py`) | 08 |
| C-S34 | Query cost and indexes | Fixed: an extent query scans (`plan: None`); only a relationship end with `index_by` plans (verified, `w6_v2.py`; an entity relation's `index_by` is refused) | 08 |
| C-S35 | Attribution field names | Fixed: names the four fields | 09 |
| C-S36 | Anyone may withdraw; how to check attribution | Fixed: a withdrawal is attributed and listed by `statements` (verified, `w6_v4.py`); a wrapper function as the check | 09 |
| C-S37 | How to get every violator; a scheduled audit | Fixed: a query with the opposite condition; a scheduled job | 10 |
| C-S38 | Backfill cost, correctness, concurrency | Fixed: reads convert each time; queries read converted values (verified, `w6_v9.py`); batches conflict and retry like commits | 11 |
| C-S39 | "a stored index that files records by it" | Fixed: a relationship's `index_by` (read from `migrations.filed_names`) | 12 |
| C-S40 | Is a default code or data? | Fixed: the class fills a default in when a record lacks the field (D76 ruling), so even a constant default is refused to a data module | 12 |
| C-S41 | 13 has no limits for what it adds | Fixed: gaps collected with links; bounds and keys under concurrency; lifecycles over stored entities; n-ary roles verified (`w6_v2.py`: "two or more roles") | 13 |
| C-S42 | "underlying fact model" | Fixed: explained in plain words | 13 |
| C-S43 | Reads or conflict width? | Fixed: both: verified that a concurrent update of another atom of the end conflicts the relate (`w6_v3.py`) | 13a |
| C-S44 | No path for stored relationships | Fixed: the path by hand (new type, `relate`, `unrelate`) | 13a |
| C-S45 | "lineage-bound role"; does `get` ignore `valid_at`? | Fixed: `get` ignores the session's date (verified, `w6_v3.py`) | 13a |
| C-S46 | 14's limits only repeat chapter 0 | Fixed: four limits of the capstone (D-S37 same) | 14 |
| C-S47 | No middle way for the sync | Fixed: batches with row-by-row retry of a refused batch | 14a |
| C-S48 | README's 14a summary omits the mapping | Fixed | README |
| C-S49 | Server: what to do about authentication; no BI | Fixed: one server per person, started only by that person; the BI gap is already in chapter 0's table and now in 14 | 15 (one bullet); 14 |
| C-S50 | Agent experiment protocol not reachable | Fixed: linked | 15a |
| C-S51 | Consolidated list | Fixed by reference: 1 C-S14, 2 C-S9, 3 C-S1, 4 C-S11 and 15's bullet, 5 C-S49, 6 C-S34, 9 C-S30; 7 history growth and 10 backups: new 07 bullet; 8 bulk loads: 14a batches; 11 concurrent acceptances collide on `__semanticStatements` (verified, `w6_v4.py`): 09 | 07, 09, 14a |

#### Reviewer D (expert), semantic limits

| # | Finding | Disposition | Where |
| --- | --- | --- | --- |
| D-S1 | Raw writes bypass every structural rule | Fixed, see C-S1; the [5] part: `audit` refuses a structural rule (verified), a query finds the violators, convention keeps raw writers out | 04 and the C-S1 list |
| D-S2 | "Every change of meaning is attributed" | Fixed, see C-S25 | README, 00, 09 |
| D-S3 | Data catalog row overstated | Fixed: "its structural rules are checked"; most of a description is not | 00 table |
| D-S4 | SHACL, IRIs | Fixed: SHACL named as the closest standard; no global identifiers | 00 table |
| D-S5 | Semantic-layer row presents attribution as stronger | Fixed: the gain is a statement read as of a version; a reviewed, signed commit is the stronger record of authorship | 00 table |
| D-S6 | "People accept" is one server's tool list | Fixed | 00 "Where this sits" |
| D-S7 | "Ontology" without qualifier | Fixed | README, 00 opening |
| D-S8 | Per-value provenance | Fixed: from history, as 14a's `amounts_of_deal_1` | 00 limits |
| D-S9 | No uniqueness on entity attributes | Fixed, see C-S9 (an entity relation's `index_by` is refused, so the plain unique index has no semantic counterpart) | 01a, 01, glossary |
| D-S10 | "nil" | Fixed, see C-S12 | 01 |
| D-S11 | Screening scope | Fixed, see C-S11: no row-level restriction; usage log trees not screened | 01a |
| D-S12 | `on_delete` inert vs chapter 13's rule | Fixed, see C-S5 | 02, 13 |
| D-S13 | No erasure | Fixed, see C-S14 | 01a, 02 |
| D-S14 | 14a "removes it" contradicts chapter 2 | Fixed: unlink or set a state; it stays an entity | 14a |
| D-S15 | Two relations: no alternative | Fixed, see C-S15 | 02 |
| D-S16 | Version binding: no way out | Fixed: identity binding, and 13a's lineage role | 02 |
| D-S17 | 2a's list incomplete | Fixed, see C-S16 | 02a |
| D-S18 | No rebuild of a maintained aggregate | Fixed: no call recomputes it; a query of the same sum shows the difference (verified, `w6_v6.py`) | 03 |
| D-S19 | "The only lever" | Fixed: the complete tutorial's remedies for a busy value do not apply, and why | 03 |
| D-S20 | Redefinitions not reported | Fixed, see C-S24 | 05 |
| D-S21 | Module upgrade rollout | Fixed: verified that any change to an installed module's declarations is refused at open ("module evolution is designed, not built", R263; `w6up/run.py`), while a method change is not; 05 no longer says a module evolves by a new version of its code; 06 gives the rollout of a new module | 05, 06 |
| D-S22 | Python code read today | Fixed, see C-S29, plus what to do (keep reproducible formulas in the expression language, record the release) | 07, 00 table |
| D-S23 | Lineage at the current date; caveat misdescribes | Fixed, see C-S30; the caveat's text is documented and listed below as a defect | 13a, 07, 08 |
| D-S24 | Temporal limits missing | Fixed: no portion-of update, correction rewrites the record, `supersede` refuses an instant outside the period (reproduced), no temporal integrity, maintained aggregates over periods (D109), UTC for both kinds | 13a |
| D-S25 | "Lineage" vs data lineage | Fixed | 13a, glossary |
| D-S26 | "Atom" two senses | Fixed | glossary `atom`, 13a |
| D-S27 | No as-of by timestamp | Fixed: there is none; pick the history entry by `committed_at` (UTC) | 07 |
| D-S28 | Reason of a data correction in a note | Fixed: record it in the commit's `activity` or a declared field | 12 |
| D-S29 | Two conflicting defined concepts | Fixed: verified the attribute disappears and a query naming it is refused without naming the conflict (`w6_v4.py`); listed below | 09 |
| D-S30 | Acceptance policy is advisory | Fixed | 09 |
| D-S31 | "Audit" three senses | Fixed | 10, glossary `audit` |
| D-S32 | precondition/intent vs intention | Fixed: one sentence where intents are introduced | 04 |
| D-S33 | "Statement" is not RDF | Fixed | 09 limits, glossary |
| D-S34 | Default is data | Fixed, see C-S40 | 12 |
| D-S35 | Conversion cost and interplay | Fixed, see C-S38; the aggregate point revealed a defect (below), now stated with what to do | 11 |
| D-S36 | "Deferred" lists one item | Fixed, see C-S41 | 13 |
| D-S37 | 14's own limits missing | Fixed, see C-S46 | 14 |
| D-S38 | Copy staleness, sync time, no write-back | Fixed: two bullets | 14a |
| D-S39 | Sync pattern | Fixed, see C-S47 | 14a |
| D-S40 | MCP risks | Fixed in one bullet (chapter 15 kept minimal): one identity per server, tools only (no resources or prompts: none registered in `mcp_server.py`), no row cap on `query` (only `list_entities` pages), results are data not instructions. `listChanged` and HTTP/OAuth transports not addressed (not verified, and chapter 15 is to change as little as possible) | 15 |
| D-S41 | `verified_by` is self-declared | Fixed | 15 bullet, glossary `trust` |
| D-S42 | "Verified" suggests proven | Fixed | 15 bullet, glossary `trust` |
| D-S43 | Settled questions measure retrieval | Fixed | 15a |
| D-S44 | No uncertainty guidance | Fixed: one sentence (no margin from five questions and one run) | 15a |

Totals: C 51 Fixed (C-S51 by reference to the others plus three new bullets); D 44 Fixed (17 by reference to a C
finding). Answered 0, Declined 0, No change asked 0. One part declined inside D-S40 (`listChanged`, HTTP transport).

#### Code defects found

Library code was not changed. Each is now stated in the chapter named.

1. **A maintained aggregate does not follow a `change_type` conversion, backfill included** (11 "What this does not
   do"). `w6_v9.py`: `w6.Box.total` maintained sum of `w6.Item.weight` (int, values 2 and 3, total 5); accept
   `change_type` to decimal with conversion `weight * 2`. Items read 4 and 6; a query sums converted values; `total`
   reads 5 before and after `backfill` (`{'converted': 2, 'remaining': 0, 'state': 'complete'}`).
2. **Conflicting defined concepts make the attribute vanish, and the refusal does not say why** (09). `w6_v4.py`:
   two proposals of `defined_concept` for `erp.Opportunity.booked` accepted in turn; `describe` lists the conflict,
   omits `booked`, and a query on `booked` raises "the type 'erp.Opportunity' declares no attribute or role
   'booked'". (The concurrent acceptance of the two conflicts on `__semanticStatements`, as it should.)
3. **The caveat of a query through a lineage role says `valid_time_unrestricted`** although that hop read at the
   current UTC date (13a). `sem_probe2.py` and `w6_v3.py`.
4. **Surprising, by design but contradicted by the text:** a raw `tr.set_mutable` of an entity's cell bypasses every
   structural rule (`sem_probe.py`: probability 2 and `number="seven"` commit; decisions D77/D84 say raw writes stay
   outside every semantic check), and `audit` refuses a structural rule, so only a query finds what was left (04).
5. **Surprising, documented gap (R263) contradicted by the text:** any change to an installed module's declarations,
   even one meaning or one added field, is refused when a process opens the database ("module evolution is
   designed, not built"); re-installing does not help. A method change is accepted. `w6up/run.py` with `v1` (install),
   `v2` (added field), `v3` (changed meaning), `v4` (added method). Chapter 5 said a module evolves by a new version of
   its code; it now says the opposite, and so must the complete tutorial's chapter 8 (below).


## Report of reader A, verbatim

````markdown
# Review A: a SQL/ORM newcomer reads chapters 6 to 11 of the complete tutorial

Reader played: a Python programmer who knows PostgreSQL and an ORM (SQLAlchemy, some Odoo), has built web
applications, has never used an object database, never run a cluster, and knows nothing about Raft, Paxos or
vector search. Chapters 0 to 5 are assumed read; they were only searched to look terms up.

Read: README.md (orientation), 06 to 11, glossary.md, coming-from-sql.md. No source, spec, test, design document
or decision log was opened. The five chapter scripts were run from the repository root with
`~/Documentos/proyectos/ProtoBase/.venv314t/bin/python examples/tutorial/NN_<slug>.py`. All five ended with
`<name>: OK`. Every printed figure matched the chapter, except the two `Sample output` blocks of chapter 10, which
are allowed to vary (see finding 107).

Findings are numbered across the whole report. "Reasoned, not verified" marks findings I worked out from the text
and could not check, because the rules allow running only the chapter scripts.

---

## Chapter 6. Time

### (1) Places I could not follow

1. "`print("now:     ", erp_app.pipeline(...))`" and its output, `('lead', 332, 1806488)`. The chapter never says
   what the three fields of a tuple are. I guessed (stage, count, sum of amounts) and checked it against the
   deltas (1111 is deal 3's amount, 1148 is deal 4's). Chapter 3 line 168 says `erp_app.pipeline` "counts the..."
   so the definition exists, but chapter 6 is the one that relies on it, and it should repeat it in half a line.
2. "Each version of an opportunity points at the one it replaced, and `erp_app.advance` stores who made the
   change." From this sentence I first took the version chain to be a database feature. It is an application
   convention (chapter 3: `with_(previous=current, ...)`). Only "The copy that drifts" admits it ("A writer could
   build a record that does not point at its predecessor"). Example 2 should say up front that `previous` and
   `changed_by` are fields that `erp_app` writes.
3. "The chain has no gap, because it is not written beside the change: it *is* the change. [...] there is no
   second write to forget." This is overstated, and the next sentences of the chapter contradict it.
   `advance_with_audit` in the same section has to write `previous=current` by hand, and chapter 3 line 629 says
   a writer "that forgets `previous=current` cuts the history". The chain is exactly as complete as the least
   careful writer, the same weakness the section blames on the audit table. Only the history (reading every
   version) has no gap. The paragraph should say so in that order, instead of claiming that the chain cannot
   have a gap and then taking it back.
4. Ask the database, exercise 3: "`HistoryEntry.get_mutable(name)` reads a cell as that version held it." Until
   then, every read of an old version went through `db.snapshot_at(entry)`. If a `HistoryEntry` can read a cell
   itself, I cannot tell why example 1 needed `snapshot_at`, what else a `HistoryEntry` can read (roots? queries?),
   or how it differs from a snapshot. The API appears for the first time in the hint of an exercise.
5. "The reference stored in `month_end` is the base of the transaction that stored it, the version before that
   commit; the root `month_end` itself is not in it, which is what Ann wanted." I followed it on a second
   reading, but "which is what Ann wanted" is not obvious. Ann wanted "the end of the month", and nothing in the
   exercise says she cares whether `month_end` is inside the version.
6. "`bytes | opened version 87 while the newest is 92`". To check 87 I had to work out that
   `with db.new_transaction() as tr: ref = tr.snapshot_ref` commits nothing and therefore adds no version. The
   chapter never says that a `with` block that writes nothing publishes no version (chapter 10, exercise 2 says
   it for `run`). It would help to state it here.

### (2) Terms needed before they were explained

7. "attribution" (Ask the database: "an `attribution`: who declared the commit, when the writer gave one").
   It is explained inline in one clause and then sent to semantic chapter 9. It is not in the glossary. How
   to *give* one (`attribution=` on a transaction, according to coming-from-sql.md) is never shown in this
   tutorial, although this is the chapter about "who changed it".
8. "valid time" / "transaction time" ("What this does not do"). Defined inline by example, and that is
   adequate. Neither term is in the glossary.
9. "`HistoryEntry`" is introduced as a type name in Ask the database, after example 1 had already used its
   fields. That is acceptable.

### (3) What I could do at the end, and what I could not

10. I could: list versions with `history()`; open the version current at a moment (walking `history()` by
    `committed_at`); run any query or index on an old version; walk a record's `previous` chain; find the
    versions in which a record changed by reading it in every version; keep a `snapshot_ref` (bytes) in a root,
    a cookie or a URL and reopen it; build a stable paged report with `tr.pager(...)`, `token()` and
    `db.resume_pager`.
    I could not: record *who* made a commit through the database itself (attribution is mentioned, never
    shown); diff two versions of a collection except by reading both; find a version by time without a linear
    walk; delete anything; rely on `committed_at` being unique (see 13).

### (4a) In my own words: last Tuesday's pipeline, who changed deal 5, and what the history does not keep

11. Last Tuesday: walk `db.history()` (newest first) to the first entry whose `committed_at` is at or before
    Tuesday's moment (UTC), open it with `db.snapshot_at(entry)`, and run the ordinary pipeline query on that
    snapshot's `opportunities` root. The indexes of that version are used.
    Who changed deal 5: either walk the record's version chain (`deal.previous` repeatedly) and read the
    `changed_by` field the application stored, or, more reliably, read deal 5 in every version of
    `history()` and note the versions in which it differs (the chapter's `changes_of`). The commit time comes
    from the `HistoryEntry`.
    What the history does not keep: who made a change, unless a version stores it (a field of the record, or
    the commit's attribution); valid time (when something was true in the world, as opposed to when the
    database learned it); and any data that was never committed. It also cannot forget: nothing can be erased.

### (5) Exercises

12. Ex. 1 (deal 4 at mid-week): solvable before reading the solution, and the solution answers the question.
    Ex. 2 (`month_end`): solvable. That a root may hold bytes follows from chapter 2's canonical values. The
    solution answers the question; the comment about the base is subtle (see 5).
    Ex. 3 (versions with the old name): solvable only through the hint's new API (see 4). The answer, 6 versions
    (1 to 6), is correct: the rename was version 7.

### (6) "What this does not do"

13. Missing limit: the uniqueness and the source of `committed_at`. The code of example 1 says
    `time.sleep(0.01)  # commits get distinct timestamps on a fast machine`, which tells me that two commits can
    share a timestamp. The chapter does not say what `as_of` then returns, nor whose clock is used (in a
    cluster, chapter 10: the committer's? the owner's?), nor what happens when the clock goes backwards.
    "Ordered in time: True" is asserted in Ask the database, but not promised as a property.
14. Missing limit: the cost of `changes_of`. It opens a snapshot of every version of the database to answer
    for one record. With 93 versions that is fine; with a year of commits it is not. "Finding a version by time
    walks the history" is listed; "finding the versions in which a record changed reads every version" is not.
15. Missing limit: `changes_of` sees only the attributes it compares. A change to an attribute outside
    `(stage, amount, changed_by)` is invisible to it. That is the example's choice, but the text calls the
    history "stronger still" and says it "sees every change ever committed", without that proviso.
16. "Reading the past records nothing" is clear. The phrase "is not checked at its commit" relies on chapter 5's
    read checks, and I had them.

### (8) Statements I believe wrong or inconsistent

17. Example 3 calls the report "every open opportunity" and "the open opportunities", but filters on
    `stage != "won"`, so lost deals (deal 4 is lost) count as open. Chapter 3's pipeline aggregate excludes
    `'lost'`, and chapter 0 line 129 says the pipeline "sums the open deals". The 959 rows include deal 4. Either
    the filter should be `stage not in ("won", "lost")` or the word "open" should go.
18. The Problem says the offset shortcut "shows some rows twice and skips others"; the example shows only the
    skip (40 rows never shown), and with deals *leaving* the result it cannot show duplicates. That is not
    wrong, but the claim is not demonstrated.
19. The glossary gives the SQL analogue of "as-of read" as "`AS OF SYSTEM TIME`" (CockroachDB's spelling),
    while chapter 6 gives SQL:2011's `FOR SYSTEM_TIME AS OF`. Two different syntaxes for the same analogy.

---

## Chapter 7. Durability and operations

### (1) Places I could not follow

20. "its epoch, a counter that every published commit raises by one". Creating the database was epoch 1 and
    the database's first version is 0, so epoch and version are not the same counter. I could not work out how
    they relate: is the epoch per space and the version per database? With two databases in a space, does a
    commit to one raise the epoch while the other's versions stay put? Chapter 10 then calls
    `space.committed_epoch` "the newest version the node knows committed", which blurs them further (see 111).
21. Step 3 of the commit: "under the lock, it checks that no one else published since it started (the epoch)".
    Read literally, this says a commit fails if anyone else published since its base, which contradicts
    chapter 5 (writers of different keys both commit; intentions are reapplied to the newest version). I suppose
    it means "since it built the new root, under the lock", or that it rebuilds when the epoch moved, but I
    cannot tell. A pointer to chapter 5's re-application is needed here.
22. Mode table, `none`: "Survives a process kill: not promised". `flush` survives a process kill because the
    data was handed to the operating system. With `none`, what is not handed over? If the commit "waits for
    nothing", are the records still in a buffer of the process when it returns? The table states the
    consequence without the reason, and the reason is what an operator needs.
23. "After a power loss in `flush` or `none` mode, acknowledged commits can be lost, and the published root can
    name records that never reached the disk; opening the space then fails with `ProtoCorruptionError`." I could
    not tell whether "fails" means the space is unusable until a restore (the "What this does not do" bullet
    suggests so: "leave a space that refuses to open until it is restored"), or whether an older root can be
    used. For a PostgreSQL user this is the most important sentence of the chapter (see 128), and it is buried
    in a paragraph after the table.
24. "The lock the killed process may have held is an advisory lock of the operating system". "Advisory lock" is
    never explained (chapters 0 to 5 do not use the word; only coming-from-sql.md does). I had to know `flock`.
25. "decodes every record reachable from the root [...] checks the checksums and the canonical encoding". What
    is a "canonical encoding", and what failure does checking it catch that a checksum does not?
26. "`collections: 13`", "The report counts the 13 collections it validated, across the three versions". I
    could not reconstruct 13 from three roots over three versions (version 0 holds none). The number is
    printed and passes, but the reader cannot check it, so it teaches nothing.
27. "A record of an application type the process cannot import is read as an opaque atom". "Opaque atom" is
    never explained. "Atom" appears only in a link title in chapter 11.
28. Format versions: "A writer marks each segment with the lowest version its records need". Chapter 7 also
    says a process "never rewrites a byte" of a segment and keeps appending to its own segment across commits.
    If the segment's version is in its header, written when the segment is created, how can it be "the lowest
    version its records need" when a later commit appends a record that needs version 5? A new segment? I
    could not work it out (reasoned, not verified).
29. "Every root record is at least 7: version 7 is the mark of the commit checks of chapter 5, and a program that
    predates them, which would let the last writer win, refuses the space instead of writing it." I had to read
    this three times: "a program that predates them" is the subject of "refuses", and "which would let the last
    writer win" describes what that old program would do. Two short sentences would carry it.
30. "This tree is `2.0.0rc7.dev0`". "This tree" is repository jargon (the source tree). The whole upgrade list
    (rc4, rc5, rc6, protocol 16 and 17, protoBaseST 0.5.0 and 0.6.0, "a semantic write") is release-notes
    material. A newcomer cannot use any of it, because he has no older space. It pushes the one thing he does
    need ("format versions only go up; back up first") into the noise.
31. "A copy of a **closed** space is a backup". "Closed" is not defined for a directory that several processes
    may open. Closed by whom: every process that has it open? The chapter does not say how an operator would
    know that none does.

### (2) Terms needed before they were explained

32. "segment": used in Example 1's lead-in ("the segment file and the offset at which the newest version
    starts"), explained about 40 lines later in the bullet list. It is not in the glossary.
33. "root record": named in "Its name" and explained there, but not in the glossary, although it is a
    load-bearing term of the chapter.
34. "epoch": defined inline, not in the glossary, and reused with a different emphasis in chapter 10.
35. "advisory lock" (24), "canonical encoding" (25), "opaque atom" (27): never explained.
36. "`ProtoNotSupportedError`" appears in the upgrade list without having been raised anywhere. That is a
    minor point.

### (3) What I could do at the end, and what I could not

37. I could: open a `FileStorage` with a chosen durability mode; explain the three files of a space and the order
    of a commit; explain why a killed writer leaves a sound space; run `verify` and read its failures; make a
    backup of a closed space (copy, verify, open, read) and test it; tell a format version from a release.
    I could not: copy an open space safely myself (the procedure is one sentence plus a link); estimate the
    cost of `fsync` (a link); know what to do after a power loss in `flush` mode other than restore; tell
    whether a space is "closed"; reclaim any space on disk.

### (4b) In my own words: a process killed in the middle of a commit, under each mode, and how I know a backup is good

38. A commit appends its records to its own segment, makes them durable as far as the mode asks, and then, under
    the lock, writes a new `space.root.tmp` and renames it over `space.root`. The rename is the moment the commit
    exists.
    Killed process (no power loss): in `fsync` and `flush`, if the kill came before the rename, the commit does
    not exist and the old root is intact; if it came after, the commit exists whole. The half-written bytes at
    the end of the dead process's segment are never read, and nobody appends after them. In `none`, even a
    process kill is "not promised" (I do not know why; see 22).
    Power loss: `fsync` keeps every commit that returned, and a commit in flight is lost or present whole.
    `flush` and `none` can lose commits that returned, and the space may refuse to open at all
    (`ProtoCorruptionError`) until a backup is restored.
    In every case, the client cannot trust what its screen last said: it must read the database.
    A backup is good when it has been restored (opened), `verify` reports no failure, and the application's
    data reads from it (the root `opportunities` exists, with deal 7 in the expected stage). It must be checked
    the night it is made. A copy that nobody opened is not a backup.

### (5) Exercises

39. Ex. 1 (`"sync"` mode): solvable, except that the chapter never names the exception class for a bad mode
    (`ProtoValidationError` first appears in the solution), so I would have caught `Exception`. The solution
    answers the question.
40. Ex. 2 (deal 7 as of every version of the backup): solvable from chapter 6, and the solution answers it.
41. Ex. 3 (`backup_is_good`): solvable, but the solution does not fully meet its own specification. The
    question says it "answers `True` only when [...] the database `erp` opens and holds the root
    `opportunities`", which implies it answers `False` otherwise. In the solution, `open_database("erp")` is
    outside any `except`, so a sound space without a database `erp` raises an exception instead of answering
    `False`. Worse, `FileStorage(path)` "opens the directory `path` as a space, creating it when it does not
    exist" (Example 1), so `backup_is_good("erp-bakcup")` (a typo, or the "copy job copied an empty directory
    after a path changed" case that "The copy that drifts" names) would create an empty space at that path,
    `verify` might report nothing wrong, and then `open_database` would raise. Reasoned, not verified: the rules
    did not let me run it. A solution about trusting backups should not create a directory when the backup is
    missing.

### (6) "What this does not do"

42. "No compaction [...] ([decisions](../decisions.md), D32 and D43)". As a reader I am pointed at a design log
    I was told is not part of the tutorial. That is fine as a reference, but the bullet does not say how fast a
    directory grows (chapter 6 gives the same pointer).
43. Missing limit: a missing `space.root` opens as an empty space. Example 3 says so ("a missing `space.root`
    would be an empty space"), right after "A damaged file never looks like an empty database". For an operator
    this is the dangerous case: a backup that lost its root file does not refuse, it looks empty, and
    `FileStorage` will even create a fresh one. It belongs in "What this does not do".
44. Missing limit: network file systems. Several processes share a directory through an advisory lock
    (coming-from-sql.md), and advisory locks over NFS or SMB are a classic failure. The chapter does not say
    whether a space may live on one.
45. Missing limit: a full disk. What does a commit do when the append fails half way, and is the space still
    sound? Chapter 10 mentions a "tier failed" state for a cluster node; chapter 7 says nothing for a single
    machine.
46. Missing limit: no encryption at rest (and chapter 6 recommends encryption with an external key as the only
    answer to erasure, which is then entirely the application's work).
47. Missing limit: how many segments a space accumulates. Every process writes only to segments it created,
    so a web server that restarts its workers often creates many files. I could not tell whether this matters.

### (8) Statements I believe wrong or inconsistent

48. "A damaged file never looks like an empty database" (Example 3, first paragraph) against "a missing
    `space.root` would be an empty space" (same example). The two do not contradict each other strictly (missing
    is not damaged), but read together they leave the reader with a false sense of safety (see 43).
49. coming-from-sql.md, "What a SQL or ORM user will miss": "the Smalltalk implementation of the format cannot
    open the current format yet, chapter 7". Chapter 7 says the opposite: protoBaseST 0.6.0 "reads formats 2 to
    8 and writes as `2.0.0rc6` does without a semantic write [...] so it reads and writes the spaces `2.0.0rc6`
    writes". One of them is out of date, and the one that cites chapter 7 contradicts it.
50. Step 3 of the commit against chapter 5 (see 21).

---

## Chapter 8. Extensible models and the runtime registry

### (1) Places I could not follow

51. How a stored record is linked to a registry name. Example 1's records have parents that are records.
    Example 2 creates opportunities with `semantic(tr).create("erp.Opportunity", ...)` and they find
    `erp_labels`' methods. The section on ties uses `tr.new_object(parents=("erp.Opportunity",))`, a *string*
    as a parent. I inferred that a semantic entity has the registry name as an implicit parent, but the chapter
    never says how a record "is" an `erp.Opportunity`, nor whether a plain `tr.new_object(...)` without a
    string parent ever consults the registry. The summary rule "the record itself, then its parents in C3
    order, then the runtime registry" leaves open *which* registry names.
52. "A database used from another language maps each module name to that language's own code." I could not
    tell what this means in practice: who writes that code, and what guarantees that it answers the same?
53. "one whose code declares a module differently from the stored catalog is refused with
    `ProtoValidationError`" (What this does not do). Which "stored catalog"? Chapter 3's catalog is that of the
    semantic model. Is the declaration of a plain registry module (its name, `depends`, the names it defines?)
    stored too? Which differences are detected: dependencies, the set of names, kinds, method bodies? See 60.
54. "Transactions already running keep the registry they started with, and a rebuild never happens between two
    lines of a running program". Combined with "a mismatch is an error", this means: after one process
    installs a module, every other running process (every web worker) fails its lookups until somebody calls
    `reload_registry` in it. The chapter does not say how a process learns that it must reload (catch
    `ProtoValidationError` and reload? a signal? a deploy step?). For a web application this is the operational
    question, and it is left open.
55. "`registry.key` is the load order". The name `key` for a load order is surprising, and the chapter does not
    explain it (a cache key?).

### (2) Terms needed before they were explained

56. "registry names", "extension", "chain", "tie" are explained inline. None of them, nor `_super`, is in the
    glossary, although the glossary claims to list "every term the complete tutorial teaches".
57. "element", "value type", "cardinality", "a role's binding" (What this does not do, first bullet) are
    semantic-model vocabulary. "Role" is in chapter 3; "element" and "binding" are not taught in this tutorial.
58. "catalog objects" (Depth line) is never explained.

### (3) What I could do at the end, and what I could not

59. I could: give records parents and predict the lookup order (C3), including the refusal of an inconsistent
    hierarchy; write a registry module with `module(name, depends=...)` and `@m.extends("erp.Opportunity")` that
    adds a method or a data default; call the overridden definition with `self._super()`; install a module and
    its dependencies; reload a stale process; ask the registry which module answers a name; force an order
    between two modules with a dependency; read an old version with the modules of its time inside
    `with snapshot:`.
    I could not: add a *stored* field from a module (or know whether that is a semantic-model module's job);
    uninstall a module; know whether a module method may write; know whether a query or an index sees inherited
    attributes or registry defaults (the chapter hints that they do not; see 62); run a fleet of processes
    through an install without errors (54).

### (4c) In my own words: how a CRM module adds to the sales module's opportunity, and which definition wins

60. The CRM module is an ordinary Python module that declares itself with
    `module("erp_crm", depends=("erp_labels",))` and decorates a class with `@crm.extends("erp.Opportunity")`.
    The class is never instantiated: its methods and class attributes are definitions added under the name
    `erp.Opportunity`. Installing it (`tr.install_module("erp_crm")`) stores only the module's name in the
    database, plus the names of the modules it depends on. No record is rewritten, and records created before
    the install answer the new method at once.
    Which definition wins: first, what the record holds itself (an own `currency` beats every module's
    default); then its parents in C3 order; then the modules' definitions, the module last in the load order
    first. The load order puts a module after the modules it depends on. Between modules that do not depend on
    each other it uses their names in code-point order, so the one whose name sorts last wins, silently,
    whatever order they were installed in. To make one module win on purpose, it must depend on the other.
    `_super()` reaches the next definition down the chain.
    One caveat the chapter only half states: the database stores names, not code. Two processes that import
    different versions of `erp_crm` (same declarations, different method bodies) answer differently, and,
    as far as I can tell, nothing detects it. That is the very problem of "patch the class at import" that the
    chapter set out to solve. The bullet "with the same declarations" does not cover it.

### (5) Exercises

61. Ex. 1 (which module answers `currency`, `label`): solvable with the hint, and the solution answers it. The
    `title -> erp_model` line is correctly qualified afterwards.
    Ex. 2 (install only `erp_crm`): solvable, and answered.
    Ex. 3 (own `currency` against the module default): solvable, and answered. This is the best exercise of
    the chapter.

### (6) "What this does not do"

62. Missing limit: inherited attributes and registry defaults are invisible to indexes and queries. Example 1
    says, in a parenthesis, that `has_defined_attr` "sees only the record's own attributes (which is also all
    that an index or a query reads)". So `where(F.currency == "USD")` would not find the opportunities whose
    USD comes from `erp_crm`, and `where(F.city == "Rosario")` would not find Pat through Globex
    (reasoned, not verified). A SQL or Odoo user expects the opposite, and this belongs in the limits, not in a
    parenthesis.
63. Missing limit: different code under the same module name in different processes is not detected (see 60).
    Missing limit: the cost of a lookup that walks parents and a chain of extensions on every attribute access.
    Missing limit: what happens to running processes, in practice, on an install (54).

### (7) Prior knowledge

(See 124 and 130 for the Odoo comparison.)

### (8) Statements I believe wrong or inconsistent

64. The heading "As-of reads use the modules of their time" is contradicted by its own first example: by
    default "A record read from a snapshot resolves with the database's current modules", and the output line
    "old data, today's modules" shows it. Only inside `with snapshot:`, or through a semantic session, do the
    old modules apply. The same overstatement appears in:
    - the chapter's "If you know SQL or an ORM" paragraph: "an old version of the database is read with the
      modules it listed then, not with today's" (true only when asked);
    - README.md's chapter list: "as-of reads with the modules of their time";
    - chapter 6, which reads old versions without `with snapshot:` and so, by chapter 8's rule, with today's
      modules. That is harmless there, because chapter 6 reads only data.
    The take-away ("an old version is read with the modules of its time when asked to") is the accurate
    version. The heading and the SQL paragraph should say the same.
65. The Problem promises "1,000 opportunities are already stored"; the examples work on one opportunity in a
    fresh database. That is not wrong, but "no record was rewritten" is asserted, never measured (for example
    by comparing the space's size or the record's identity before and after the install).

---

## Chapter 9. Vector search

### (1) Places I could not follow

66. "The `exact` backend ranks every vector and re-scores the candidates exactly". If it ranks every vector,
    what are "the candidates", and why re-score them? It became clear only in Ask the database: numpy
    "screen[s] the candidates before it re-scores them exactly". The first mention should say "screens every
    vector quickly, then re-scores the best exactly".
67. "The invalid group lets `validate` account for every element of the collection". `validate` is not
    introduced anywhere in chapters 0 to 9 (I searched chapters 0 to 5). Whose method is it, and when would I
    call it?
68. "Under concurrency [...] A vector search itself reads the whole collection." In chapter 5's terms I read
    this as "a vector search declares the whole collection as a precondition", so a transaction that searches
    and then writes conflicts with *any* concurrent write to the collection. If that is right, it is a
    significant cost for "find similar deals, then save a link to them", and it should be said in those words.
    If it means only "reads every vector", it is the third time the chapter says so. I could not tell which.
69. "`hnswlib` re-enables the GIL on free-threaded CPython when it is imported." "Free-threaded CPython" is not
    explained, and neither is why I should care (chapter 5's thread figures?). A web programmer may know the GIL,
    but not that a "free-threaded" build exists.

### (2) Terms needed before they were explained

70. "k-means" ("groups the vectors around `nlist` centres (by k-means, from a fixed seed)"): never explained. I
    can follow the idea from "groups", but the word is used as if known.
    "backend", "metric", "recall": explained inline, none in the glossary. "recall" is bolded as a defined term.
    "invalid" (as a group of the index): explained by example.

### (3) What I could do at the end, and what I could not

71. I could: add a `VectorIndex` to a collection; store embeddings in an ordinary attribute; query
    `F.vec.near(target, k=..., threshold=...)` alone or combined with `&` conditions; check an answer by brute
    force; read the plan; choose `exact` or `ivf_flat` and measure recall; recognise invalid vectors.
    I could not: compute an embedding (by design); estimate the cost of `exact` on 100,000 deals (a link);
    know how `ivf_flat` behaves with a filter (see 74); know when an `ivf_flat` index is (re)trained as deals
    change; change the metric of an existing index, other than by removing it and adding it again.

### (4d) In my own words: how a vector search is combined with ordinary conditions, and exact against approximate

72. A vector search is one more condition: `F.vec.near(target, k=3) & (F.stage == "won")`. When `k` is given,
    the planner hands the other conditions *to the vector index*, which finds the 3 nearest among the deals
    that are won. That is not "the 3 nearest, then keep the won ones", which here returned none. `explain()`
    shows the condition in the index step's `where`. A `threshold` limits the answer to those at least that
    similar, and `k` with `threshold` means "the k nearest among those at least this similar".
    Exact against approximate: the `exact` backend compares the query with every stored vector and returns the
    same answer as sorting everything by brute force. Its cost grows with the collection. `ivf_flat` groups the
    vectors around `nlist` centres and searches only the `nprobe` nearest groups. It is faster but may miss
    true neighbours that sit in other groups; the share it finds is its *recall* (60% with 1 of 16 groups here,
    100% with 4 or more), which must be measured on one's own data. It also makes every write to the
    collection conflict with every other.

### (5) Exercises

73. Ex. 1 (four proposals like deal 7, similarity at least 0.8): solvable, and the solution answers it with a
    brute-force check.
    Ex. 2 ("how many must an `ivf_flat` index search to find at least 99%"): solvable with `recall`, but the
    solution does not answer the question asked. It tries 2, 4 and 8, finds 2 too few and 4 enough, and
    concludes "four groups". The minimum could be 3, which it never tries. "How many must" asks for the
    minimum. (The added remark that the figure depends on the data after the two changes of "The copy that
    drifts" is good.)
    Ex. 3 (close everything): trivial, and fine.

### (6) "What this does not do"

74. Missing limit: whether a filter combined with `near` is exact under `ivf_flat`. With `exact`, "the k
    nearest among those that match" is guaranteed. With `ivf_flat` and a selective filter (few won deals), the
    probed groups may hold fewer than k matching deals. Does the search then return fewer than k, or widen?
    pgvector users know this exact trap (see 131), and the chapter is silent.
75. Missing limit: "The first query of a new version pays for building the search's snapshot of the vectors."
    On a collection that changes with every commit, does *every* vector query after every commit pay that
    build? On 100,000 deals that is the main cost, and the chapter gives no idea of its size.
76. Missing limit: when and how `ivf_flat` is trained (once, at `add_index`? at every commit? on a threshold of
    changes?), and what happens to its centres as the data drifts.
77. Missing limit: storage. Every re-embedding is a new version of the deal kept forever (chapter 6), and
    embeddings are large (hundreds to thousands of floats). Recomputing every embedding after a model change
    ("every embedding must be recomputed") rewrites every deal and keeps all the old vectors in history. This
    is the one place where "history is never deleted" has a visible cost, and the chapter does not connect them.
78. Missing limit: no keyword or full-text search alongside it. The chapter dismisses keywords as spelling, not
    meaning, but real "find similar deals" systems combine both, and a reader should know whether `proto_db`
    offers any text index (chapter 11 mentions a custom trigram index tutorial).

### (8) Statements I believe wrong or inconsistent

79. The edge example's error, "ProtoNotSupportedError: add a vector index on its path", is raised for a query
    vector of the wrong dimension on a path that *already has* a vector index. The advice in the message is
    misleading for the very case shown. The chapter prints only the part after the first `;`, so the reader
    never sees the part that presumably names the dimension mismatch. Either the message or the slice should
    change.
80. "A vector index is the third index kind of chapter 4". Chapter 4 taught two kinds; the vector index is
    taught in chapter 9. I suppose it means "a third kind, beside chapter 4's two".

---

## Chapter 10. Cluster

### (1) Places I could not follow

81. "The way Raft orders a log by term, then index. Database people know this as the first phase of Paxos." I
    know neither, so these sentences tell me nothing. That is harmless, but "database people know this" is
    false of this tutorial's stated reader (a SQL programmer does not know Paxos).
82. "A voter grants it only if the number is not below the highest term it has seen, was never granted or
    closed there, and no other holder's grant is still active on its clock". "Closed" (a term being closed) is
    not explained anywhere. "No other holder's grant is still active on its clock" makes the voter wait for a
    lease to run out, which looks like timing deciding something, right before the chapter says timing never
    decides safety. I eventually understood that this rule is only for liveness and the ballot rule is for
    safety, but the text does not separate them at that point.
83. "A voter **accepts** the root only when its label is not below the highest term it promised (the ballot
    rule), it orders at or above the root the voter accepted, it is built on that very root (within one term),
    and enough members hold its records". I could not follow the second and third clauses. "It orders at or
    above the root the voter accepted": is "it" the new root? "Built on that very root (within one term)": what
    happens across terms? "Enough members": how many, and which?
84. "The holder sends the new root, with its records, to a few members that keep durable copies". Which members
    keep durable copies, how many, and is that a configuration choice? This matters for "What this does not do"
    ("A commit [...] whose durable copies are all lost is lost").
85. "Each machine still does its own work: it builds its own commits under a short permission handed out in
    turn". Every commit still needs a permission from the owner, which is a round trip to the owner before the
    round trip to the majority. "The lease costs a round of grants per change of owner, and nothing per commit"
    reads as if leadership were free per commit, but the permission is not. The cost of one commit should be
    stated once, in round trips.
86. A node that restarts: "Before its first read, its space runs an empty commit under a permission". Example 2
    says "a transaction that writes nothing asks for no permission". So an "empty commit" is a special thing,
    distinct from a transaction that writes nothing. That is not explained.
87. "A node that lost its disk rejoins by a ballot of its own, never by waiting for time to pass." I could not
    work out what this means or what the operator does.
88. Example 1 code: `startup_grace`, `persist_lag`, `ship_interval` and `lock_timeout` are never explained.
    "They drive liveness only" covers the timers, but not what each one is. `TieredStorage`'s "cache" is named
    ("its log and its cache") and never described.
89. "`durability="none"` is the test setting for the local data files; the acceptances that make a commit
    durable are forced to disk in every mode." What, then, does `none` give up on a cluster node, and what
    should production use? Chapter 7's table does not apply as written, and the chapter does not give the
    production setting.
90. "Its low 12 bits are its rank" and `members[term % 4096]`. That fixes the number of members at 4,096 at most
    (12 bits). This is not stated, and it is not listed as a limit.

### (2) Terms needed before they were explained

91. "object store": first used in The problem ("the object store's conditional write"), then everywhere
    (persister, `S3ObjectStore`, "a consistent copy is the object store at a persisted root"). It is never
    defined: a cloud blob store such as S3, shared by all nodes. It is not in the glossary.
92. "network partition" (The problem): used without explanation. I can guess it.
93. "liveness" ("Timers drive liveness only"): the safety and liveness distinction is assumed knowledge. The
    sentence after it lists examples, which helps, but the word is never defined.
94. "term", "label", "rank", "learner", "barrier commit", "persister", "refound", "term floor", "tier failed",
    "fenced node", "rejoin": all bolded or used as defined terms. "Term" appears in the glossary only inside
    "lease", and the others not at all. The glossary's claim (every term, with the chapter that teaches it) does
    not hold for chapters 7 to 10.
95. "the log" (a voter "writes the promise to its log"): which log? Chapter 7 just told me there is no log
    ("there is no write-ahead log to replay"). On a cluster node there evidently is one. That reversal deserves
    a sentence.
96. "`D-LIVE-2`", "D5 and D44", "P3", "P4", "P5": references into documents outside the tutorial. They are fine
    as citations, but the text leans on them ("principle P4: the storage's conditional write is only a fencing
    safety net").

### (3) What I could do at the end, and what I could not

97. I could: start three coordinators in one process; give each an `ObjectSpace` over a `TieredStorage`; write
    on one node and read on another; tell a local read from a linearizable one and write the `linearizable`
    helper; handle `ProtoOutcomeUnknownError` by writing values that can be looked for; read a node's health and
    what it knows; stop a voter and keep committing.
    I could not: deploy it (over TCP between offices, with S3: no configuration shown, no security; see 103);
    know how many nodes or voters to configure beyond three; recover from the loss of two voters
    (`force_rejoin()` is named only); bound the lag of a local read; size the object store.

### (4e) In my own words: why a cluster needs a majority, and what stops two nodes from both acting as the leader and writing

98. Majority: a decision needs more than half of a fixed, odd set of voters, and any two "more than halves" of
    the same set share at least one voter. So whatever one majority promised or accepted, every later majority
    contains someone who remembers it. A commit counts only once a majority has written it to disk, and a new
    owner learns the past from a majority of promises, so the new owner always sees every acknowledged commit.
    With three voters, one can be lost; losing two stops writes.
    Two leaders: a node becomes owner by winning a numbered *term* from a majority. Term numbers are unique per
    node (the low 12 bits are its rank) and always increase. A voter that promised a higher term refuses
    everything labelled with a lower one, for ever. Two nodes may both *believe* they own a term (a paused old
    owner wakes up still believing it), but the old one's roots are refused by any majority that promised the
    newer term, so it cannot get a commit acknowledged. That is fencing, and it does not depend on any clock:
    the lease timers only reduce the wasted work. Separately, the persisted root in the object store is updated
    by a conditional write that never moves backwards, as a safety net.

### (5) Exercises

99. Ex. 1 (two roots never seen half): solvable by copying Example 2's pattern. But "show that [...] never
     sees one root of a commit without the other" cannot be shown by 20 samples. The printed `0 of 20` is
     evidence, not proof, and the sentence after it ("A read is of one committed root, and a root holds the
     whole of each commit") is the real answer. The exercise should ask "explain why, and check it".
     Ex. 2 (barrier adds a version, a read-only run adds none): solvable, and answered. The "at least one"
     caveat is honest.
     Ex. 3 (stop `n2`): solvable, since the order of the steps is given in the question, and answered.

### (6) "What this does not do"

100. "Losing a majority of the voters stops writes. Learners keep serving reads." Do the surviving voters keep
     serving local reads too? The wording implies that only learners do, which I doubt.
101. "**It is not faster than one process.**" This is clear and honest.
102. Missing limit: the object store is required. The deployment sentence names only `S3ObjectStore` and
     `GCSObjectStore`, so an on-premises ERP across three offices needs a cloud bucket (or an S3-compatible
     server). The chapter's opening ("without a database server in the middle") hides that a shared service is
     in the middle. The behaviour while the object store is unreachable is not stated either.
103. Missing limit: transport security. Ann's, Bob's and Cy's offices run nodes that talk over `TcpTransport`.
     Is that traffic authenticated or encrypted? Can anyone who reaches the port join, grant or send a root?
     The voter-set checksum protects against misconfiguration, not against an attacker. Coming-from-sql.md
     says there is no access control at all, but this chapter, which puts the database on a network, does not.
104. Missing limit: at most 4,096 members (90), and a member list fixed in every node's configuration (listed
     as "no dynamic membership").
105. Missing limit: latency between distant offices. Every commit costs a permission plus a majority round trip
     (85). Over a WAN that sets the commit rate, and the example in the chapter is a WAN (three offices).
106. Missing limit: every linearizable read is a commit that stays in the history for ever (chapter 6: nothing
     is deleted). The bullet says it "adds a version"; the storage consequence for a dashboard that refreshes
     linearizably every few seconds is not drawn.

### (8) Statements I believe wrong or inconsistent

107. Example 2's sample output says "the count varies from run to run, from none to most of them", and the
     sample shown is `10 of 10`, which is all of them, not most. My run printed `3 of 10`. The range in the
     caption should read "from none to all of them".
108. "A fixed, odd set of `V = 2f + 1` members are the voters: by default the first three ids in sorted order,
     or every member of a cluster of fewer than three." A cluster of two members then has two voters, which is
     even. Its majority is 2 of 2, so it tolerates no failure. That contradicts "fixed, odd set" and deserves a
     warning.
109. A node that restarts: "reads never go backwards across a restart", followed by "(That commit is tried
     once; if it fails, the read starts from the newest committed root the node knows, an older state but a
     committed one, never a wrong one.)" An "older state" after a restart *is* a read going backwards relative to
     what another node or the same user may have seen. If the claim is "never older than what this node served
     before the restart", it should say that.
110. Glossary, "fencing": "so that two nodes never both believe they own the commit order". Chapter 10 says the
     opposite: the paused `n0` "still believes it owns 4096" while `n1` owns 4097, and "the margin only keeps two
     holders from wasting each other's work". Fencing prevents a stale owner from *committing*, not from
     believing. The glossary definition is wrong.
111. Epoch, version and label. Chapter 7: "epoch, a counter that every published commit raises by one".
     Chapter 10: "versions are ordered by label first, then by epoch". If the epoch rises by one per commit,
     ordering by label first is either redundant or the epoch is not globally monotonic across terms. Then
     "`space.committed_epoch` [...] the newest version the node knows committed" calls an epoch a version,
     while chapter 6's versions are per database and start at 0. I cannot reconcile the three.
112. The opening question promises agreement "without a database server in the middle", and the
     coming-from-sql.md row says "no server process". Both are true of the coordinators, but every deployment
     needs an S3 or GCS object store (102).

---

## Chapter 11. Where to go next

113. "Each chapter's exercises have worked solutions that run; change a solution and run the chapter's script
     in `examples/tutorial/` to see what breaks." The README says the scripts are *generated from* the chapters.
     Should I change the Markdown (and regenerate how?) or the script (which is then overwritten)? The
     instruction is ambiguous.
114. "The tutorials' scripts [...] each generated from its chapter and checking every output the chapter
     shows." Chapter 10's two `Sample output` blocks are not checked (they cannot be), so "every output" is too
     strong; the README states the exception correctly.
115. The topic-tutorial table links `.rst` files that "GitHub renders". From a local clone there is no rendered
     view, so a newcomer needs the Sphinx command, which this chapter repeats only for the API. That is minor.
116. The chapter promises "where to check what you have learnt", and the only check offered is to reread. A
     short list of questions per chapter (like part (4) of this review) would make that real.

---

## Glossary and Coming from SQL (cross-chapter)

117. The glossary says "Every term the complete tutorial teaches", and its test checks that no chapter uses a
     glossary term early. But chapters 6 to 10 bold or define about thirty terms that are absent from it:
     segment, root record, epoch, valid time, transaction time, attribution, registry name, extension, tie,
     `_super`, backend, metric, recall, term, label, rank, learner, barrier commit, persister, object store,
     fenced node, tier failed, refound, rejoin, liveness, advisory lock, opaque atom, canonical encoding. The
     test is green because it checks only the terms in the table. A reader who meets "term" or "learner" and
     turns to the glossary finds nothing.
118. Glossary, "pager": "Taught in 4", with the SQL analogue "a cursor over a snapshot". Chapter 6 says "There is
     no cursor held open on a server", and coming-from-sql.md maps it to "`LIMIT ... OFFSET` pages, or a cursor
     held open". The analogy is fine; the three pages just phrase it differently.
119. coming-from-sql.md, "Space that is reclaimed [...] there is no compaction ([chapter 2](...))". The limit is
     stated in chapters 6 and 7; the link would serve better pointing at chapter 7's "No compaction".
120. coming-from-sql.md, the row "Many clients over the network [...] several machines, through a cluster" and
     "no access control". It is consistent with the chapters, but it is the only place that tells a cluster
     reader there is no access control (103).
121. coming-from-sql.md, the Smalltalk sentence contradicts chapter 7 (49).

---

## (7) Where prior knowledge helped, and where it misled

### Helped

122. Chapter 6: SQL:2011 temporal tables, and the OFFSET pagination bug, which I had met in production, made
     the as-of read and the pager immediately meaningful. Server-side cursors and long transactions blocking
     VACUUM are exactly the cost the chapter names.
123. Chapter 7: `synchronous_commit` and fsync made the mode table readable. "Rename a temp file over the
     real one" is a pattern I know from config files.
124. Chapter 8: Odoo's `_inherit` with module dependencies is the closest model, and the chapter says so.
     Python's MRO made C3 immediate.
125. Chapter 9: pgvector made "embeddings live in the row" natural, and `EXPLAIN` habits made the
     `explain()` reading natural.
126. Chapter 10: the primary and replica model made "local read may lag" immediate, and `SERIALIZABLE` retry
     loops made the edge example (a stale snapshot that writes is refused) believable.

### Misled

127. Chapter 6: from PostgreSQL audit triggers I expected "who" to be captured automatically (`current_user`
     in the trigger). Here the history knows *when* but not *who* unless the application stores it, and the
     attribution mechanism is only named.
128. Chapter 7: in PostgreSQL, `synchronous_commit = off` loses at most the last few transactions after a
     crash and the database still starts. Here `flush` or `none` plus a power loss can leave a space that
     refuses to open at all until restored. A PostgreSQL user will badly underestimate `flush`. The chapter
     says it, but not where the comparison with `synchronous_commit` is drawn ("as the weaker durability modes
     do here"), which is exactly where the expectation forms.
129. Chapter 7: "no write-ahead log" primed me to think a cluster node has no log. Chapter 10's voters do (95).
130. Chapter 8: in Odoo, a field added by a module is a stored column that searches and indexes see, and a
     default is written into the row at creation. Here a module's "data default" is never stored, and
     (per the parenthesis in Example 1) indexes and queries read only a record's own attributes. A
     `search([('currency','=','USD')])` habit would silently find nothing (62). Odoo also restarts every
     worker on module install; here a stale worker throws until reloaded, and the chapter does not say how to
     orchestrate that.
131. Chapter 9: in pgvector with an approximate index, a `WHERE` clause is applied *after* the index scan, so
     `LIMIT k` can return fewer rows. My first reading of `near(...) & stage == "won"` assumed the same
     post-filtering, and the chapter correctly shows the opposite for `exact`. It does not say which behaviour
     `ivf_flat` has (74), so here prior knowledge leaves the reader with a wrong guess either way.
132. Chapter 10: "a read from the primary does not lag" led me to expect that reading on the owner's node is
     linearizable for free. It is not: the owner is not a primary, and every node's linearizable read costs a
     barrier commit that stays in the history for ever. In PostgreSQL a read on the primary costs nothing
     extra and leaves no trace.
133. Chapter 10: "replica" made me expect that a replica can be promoted after it lost data. Here losing a
     majority's logs is "outside the failure model", which is a stronger statement than a SQL operator expects.

---

## (8) Script output against the chapters (summary)

134. All five scripts end with `OK`. Every deterministic figure printed matches the chapter: chapter 6's 7, 93 and
     959 rows, versions 87 and 92, 919 and 914; chapter 7's format versions and failure classes; chapter 8's
     load orders and labels; chapter 9's neighbour lists, recall 180, 266 and 300; chapter 10's barrier and
     majority lines. The chapter 10 "Ask the database" sample even matched exactly (epochs 35, 34, 34; term
     17592186048512 = 2**44 + 4096, whose low 12 bits are 0, so n0, as the text explains). The only output
     discrepancy is the caption of chapter 10's first sample (107): the doc shows 10 of 10 under a caption of
     "none to most", and my run gave 3 of 10.

````

## Report of reader B, verbatim

````markdown
# Review of the complete tutorial, chapters 6 to 11: an expert database engineer's reading

The reader: a database engineer who knows PostgreSQL internals (WAL, MVCC, fsync and durability settings,
base backups, PITR), ZODB (FileStorage, pack, ZEO, historical connections), Raft and Paxos (terms, leases,
majorities, fencing tokens) and vector indexes (HNSW, IVF, exact against approximate search).

Read in order: `README.md`, chapters 6 to 11, the glossary and *Coming from ZODB*. I read no source, spec, design
document or test.

## How claims were checked

- I ran every chapter script, `06_time.py` to `10_cluster.py`, with `.venv314t`. All five end in `: OK`. I ran
  `10_cluster.py` three more times to see how its sample figures vary.
- I wrote scratch programs in `<scratch>/`, using only the API the chapters
  show (plus `metric=` on `near`, which appears in an error message's repr):
  - `t_order.py`: the module load order with a dependency and a tie.
  - `t_store.py`: storage growth per commit, a space with `space.root` missing, segment count.
  - `t_kill.py`: SIGKILL under each durability mode.
  - `t_bk.py`: whether opening a backup writes to it.
  - `t_ref.py`: whether a snapshot reference is bound to its database.
  - `t_reg*.py`, `t_with.py`: the registry, queries over inherited attributes, the scope of `with snapshot:`.
  - `t_vec.py`, `t_vec2.py`, `ch9_np3.py`: ties, zero vectors, filtered IVF recall, a held-out recall,
    threshold semantics, the conflict caused by a vector search, `nprobe=3` on the chapter's own data.
  - `t_cl.py`: read-your-writes, concurrent barriers, write unavailability after the owner stops.
- **(measured)** marks a finding I checked by running code. **(reasoned)** marks one argued from the text alone.

Findings are numbered 1 to 92 across the whole report. Section (4) of each chapter holds my own account of the
chapter's central guarantee. It is not a finding, but findings that came out of writing it are numbered there.

---

## Chapter 6. Time

### (1) Unclear, imprecise or hand-waving

**1.** *"The version in force at a moment is the newest one committed at or before it"*, with `as_of` scanning
`history()` newest first and returning the first entry with `committed_at <= moment`.
- This is correct only if `committed_at` never decreases along the version order. The chapter never says that
  it is guaranteed.
- "Ask the database" prints `ordered in time: True` as an observation, not as a rule.
- Whose clock stamps it? On one host, a clock stepped back by NTP breaks `as_of`. In a cluster (chapter 10,
  *"without trusting a clock"*), the commits of different machines are stamped by different clocks.
- `time.sleep(0.01)  # commits get distinct timestamps on a fast machine` hints at a resolution problem that is
  never explained.
- (reasoned)

**2.** `HistoryEntry.get_mutable(name)` appears for the first time in an exercise hint, and `entry.root_names`
appears in chapter 1. So a history entry is itself readable. Nothing says how reading through the entry differs
from `db.snapshot_at(entry)`: in consistency, in which registry it uses (chapter 8), or in cost.

**3.** *"structural sharing, chapter 2, keeps the growth to what changed"*. This hand-waves the cost of history.
(measured, `t_store.py`, FileStorage)
- On a 10,000-entry dictionary, replacing the record at one key, a record of about 60 bytes, cost **3,057 bytes
  per commit**.
- A commit that sets the same root to the same value cost **921 bytes**.
- The growth is the path copy, the index nodes and the per-commit root overhead, not "what changed". An operator
  sizing a disk needs that model, because there is no purge.

**4.** *"reading deal 9 in every version, as `changes_of` does, sees every change ever committed"*.
- `changes_of` sees only the fields it compares: `stage`, `amount`, `changed_by`. A version that changed only
  `title` is invisible to it.
- It opens one snapshot per version of the whole database to audit one record. The cost is O(V) per audited
  record, and `history()` itself returns a list of all V entries.
- The limits name only "finding a version by time walks the history". They do not name auditing by walking,
  which is the pattern the chapter recommends. In a cluster, barrier commits (chapter 10) make V grow at the
  rate of linearizable reads.
- (reasoned)

### (2) Terms

Nothing is used before it is taught, beyond finding 2. The SQL box defines `SYSTEM_TIME AS OF` well.

### (3) Wrong, overstated or inconsistent

**5.** The "copy that drifts" comparison between the audit table and the chain is rigged in the chain's favour.
- The "who" of the chain is `changed_by`, an attribute the writer stores, exactly as it stores the audit row.
- A writer that builds the next version with `current.with_(previous=current, stage="lost")` and forgets
  `changed_by` does not leave a gap. By chapter 2's semantics of `with_` it **carries the previous user's name
  forward**: a silent misattribution, which is worse than the audit table's visible gap.
- The chapter's closing caveat covers "if no version names who changed it", not "a version names the wrong
  person".
- The history guarantees *that* a version was committed and *when*. It does not guarantee *who*. Even
  `attribution` is *"who declared the commit, when the writer gave one"*: writer-supplied and unauthenticated.

**6.** *"A relational database keeps only its current state"* (The problem), and the glossary's
*"history: no analogue: a relational database keeps only its current state"*, overstate the contrast.
- PostgreSQL's MVCC keeps old row versions until VACUUM.
- Oracle Flashback Query, SQL Server and MariaDB system-versioned tables, and CockroachDB `AS OF SYSTEM TIME`
  read the past. The chapter's own SQL box concedes temporal tables.
- The glossary's *"snapshot reference: no analogue"* ignores PostgreSQL's `pg_export_snapshot()` /
  `SET TRANSACTION SNAPSHOT`. That is exactly a portable token naming a snapshot, limited to the lifetime of the
  exporting transaction.

**7.** *"the common shortcut, a new query per page with an offset, shows some rows twice and skips others"*.
- The example shows only skips: 40 rows, because rows leave the filter. Duplicates need rows that enter or move
  up, and they are not demonstrated.
- The chapter omits keyset ("seek") pagination, the standard fix in SQL. It does not skip or repeat rows that
  stay in the result, though it is not snapshot-consistent. The comparison omits the alternative an expert would
  actually use.

**8.** *"every row exactly once"* and *"The report holds exactly the rows that were open when it started"* are
true with respect to the snapshot. The chapter never names the trade: the report is consistent and out of date
by its own duration. In example 3, 40 deals already won are reported as open. That is right for a point-in-time
report and wrong for a work queue, and the reader should be told which one they are getting.

### (4a) What the history keeps and what it does not, in my words

What it keeps:
- Every committed version of each database: all roots and all cells, at one moment.
- The indexes as they were in that version, so as-of queries use them.
- A `version` number per database, a `committed_at` UTC time, and an optional writer-supplied `attribution`.
- Forever: there is no retention and no purge.

What it does not keep:
- Aborted or refused transactions as versions. Their bytes stay on disk (chapter 7) but are unreadable.
- What a transaction read.
- Valid time.
- Any authenticated "who".
- Any record of reads of the past: snapshot reads are not checked at commit.
- A time index: a lookup by time is a scan.

A record's own `previous` chain is a convention the writer keeps. The history is the system's guarantee: one
version per commit.

### (5) Comparisons

**9.** *Coming from ZODB* calls historical connections *"The same idea"*. That understates the difference.
- ZODB opens a historical connection directly by tid or datetime (`DB.open(at=..., before=...)`). Here the user
  writes an O(V) scan.
- ZODB FileStorage also keeps all history, until a pack. So the real difference is that pack is optional in
  ZODB and impossible here, not that ZODB loses history.
- The SQL:2011 analogy is well bounded; I have no objection to it.

### (6) Exercises

**10.**
- Exercises 1 and 3 are sound, and exercise 2 makes a fine point: the stored reference is the base, not the
  version that holds `month_end`.
- None of them exercises the one dangerous behaviour the chapter names: *"What a transaction reads through a
  snapshot is not checked at its commit"*. A read-modify-write that reads from `as_of(...)` and writes in a
  transaction commits with no precondition, which is write skew by construction. An exercise should show that
  commit succeeding wrongly.
- None resumes a pager token in another process, which the text claims works.

### (7) "What this does not do"

**11.** Missing: the history is not a tamper-evident audit log.
- CRC32 is not a MAC.
- Attribution is writer-supplied.
- Anyone with write access to the files can produce another history.
- A chapter that sells the history as an audit trail must say this, because auditors will ask.

**12.** *"data that must be erased needs another mechanism, such as encryption with a key kept outside"* is
offered twice as if it were a remedy. It is not one the database supports.
- Crypto-shredding requires every personal field to be encrypted before storage. That breaks equality and range
  indexes on those fields (chapter 4) and vector indexes on their embeddings (chapter 9).
- Indexes, `previous` chains and derived values keep plaintext copies forever.
- The honest limit: personal data that may need erasure cannot be indexed or queried in clear in a `proto_db`
  space.

---

## Chapter 7. Durability and operations

### (1) Unclear, imprecise or hand-waving

**13.** Step 3 of the commit, *"under the lock, it checks that no one else published since it started (the
epoch)"*, is inconsistent with chapter 5.
- Chapter 5 says: under the lock, check what was committed since the pre-check, then reapply the intentions on
  the newest version. By chapter 5, two writers of different keys both commit.
- So what does step 3 do when the epoch moved? Refuse, or reapply?
- If it reapplies, the reapplied records (path copies on the new base) are written under the lock, *after*
  step 2's fsync. Are they forced before the root?
- The chapter's central ordering claim, *"Data always reaches the disk before the root that refers to it"*, is
  argued only for the uncontended path.

**14.** The `none` row: *"The commit waits for nothing"*, *"Survives a process kill: not promised"*.
- If data reaches the kernel with `write(2)`, a SIGKILL cannot lose it. "Not promised" implies user-space
  buffering or asynchronous writing, which is never explained.
- I killed a committing writer with SIGKILL five times per mode: no acknowledged commit was lost in any mode
  (measured, `t_kill.py`). That proves no promise, but the reader cannot tell what the mode does.

**15.** *"Asking costs time on every commit"* and *"What fsync costs is a property of the device"*: there is no
figure, and no word on group commit.
- Step 3 does the root fsync and the directory fsync under the one space lock, and chapter 5 says *"One ordering
  point per space"*.
- So unless commits are grouped, a space commits at most about 1 / (2 × fsync latency) per second. On a
  consumer SSD that is a few hundred commits per second.
- An operator needs this number, or at least whether threads and processes share fsyncs. (reasoned)

**16.** *"A process writes only to segments it created"*. Each process that opens the space and commits starts
a new segment: three reopen-and-commit cycles left four segment files (measured). A service that restarts often
accumulates files without bound, and that is not said.

### (2) Terms used before they are explained, or in another sense

**17.**
- *"the canonical encoding"* (what `verify` checks): never explained.
- *"an opaque atom"*: "atom" is never taught in the complete tutorial.
- `SEGMENT_HEADER_SIZE` and "features" in `FEATURE_VERSIONS`: not explained.
- **Epoch against version.** The epoch is a counter per space, raised by every published commit. The version is
  a counter per database (chapter 6). The chapter never says how they relate, and chapter 10 then calls the
  epoch *"the newest version the node knows committed"* (finding 72).

### (3) Wrong, overstated or inconsistent

**18.** *"A damaged file never looks like an empty database"* and *"damage is loud"* are contradicted by the
chapter's own *"a missing `space.root` would be an empty space"*, and the consequence is severe. (measured,
`t_store.py`)

What I did and saw:
1. Copied a populated space and deleted its `space.root`.
2. `FileStorage` opened it: `list_databases()` returned `[]`.
3. `new_database("erp")` succeeded and a commit was published.
4. `verify` then reported **no failure**, with the old segment orphaned in the directory.

How this can happen: an operator's `rm`, a copy job that skipped one file, or the open-space backup procedure
(*"copy `space.root` first"*) when that first copy failed. Any of these silently turns a populated space into an
empty one that accepts writes.

Two more problems:
- **The two entry points disagree.** `verify` on a directory without `space.root` raises *"holds no space.root:
  not a file-storage space"*, while `FileStorage` opens it as empty.
- **`FileStorage(path)` creates the directory when it does not exist**, so a typo in a path opens an empty
  space (measured).

The chapter should make "the directory holds segments but no root" an error, or at least warn about it loudly.

**19.** The `flush` row, *"the root write is still forced"*, combined with the power-loss sentence, means that a
power loss in `flush` mode loses **the whole space**, not "acknowledged commits".
- With the root forced and the data not, the published root can name records that never reached the disk.
  Opening then fails with `ProtoCorruptionError`, and every version is unreachable until a restore.
- Forcing the root but not the data is the worst possible ordering.
- The advice *"for bulk loads that can be repeated"* is wrong when the load goes into a space that already holds
  data. The load can be repeated, but the space it destroyed cannot. This should be the first sentence about
  `flush`.

**20.** The analogy between PostgreSQL's `synchronous_commit` and the weaker modes, also in the glossary, is
wrong in the way that matters.
- `synchronous_commit = off` never corrupts a PostgreSQL cluster. WAL order is preserved, and a crash loses only
  a tail of recent commits.
- A `proto_db` space in `flush` or `none` mode can be left unopenable. That is PostgreSQL's `fsync = off`.

**21.** *"Databases that work this way keep a journal of what they were about to do, and replay it at start-up;
the replay is code that runs only after a crash, which is when nobody is watching."* This is false for
PostgreSQL.
- WAL redo runs continuously on every streaming standby and during every PITR restore. It is one of the most
  exercised code paths in the system.
- `proto_db` is itself a log-structured store with a shadow root, like LMDB's meta page or ZODB's FileStorage.
  Its "recovery", ignoring a torn tail, also runs only after a crash.
- The rhetoric is unfair and will cost the chapter credibility with exactly the readers it addresses.

**22.** *"Every record carries a checksum: damage is refused when it is read, never taken for data"*. "Never"
overstates what CRC32 does.
- CRC32 detects all short bursts and random damage with a probability of 1 − 2⁻³².
- It cannot detect a **lost write** or a **misdirected write** that leaves an older, valid record in place.
- It is no defence against deliberate change.

### (4b) What a commit guarantees under each mode, and what a crash in the middle leaves, in my words

The order of a commit:
1. The commit appends its records to the process's own segment.
2. It makes them durable, as far as the mode asks.
3. Under the space lock, it writes `space.root.tmp`, renames it over `space.root`, and fsyncs the directory.

The rename is the commit point. A crash before the rename leaves the previous version. A crash after it leaves
the new version whole. Either way, the half-written tail of a segment is never read.

| Mode | What a returned commit survives | What a power loss can do |
|---|---|---|
| `fsync` | A process kill and a power loss, given an honest device | Nothing to returned commits. A commit that had not returned may exist, whole, so the client must read to find out. |
| `flush` | A process kill | Lose returned commits, or leave a space that refuses to open until restored, because the root is forced and the data is not (finding 19) |
| `none` | Nothing is promised, even for a process kill (unexplained, finding 14) | Same as `flush` |

In every mode, damage inside a referenced record is refused when it is read. Opening checks only the root
record and its first record. `verify` checks everything.

### (5) Comparisons

**23.** *Coming from ZODB*'s FileStorage row says *"`proto_db` adds a checksum to every record and a
verifier"*. It omits that ZODB ships `fstest`, `fsrefs` and `fsrecover`: verification *and* recovery tools. The
row reads as if `proto_db` were strictly ahead. It is ahead on per-record checksums and behind on repair:
chapter 7 says *"There is no repair tool"*.

### (6) Exercises

**24.**
- **Exercise 1** (a misspelt mode name) tests argument validation, not the chapter's point.
- **Exercise 2** shows well that a backup carries history.
- **Exercise 3** (`backup_is_good`) teaches restore-verify-read, which is the right lesson. But it accepts a
  backup that is valid and stale: there is no check of freshness, such as the newest `committed_at` against
  when the copy was due. The chapter's own list of copy-job failures includes a job that stopped running, and a
  month-old backup passes.
- I checked that opening a backup read-only and running `verify` leave its files unchanged (measured,
  `t_bk.py`). That is good, and the chapter could say so.

### (7) "What this does not do": wrong or missing

**25.** Missing: what happens when `fsync` or `write` fails (EIO, ENOSPC) on a single-node `FileStorage`.
- After PostgreSQL's "fsyncgate", an expert expects to read whether a failed fsync is retried, which is unsafe
  on Linux, or makes the storage refuse further commits.
- Chapter 10 has *tier failed* for nodes. Chapter 7 says nothing.
- A failure between the rename and the directory fsync is an unknown outcome on a single node. Chapter 1 and
  *Coming from ZODB* imply unknown outcomes exist only *"on cloud or cluster storage"*.

**26.** Missing: which file systems are supported.
- NFS and SMB (advisory locks, rename atomicity), overlay file systems in containers, and Windows, which has no
  directory fsync.
- Example 2 is marked POSIX-only. The durability argument itself is just as platform-bound, and nothing says
  so.

**27.** Missing from backup and restore:
- **No point-in-time restore in the PostgreSQL sense.** You can read version N, but making N current means
  committing its values back as a new version.
- **No incremental or continuous backup procedure.** Append-only segments make copying only the new bytes the
  natural method, but the chapter does not say whether that is safe. The recovery point is "the last copy".
- **No way to establish that a space is "closed".** The rule is *"a copy of a **closed** space is a backup"*,
  but `space.lock` is advisory and nothing tells the copier whether a writer is active.

**28.** Missing: what `verify` costs, and whether it is safe to run on a live space.
- It decodes every version of every database, so its time is O(total history).
- An operator needs to know whether it can run next to writers, and how long it takes per GB.

**29.** The format section dates the chapter, and it understates what an upgrade costs.
- It records release facts that will soon be wrong: *"This tree is `2.0.0rc7.dev0`"*, protoBaseST 0.6.0.
- *"Upgrade them together"*, about the cluster protocol change from 16 to 17, means **no rolling upgrade**: the
  whole cluster is down for an upgrade. Say that plainly.

---

## Chapter 8. Extensible models and the runtime registry

### (1) Unclear, imprecise or hand-waving

**30.** *"To answer an attribute, a record first looks at what it holds itself, then at the records it was told
to fall back on, then at those units' definitions"*, and *"the record itself, then its parents in C3 order, then
the runtime registry"*. Neither sentence says which registry name is consulted.
- Is it only the record's own type, or also the types of its parents?
- Where do registry names go in the linearisation when a parent list mixes records and names, as with
  `parents=("erp.Opportunity",)`?
- The consequence that a parent record's plain data shadows a **method** of the record's own type is never
  stated. That is the reverse of Python, where class attributes come right after the instance dictionary.
- (reasoned)

**31.** *"Only `_super()` starts further down the chain"*. The chain is described for one registry name. When
registry names are parents of one another (*"the order is the C3 linearization"*), does `_super()` follow the
C3 order of (name, module) pairs, as Python's `super()` follows the MRO? The chapter does not say.

**32.** *"one whose code declares a module differently from the stored catalog is refused"*. "Differently" is
undefined: dependencies, definition names, descriptor kinds? Deployers need to know which code changes are
allowed without a new module.

**33.** The scope of `with snapshot:` is misdescribed. (measured, `t_with.py`)
- The chapter says a record resolves with the snapshot's registry *"unless it is read inside `with
  snapshot:`"*. In fact what matters is where the attribute is **looked up**, not where the record was read: a
  record fetched outside the block resolves with the old modules when its attribute is looked up inside the
  block.
- The scope is per thread or per context: at the same moment, another thread reading the same snapshot resolved
  with today's modules.
- The chapter must say what the scope is (thread, contextvar, async task), because a report run in a thread pool
  depends on it.

### (2) Terms

**34.** Terms used without a definition:
- *"a semantic session"* (*"a semantic session over a snapshot always does"*).
- *"descriptor"*, as a kind of definition.
- *"intents"*, in the chapter 11 summary.
- *"catalog"* is in the glossary, but the "declares differently from the stored catalog" check relies on a
  meaning the chapter never spells out.

### (3) Wrong, overstated or inconsistent

**35.** The load-order rule is stated wrongly, and so is the tie limit. (measured, `t_order.py`)
- The plain-words rule, *"a unit after the units it depends on, and, between two units that do not depend on
  each other, the order of their names"*, is not a well-defined order.
- Take `m_a` (depends on `m_z`), and `m_b` and `m_z` with no dependencies. The pairwise rule gives `m_a` before
  `m_b` by name, `m_b` before `m_z` by name, and `m_z` before `m_a` by dependency: a cycle.
- The actual load order is `('base', 'm_b', 'm_z', 'm_a')`, and **`m_a` answers**.
- So *"the one whose name sorts last wins, silently"* (What this does not do) is false. `m_a` sorts first among
  the two independent modules and wins, because its dependency pushes it later.
- The real rule appears to be a topological sort that picks the smallest ready name. Who wins a "tie" depends on
  the depth of each module's dependency chain, not on its name alone.
- The glossary's *"ties by name"* is equally misleading.

**36.** The SQL box says *"an old version of the database is read with the modules it listed then, not with
today's"*. That is false as the default. The chapter's own output prints `old data, today's modules: ... expected
6000.0 USD`. The old modules apply only inside `with snapshot:` or through a semantic session. The take-away,
*"when asked to"*, is right, so the box contradicts the take-away.

**37.** *"As-of reads use the modules of their time"* overstates what happens.
- The modules of their time are **names**. The code that runs is today's code (*"The code is not in the
  database"*). The chapter's own "copy that drifts" reloads `erp_card`, and from then on every reader, old
  snapshots included, runs the new `card()`.
- *"Reading an old version through today's modules would mix old data with new rules"* is therefore only
  partly avoided: the old list of modules runs today's rules.
- *Coming from ZODB* repeats the claim (*"use the modules and catalog of its time"*).

**38.** Queries and indexes ignore parents and registry defaults. This is mentioned once, in a parenthesis, and
it is the biggest trap in the chapter. (measured)
- Over a list holding a record that inherits `currency="ARS"` from a parent and a record that holds `"ARS"`
  itself, attribute access gives `ARS` for both, and `where(F.currency == "ARS")` returns **only the second**.
- So `deal.currency == "USD"` can be true while a query for `"USD"` does not find the deal, and the same holds
  for every data default a module adds.
- It belongs in "What this does not do".

**39.** *"A miss returns `None`, as for any record"* is imprecise in two ways. (measured)
- `None` does not tell an absent attribute from a stored `None`: `x.a` and `x.b` are both `None`, while
  `"a" in x` is True and `"b" in x` is False.
- In a process whose registry is stale, a miss on a typed record raises `ProtoValidationError` instead of
  returning `None`.
- So *"own data needs no registry"* holds only for attributes the record holds. *"fails at the first lookup that
  needs the module"* understates it: any miss fails.

### (4c) How module composition resolves two definitions, in my words

1. The database stores the list of installed module names.
2. Every process computes a load order: dependencies first, and among the modules ready to load, the smallest
   name first. That is what I measured. The chapter states it differently (finding 35).
3. For one registry name, the extensions form a chain, the module loaded last first. A lookup takes the first
   extension that defines the name.
4. `_super()` continues from the next extension in the chain.
5. A record's own attributes, and then its parents in C3 order, come before the registry.

Two independent modules that both define a name are not merged. One silently shadows the other, according to
the load order. Make it explicit with a dependency. A process whose list is stale refuses to resolve until
`reload_registry`.

### (5) Comparisons

**40.** The Odoo analogy holds: a per-database registry, extension by name, `super`, dependency order. It is
stretched in three places:
- **Registry changes.** Odoo propagates a registry change to every worker automatically, through a registry
  sequence kept in the database. Here a process refuses until someone calls `reload_registry`. That operational
  difference should be stated.
- **Stored data.** Odoo installs change stored data: columns, and stored computed fields.
- **C3.** Python applies C3 to classes when a class is created. Here it is applied to instance delegation, closer
  to Self and JavaScript prototypes, and a hierarchy that cannot be ordered fails at lookup time. *"the one
  Python uses"* is right about the algorithm and silent about this difference.

### (6) Exercises

**41.** Exercise 1 asks *"For the opportunity `deal` ... which module's definition answers `currency`"*, and
`answering_module` reads only the registry chain.
- For any record that holds the attribute itself, or inherits it from a parent, the helper names a module that
  does not answer. Exercise 3 then demonstrates exactly that case.
- The solution concedes it for `title` only.
- The helper should be presented as "which module's *default* applies", or should check own attributes and
  parents first.
- Exercises 2 and 3 are good and teach the chapter's point.

### (7) "What this does not do": missing

**42.** Missing: how to deploy module code across a fleet.
- The chapter shows `importlib.reload` followed by `reload_registry` as the deployment step. Reloading a module
  in a live process leaves old classes and functions referenced, a known Python hazard.
- *"Deploy a module's code everywhere before installing it"*, but nothing tells you which processes run which
  *version* of a module's code. Two processes on different code for the same module name answer differently,
  and nothing detects it, unless the catalog check of finding 32 covers it.

**43.** Missing: what installing a module does to transactions already running in **other** processes. Do they
fail at their next lookup, or conflict at commit? Chapter 5 lists *"modules were installed concurrently"* as a
refusal, and chapter 8 says only that transactions in *this* process keep their registry.

---

## Chapter 9. Vector search

### (1) Unclear, imprecise or hand-waving

**44.** IVF training and retraining are never explained. `explain()` shows `retrain_growth: 4.0`,
`train_iters: 10` and `trained_size` (measured), and the chapter never says:
- when k-means runs (at a commit, or at the first query of a version?), on which sample, and in which
  transaction;
- that the centres stay fixed until the collection grows about fourfold, so recall drifts as the data's
  distribution moves;
- what retraining costs.

**45.** *"The first query of a new version pays for building the search's snapshot of the vectors."* Is that
O(n·d) for every new version? A collection that commits often would make every first query after a commit
rebuild the snapshot. In a cluster (chapter 10), every barrier commit is a new version. No figure is given.

**46.** `hnsw` gets one bullet. Nothing explains:
- how a mutable C++ `hnswlib` graph is versioned per snapshot, which is needed for *"every snapshot searches the
  embeddings of its own version"* and for *"keep the fine units"*;
- its parameters (`M`, `ef_construction`, `ef`), its recall, deletion, or determinism.

Also, re-enabling the GIL is process-wide. In a cluster process it slows the coordinator's threads, and chapter
10 makes timing decide liveness and unknown outcomes. (reasoned)

**47.** *"ranks every vector and re-scores the candidates exactly"* and *"numpy ... to screen the candidates
before it re-scores them exactly"*. At what precision does the screen run? If it is float32 and keeps a fixed
candidate set, "exact" needs a margin argument. The chapter offers none.

**48.** Threshold semantics are given only for cosine (*"the threshold is a similarity"*).
- For `l2` the threshold is a maximum distance: 2 results, the same as `dist <= 0.5` (measured).
- For `ip`, nothing is said.
- The direction flips between metrics, so a reader who switches to `l2` and keeps `0.9` asks for the opposite of
  what they want.

**49.** *"1 means the same direction, 0 unrelated, -1 opposite"*.
- 0 means orthogonal. "Unrelated" is an interpretation that depends on the model.
- Many text-embedding models put nearly all cosines between about 0.6 and 1, so thresholds such as 0.9 and 0.8
  do not carry over between models.

### (2) Terms

**50.** Terms used without explanation: *k-means*, *the GIL* and *free-threaded CPython*, *screen*, *re-score*,
and `validate` (*"The invalid group lets `validate` account for every element"*, although `validate` is not
introduced in this chapter). *Recall* is defined well.

### (3) Wrong, overstated or inconsistent

**51.** *"its answer equals brute force"*, *"never approximate"*: not when scores tie. (measured, `t_vec.py`)
- I inserted ten identical vectors with keys 700 to 709 in ascending order: `near(k=3)` returned
  `[709, 708, 705]`.
- Inserted in descending order, it returned `[703, 705, 702]`.
- So two collections with the same contents give different answers, and a stable brute-force sort gives
  `[700, 701, 702]`.
- It should say "equal to brute force up to ties, which are broken arbitrarily". That matters for paging
  results and for reproducible tests.

**52.** Zero vectors are not handled under cosine. (measured)
- A stored `(0.0,)*8` counted as a **valid** vector: 601 valid, 0 invalid.
- A zero *query* vector returned three arbitrary deals instead of being refused, although cosine is undefined
  for it.
- The edge example says unusable vectors (wrong length, NaN) are kept out. A zero-norm vector is not.

**53.** The error for a wrong dimension is misleading, and the chapter hides it. (measured)
- The full message is *"No index supports the 'near[]' term ...; add a vector index on its path"*, when an index
  exists on that path. The chapter prints only `split(";")[1]`.
- A metric mismatch raises the same message.
- `near(..., metric=...)` exists (it appears in the `NearQuery` repr) but is never documented, while the limits
  say *"a query that asks for another metric than the index's"* is refused without saying how a query asks for
  one.

**54.** *"The other conditions go to the index, which finds the k nearest among the elements that satisfy
them"* is presented as a property of the index, but it is shown only for `exact`. (measured, `t_vec2.py`)
- With `ivf_flat`, `nprobe=1`, a filter `stage == "won"` and `k=10`, recall against the exact filtered answer
  was 152/300 (51%).
- Yet `k=50` returned 50 won deals, although one list holds about 37 vectors, and `k=200` returned all 150 won
  deals. The backend expands beyond `nprobe` when a filter is given.
- So filtered IVF is approximate, and it has an expansion policy whose cost is not documented.
- Whether `hnsw` behaves the same way is not stated.

**55.** The phrase *"A vector search itself reads the whole collection"* buries a decisive consequence.
(measured)
- A transaction that ran a `near` query and then wrote an **unrelated** root was refused with
  `ProtoConflictError ... (unit WHOLE)`, because another transaction had inserted one deal.
- So every read-write transaction that uses vector search conflicts with every concurrent write to the
  collection. Under insert load, "search, then record what was found" becomes a hot unit that retries
  repeatedly.
- This must be in "What this does not do", with the workaround: search in a snapshot or a read-only
  transaction, then write in a separate one, accepting the staleness.

**56.** The recall method is biased upward. Every query is the vector of a deal that is in the index, so each
query's own deal is a guaranteed hit. (measured)
- At `nprobe=1`, the chapter's figure is 180/300 (60%).
- Excluding the self-match it is 150/270 (56%).
- With 30 held-out queries from the same generator it is 185/300 (62%).
- The difference is small here, but the chapter teaches a method readers will copy. Use held-out queries.

**57.** The pgvector comparison says *"What `proto_db` adds is ... a snapshot or as-of read searches the
embeddings of its own version"*. That overstates the difference.
- A pgvector index returns heap tuples that are filtered by MVCC visibility, so a PostgreSQL snapshot also
  searches the embeddings of its own version. What PostgreSQL cannot do is search an arbitrary *past* version
  after VACUUM.
- The comparison omits the point where `proto_db` genuinely differs: pgvector's post-filtering problem, where a
  filtered HNSW or IVFFlat search can return fewer than k rows (eased by the iterative scans of pgvector 0.8).
- The glossary's *"nearest neighbour: no analogue"* ignores `ORDER BY embedding <-> q LIMIT k`.

### (4d) What vector search guarantees about recall, and how filters combine with it, in my words

`exact`:
- Recall is 100%: it equals brute force, up to arbitrary tie-breaking (finding 51).
- Filters are searched together with `near` whenever `k` is set, so the result is the true k nearest among the
  matching elements, not "the k nearest, then filtered".
- `threshold` limits by similarity for cosine and by distance for `l2` (finding 48).
- Elements with a missing, wrong-length or non-finite vector are never returned. Zero vectors are (finding 52).

`ivf_flat`:
- No recall guarantee. Recall depends on the data, `nlist` and `nprobe`, and must be measured. `nprobe = nlist`
  is exact.
- With a filter it is still approximate, and it expands its search in a way the chapter does not document
  (finding 54).
- Every write to the collection conflicts with every other write.

`hnsw`: nothing is stated about its recall.

Under concurrency, a vector search depends on the whole collection (finding 55).

### (6) Exercises

**58.** Exercises 1 and 3 are fine. Exercise 2 asks *"how many must an `ivf_flat` index search to find at least
99%"*, and the solution tests only 2, 4 and 8 before concluding *"four groups"*. It never shows that 3 is not
enough. I ran `nprobe=3` on the chapter's own data (`ch9_np3.py`): 289/300 (96%). Four is the right answer, but
the solution does not show that it is the minimum, which is what the question asks.

### (7) "What this does not do": missing

**59.** Missing: what embeddings cost to store, and how that cost combines with chapter 6.
- Embeddings are tuples of Python floats inside records, and their size on disk is never given.
- The limits say a model change requires recomputing *every* embedding. Under chapter 6, every old embedding is
  kept forever, so each model change adds a full second copy of all vectors, with no way to purge it.
- An index on 1 M × 768 vectors makes that a real budget item.

**60.** Also missing from the limits: finding 55 (a vector search conflicts with any write to the collection),
finding 54 (filtered IVF is approximate), finding 51 (ties), finding 52 (zero vectors), and the absence of any
figure for exact search latency against n and d.

---

## Chapter 10. Cluster

### (1) Unclear, imprecise or hand-waving

**61.** The sentences about durable copies leave the opening promise unsupported: *"sends the new root, with its
records, to a few members that keep durable copies"*, *"enough members hold its records"*, and the limit *"A
commit not yet in the object store whose durable copies are all lost is lost"*.
- How many is "a few"? Is it configurable? What is the default?
- The chapter opens by promising *"If one server dies, no deal any server confirmed may be lost"*. That promise
  holds only if the count is at least 2, and the safety argument never states it.

**62.** In example 1, *"`durability="none"` is the test setting for the local data files; the acceptances that
make a commit durable are forced to disk in every mode"*.
- Are the record copies of finding 61 forced under `none`? If root acceptances are durable but records are not,
  a simultaneous power loss of every node gives chapter 7's `flush` failure (finding 19) at cluster scale: roots
  that name records that are gone.
- Which mode does a production deployment use? Not stated.

**63.** *"A node that lost its disk rejoins by a ballot of its own, never by waiting for time to pass."* This is
the classic Paxos hazard, and the chapter gives no argument for it.
- A voter that has forgotten its promises and acceptances must not vote again until it has learnt a state that
  covers everything it might have promised before.
- How is that ensured? What happens if two voters lose their disks one after the other?
- *"Losing the logs of a majority of voters is outside the failure model"*, so losing one voter's log is
  inside the model. That makes the argument necessary.

**64.** The paragraph on restarts contradicts itself.
- *"reads never go backwards across a restart"*, and then *"(That commit is tried once; if it fails, the read
  starts from the newest committed root the node knows, an older state...)"*. If the startup commit fails,
  reads can go backwards relative to what this node served before the restart, unless "the newest committed
  root the node knows" is persisted, which is not said.
- *"runs an empty commit under a permission"* conflicts with exercise 2's *"a transaction function that writes
  nothing asks for no permission"*. Is the startup commit a version in the history?

**65.** Parameters and terms left unexplained:
- `FAST` sets `persist_lag`, `ship_interval` and `startup_grace` without explaining them. Does `persist_lag`
  slow or stop commits when the object store falls behind? `healthy` is False *"once ... its persister
  stopped"*, but what that means for writes is not said.
- *"refounds, which raises its term floor by `2**44`"* is a hand-wave. Why does a cluster that starts with
  empty disks need a floor at all? Are there stale roots in the object store from an earlier incarnation? The
  reader cannot judge this step.

**66.** Voters and `V`: *"by default the first three ids in sorted order"*.
- Can `V` be set to 5, and how?
- With the defaults, a cluster of five nodes tolerates the loss of one voter, not two. The chapter never says
  that adding nodes does not add fault tolerance.
- Adding a node whose id sorts first changes the voter set. Only the voter-set checksum stops it, and it does so
  by having the cluster drop that node's messages.

### (2) Terms used in another sense

**67.** "Lease". The glossary maps it to *"a leader lease"*.
- In Raft and Spanner, a leader lease exists so that the leader can serve **reads without a quorum round**.
- Here the lease gives no read guarantee (a linearizable read needs a barrier write) and no safety. It is a
  grant that keeps competitors away, closer to Raft's leader stickiness or check-quorum than to a lease.
- The chapter uses the field's word for a different thing without saying so.

**68.** "Fencing". The chapter itself says it names two things, which is honest. The fencing token is the term,
checked at the voters and by the object store's conditional write. "A fenced node" is a node disabled by an
internal bug, which is unrelated to fencing tokens. Using the same word for both invites confusion, and "a
fenced node" deserves another name.

### (3) Wrong, overstated or inconsistent

**69.** *"The root is committed when a majority of voters ... has acknowledged it, **and the holder saw that
majority within its permission**"*, set against *"Timers ... never [decide] what is safe"*.
- This defines "committed" with a timer.
- It conflates two things: the protocol state "accepted by a majority", which is durable whatever the timing,
  and the outcome reported to the client.
- By the Paxos argument, a root that a majority accepted but that was seen late is reported as unknown and still
  survives.
- *"every unknown one is present on every member or absent on every member"* never says that a root a majority
  accepted is guaranteed present. That is the sentence an expert looks for.

**70.** *"the one decision a cluster application has to make, **which reads may lag**"*. There are at least two
decisions. Unknown outcomes force every write to be idempotent or detectable, and they need a procedure to
resolve them. The chapter devotes a section and a limit to them, and its own `close_deal` is shaped around them.

**71.** *"The application learns which by reading"*, about unknown outcomes. That is incomplete in three ways.
- It must be a **linearizable** read. A local read may lag and report as absent a commit that is present.
- *"once the cluster converges"*: no API says when that has happened.
- The builder needs the procedure stated: write a unique token, run a barrier, look for the token. Does a
  barrier that commits guarantee that the unknown root can no longer be accepted later, for example because the
  term changed? The chapter's code simply skips unknown outcomes.

**72.** *"`space.committed_epoch` and `space.persisted_epoch` are the newest **version** the node knows
committed"* conflates the per-space epoch (chapter 7) with the per-database version (chapter 6). Also,
*"versions are ordered by label first, then by epoch"* leaves it open whether a root of a later term can carry a
lower epoch, which would make `committed_epoch` ambiguous as a measure of lag. State that epochs only increase
along the committed chain.

**73.** The sample output contradicts its own text.
- The text says the count *"varies from run to run, from none to most of them"*, and the sample shown is
  **10 of 10**: all of them.
- My three runs printed 9, 6 and 10 of 10.
- The text should say "from a few to all". The figures also show that, in this setup, most local reads made
  right after a commit are stale. That is a stronger statement than "may lag".

**74.** *"a check before an irreversible action"* and *"a screen that says 'nobody else took this deal'"* are
offered as uses of a linearizable read. That is wrong.
- A linearizable read does not make check-then-act safe: another node can take the deal one millisecond after
  the read.
- The safe pattern is chapter 5's: commit a claim, a write checked by preconditions, and perform the action only
  after the commit returns.
- As written, the chapter teaches a race.

**75.** *"when the owner disappears another member takes the next term **without a failover step**"*. There is
an election, and there is a wait.
- Voters refuse other holders while a grant *"is still active on its clock"*, so writes stall for about
  `lease_duration` after the owner crashes.
- I stopped the owner `n0` with `lease_duration=0.9`: the first commit on another node took **0.91 s**
  (measured, `t_cl.py`).
- The production default of `lease_duration` is never given. Write unavailability on owner failure is about that
  long, and the chapter should say so.

**76.** The cost of a commit is understated: *"A commit costs at least a round trip to a majority and a synced
write on each of them"*, and *"The lease costs ... nothing per commit"*. (reasoned)
- A node that is not the owner first needs a permission round trip to the owner.
- Then it ships the records to "a few members", then sends the root to the voters.
- That is at least two round trips plus fsyncs.
- Permissions are handed out *"in sequence"*. If rounds of different nodes never overlap, cluster write
  throughput is bounded by the batch per round over the round latency, whatever the number of nodes. *"each
  node builds its own commits"* suggests a parallelism the protocol does not give. Say which it is.

**77.** *"without a database server in the middle"*. The object store is a shared service in the middle, needed
for persistence, and the term owner is a sequencer for permissions. The statement is true only in a narrow
sense, and what happens to writes when the object store is unreachable is not said (finding 65).

### (4e) The safety argument, in my words

**The voters.** A fixed, odd set of voters, three by default. A majority is f + 1, and any two majorities share
a voter.

**Terms.** A term is a ballot number, unique per member because its low 12 bits are the member's rank.
1. A voter grants a term only if it is not below any term it has seen and not already granted there.
2. It fsyncs the promise before replying.
3. After that, it refuses everything sent under a lower term. That refusal is the fencing.

**Committing a root.** The holder of a write permission builds a root on the base it was given and sends it out.
A voter accepts the root only if:
- its term is not below the voter's promise;
- it orders at or above the root the voter last accepted;
- it is built on that very root;
- enough members hold its records.

The voter then fsyncs the acceptance and acknowledges.

**Why that is safe.** Any later owner collects promises from a majority, which intersects every majority that
accepted. So a new term builds on every majority-accepted root. That is phase 1 of Paxos with chain-checked
values.

**What timing decides.** Leases, permission windows and drift margins decide only liveness: who tries, when
someone gives up, and whether the client is told "committed" or "unknown". They never decide whether two roots
can both be chosen.

**The outcomes.**
- `ProtoConflictError`: nothing acceptable left the node, so a retry is safe.
- `ProtoOutcomeUnknownError`: a root left the node and its majority was not seen in time. It must be resolved by
  a linearizable read.

**What the argument leaves out**, and what I could not verify from the page:
- the number of record copies (finding 61);
- the voter that loses its disk (finding 63);
- the restart path (finding 64);
- a statement of the failure model: crash-recovery and non-Byzantine, which the page assumes but never says
  (finding 82).

### (5) Comparisons

**78.** The Paxos and Raft analogies hold for terms as ballots, grants as promises, and label-then-epoch order
like Raft's (term, index). Where they stretch:
- There is no replicated log of commands. Each accepted value is a whole-state root that must be built on the
  previously accepted root. That is closer to a Paxos-replicated register with a compare-and-set than to Raft's
  log.
- The owner is a permission dispenser, closer to a lock service than to a Raft leader that replicates the log.
- *"Database people know this as the first phase of Paxos"* is fair. The chapter should also say what is
  *unlike* Raft, so that a reader does not assume Raft's properties: joint consensus, log matching, lease reads.

**79.** The SQL analogy, primary and replicas, holds for local reads. The glossary's *"linearizable read: a read
from the primary"* stretches: after a PostgreSQL failover with asynchronous replication, a read from the new
primary can miss acknowledged commits. Map it instead to "a read from a primary with synchronous replication and
no failover in between".

### (6) Exercises

**80.** None of the exercises tests the chapter's safety argument.
- None pauses an owner, partitions the network, or shows a stale root refused by fencing, which is the example
  the chapter's own diagram describes.
- Exercise 3 stops `n2`, whichever role it has, and so shows only liveness. Stopping the owner, the failover
  case, is never exercised.
- Exercise 1 "shows" atomic visibility with 20 samples. It holds by construction (one root), so the exercise
  demonstrates it and does not test it.
- Exercise 2 is good, but *"at least one"* shows that the barrier's cost cannot be predicted under unknown
  outcomes, and the chapter does not draw that conclusion.

### (7) "What this does not do": wrong or missing

**81.** Session guarantees are missing.
- Read-your-writes on the committing node holds: 30 of 30 (measured). The chapter never states it.
- Monotonic reads hold per node.
- Across nodes there is nothing. A client behind a load balancer that moves from `n1` to `n2` can see time go
  backwards.
- Builders need all three stated.

**82.** Security and the failure model are missing.
- Nothing is said about authentication or encryption of `TcpTransport`, or about what a forged message can do.
- The page never states that the model is crash-recovery and non-Byzantine.

**83.** The cost of barrier history is not quantified.
- Each barrier is a permanent version, and a commit that rewrites the same root costs about 0.9 KB on
  `FileStorage` (measured, finding 3).
- A dashboard making 10 linearizable reads a second adds about 860,000 versions a day, forever.
- The chapter says "permanent" without putting a number on it.
- Concurrent barriers on two nodes did not conflict: 40 of 40 committed with `retries=0` (measured). Contention
  on `_read_barrier` is not a problem, and the chapter could say so.

**84.** Restoring a cluster from disaster is not covered.
- *"A consistent copy is the object store at a persisted root"*, but how do you start a cluster from a restored
  object store? Does it refound?
- What does `force_rejoin()` do, and what does it lose?
- How do you replace a dead voter's machine (new host, same id) without dynamic membership?

**85.** The timestamps of chapter 6 are not addressed for the cluster. `committed_at`, and so `as_of`, rests on
the wall clocks of different machines (finding 1), in a chapter whose premise is *"without trusting a clock"*.

---

## Chapter 11. Where to go next

**86.** The topic table lists *"Cluster ... the GIL and acknowledgements"*. That hints at an interaction between
the GIL build and acknowledgements, and presumably unknown outcomes, that chapter 10 never mentions. A reader
cannot tell whether it matters for a deployment, for instance one that imports `hnswlib` (finding 46).

**87.** The chapter gathers no limits. *"You have ... crashed and restored it ... and run it on a cluster"*, but
the cluster was simulated in one process, and nowhere is there a summary of the limits a builder must accept
before production: no purge, no repair, no rolling upgrade, no authentication, no session guarantees across
nodes. A "before production" section would serve the expert reader better than the reading map alone.

---

## Glossary and comparison pages, as they bear on chapters 6 to 10

**88.** Glossary mappings that mislead, collected in one place:
- *"durability mode ~ `synchronous_commit`"*: it is closer to `fsync = off` for `flush` and `none` (finding 20).
- *"lease ~ a leader lease"*: see finding 67.
- *"history: no analogue"* and *"snapshot reference: no analogue"*: see finding 6.
- *"nearest neighbour: no analogue"*: see finding 57.
- *"linearizable read ~ a read from the primary"*: see finding 79.
- *"load order ... ties by name"*: see finding 35.
- *"vector index ~ ... pgvector"*: fine.

---

## (8) What someone building on this needs before production

**89.** A capacity model. Growth per commit (about 1 to 3 KB measured for tiny records), growth per change of
embedding model, growth from barriers, and a plan for full disks. There is no compaction ever, and what happens
at ENOSPC is undocumented (finding 25).

**90.** Operational figures and monitoring for a single node.
- Commit latency and throughput by durability mode, and whether commits share fsyncs.
- `verify` time per GB.
- The segment count.
- Chapter 10 has `stats()`. Chapter 7 offers nothing comparable.

**91.** Access control and data protection.
- There is no authentication or authorisation in the database: whoever can open the files reads every version
  (chapter 6).
- There is no encryption at rest, and no way to erase data that is compatible with indexes (finding 12).
- There is no transport security for the cluster (finding 82).

**92.** A procedure for changing code and data formats across a fleet.
- Module code deployment and version skew (finding 42).
- Format upgrades with no downgrade and no rolling cluster upgrade (finding 29).
- Cluster disaster recovery (finding 84).
- A runbook for an unknown outcome (finding 71).
- A runbook for a missing `space.root` (finding 18).

````

## Report of reader C, verbatim

````markdown
# Review of the queries tutorial, as a newcomer (reviewer C)

Reader played: a Python programmer who knows PostgreSQL SQL and an ORM (filters, joins, GROUP BY,
LIMIT/OFFSET), has never read a query plan in depth, never designed an index for a workload, never used an
object database, and has read chapters 1 to 5 of the complete tutorial.

Read: `docs/tutorial/queries/README.md`, chapters 01 to 07, `docs/tutorial/glossary.md`; skimmed
`docs/tutorial/04-indexes-and-queries.md` and `05-concurrency.md` to check what I was supposed to know. No source
code, spec, test or design document was read.

Scripts run from the repository root with `~/Documentos/proyectos/ProtoBase/.venv314t/bin/python`: all seven
ended with `<name>: OK`. Every exact figure printed matched the chapter. The only differences were the sampled
times of chapter 7 (for example 704.8 ms against 727.4 ms for the title scan, and 2756/12572 us against
2922/12388 us per update), which the chapter labels as samples. One aside: the grep I ran on the complete
tutorial chapters also matched a few lines of `examples/tutorial/erp_app.py`, but I did not use them for any
finding.

Findings are numbered 1 to 70 across the whole report. Section A collects the cross-cutting ones. Sections
B to H go chapter by chapter, under the headings (1) to (9) of the brief. Section I gives the answers asked
for under (4).

---

## A. Cross-cutting

**1. (Glossary, all chapters) The glossary does not cover the queries tutorial.** The brief says to use
`glossary.md` "whenever you need a term", but the glossary is "Every term the complete tutorial teaches". None
of these terms is in it: *query* / `Queryable`, *operator*, *access path*, *estimate*, *cost*, `PythonFilter`
versus `Filter`, *extractor* / *computed key*, *offset window*, *keyset pagination*, *token*, *atom*, *cold read*,
*escalation*, *filtered vector search*, `MISSING`, `INDEX_GROUP` / `RANGE` / `WHOLE`. Each time I went to the
glossary for one of these, I found nothing.

**2. (All chapters) `plan_of` hides what you most need to see.** Every chapter's plan figures come from
`plan_of`, which, as complete-tutorial chapter 4 says, "follows only the first child". The queries tutorial
never repeats that warning. In chapter 5 it makes a filtered vector search look identical to an unfiltered one
(see 47). A newcomer learns to read plans as one line, which is the opposite of what chapter 3 is trying to
teach.

**3. (Several chapters) Leaked transactions in the examples.** Several examples open a transaction and never
end it: `db.new_transaction().get_root_object(...)` in chapters 3, 5 and 6 (`small = tr.database.new_transaction()...`,
`notes = db.new_transaction()...`, the five `plan_of(...db.new_transaction()...)` calls in chapter 6). The
complete tutorial taught me to abort a read-only transaction. Nothing says whether leaving one open costs
anything (memory, a pinned version) or is harmless.

**4. (Chapters 1 to 6) The data's generating rule is never stated, yet exercises depend on it.** The
exercises and comments rely on which deal has which stage, owner and contact. Examples: "a lead (6 % 3 == 0)"
in chapter 6, exercise 3; "Bob's deal 4" and "Ann's deal 3" in chapter 6, exercise 1. From the outputs I
inferred that stage is `number % 3` (lead, qualified, proposal), that the owner follows the same rule, and that
`contact` is `number % 200`. None of this is written down. Because owner and stage are perfectly correlated,
chapter 2's exercise 1 (per owner) prints exactly the per-stage totals of "Grouping and aggregating" with the
names swapped. On first reading I thought I had grouped by the wrong key.

**5. (Chapters 6 and 7) The probes mutate the shared data, and the reader cannot track it.** In chapter 6 every
`after(...)` commits its change, so the data drifts from probe to probe: deal 3 becomes qualified, then won;
deal 5 becomes a lead; deals 7, 8, 9, 12 and others become "won". The text points this out only once (exercise 2,
"deal 5 ... became a lead"). The final "recorded: 332 leads" can only be checked by replaying every probe.

---

## B. README

**6. (README, "For whom") It contradicts the reading order it gives.** It asks only for chapters 1 to 4 of the
complete tutorial, but chapter 4 of this tutorial links to "the Time chapter" (complete chapter 6) for the drift
measurement. Chapter 6 uses `snapshot_ref` / `db.snapshot_at`, which the glossary marks "Taught in 6". Chapter 7
uses `durability="none"` and `fsync`, which the glossary marks "Taught in 7". A reader of chapters 1 to 5 meets
all three cold.

**7. (README, "A reader's path") The paths assume knowledge they skip.** "A SQL programmer who wants to know why
a query is slow: 1 (skim), 3, then 7." Chapter 7's Pitfall 6 and its checklist ("a pager for long reports",
"`keys(after=k)`") assume chapter 4. Pitfall 5 assumes chapter 6.

---

## C. Chapter 1, Building queries

(1) Places I could not follow

**8.** "the rows are the stored records themselves, not copies". I could not work out why this matters to me.
Records are immutable (glossary), so a copy and the original would behave the same. Is this about identity
(`is`), about cost, or about something I could break?

**9.** "`MISSING` first, then `None`, then the value ranks of the [concepts]". The ranks are behind an external
link, so I cannot tell from the tutorial whether `5` sorts before `"a"`, or where dates and booleans go. My SQL
reflex (in PostgreSQL ascending order, NULLs come last) is reversed here, and the chapter does not call that
out.

**10.** `from_collection` "takes any iterable as well, copied once into a scan". Copied when: at
`from_collection`, or at the first run? If I keep the query and the list changes, which rows does a rerun see?
"each run executes the plan again on the same source" in "Running a query" suggests a rerun sees changes. The
copy suggests it does not.

**11.** In "Conditions the planner cannot read", `PythonFilter` appears. Complete-tutorial chapter 4 showed
`Filter <- CollectionScan` for `F.title == ...`. The difference between `Filter` (an `F` condition no index
answered: still described, cacheable, tokenisable) and `PythonFilter` (opaque Python) is never stated. I had to
infer it from which examples produce which node.

**12.** "A `PythonFilter` cannot use an index and cannot be described by a pager token. Prefer `F` comparisons
with a value". This implies that `F` comparisons can be described by a token. Chapter 4 then says a pager's
conditions "use the list form", which a token can describe, and never says whether `where=F.stage == "lead"`
is accepted. See 38.

**13.** `count(predicate)` and `first_or_none(predicate)` take a predicate. This is shown only in code, with no
sentence. Is `count(lambda ...)` a `PythonFilter` with the cost that implies? Chapter 7 would say yes, but
chapter 1 does not.

(2) Terms needed before they were explained

**14.** "pager token" (in "Conditions the planner cannot read" and "What this does not do"): explained in
chapter 4.

**15.** "the list form of chapter 4" ("What this does not do"): explained in chapter 4.

**16.** "the query result cache refuses them" ("What this does not do"). Mentioned again in chapters 2 and 7.
**Never explained in this tutorial.** I do not know whether a query result cache exists by default, what it
caches, when it is invalidated, or whether I should care.

(5) The problem

**17.** "Nobody can ask it how it will read before it runs" is answered only by `plan_of` lines. Monday's query
itself (exercise 2) is never shown with its plan, so the one question the opening asks about Monday's list
(would it use an index?) is left to chapter 3. "And the next question (the same list, ten rows a page, or
counted)" is answered: `count()`, `take`.

(6) Exercises: all three I could solve before reading the solutions. Each solution answers its question.
Exercise 3's explanation of why no index helps is good.

(7) What this does not do

**18.** A limit I expected and did not find: what `!=` and `not_none` do with `MISSING` and `None`. In SQL,
`fax <> 0` excludes NULLs. Here I am told only that "a comparison is never true for an absent one". Is `!=` a
comparison in that sense? `F.fax != 0` could be either 0 or 1000.

**19.** "An attribute name is not checked" is clear and useful.

(8) SQL helped with `where` / `select` / `ORDER BY` / `OFFSET` / `LIMIT`. It misled me on NULL ordering (9) and
on `!=` with missing values (18).

---

## D. Chapter 2, Aggregates, joins and relations

(1) Places I could not follow

**20.** The by-stage plan is `Sort <- Project <- GroupBy <- CollectionScan`. Two things puzzle me. Why
`Project`, when there is no `select`? And why `CollectionScan`, when a `by_stage` index exists? A SQL
programmer expects a GROUP BY on an indexed column to be able to use the index, or at least wants to be told it
cannot. Neither node is explained.

**21.** "its items in the order the plan read them (here by amount, from the range index)" comes before a code
block whose first query (`big_contacts`) has no range read and no items. "here" refers to the second query
(`where(F.amount > 9980)`). I had to work out that `[486, 243]` is ascending by amount (9982, 9991).

**22.** `with_owner = large.join(list(erp_app.USERS), lambda d: d.owner.name.split(":")[1], F(), kind="left")`:
what is `d.owner.name`? One section later, `d.owner.get(tr).name` is "Ann Lee". Here `d.owner.name` is
apparently the cell's own name (`"user:ann"`, which I could confirm only from chapter 6's
`MutableObject('user:ann')`). Two different `.name`s one section apart, with no word of explanation.

**23.** The `kind="left"` example has no unmatched left rows, so it does not show the one thing `left` does
(pairing with `MISSING`).

**24.** The default `kind` is never stated. I inferred `"inner"` from "What this does not do".

**25.** "put the smaller side on the right". The planner does not do this itself, which, unlike SQL, is a manual
optimisation. It is said once, in passing, and is missing from "What this does not do" and from chapter 7.

(2) Terms needed before they were explained

**26.** "read through the persons' `by_company` index" (exercise 3). This index is never introduced in this
tutorial or in complete chapters 1 to 5. I had no idea persons were indexed.

**27.** `order_by(lambda row: row[0])` (exercise 3): `order_by` accepting a callable is first shown here, and
not stated in chapter 1.

(5) The problem: it is a good motivation and it is answered (group, then join; output is rows again, filtered
by `where` as HAVING). The "persons times opportunities" cost is answered by "a join is a hash join".

(6) Exercises: 1 and 2 were solvable; the solutions answer them. Exercise 3 was solvable with a plain
`where`, but the solution's plan output depends on `by_company` (26), which I could not have predicted.

(7) What this does not do

**28.** A limit I expected and did not find: whether `group_by` and `join` stream or materialise everything in
memory, and what happens on a large collection. "in memory" is said for `group_by` but not quantified, and
chapter 7 has no pitfall for either (see 66).

(8) SQL helped: HAVING, equi-join, left join. It misled me: I assumed the optimiser picks the join order and
uses the right side's index. Here neither happens.

---

## E. Chapter 3, Indexes and the planner

(1) Places I could not follow

**29.** "Every front end hands its conditions to one planner." Which front ends? I know only `from_collection`
(the "LINQ front end" of complete chapter 4) and the pager's list form. "Every" suggests more that are never
named.

**30. Cost is never defined.** The output prints "cost 6.0" for 1.5 estimated rows on three elements, and
"cost 1004.0" for `IndexComplement` on a thousand. There is no unit, no formula and no rejected alternative to
compare with. Complete chapter 4 says the cost is "in rows produced and index groups visited", but 6.0 for
three rows does not obviously follow. I cannot reproduce a single choice.

**31. The section "The alternatives it compared" does not show the alternatives compared.** It shows each
condition alone, with its chosen plan. It never shows the scan's estimate that lost, so I never see why 1004.0
beat a scan of 1000 elements, which, by my naive reading, should cost about 1000.

**32. An ordered index read followed by a Sort, with no explanation.** In "Reading `explain()`", the query
`where(stage == proposal & amount >= 9000).order_by(F.amount).take(3)` plans as `Limit <- Sort <- Filter <-
IndexRange(by_amount)`. "Ordered reads" then says "A `RangeIndex` yields its elements in key order, so an
`order_by` on its key needs no sort". Chapter 2 says the group items came "by amount, from the range index". So
why sort the output of an `IndexRange` on the very key it is sorted by? The "What this does not do" line
("a `Limit` is charged its whole source, so a top-k query may sort where an ordered index would have stopped
early") is the only hint, and it does not explain this case. Either the sort is redundant or `IndexRange` does
not yield in order, and then chapter 2's statement is wrong.

**33.** "`unorderable` counts keys that have no order (they are kept, and found by a scan)". The same chapter
then says "There is one comparator ... one total order across types". If the order is total, what key has no
order? I could not reconcile the two.

**34.** "Here every estimate equals the count, because each answer is a whole index group or range whose size
the index knows". Complete chapter 4 says that a range index "counts the distinct keys in the range and
multiplies by the average number of elements per key, which is exact when ... every amount is different". So
for a range the estimate is not, in general, a size the index knows. Chapter 3's "What this does not do"
repeats the claim ("exact only where an index knows the size (a group, a range)"). This is inconsistent with
the complete tutorial.

**35.** "`explain()` returns the plan that will run". Chapter 6 shows that `explain()` of a scan is itself a
read that declares the whole collection. Chapter 3 never warns about this, and chapter 7's checklist says
"`explain()` every query that runs often". Doing that inside a transaction that writes widens its conflicts
(see 58).

(2) Terms needed before they were explained

**36.** *term* ("its `term`"): given only by example (`{'path': 'amount', 'op': '>=', 'value': 9000}`). In
chapter 5 it becomes an API concept (`supports(term)`, `estimate(term)`) with no definition. Also "the presence
tests" (that an `EqualityIndex` answers them): never shown.

(3) / (5) The problem is well posed ("both" or "whichever exists" are both wrong) and it is answered: amount
index plus residual stage, and a scan on the small collection. "does not tell you what to change" is answered
only by "What this does not do" ("change the indexes or the condition") and by chapter 7.

(6) Exercises: 1 was solvable (the same shape as the worked example); 2 was solvable once I saw the "renew the
transaction" idiom in "Keys that are computed"; 3 was solvable (`validate` was introduced at the start). All
three solutions answer the question asked.

(7) What this does not do

**37.** It is clear. A limit I expected: there is no `EXPLAIN ANALYZE`, that is, no per-node actual row counts
or atoms. You must compare `estimate` with `count()` by hand, as the examples do. This is not stated here nor in
chapter 7, although chapter 7 invokes `EXPLAIN ANALYZE (BUFFERS)` as the analogy.

(8) SQL helped: EXPLAIN, residual filter, "an index is used if cheaper". It misled me on the cost numbers: from
PostgreSQL I expected a startup and total cost, and the single number here is not explained (30). I also
expected statistics. The chapter correctly says there are none. `True != 1` is the opposite of Python, and
worth the sentence it gets.

---

## F. Chapter 4, Pagination

(1) Places I could not follow

**38.** Can a pager take `F` conditions, or only the list form? Chapter 1 implies `F` comparisons are
tokenisable (12). Here "Its conditions use the list form" reads as a requirement, but it is never stated as
one or shown failing.

**39. The keyset solution does not fit the stated problem.** Ann browses "largest first", by amount.
"The idea" offers keyset pagination "when the list is ordered by a key". The only keyset tool shown,
`keys(after=k)`, walks the Dictionary key (the deal number), and "What this does not do" says "For another
order, use a pager". My SQL knowledge says keyset works on any indexed column: `WHERE amount < :last_amount
(tie-broken by number) ORDER BY amount DESC LIMIT 5`. Here `where(F.amount < last).order_by(F.amount,
descending=True).take(5)` over the range index looks possible. Is it a valid keyset pagination here, and what
does it declare (chapter 6)? The chapter neither shows it nor rules it out, so half of "the idea" does not
answer Ann's problem.

**40.** `erp_app.advance(db, 242, "won", "cy")`: the signature is never explained. The fourth argument is
presumably the acting user, and the `amount=` keyword first appears in exercise 3.

**41.** "Over a range index it is answered from the index in key order, so a deep page does not sort the whole
collection." It does not say whether it walks the `k * size` entries before the page or jumps there. Chapter 7
shows it jumps (40 atoms at offset 4000). Saying so here would answer the obvious SQL question ("OFFSET reads
and discards the rows before it").

(2) Terms needed before they were explained

**42.** "the [Time chapter] ... measures it", which is complete chapter 6 (6). The "pager and rank" design page
explains "how a page is found without reading the pages before it". *rank* is then used in chapter 7 ("seeks by
rank") with no explanation in the tutorial.

(5) The problem is the best opening of the seven: concrete, and the failure is silent ("Nothing fails").
The pager answers it. Keyset only partially answers it (39).

(6) Exercises

**43.** Exercise 1: solvable, but `islice` relies on `keys(after=)` being lazy. The chapter's only example
wraps it in `list(...)`, and laziness is first stated in the solution. Exercise 2: solvable; the solution
answers it. Exercise 3: solvable with my own write transaction, but the solution's `advance(..., amount=9999)`
was not available to me (40). The solution answers "which row twice" correctly ((242, 9954)).

(7) What this does not do

**44.** Limits I expected and did not find:
- **(a)** how long a token stays resumable. Does the history ever drop the version it names? Can a database be
  compacted under it?
- **(b)** what a pager costs to create (does `pager.rows` evaluate the whole result up front?), and whether a
  pager over an unindexed order (`order_by=["title"]`) sorts once or on every page (see 65);
- **(c)** what a pager declares inside a writing transaction. It is not in chapter 6's table.

(8) SQL helped: the OFFSET drift, keyset as `WHERE key > :last`, and REPEATABLE READ. It misled me into
expecting keyset on any indexed column (39).

---

## G. Chapter 5, Range, vector and custom indexes

(1) Places I could not follow

**45.** The prefix-as-range bound `prefix[:-1] + chr(ord(prefix[-1]) + 1)` is offered as general ("any prefix",
exercise 2). It is not said that it fails for an empty prefix (`prefix[-1]` raises) or for a last character of
U+10FFFF.

**46. The vector "What this does not do" contradicts the vector examples.** It says "`near` with other
conditions when no index can restrict its search by them" raises `ProtoNotSupportedError`. But the `notes`
collection has only one index, `by_meaning`, and nothing on `amount` or `topic`. Yet `near(...) & (F.amount >=
8000)` and `near(...) & (F.topic == 0)` both work. Which index restricted the search? If the vector index itself
can apply any condition, the sentence about which conditions are refused is unclear. If it cannot, the examples
should have failed.

**47.** For the same queries, the plans are `VectorSearch <- VectorExact`, identical with and without
`amount >= 8000`. Nothing in the plan shows the extra condition or where it is applied, so I cannot use
`explain()` (via `plan_of`) to check the "nearest among" claim. That is the opposite of chapter 3's lesson. The
node names `VectorSearch` and `VectorExact`, and the default backend (exact?) with its cost (does it read every
vector?), are not explained.

**48.** In "An `Index` subclass", "keeps the fine units of its collection only if it opts in
(`_keyed_reapplication = True` ...); otherwise every write to its collection takes the whole collection". "fine
units" and "takes" are complete-chapter-5 vocabulary, and the underscore attribute reads like an internal. For a
newcomer this paragraph is opaque, though I understood that it is not meant for me yet.

(2) Terms needed before they were explained: "the precondition model" (only linked), "fine units", *term* (36),
the backends `exact` / `ivf_flat` / `hnsw` and *recall* (external links only).

(5) The problem: three good questions. All three are answered: prefix as a range; filtered `near`; and a tuple
extractor in "one step" (`IndexLookup 36` against `Filter <- IndexRange 36`).

**49.** "one step" is never shown to be cheaper. No estimate, cost or atom count is given for either plan, so
the reader has no reason to prefer it beyond the shape of the plan.

(6) Exercises: 1 and 2 were solvable (2 is the chapter's own example, wrapped in a function); 3 was solvable,
and its follow-up ("nearest among does not mean near") is the best lesson in the chapter. All three answer
their questions.

(7) What this does not do

**50.** A limit I expected and did not find: a composite index in SQL answers its leftmost columns alone
(`WHERE stage = 'proposal'` on `(stage, band)`), and a range over the second column. The chapter says "a tuple
key over an extractor is one [a composite index]; its key order is the tuple's". It does not say whether an
`EqualityIndex` over `("proposal", 9)` can answer `stage == "proposal"` alone (I assume not), or whether a
`RangeIndex` over the tuple can answer `("proposal", 9) <= key < ("proposal", 10)`. Calling it "a composite
index" invites exactly the SQL expectations it may not meet.

(8) SQL helped: `LIKE 'x%'` as a B-tree range, expression index. It misled me on the composite index (50).

---

## H. Chapter 6, Queries under concurrency

(1) Places I could not follow

**51.** "Every evening Bob's report counts the leads and records in a root that it ran." I read "records in a
root" as a noun phrase, then re-parsed it: it means "counts the leads, and records in a root that it ran". A
comma would fix it.

**52.** The problem's Cy "changes the amount of a qualified deal", but the probe that is meant to show
"Cy's does not" fail Bob is "a qualified deal is **lost**", a stage change. Cy's actual change (an amount) is
tested only in exercise 2, under an `in_` query. The opening's exact claim is never run as stated.

**53. "A scan declares the whole collection" against a scanned window that declares only a range.** The chapter
opens "Scans declare the whole collection: a query no index answers ... iteration". Then
`from_collection(deals).skip(10).take(5).to_list()`, a query no index answers with no `order_by`, declares a
`RANGE`, not `WHOLE`. It is also never said that a query over a Dictionary with no `order_by` comes out in key
order, which this window relies on.

**54.** "an ordered scan" is in the whole-collection list ("What this does not do"). Does that mean
`IndexOrderedScan` (the plan chapter 4 used for Ann's pages, and chapter 7 recommends), or a `Sort` over a
`CollectionScan`? If it is `IndexOrderedScan`, then the range index reads declare `RANGE` but the ordered walk
of the same index declares `WHOLE`, which is surprising and deserves an example. If it is not, the word is
ambiguous.

**55.** "a read the model does not list takes the whole collection". Which list? I assume the table in
"What to take from it", but that table says only "the same window, counted" and not the general rule. I cannot
predict an unlisted read.

**56.** On `!=`: "The third line is a rule of the model: it lists `!=` with the scans". It is given with no
reason. It also qualifies the chapter's opening claim that the declaration "depends on **the plan that runs**,
not on the indexes that exist": for `!=`, the plan (`IndexComplement`) does not decide.

**57.** The probe label "1100 get_at, key 1099 too". The change committed is `add_deal(5001)`, not key 1099.
"key 1099 too" seems to mean "the reads include key 1099". The prose ("a new key that none of them read
conflicts") is clear; the label is not.

(2) Terms needed before they were explained: `snapshot_ref` / `db.snapshot_at` (glossary "Taught in 6" of the
complete tutorial; the inline comment saves it), and `PRECONDITION_ESCALATION_LIMIT` (complete chapter 5 has
the 1,024 rule, so this is fine). `INDEX_GROUP` / `RANGE` / `WHOLE` are in complete chapter 5, so this is fine.

**58.** The warning that `explain()` of a scan declares `WHOLE` is here, but its consequence is not drawn: never
call `explain()` inside a writing transaction. It contradicts, without saying so, chapter 7's checklist
"`explain()` every query that runs often" (35). The chapter also does not say what `explain()` of an index plan
declares.

(5) The problem is well motivated, with two wrong answers and the real one. It is answered for the stage
lookup. See 52 for the gap.

(6) Exercises

**59.** Exercise 1: solvable, though who owns deals 3 and 4 is given only by the question (4). Exercise 2:
solvable; the solution picks amount changes, which answers "a change of" each. Exercise 3: solvable, and the
solution answers it. But it never shows the same count *without* the snapshot conflicting, so the exercise does
not by itself demonstrate that the snapshot was the way out. The demonstration is in the earlier section.

(7) What this does not do

**60.** It is clear. A limit I expected and did not find: what a pager, `key_at_position` and `position_of`
declare. Chapter 4 says positional access declares the whole collection; neither appears in this chapter's
table. Also: whether the 1,024 limit counts the groups of an `in_` with many values.

(8) SQL helped: the SSI and predicate-lock analogy is right and useful. It misled me slightly: in PostgreSQL a
read-only serializable transaction can still fail. Here "a transaction that writes nothing never conflicts".
The chapter does say so, but it is buried in "The probe".

---

## I. Chapter 7, Performance pitfalls

(1) Places I could not follow

**61. The opening's problem is never solved.** "The pipeline screen of the ERP takes most of a second to open
on 5,000 opportunities". We are never told which query that screen runs, nor which pitfall it was. Exercise 2's
"pipeline screen shows the five largest opportunities" costs 30 atoms, which is the fast case. I finished the
chapter not knowing why the screen in the problem was slow.

**62.** "it grows with the data in a way you can predict". Every count is at one size (5,000). No measurement at
a second size shows the growth (for example, scan 2n+7 against lookup roughly log n), so "predict" is asserted,
not shown. The intro's "a query that is fast on a developer's hundred records can be slow on a customer's
hundred thousand" is likewise not demonstrated.

**63. "Pitfall 3: counting with a query" is not a pitfall.** The section shows that counting is cheap (0, 7 and
9 atoms) and says "What is expensive is a count over a scan (pitfall 1)". The title made me expect the
opposite. The real pitfall it contains, "`len` declares the whole collection", is one sentence at the end.

**64.** "a scan decodes every element (two atoms each: the tree node and the record, 10,007 for 5,000
elements)". The remaining 7 atoms and why each element has its own tree node are not explained. That is minor,
but it is the one place a reader would check the arithmetic.

**65. Pitfall 6 is titled "deep offsets without a pager", but the text says a deep offset is cheap without a
pager over an ordered index.** The costly case is an offset over a sort. Does a *pager* over an unindexed order
fix that (sort once, page by rank)? The suite figure cited is for a pager over 10^6 rows, without saying
whether the pager's order was indexed. So I cannot tell whether a pager is the fix the title implies, or an
index is.

(2) Terms needed before they were explained

**66.** "atoms read from storage and decoded" is used in the chapter's first paragraph; "Its name" defines
*atom* later (minor). `durability="none"` and `fsync` come from complete chapter 7 (6).

(5) The problem: it motivates "count, don't time" well. The concrete problem is not answered (61).

(6) Exercises: all three were solvable before reading the solutions, and the solutions answer them. Exercise 3
ties back to chapter 5 nicely (27 against 10,007).

(7) What this does not do

**67.** Pitfalls I expected and did not find, all from earlier chapters:
- **(a)** `group_by` over a scan: chapter 2's `GroupBy <- CollectionScan`, even with `by_stage` present (20);
- **(b)** a join reads its whole right side on every run (chapter 2);
- **(c)** a residual `Filter` above an index read decodes every candidate;
- **(d)** the cost of a `select` lambda or of `distinct`.

Each would be a measured atom count away. The "query result cache" is mentioned for the third time and is still
never explained (16).

**68.** The release labels are inconsistent with themselves: "the samples were measured at 2.0.0rc5 and not
re-measured since", while the suite figures are "before the precondition model". It is not said which release
the tutorial targets now, so I cannot tell how stale "rc5" is. Two layers of "not this release" caveats on the
figures make the times nearly unusable, though the atom counts survive.

(8) SQL helped: EXPLAIN (BUFFERS) as an analogy for atoms (but see 37), the write amplification of indexes, and
"index what you query". It misled me into expecting a GROUP BY or a join to benefit from an index.

---

## J. Answers to question (4), from the chapters alone

**(a) How a query is built and run, and the ways of writing one.** `from_collection(source)` makes an immutable,
lazy `Queryable`. Each operator (`where`, `select`, `order_by` / `then_by`, `skip` / `take`, `group_by`, `join`,
`select_many`, `distinct`) returns a new one. Nothing runs until `to_list()`, iteration, `count()` or `first()`;
each run replans and reruns against the same source. Conditions are written in three ways:
- `F` comparisons with values (`F.amount >= 9000`, combined with `&`, `|` and `~`), which the planner can read
  and an index can answer;
- computed `F` expressions, `startswith`/`endswith` and lambdas, which become a `PythonFilter`, scan, cannot be
  tokenised and are not cached;
- the list form `[path, op, value]`, used by the pager because it is plain data a token can carry.

A computed key needs `register_extractor` plus `F["@name"]`.

**(b) When the planner uses an index, and how to find out.** For each condition, it lists the access paths the
collection's indexes offer plus a full scan, estimates rows and cost, and takes the cheapest. A conjunction
uses at most one index; the rest become residual `Filter`s. An `or` uses indexes only if every branch has one.
On tiny collections a scan wins. `explain()` (or `explain_count()`) shows the tree without running it; I read
it bottom up. I still cannot compute a cost myself (30, 31).

**(c) How a pager stays correct.** It is bound to the transaction's snapshot (one version). All its pages come
from that version, and its token (bytes) names the version and the query, so `db.resume_pager(token)` in a later
request serves the same pages while new commits are invisible to it. Keyset with `keys(after=k)` stays correct
for a different reason: it continues from a key, so insertions elsewhere cannot shift it. But only in
Dictionary-key order.

**(d) What a query declares and when it fails you.** A read inside a transaction leaves a precondition:
- an equality lookup leaves the group of each looked-up key, content included;
- a range read leaves the key range;
- a scan, `PythonFilter`, `len`, iteration, `!=`, `explain()` of a scan, or a counted window leaves the whole
  collection;
- a listed offset window over a Dictionary leaves the keys from the first to the window's last;
- `keys(after=k)` leaves `k` to the last returned;
- more than 1,024 fine reads on one root escalate to the whole collection;
- a `Snapshot` read declares nothing.

My transaction fails, at commit, only if it writes something and a commit made after my base changed a unit I
declared. Nothing blocks, and `Database.run` retries.

**(e) The pitfalls I will remember.**
1. A scan or Python predicate where an index would do: it decodes every element (about 2 atoms each), however
   selective the predicate.
2. Sorting (and deep-offsetting) on an attribute without a range index: everything is read and sorted before
   the window is cut.
3. Reads that declare the whole collection in a writing transaction: every concurrent writer makes you redo
   the work. Plus the index write cost (about 4x the time and 6x the bytes per update with three indexes in the
   sample).

---

## K. Statements I believe are wrong or inconsistent (question 9), consolidated

**69.** The inconsistencies and errors, listed earlier, in one place:
- **32:** `Sort` over an `IndexRange` on the same key, against "an order_by on its key needs no sort".
- **33:** `unorderable` keys against "one total order across types".
- **34:** a range estimate called exact, against complete chapter 4's distinct-keys-times-average.
- **46:** `near` with conditions on unindexed attributes works, against "raises when no index can restrict its
  search".
- **53:** "scans declare the whole collection" against a scanned window declaring `RANGE`.
- **56:** "the plan decides" against the `!=` exception.
- **35 / 58:** `explain()` recommended for every frequent query, against `explain()` of a scan declaring the
  whole collection.
- **63:** "Pitfall 3" titled as a pitfall but showing cheap counts.
- **65:** "deep offsets without a pager" against "a deep page by skip is cheap over an ordered index".

**70.** Nothing a script printed contradicted a chapter. All seven scripts ended with `OK`, and every exact
figure (rows, atoms, plans, conflict units) matched.

````

## Report of reader D, verbatim

````markdown
# Expert review of the queries tutorial (reader D: query planning, indexes, isolation)

Scope: `docs/tutorial/queries/README.md`, chapters 01 to 07. Background (not reviewed): `glossary.md`,
`04-indexes-and-queries.md`, `05-concurrency.md`. No source, spec, design document or test was read.

## How I checked

* All seven chapter scripts run from the repository root with the free-threaded venv; each ends with
  `<name>: OK`, so every output printed in the pages is what the code prints today.
* I wrote scratch programs under `<scratch>/` that use only the API the
  chapters show (`from_collection`, `F`, `Agg`, `explain()`, `tr.pager`, `db.resume_pager`, `keys(after=)`,
  `snapshot_at`, the `after` probe of chapter 6, the `cold` helper of chapter 7, `register_extractor`,
  `KeySpec.extractor`, `RangeIndex`, `EqualityIndex`, `VectorIndex`):
  * `probe_conc.py`, `probe_conc2.py`, `probe_conc3.py`: declared units for shapes chapter 6 does not show,
    and a write-skew test;
  * `probe_sem.py`, `probe_mixed.py`: `MISSING`/`None` semantics, aggregates, joins, cross-type comparisons,
    plan choices, estimates and costs;
  * `probe_vec.py`: vector search combined with other conditions, tuple keys;
  * `probe_perf.py`, `probe_pager.py`: cold atom counts for shapes chapter 7 does not measure (filtered deep
    offsets, pager creation and cold resume).
* Where a finding rests on a scratch measurement, it says so, with the figure.

Category tags on each finding: **[unclear]** (1), **[term]** (2), **[wrong]** (3: wrong, overstated or
inconsistent), **[analogy]** (5), **[exercise]** (6), **[limits]** (7), **[missing]** (8). Section 4 (my own
account) is at the end, after the findings, as requested.

---

## README

1. **[unclear]** "what a query declares to concurrent commits" (line 4) and, in the reader's path, "what a
   query declares inside a transaction that writes". "Declares" is the tutorial's own verb for "records a
   precondition"; a reader coming from the README into chapter 1 has no idea yet what is declared, to whom,
   or why a read declares anything. One clause ("a read inside a transaction becomes a check at commit") would
   fix it.
2. **[wrong]** The reader's path for "a programmer writing a web application" is "1, 3, 4 and 6: what a page
   costs". None of those chapters says what a page costs when the pager has a condition: creating or resuming
   a filtered pager reads the whole result set or more (finding 43), which is exactly the cost a web
   application pays on every request served by a fresh worker. The path promises a figure the chapters do not
   give.
3. **[analogy]** The operators are LINQ's (`Where`, `Select`, `OrderBy`, `ThenBy`, `Skip`, `Take`,
   `SelectMany`, `GroupBy`, `Join`, `Distinct`, `First`, `FirstOrDefault`, `Count(predicate)`), and the
   background chapter calls this "the LINQ front end", yet the queries tutorial never mentions LINQ: every
   "If you know SQL or an ORM" box compares with SQL, Django and SQLAlchemy only. A reader who knows LINQ is
   the one who would gain most from a sentence such as "a `Queryable` is LINQ's `IQueryable`, but a Python
   lambda cannot be translated the way a C# expression tree is, which is why `F` exists". See finding 94.

## Chapter 1. Building queries

4. **[wrong]** "Because the description is data, it can be shown (`explain()`, chapter 3), counted, paged
   (chapter 4) and run again." A `Queryable` built with `F` is not what chapter 4 pages: the pager takes its
   conditions again, in the list form (`[["stage", "==", "proposal"], ...]`), as a different argument of a
   different call (`tr.pager(root, where=..., order_by=...)`). Nothing shows how to hand an existing
   `Queryable` to a pager, or whether one can be. "Paged" is overstated.
5. **[unclear]** "a comparison is never true for an absent one." It is true of `==`, `<`, `>`, `!=`, but not
   of the negation of a comparison, and the page uses `~` in the same section. Measured (`probe_sem.py`, on a
   plain list of `{k:1,x:5}`, `{k:2}` (no `x`), `{k:3,x:None}`):
   `F.x != 5` gives `[3]`; `~(F.x == 5)` gives `[2, 3]`; `~(F.x > 0)` gives `[2, 3]`. So `!=` and `~(==)` are
   not the same condition, which every SQL and Python programmer will assume. The logic is two-valued for
   `~` and "absent never compares" for the operators; the page must say that `x != v` excludes records without
   `x` while `~(x == v)` includes them. The index answers the same as the scan (I checked `!=` through an
   `IndexComplement` against a list scan: 100 = 100 and 159 = 159), so this is a semantics gap, not a bug.
6. **[unclear]** `None` is ordered before every value ("`MISSING` first, then `None`, then the value
   ranks"), but `F.x < 10` does not match `None` (measured: `[1]` only). The page states the sort order and
   the presence tests but never says that ordered comparisons stay inside the operand's type (finding 51 has
   the general form). A reader who reads "one total order" and then writes `F.closed_at < cutoff` expecting
   the `None`s, which sort first, will not get them.
7. **[missing]** Ordering has no `NULLS FIRST / NULLS LAST` and no collation. Descending reverses everything
   (measured: `[5, None, MISSING]` for descending), so the absent values go last in descending order with no
   way to keep them first. String order is code-point order (chapter 5 says it; measured `['B', 'a', 'b',
   'é']`), so there is no case-insensitive or locale order except through an extractor. Neither belongs only in
   chapter 5; both belong in "Order and window" and in "What this does not do".
8. **[missing]** `NaN`: `F.v == math.nan` raises `ProtoValidationError` ("needs an orderable value other
   than MISSING, UNKNOWN or NO_VALUE"), and `order_by` puts `nan` after the numbers (measured). Neither is
   mentioned; the error message also names `UNKNOWN` and `NO_VALUE`, which no chapter introduces.
9. **[term]** `PythonFilter` against `Filter`. Both run in Python, element by element; the difference is
   that a `Filter` holds an `F` predicate the planner can read (and a pager token can describe), while a
   `PythonFilter` is opaque. The name `PythonFilter` suggests the other one runs somewhere else. Chapter 1 shows
   only `PythonFilter`; chapter 3 then shows `Filter <- CollectionScan` for `F.stage != "lead"` on three
   elements without saying how it differs. Say once: "`Filter`: a condition the planner understands, checked
   per row; `PythonFilter`: one it cannot read."
10. **[term]** "the query result cache refuses them" (What this does not do). The query result cache is
    introduced nowhere in the tutorial; it reappears in chapter 7 as a cost "on the performance page". An
    expert's immediate question (does a cached result still declare its preconditions inside a transaction
    that writes?) has no answer anywhere in the seven chapters.
11. **[unclear]** "`from_collection` takes any iterable as well, copied once into a scan". Copied when: at
    `from_collection` time, or at each run? The previous section says "each run executes the plan again on the
    same source"; for a list mutated between two runs, or for a generator, the two readings give different
    answers.
12. **[unclear]** `is_true` / `not_true`: does `not_true` match `False` only, or also `None`, `0` and
    `MISSING`? Given finding 5, the answer is not guessable.
13. **[missing]** `first()` on an empty result: does it raise (LINQ `First`) or return `None`? The page shows
    `first_or_none` only with a predicate that matches nothing; the contract of `first()` is implied, not
    stated.
14. **[exercise]** The three exercises answer their questions and teach the chapter's point. Exercise 3's
    closing remark ("an index on the title would not help either: it orders titles from their first
    character") is the right thing to teach. No issue beyond the weakness that no exercise touches the
    `MISSING` semantics the chapter spends a section on, which is where readers will make mistakes.
15. **[limits]** "There is no update or delete through it" is correct. Missing from the list: findings 5, 6,
    7, 8; and the fact (chapter 2 says it in passing) that a `where` written after a `select` or a `group_by`
    is not pushed down to an index (measured: `select(F.amount).where(F() > 9900)` is
    `Filter <- Project <- CollectionScan`).

## Chapter 2. Aggregates, joins and relations

16. **[wrong]** "Without aggregations, each group is `{"key": k, "items": (...)}`, its items in the order the
    plan read them (here by amount, from the range index)". The sentence is placed before a block whose first
    query has no `where` (a `CollectionScan`); "here" applies only to the second query. Worse, it implies that
    an `IndexRange` yields rows in key order, which chapter 3 then contradicts by putting a `Sort` on top of an
    `IndexRange` on the same key (finding 30). One of the two pages is misleading a reader about whether a range
    read is ordered.
17. **[missing]** Aggregate semantics over absent values. Measured on `{x:5}`, `{}` (no `x`), `{x:None}`:
    `Agg.count()` is 3 (SQL `COUNT(*)`), `Agg.sum(F.x)` is 5, `Agg.avg(F.x)` is 5.0, `Agg.min(F.x)` is 5:
    `sum`, `avg` and `min` skip both `MISSING` and `None`, as SQL skips `NULL`. That is a reasonable choice but
    it is not stated, and there is no `COUNT(col)` (count of present values), so `avg != sum / count` silently
    when values are absent. The page says `Agg.count()` "is `COUNT`" without saying which `COUNT`.
18. **[analogy] [wrong]** Grouping: `MISSING` and `None` form **two** groups (measured:
    `[{'key': 5}, {'key': MISSING}, {'key': None}]`), while SQL's `GROUP BY` puts all `NULL`s in one. A reader
    following "`group_by` with `Agg` is `GROUP BY`" gets an extra group on data where some records lack the
    attribute.
19. **[analogy] [wrong]** Join keys: `None` joins `None`, `MISSING` joins nothing (measured: a left row with
    `x=None` paired with a right row with `x=None`; a left row without `x` paired with nothing). In SQL a
    `NULL` key never joins. The box says "`join` is an inner or left equi-join" and stops there; the `NULL`
    behaviour is exactly where SQL readers get a wrong answer. (It does match LINQ to Objects, where
    `null == null`; worth saying.)
20. **[unclear]** "Following it is a read, and the handle reads the entity's **current** value". Current as of
    what: the transaction's base, or the newest committed version? The glossary says a handle "always reads
    the cell's current value", and `d.owner.get(tr)` takes the transaction, which suggests the base. For an
    expert this is the difference between a consistent and an inconsistent read inside one transaction, and it
    decides what the read declares. It must be stated.
21. **[missing]** "Following relations" is an N+1 pattern (`d.owner.get(tr)` and `persons.get_at(d.contact)`
    per row, inside a lambda `select`). The page does not say what it costs (one key read per row), nor that,
    inside a transaction that writes, each `get_at` is a fine precondition and past 1,024 of them the
    transaction escalates to the whole collection (chapter 6). A report that follows a relation for 2,000
    rows inside a writing transaction declares the whole persons collection; the reader of chapter 2 is not
    warned, and chapter 6 does not connect the two.
22. **[limits]** Join: "reads its right side whole into a table on every run" is stated. Missing: no bound on
    memory and no spill; no join reordering (the left side's plan is chosen, the right side is materialised as
    written); no index nested-loop join even when the right side has an index on the join key ("does not use
    that side's indexes" is stated, but the consequence, that joining 10 left rows to a million-row right side
    reads a million rows, deserves a sentence); no non-equi join; no full outer join.
23. **[limits]** `group_by` runs in memory over everything the plan below reads; no bound, no spill, no
    streaming aggregate over an ordered input. "Nothing keeps a total up to date between runs" is right.
24. **[unclear]** "`group_by(key, aggregations)` yields one dictionary per group, in first-seen order". First
    seen in the plan's read order, which changes with the plan (and so with the data, chapter 3). A reader
    who relies on the order without an `order_by` gets a result that changes when an index is added. The
    page should say "unspecified unless ordered", as SQL does.
25. **[exercise]** Exercise 3 ("Filter the right side first, as Joins advises") is good: it shows the right
    side planned through its own index. Exercises 1 and 2 answer their questions. None exercises `kind="left"`
    or the unmatched case, which is the join semantics a reader most needs (finding 19).

## Chapter 3. Indexes and the planner

26. **[term]** "Every front end hands its conditions to one planner." "Front end" is defined in the
    background chapter 4 ("the LINQ front end"), not here, and the queries tutorial never names the front ends
    it means (`F`/`Queryable`, the list form of the pager, presumably the semantic model). An expert wants the
    list, because the claim "one planner" is what makes `explain()` of one front end valid for the others.
27. **[unclear]** The cost numbers are never given a unit or a formula. The page prints
    "estimated rows 1.5, cost 6.0" and "estimated rows 666.0, cost 1004.0" and concludes "on a thousand, the
    index wins", but never prints the cost of the alternative it beat. Measured with `explain()`
    (`probe_sem.py`): a bare `CollectionScan` of 1,000 costs 1000.0; `Filter <- CollectionScan` costs 2000.0;
    `IndexLookup` of 334 costs 338.6; `IndexLookup` + `Sort` of 334 costs 3136.5; `Limit <- Filter <-
    IndexOrderedScan` costs 3001.0. One sentence ("roughly one unit per element read, one per element filtered,
    a sort is n log n") and one line showing the losing plan's cost would turn "chosen by cost" from an
    assertion into something a reader can check.
28. **[wrong]** "the estimates come from what each index knows exactly (the size of a group or a range), not
    from sampled statistics". True of the access path only. Every residual condition is estimated at a fixed
    one half, independent of what the indexes know: `rows~54` for `stage == "proposal"` over 108 rows, though
    `by_stage` knows the proposals are 333 of 1,000 (one third: 36, which is the true count, see chapter 1
    exercise 2); `rows~7` against an actual 5 in exercise 1; and with two residuals the halves multiply
    (measured: `(stage == "qualified") & (amount < 1100) & (title != "x")` estimates 3.5, actual 5, though
    `title != "x"` keeps every row). An `F.title == "x"` scan is estimated at 500 of 1,000 rows (actual 0). The
    page calls these "a guess", which is honest, but the box contrasts the planner favourably with "sampled
    statistics" when the planner in fact has less than PostgreSQL's defaults for the residuals (PostgreSQL's
    default equality selectivity is 0.005, not 0.5) and ignores the exact group sizes it holds.
29. **[unclear]** "The stage index was not used, because the planner estimated 333 proposals against 108
    large amounts." This is the rule "choose the access path with the fewest rows". Is it fewest rows, or
    lowest cost, when the two disagree (for example when a slightly larger input avoids a sort)? Finding 31
    shows a case where `take` changes the access path; the page should state the rule it applies.
30. **[wrong]** "A `RangeIndex` yields its elements in key order, so an `order_by` on its key needs no sort".
    Not when the range index also answers the condition. Measured: `where(F.amount >= 9000).order_by(F.amount)`
    is `Sort <- IndexRange` (cost 955.5 against 108 rows), and the page's own main example,
    `where((stage == "proposal") & (amount >= 9000)).order_by(F.amount).take(3)`, is
    `Limit <- Sort <- Filter <- IndexRange`: the planner sorts by amount the output of a read by amount. Either
    `IndexRange` does not yield key order (then chapter 2's "in the order the plan read them (here by amount,
    from the range index)" is wrong), or it does and the planner does not track that its input is already
    ordered (no "interesting orders"). Either way the sentence is overstated, and the page should say which.
31. **[unclear]** The planner switches access path when an order or a window is added, and the page never
    shows it. Measured on the 1,000-deal ERP: `where(stage == "proposal").order_by(amount)` is
    `Filter <- IndexOrderedScan` (the stage condition demoted to a residual over a walk of the amount index);
    with `.take(3)` it is `Limit <- Filter <- IndexOrderedScan`; `where(amount >= 1000).order_by(amount).take(3)`
    is `Limit <- Filter <- IndexOrderedScan`, but `where(amount >= 9990).order_by(amount).take(3)` is
    `Limit <- Sort <- IndexRange`. This matters twice over: for cost (finding 84, a filtered deep offset over
    this plan reads 9,113 atoms) and for concurrency (finding 69, an `IndexOrderedScan` declares the whole
    collection). A section that adds `order_by` and `take` to one condition and prints the three plans would
    teach more than "The alternatives it compared", which shows only single conditions.
32. **[wrong]** "What this does not do" says "a `Limit` is charged its whole source, so a top-k query may sort
    where an ordered index would have stopped early". "Ordered reads" and my measurements show the opposite
    tendency as well: the planner does pick the ordered index with a filter for top-k queries (finding 31).
    The limitation as written is not demonstrated by any example in the chapter, and the examples that exist
    point the other way. Show the case it means, or restate it.
33. **[missing]** `explain()` shows estimates only. There is no `EXPLAIN ANALYZE`: no actual rows per node, no
    atoms or time per node. The chapter shows "estimated" against "actual" by calling `count()` separately,
    which works only for the root. An expert diagnosing a bad plan needs the per-node actuals; the absence
    should be in "What this does not do", and chapter 7 should not say that the atom count "plays the part of
    the pages read in `EXPLAIN ANALYZE (BUFFERS)`" (finding 81) without saying it is only available for a whole
    query, by diffing a counter.
34. **[term] [unclear]** "`unorderable` counts keys that have no order (they are kept, and found by a scan)."
    The same chapter states "one total order across types" for "collections, indexes and queries". Which keys
    then have no order? A list? A dict? `NaN` (refused by `==`, finding 8)? With one total order the counter
    is either always zero or the total order is not total. Give an example of an unorderable key.
35. **[wrong]** "The invariant ... one total order across types, `1 == 1.0 == Decimal(1)`, `True != 1`".
    `True != 1` contradicts Python, where `True == 1` and `hash(True) == hash(1)`; measured, `F.v == 1` over
    `[True, 1, 1.0]` matches 2 rows, and `F.v == 1` over a range index holding `True` matches none. The page
    states it as a parenthesis of the invariant, not as the deviation it is. Anyone who stores flags as `0/1`
    in some records and `True/False` in others will lose rows silently. Say "unlike Python" and put it in
    chapter 1's conditions, where readers write `== 1`.
36. **[unclear]** "the answer is the same multiset of elements a full scan gives". It is the right statement,
    and it should continue: "in an order that depends on the plan unless you `order_by` a total order". The
    chapter never says that ties, and unordered results, come back in plan order; chapter 4 then refuses a
    token "when its query would now plan differently ... it is never paged in another order", which only makes
    sense if the reader already knows that plan changes reorder ties.
37. **[unclear]** "Two transactions that add the same key concurrently conflict on that key's group, even if
    neither read it, and the retry through `Database.run` sees the duplicate and fails with
    `ProtoValidationError`". Fine, but it is the only place where a write declares an index group, and chapter
    6 then claims (table) that what is declared follows from reads. Say here that a unique index makes the
    write itself declare the group.
38. **[exercise]** Exercise 1 answers and teaches the guess. Exercise 2 answers ("same rows: True") but
    demonstrates the invariant only on five rows and on a key with no ties; it would teach more with a
    non-unique sort key, where the invariant is about the multiset and the order of ties is the point.
    Exercise 3 (`validate`) answers its question.
39. **[limits]** "A conjunction uses at most one index; the planner never intersects two index reads. An `or`
    uses indexes only when every branch has one; otherwise it scans." Correct as far as measured
    (`(amount < 1010) | (amount > 9990)` is `Union <- IndexRange`; `(stage == "lead") | (title == "x")` is
    `Filter <- CollectionScan`, estimated 750 against 334). But the `Union` node the `or` produces is never
    named or shown in the chapter, although "Reading `explain()`" claims to read the plan "node by node".
    Missing limits: a negation (`~(F.v < 50)`) is never turned into a complement or a range (measured:
    `Filter <- CollectionScan`), while `F.v >= 50` would use the index; no predicate is pushed through `select`
    or `group_by` (finding 15); no composite index is matched automatically (finding 55).

## Chapter 4. Pagination

40. **[analogy] [wrong]** "`skip` and `take` are `OFFSET` and `LIMIT`, with the same drift". Same drift, not
    the same cost, and the difference is the interesting part. In PostgreSQL `OFFSET n` reads and discards n
    rows. Here, over an index walk or a dictionary's key order, `skip` seeks by rank (measured cold on 5,000:
    `order_by(amount).skip(0).take(10)` 35 atoms, `.skip(4900).take(10)` 44 atoms; a dictionary's
    `skip(4000).take(10)` 33 atoms). Over a filtered ordered read it is linear and then some (finding 84:
    9,113 atoms). The page says only "a deep page does not sort the whole collection", which a SQL reader will
    read as "it walks the first n entries instead of sorting them". Say that a window over an unfiltered index
    walk is O(log n), and that a residual filter makes it O(n).
41. **[term]** "*keyset pagination*". In the field, keyset (seek) pagination is defined on the query's sort key,
    whatever it is, with a unique tie-breaker (`WHERE (amount, number) < (:a, :n) ORDER BY amount DESC, number
    DESC LIMIT n`). Here it means only "walk a `Dictionary` by its own key" ("For another order, use a pager").
    The box then gives the SQL definition ("`WHERE key > :last ORDER BY key LIMIT n`"), which suggests the
    general technique is available. It is, in fact, buildable with what chapter 5 teaches: a `RangeIndex` over a
    tuple extractor `(amount, number)` and a range condition on it (I verified tuple ranges work through an
    `IndexRange`, finding 55), but the tutorial never says so and steers the reader to the pager instead. The
    term is used in a narrower sense than usual without saying so.
42. **[unclear]** "a concurrent insertion never shifts the next page". True, and incomplete in the way that
    matters: keyset pages are read from different versions, so a key inserted behind the cursor after page 1
    is never seen, a deleted key just vanishes, and the pages together are not a snapshot of anything. The
    table ("a long report that must not repeat or skip rows while others write: a pager") implies keyset is
    unsuitable for that, but the text never says what keyset does guarantee (no duplicates, no skips of keys
    that existed throughout).
43. **[missing]** The cost of a pager with a condition. The page says the pager "is found without reading
    the pages before it" (via the design guide). Measured cold on 5,000 opportunities (`probe_pager.py`):
    * no condition, ordered by `amount`: creation plus page 0, 113 atoms; plus page 90, 121 atoms (rank seek,
      as claimed);
    * `stage == "proposal" & amount >= 5000`, by `amount` descending and `number`: creation plus page 0, 3,379
      atoms, 277 ms; plus page 17, also 3,379;
    * `stage == "lead"`, by `amount`: creation plus page 0, **15,009 atoms, 1,375 ms**, which is 1.5 times a
      full scan (10,007);
    * `db.resume_pager(token)` of that pager in a fresh space, then page 20: **15,014 atoms, 1,139 ms**; the next
      page in the same space: 0 atoms.
    So a filtered pager materialises its result at creation and again on every cold resume; the per-page cost
    is flat only afterwards, inside the same process. For the web application of "The problem" (each request
    possibly in another worker), every click can cost a full materialisation. This is the most important cost
    of the chapter and it is absent.
44. **[missing]** Token lifetime and version retention. "store it in a session or a URL and resume it anywhere
    `db` is open": for how long? Does a token survive a restart of the process, history compaction, a
    restore? Does a live token keep its version from being reclaimed (PostgreSQL's analogue is the long-lived
    snapshot that holds back vacuum)? The glossary says every version "stays readable", which answers it only
    if history is never trimmed; chapter 4 does not say.
45. **[unclear]** "A token is refused (`ProtoStalePagerError`) when its query would now plan differently, for
    example after an extractor's version changed". The token names a pinned snapshot; on that snapshot the
    indexes cannot change. So "would now plan differently" can only mean a change in the process (extractor
    registration, perhaps a cost-model change between releases). Say what "now" refers to, list the causes,
    and say why a different plan is refused rather than tolerated (because ties come back in plan order,
    finding 36). Also: "it is never paged in another order" is guaranteed only for the non-total part of the
    order; a total `order_by` with a unique tie-breaker could survive a plan change. Recommend a unique
    tie-breaker explicitly.
46. **[unclear]** The list form: "Its conditions use the list form (`[path, operator, value]`), which a token
    can describe". Which operators? Is a list an implicit `and`? How does one write an `or`, an `in`, a
    `between`, a presence test? The page shows only `==` and `>=`. This is the front end a web developer will
    use for every paged screen.
47. **[analogy]** "closest to a cursor in a long `REPEATABLE READ` transaction, except that its token can be
    resumed by another request or another process". PostgreSQL has the closer equivalent: an exported snapshot
    (`pg_export_snapshot()` and `SET TRANSACTION SNAPSHOT`) lets another session read the same snapshot, and a
    `WITH HOLD` cursor outlives the transaction. The comparison is fair as a picture, but "no direct SQL
    equivalent" is overstated.
48. **[wrong]** "Under concurrency the choice also decides what a read declares: a window over a `Dictionary`
    by offset depends on every key before it, `keys(after=k)` only on the keys it read". Measured
    (`probe_conc*.py`): a walk that reaches the end of the dictionary declares an open range (high bound `None`),
    not "the keys it read" (that is the safe behaviour, but the sentence describes the unsafe one); a window
    that reaches the end (`skip(995).take(10)`) declares `WHOLE`, not a range; and a pager used inside a
    writing transaction declares `WHOLE` even for a `stage == "lead"` condition the stage index answers
    (finding 70). The pager row of the "Which to use" table, the one recommended to web applications, has no
    concurrency entry at all.
49. **[exercise]** Exercise 1 (keyset walk) answers its question but runs in one transaction with no
    concurrent change, so it does not show the property the chapter claims for keyset ("a concurrent insertion
    never shifts the next page"). An exercise that inserts a key between two pages, before and after the
    cursor, would. Exercise 2 ("Does a resumed pager give the same second page?") answers "True" with no
    commit between creation and resume, so the answer is trivially true and teaches nothing about snapshots;
    the chapter's own "A pager" section already did it properly. Exercise 3 is the best exercise of the
    tutorial: it reproduces the anomaly with real output.
50. **[limits]** "A pager pins a version" and "A token carries no signature and no access check" are right
    and well put. Missing: findings 43 (creation and resume cost), 44 (lifetime, retention), 46 (list-form
    operators), 48 (what a pager declares in a writing transaction), and the fact that the pager takes a
    root name, so it cannot page a query over a collection that is not a root (a nested collection, a joined
    result, a `group_by`). Is that so? The page does not say.

## Chapter 5. Range, vector and custom indexes

51. **[wrong]** "A range is over one total order across types, the same for indexes and scans: numbers of
    every type compare exactly ..., strings in code-point order, dates and datetimes in their own ranks."
    The sort order crosses types; a range does not. Measured (`probe_mixed.py`, a `RangeIndex` over
    `None, False, True, 2.5, 3, 7, 'a', 'b', (1, 2)`): `F.v < 5` matches only `2.5, 3` (not `None`, `False`,
    `True`, which sort before 5); `F.v > 5` matches only `7` (not the strings or the tuple, which sort after);
    `F.v < "a"` matches nothing. So a range is confined to the type rank of its operand (the declared unit in
    chapter 6's probes shows it: `KeyRange(low=(3, 9900), high=(4,))`, rank 3 for numbers). Index and scan
    agree, which is the invariant; but "a range is over one total order across types" tells the reader the
    opposite of what happens.
52. **[unclear]** "dates and datetimes in their own ranks". Does a `date` compare with a `datetime` (Python
    refuses `date < datetime`)? Are naive and aware datetimes one rank? Given finding 51, "their own ranks"
    probably means `F.when < some_date` never matches a `datetime`; say it.
53. **[wrong]** Exercise 2: "Write a function that turns **any** prefix into a range condition". The given
    `title_prefix` raises `IndexError` for the empty prefix and `ValueError` for a prefix ending in
    `U+10FFFF` (measured). Neither matters for this data; both matter for a function a reader will copy into a
    search box. "A prefix is the range of strings from the prefix up to the next string that no longer starts
    with it" is also imprecise: there is no "next string"; the bound is the smallest string greater than every
    string with the prefix, which is what incrementing the last code point gives, except at the top code point.
54. **[analogy]** "a prefix as a range is what a B-tree does for `LIKE 'x%'`". In PostgreSQL only under the C
    collation or with a `text_pattern_ops` / `varchar_pattern_ops` index; under a linguistic collation a
    B-tree cannot answer `LIKE 'x%'`. Here it works because order is code-point order. A footnote would stop a
    PostgreSQL reader from objecting.
55. **[wrong] [analogy]** "`proto_db` has no composite index; a tuple key over an extractor is one, answered by a
    single lookup". Three problems.
    (a) The sentence contradicts itself ("has no composite index; ... is one").
    (b) The example is an `EqualityIndex` over `(stage, amount // 1000)`: it answers only full-tuple equality,
    and only because the query's bounds happen to align with the bucket (`between(9000, 9999)` is band 9 only
    for integer amounts). That is not a composite B-tree index: it cannot answer `stage = 'proposal'` alone, nor
    `stage = 'proposal' AND amount >= 8500`.
    (c) A real composite does exist and the page does not show it: a `RangeIndex` over the extractor
    `(stage, amount)` answers `F["@sa"].range(("proposal", 8500), ("proposal", 10**9), "[]")` with one
    `IndexRange` (measured: 54 rows, equal to the two-condition query), and the leading-column prefix
    `range(("proposal",), ("proposal\x00",), "[)")` gives the 333 proposals (measured), because a shorter tuple
    sorts before its extensions (measured). None of this is said: neither that tuples order
    lexicographically with the shorter first, nor how to bound a leading prefix.
    (d) Unlike a PostgreSQL composite index, it is never used for the ordinary two-condition query: the
    "apart" query stays `Filter <- IndexRange` with the composite present. The reader must rewrite every query
    in terms of `F["@name"]`. "What this does not do" should say so.
56. **[wrong]** "A negated `near` raises `ProtoNotSupportedError`, and so does `near` with other conditions
    when no index can restrict its search by them: the planner never quietly filters afterwards." With the
    exact backend, I could not find a condition that is refused: `near & F.title.startswith("note 2")` (a
    `PythonFilter` condition), `near & (F.amount * 2 > 16000)` (a computed value), a lambda, and `near &
    (F.title == "note 5")` (no index on title) all return k rows of the restricted set (measured,
    `probe_vec.py`). Either the refusal applies only to the approximate backends, or "an index can restrict its
    search" means "the vector index evaluates the condition itself". The page must say which; as written, a
    reader expects an error that does not come.
57. **[unclear] [missing]** Chained `where`s around `near` are one conjunction: `from_collection(notes)
    .where(F.vec.near(probe, k=3)).where(F.amount >= 8000)` and `.where(lambda d: d.amount > 8000)` both give the
    three nearest **among** the large notes, `[208, 214, 232]` (measured), not the large notes among the three
    nearest. `near` with `k` is not a predicate but a top-k operator, so `where` stops being composable in the
    usual sense: the order of the two `where`s does not matter and post-filtering cannot be expressed in the
    query at all (only by filtering the list in Python). The page explains pre-filtering as the feature
    ("filtering the four nearest afterwards would have returned fewer"), which is right, but it never says that
    the other semantics is unavailable, nor that a second `where` silently changes the meaning of the first.
58. **[unclear]** `near` inside an `or`: `near(k=3) | (amount > 9900)` returns the three nearest plus the large
    notes (measured). Plausible, unstated.
59. **[missing]** Filtered search on approximate backends. The page delegates "the backends, their recall and
    their behaviour under concurrency" to other pages. For a reader who has used vector indexes, the first
    question about "the nearest **among** the elements that satisfy them" is how it is done on `ivf_flat` and
    `hnsw` (pre-filter with exhaustive fallback, filtered graph traversal, or over-fetch), and what happens to
    recall and to cost when the filter is selective. One sentence is owed here, because the chapter's example
    uses `exact`, where the question does not arise.
60. **[term]** "a custom index keeps the fine units of its collection only if it opts in
    (`_keyed_reapplication = True` and the `with_added_key`, `with_removed_key` and `with_replaced_keys`
    hooks); otherwise every write to its collection takes the whole collection." "Fine units", "keyed
    reapplication" and "takes the whole collection" (for a write) are not defined in the queries tutorial; the
    background chapter 5 explains intentions and reapplication, but the queries tutorial's chapter 5 does not
    point to the section. An underscore-prefixed attribute is also an odd thing to make part of the documented
    contract.
61. **[unclear]** "`supports(term)`: can this index answer this term *exactly*?" next to "a plan prunes and
    then checks each candidate with the term's own rule". So "exactly" means "after a recheck", which is
    PostgreSQL's lossy-index-with-recheck (GIN/GiST `recheck`). Say so; "exactly" otherwise reads as "without a
    recheck".
62. **[exercise]** Exercise 1 answers (and is well chosen: 9,982 exists, so the open bound is visible).
    Exercise 2: see finding 53. Exercise 3 teaches the chapter's best point ("'nearest among' does not mean
    'near'"). None exercises the computed-key section, which is the one the chapter recommends over a custom
    index.
63. **[limits]** Missing: findings 51 (ranges do not cross types), 55 (composite not matched, tuple order,
    prefix bounds), 56 (when `near` is refused), 57 (no post-filter), 59 (approximate filtered search); and the
    impurity rule is stated twice with different strength ("must not read the database ... refused" in chapter
    3; "An impure extractor (one that reads the clock) gives stale results, silently" here): say that it also
    breaks the index-equals-scan invariant of chapter 3, not only staleness.

## Chapter 6. Queries under concurrency

64. **[analogy]** "close to PostgreSQL's `SERIALIZABLE` with its predicate locks: an index read locks less than
    a scan." The granularity picture is right (and PostgreSQL also escalates predicate locks, tuple to page to
    relation, under `max_pred_locks_per_transaction`, which is the natural analogue of
    `PRECONDITION_ESCALATION_LIMIT` and is not cited). The mechanism is not SSI. PostgreSQL's SSI aborts only
    on a dangerous structure of read-write antidependencies (two consecutive rw-edges in a cycle candidate);
    here a writing transaction is refused if **anything** it read changed after its base, cycle or not. That
    is backward optimistic validation of the read set (Kung and Robinson; Hekaton's OCC; FoundationDB's read
    conflict ranges are the closest production analogue). It is more conservative than SSI (every Bob-report
    example that conflicts here would commit under SSI if no cycle formed) and simpler to reason about. An
    expert will want the right name, because it predicts the false-positive rate.
65. **[unclear]** "a transaction that writes nothing never conflicts". An SSI expert immediately thinks of the
    read-only anomaly (Fekete et al.), which SSI must handle (PostgreSQL may abort a read-only transaction, or
    offers `DEFERRABLE`). Here it is safe for a reason the chapter does not give: writers are validated against
    the newest version at commit, so the committed versions form a serial history in commit order, and a
    read-only transaction reads one committed version. One sentence would turn an alarm into a guarantee.
66. **[wrong]** "The second line conflicts although no lead entered or left the group: the lookup returned the
    leads themselves, so their content is what it read". The query is `count()`, which returns a number; and
    chapter 7 shows that a counted lookup decodes 9 atoms and never reads the leads ("The lookup counts from
    the index's group without reading the proposals"). So the stated reason is false for the very query
    measured. The true reason is a design choice: a group precondition covers the group's members, whatever the
    operator above it consumed. That is safe and stricter than needed for a count; say so, as the page does for
    `keys(after=k)` ("stricter than needed and safe").
67. **[unclear]** "A query answered by a range index declares the range of keys it scanned". Measured: it
    declares the **query's** interval, not the keys found. `amount >= 9900` declares
    `KeyRange(low=(3, 9900), high=(4,))`, that is, to the end of the numeric rank; a deal moved to 20,000 (above
    the current maximum, 9,991) conflicts; `amount < 1100` declares from the start of the rank and a deal moved
    to 5 conflicts; `between(9992, 9999)`, which holds no element, declares that empty interval and a deal moved
    to 9,995 conflicts; an equality lookup on an absent key (`stage == "won"`, `"nope"`) declares the empty
    group and an element entering it conflicts. That is exactly predicate-level phantom protection, and it is
    the strongest property of the chapter; but "the range of keys it scanned" invites the reader to fear the
    classic gap phantom (an insertion beyond the last key found), which does not occur. Say "the interval of
    the condition, including its empty parts".
68. **[wrong]** The table "What to take from it" omits the ordered scan, though the prose two sections earlier
    lists "an ordered scan" among the whole-collection reads and "What this does not do" lists it too. The
    omission matters, because of finding 69.
69. **[missing]** Adding an `order_by` on an indexed attribute to an indexed lookup widens the declared unit
    from the group to the whole collection. Measured: `where(stage == "proposal").order_by(amount)` plans as
    `Filter <- IndexOrderedScan` and conflicts on `WHOLE` with a change of a qualified deal; with `.take(3)`
    the same. Without `order_by` the same condition declares only `INDEX_GROUP 'proposal'`. This is the shape
    of every screen in the tutorial (Monday's list, Cy's screen, Ann's pages), and the chapter's message "an
    index read locks less than a scan" fails for it silently. Chapter 7's advice "Add a `RangeIndex` on the
    attributes your reports sort by" makes it worse for writing transactions. The chapter must show it.
70. **[missing]** Other shapes that declare `WHOLE` and are not listed (all measured with the chapter's
    `after` probe): `from_collection(d).first()` and `from_collection(d).count()` with no condition; a window
    that reaches the end of the collection (`skip(995).take(10)`); `key_at_position(k)` (the chapter says
    "positional access on the whole collection" only in chapter 4's prose); a pager used inside a writing
    transaction, even with a condition an equality index answers (chapter 4's recommended tool); an `in_` with
    more than 1,024 values (escalation through groups). `get_at(k)` declares only its key, as expected, and an
    `explain()` of a lookup declares nothing (also unstated: only "explain() of a scan" is listed).
71. **[unclear]** "The same window *counted* declared the whole collection: `count()` puts a `Count` node over
    the window, and a read the model does not list takes the whole collection". But a `count()` over an
    `IndexLookup` is also a `Count` node, and it declares the group (this chapter's first example). So the rule
    is not "a `Count` node takes the whole collection"; it is "a count over a window does". The explanation
    given is too general and contradicts the first example.
72. **[unclear]** "The offset window (keys 10 to 14) conflicted with a change of key 3, which it never returned:
    removing key 3 would have shifted the window." The change measured is a change of key 3's stage, not a
    removal; a stage change cannot shift the window. The declared range covers the content of every key before
    the window, not only their existence (measured: a stage change of key 2 also conflicts; an insert after the
    window does not). Again safe and stricter than needed; the explanation given does not explain the line it
    sits under. Likewise `keys(after=990)` conflicts with a stage change of key 995 although the walk returned
    keys, not values; unexplained.
73. **[unclear]** "`keys(after=k)` declares the range of keys from `k` to the last key returned". When the walk
    is exhausted it declares an open range to the end (measured: `KeyRange(low=990, high=None)`; adding key
    1,000 or 5,000 conflicts). That is the correct, phantom-safe behaviour; the table and prose describe the
    unsafe one. A partial walk (`islice` of 4) declares exactly up to the last key returned (measured: key 994
    conflicts, 996 and 999 do not), as stated.
74. **[unclear]** "The third line is a rule of the model: it lists `!=` with the scans, as a whole-collection
    read, even when an `IndexComplement` answers it". A rule with no reason. An expert can supply one (a
    complement includes groups that do not exist yet, so a finite set of groups cannot describe it, while a
    range index could describe it as two intervals), but the chapter should, and should say whether a
    `RangeIndex` answering `!=` is also `WHOLE`.
75. **[unclear]** Escalation: "a transaction records at most 1,024 fine preconditions and ranges per collection
    root". The background chapter 5 says "writes included"; this chapter omits it. A bulk update that writes
    1,025 keys and reads one group escalates the group to the whole collection; the reader of chapter 6 cannot
    know.
76. **[missing]** Write skew is not named in this chapter, though the background chapter defines it and the
    question "is write skew prevented?" is the first one an expert asks of any snapshot-based design. My test
    (`probe_conc.py`, the on-call doctors case: two transactions each count the doctors on call and take one
    off if at least two remain) gives: through an equality lookup, the second commit fails on
    `INDEX_GROUP`, one doctor remains; through a lambda, the second fails on `WHOLE`, one remains; with both
    counts read from a `Snapshot`, both commit and **no** doctor remains. So write skew is prevented for reads
    through the transaction, and allowed, by design, for reads through a `Snapshot`. The chapter's
    "the transaction may commit a decision made on a version that is no longer current" is the abstract form;
    name the anomaly and show it, since exercise 3 invites readers to use snapshots for decisions.
77. **[missing]** No way to see what a transaction has declared before commit. The only instrument the
    chapter offers is to provoke a conflict and read `error.unit`. An expert building on this needs either an
    introspection call (the declared units of a transaction) or an explicit statement that none exists. Nor is
    there a way to declare a read without performing it (`SELECT ... FOR UPDATE`, or reading a key only to
    protect it), which matters for designs that want to narrow or widen protection deliberately.
78. **[missing]** What a query whose result comes from the query result cache declares (finding 10), and what
    a read through a handle (`d.owner.get(tr)`, chapter 2) declares (presumably the cell).
79. **[exercise]** Exercise 1 answers and teaches the group unit. Exercise 2 answers and teaches one group per
    `in` value. Exercise 3 answers and teaches the price of a snapshot. None exercises the chapter's central
    claim, "the plan decides": an exercise that adds `order_by(F.amount)` to exercise 1 and watches the unit
    become `WHOLE` (finding 69) would teach it, and would teach the reader to `explain()` before relying on a
    unit.
80. **[limits]** The list is accurate as far as it goes. Missing: findings 69, 70, 75 ("writes included"), 76
    (write skew under snapshots), 77 (no introspection), and the cross-chapter consequence that adding an index
    (chapter 7's advice) can widen a writing transaction's footprint as well as narrow it.

## Chapter 7. Performance pitfalls

81. **[wrong]** "The atom count plays the part of the pages read in a SQL `EXPLAIN ANALYZE (BUFFERS)`". The
    PostgreSQL syntax is `EXPLAIN (ANALYZE, BUFFERS)`. The analogy is also stretched: `BUFFERS` reports shared
    hits and reads per node; the atom count is a process-wide counter of cache misses, diffed around a whole
    query, with no per-node breakdown (finding 33).
82. **[term]** "a *cold* read". In the field, cold means nothing cached, the OS page cache included. Here it
    means the process's atom cache is empty; the files sit on tmpfs (the sample machine) or in the OS page
    cache, so no device read happens. The atom count is objects decoded, not I/O. The chapter says "read from
    storage and decoded"; for `FileStorage` on a real disk the first read of a cold file costs differently.
    Say "decode-cold", or say that the OS cache is warm.
83. **[unclear] [missing]** "a scan decodes every element (two atoms each: the tree node and the record,
    10,007 for 5,000 elements)" and "A lookup decodes the few tree nodes on the path to its key" (16 atoms for
    one key among 5,000). One tree node per element, and a path of about log2(5,000) = 12.3 nodes, describe a
    balanced binary tree with one entry per node, not a B-tree with hundreds of entries per page. That changes
    every intuition a database engineer brings: a point lookup here is ~16 object reads, not 3 or 4 page reads;
    a range of 108 rows touches ~2 atoms per row (measured: `amount >= 9000` listed, 1,101 atoms for 540 rows;
    counted, 42). The tutorial never states the tree's shape or fan-out, yet chapter 7 reasons in atoms and the
    "pages read" analogy depends on it.
84. **[wrong]** Pitfall 6 is titled "deep offsets without a pager", but its own measurement shows a deep
    `skip` over an ordered index is cheap without a pager (40 atoms at offset 4,000). The pitfall it actually
    measures is "an offset over a sort", and it misses the worse one: an offset over a **filtered** ordered
    read. Measured cold on 5,000: `where(stage == "lead").order_by(amount).skip(1000).take(10)` plans as
    `Limit <- Filter <- IndexOrderedScan` and decodes **9,113 atoms in 680 ms**, almost a full scan, against
    120 atoms for the same query's first page. A reader who follows the chapter's advice (index the sort
    attribute) gets this plan and the chapter tells him that deep pages are cheap over an index.
85. **[wrong]** "the pager seeks by rank ... so a page's cost does not grow with its offset". True per page,
    after creation, inside one process, and for the unfiltered case the cited suite figure measures. A pager
    with a condition costs a full materialisation at creation and at every cold resume (finding 43: 15,009 and
    15,014 atoms for `stage == "lead"`, more than a full scan). The conclusion "use a pager for long reports"
    (checklist) needs that qualification.
86. **[unclear]** "Most of the cost of a query is the number of stored objects it has to decode". My cold
    timings agree within a factor of about two per atom (16 atoms in 2.6 ms is 160 us per atom; 10,007 in
    720 ms, 72 us; 1,101 in 87.5 ms, 80 us; 15,009 in 1,375 ms, 92 us), so the claim holds for this storage and
    these shapes. It does not hold for shapes where the cost is CPU after decoding (a `Sort` of an
    already-decoded input, a hash join's table, a `group_by`), which the chapter does not measure; say the
    claim is about reads.
87. **[unclear]** Pitfall 4: "each index adds the path from its root to the changed entry to every commit". The
    update changes both `stage` and `amount`, so `by_stage` and `by_amount` each move an entry from one key to
    another (two paths each), while `by_owner`'s key does not change. Does an update that leaves an index's key
    unchanged still rewrite that index (because the index holds the record, which has a new version)? That is
    the question a PostgreSQL engineer asks (HOT updates exist to avoid it), and the measurement cannot answer
    it because it changes two indexed keys at once. One more line (an update that changes only `title`) would.
88. **[unclear]** Pitfall 4's figures are one run of 200 commits, with no repetition or spread; "about four
    times slower" is 12,388 against 2,922 us in that run. The byte ratio is a property of the layout and is
    probably stable; the time ratio is a single sample. The chapter's own principle ("Times are a poor guide on
    their own") argues for at least a repeat and a range. Also the samples "were measured at 2.0.0rc5 and not
    re-measured since"; the scripts assert the atom counts of the current code but not the sample times, so a
    reader cannot tell whether the times still describe the code he runs.
89. **[wrong]** "Every figure in this chapter is measured" sits above Pitfall 5, which has no figure; it
    refers to chapter 6 and to the complete tutorial. And pitfall 5's list of whole-collection reads ("scans,
    `len`, `explain()` of a scan, `!=`, a counted window") omits ordered scans and pagers (findings 69, 70),
    which are the reads this chapter recommends.
90. **[exercise]** Exercise 1 answers and teaches index against lambda. Exercise 2 answers. Exercise 3 answers
    and closes the loop with chapter 5. All three are the easy direction (making something cheap); none asks
    the reader to find the plan that is expensive although an index exists, which is the diagnostic skill the
    chapter claims to teach (finding 84 is a ready-made one).
91. **[limits]** Missing: per-node actuals (finding 33); filtered deep offsets (84); filtered pager creation and
    resume (85); write cost when an index key does not change (87); cost of `group_by`, joins and sorts in memory
    (86); and the concurrency cost of the recommended indexes (69).

## Comparisons with SQL and LINQ (item 5), across chapters

92. **[analogy]** Where the SQL analogy holds well: `where`/`WHERE`, `select`/column list, `order_by` +
    `then_by`/`ORDER BY`, a `where` after `group_by`/`HAVING` (chapter 2), `explain()`/`EXPLAIN` and the
    residual `Filter` line (chapter 3), an extractor index/expression index (chapter 5), offset drift (chapter
    4, exercise 3 demonstrates it), index granularity of conflicts against predicate-lock granularity (chapter
    6). These are accurate and well chosen.
93. **[analogy]** Where it is stretched without saying so: `NULL` semantics in comparisons, grouping and joins
    (findings 5, 18, 19), `COUNT` (17), `OFFSET` cost (40), keyset pagination (41), composite indexes (55),
    `LIKE 'x%'` (54), `SERIALIZABLE` (64), `EXPLAIN (ANALYZE, BUFFERS)` (81), "pages" (83), "cold" (82). In each
    case the page says "where it stops" for something else and leaves the difference that changes answers
    unstated.
94. **[analogy]** LINQ (never mentioned, finding 3). Where it would hold: deferred execution and immutability
    of a query; `ThenBy` only after `OrderBy` (here a run-time error, in C# a type error); stable `OrderBy`;
    `First`/`FirstOrDefault` against `first`/`first_or_none`; `Count(predicate)`; `SelectMany`; `Join` as an
    inner equi-join with left joins expressed differently (LINQ's `GroupJoin` + `DefaultIfEmpty` against
    `kind="left"` with `MISSING`); `null` keys joining (LINQ to Objects joins `null` to `null`, like `None` here,
    unlike SQL, finding 19). Where it would stop: a C# lambda in `IQueryable` is an expression tree the provider
    translates; a Python lambda is opaque, hence `PythonFilter` and `F`; LINQ's `GroupBy` yields `IGrouping`
    objects, here dictionaries; LINQ has no `near`.

## What is missing for someone building on this (item 8), across chapters

95. **[missing]** A statement of the planner's rules in one place: which access paths exist (`IndexLookup`,
    `IndexRange`, `IndexComplement`, `IndexOrderedScan`, `Union`, `VectorSearch`/`VectorExact`,
    `CollectionScan`), how each is costed, the fixed residual selectivity, when an ordered scan is preferred
    to a range plus sort, and that no predicate is pushed through `select`, `group_by`, `join` or `take`.
    Chapter 3 shows examples; a reader cannot predict a plan he has not seen.
96. **[missing]** A table joining chapters 3, 6 and 7: for each plan node, its cost shape (atoms) and its
    declared unit. Today the reader must cross-reference three chapters and still misses that
    `IndexOrderedScan` is both the cheapest top-k read and a whole-collection precondition.
97. **[missing]** Guidance on deterministic ordering: always end `order_by` with a unique key (needed for
    stable offset pages, pager tokens surviving plan changes, and reproducible `group_by` output), stated once.
98. **[missing]** Null-handling reference: one table of `MISSING` and `None` against `==`, `!=`, `<`, `~`,
    `in_`, `is_none`, `order_by` ascending and descending, `group_by`, `join`, each `Agg`. Every result in it is
    measurable with the shown API (I measured most of them, findings 5, 6, 17, 18, 19) and every one of them
    differs from SQL somewhere.
99. **[missing]** Operational limits a production user meets: memory bounds of joins, groups, sorts and pager
    materialisation; pager token lifetime; what happens to a query when an extractor is not registered (chapter
    3 says the index "cannot be used"; does the query fall back to a scan, or fail?).

---

## 4. My own account, from the chapters alone (and the probes)

### (a) How the planner chooses between an index and a scan, and what `explain()` shows

For each condition of a conjunction, the planner asks each index of the collection whether it can answer it
(an `EqualityIndex`: `==`, `in`, `!=` as a complement, presence tests; a `RangeIndex`: those plus order
comparisons and `between`; a `VectorIndex`: `near`, with the other conditions handed to it). Each candidate
gives an exact row estimate (a group's size, a range's size); the planner costs each candidate and the full
scan, picks the cheapest, and keeps every other condition as a residual `Filter`. It uses at most one index per
conjunction (no intersection), a `Union` of index reads for an `or` whose every branch is indexed, and a scan
otherwise. Residuals are estimated at one half each, multiplied, whatever the indexes know. On a tiny
collection the scan's fixed cost is lower and it wins. An `order_by` on a range-indexed attribute can turn the
plan into an ordered walk of that index (`IndexOrderedScan`), with the original conditions demoted to residuals;
with a `take` it stops early. Python callables, `startswith`, computed values and two-field comparisons become a
`PythonFilter` over a scan. `explain()` returns the plan tree as nested dictionaries: node name, the index's own
description, the term or predicate, an estimate of rows and cost, and children. It shows estimates only; actual
rows are obtained by running the query (`count()`), and there is no per-node actual or timing. `explain()` of a
scan reads the collection's size, and inside a writing transaction that is a whole-collection precondition.
The answer, whatever the plan, is the multiset a scan gives; the order of ties is the plan's.

### (b) What makes pagination stable here, compared with offset and keyset pagination

Three things give stability. A pager evaluates its query on one pinned version and hands back a token (bytes)
naming that version and the query; any later request resumes on the same version, so the pages are pages of one
list, however others commit; the price is staleness by design, a full materialisation of a filtered result at
creation and at every cold resume, and a refusal if the plan would change. An offset window
(`skip`/`take`) on the current version per request drifts exactly as SQL `OFFSET` does (rows skipped or
repeated when earlier rows move), though over an unfiltered index walk it seeks by rank and is cheap at any
depth; over a filtered ordered read it is linear. Keyset pagination is offered only on a `Dictionary`'s own key
(`keys(after=k)`): resuming after the last key cannot be shifted by insertions elsewhere, but each page reads the
then-current version, so the pages together are not one snapshot. General keyset on a non-key order is not
offered as such, though a tuple-extractor `RangeIndex` makes it buildable.

### (c) What a query declares under concurrency; phantoms and write skew

Inside a transaction, every read leaves a precondition, checked at commit against the newest version; if any
unit changed, the commit fails and nothing is published. A writing transaction is thus validated as if it ran
at its commit point, so committed writers are serializable in commit order; a read-only transaction never
validates, and is consistent because it reads one committed version. What a query declares is what its plan
read: an equality lookup, the group of each key (including an empty group); a range read, the interval of the
condition (including open ends and empty parts); a key walk, the keys from `k` to the last returned, or to the end
if exhausted; an offset window, everything from the first key to the window's last (or the whole collection if it
reaches the end). Scans, `PythonFilter`s, `!=`, `len`, iteration, ordered index walks, counted windows, positional
access, `explain()` of a scan, a pager, and more than 1,024 fine units on one root declare the whole collection.
Units cover the content of their members, not only membership, so they over-approximate: false conflicts, never
missed ones. Phantoms are prevented for reads through the transaction, because ranges and groups are predicate
units, not record units (verified: open ends, empty ranges, empty groups). Write skew is prevented for reads
through the transaction, by any plan, because the second committer's read is invalidated by the first's write
(verified on the on-call case with an index and with a lambda). Both are allowed, deliberately, for reads taken
from a `Snapshot`, which records nothing (verified: both commit, no doctor left on call). A transaction that
writes nothing never conflicts and needs no protection.

### (d) What the measured pitfalls really measure, and whether the measurements support the conclusions

They measure the number of stored objects decoded from an empty process cache on a `FileStorage` whose files are
in the OS cache: a deterministic proxy for read work, which on this machine predicts time within a factor of
about two. Pitfall 1 (index against scan, 16 against 10,007) and 2 (ordered index against sort, 35 against
10,007) support their conclusions. Pitfall 3 shows counts come from the tree and index metadata (0, 7, 9 atoms);
supported. Pitfall 4 is one timing run plus a byte count, with two indexed keys changed at once; the byte ratio
supports "every index costs writes", the time ratio is a single sample, and the case of an unchanged index key is
not measured. Pitfall 5 measures nothing in this chapter. Pitfall 6 measures a deep offset over a sort (10,007) and
over an unfiltered index walk (40), and supports "an offset over a sort is expensive", but its title and its
claim about pagers generalise beyond the measurement: a deep offset over a filtered index walk costs 9,113 atoms,
and a filtered pager costs 15,009 at creation and on cold resume (my measurements). The cited suite figures
predate the concurrency model and come from another commit; the chapter says so honestly and uses them only for
shape.

---

## Notes kept for a possible second reading task

* Scratch programs and their outputs are reproducible: `probe_conc.py`, `probe_conc2.py`, `probe_conc3.py`,
  `probe_sem.py`, `probe_mixed.py`, `probe_vec.py`, `probe_perf.py`, `probe_pager.py`, all under
  `<scratch>/`, run from the repository root with the venv's python.
* Key measured facts: chained `where`s with `near` pre-filter; `IndexOrderedScan` and pagers declare `WHOLE`;
  ranges declare the condition's interval; filtered pager 15,009 atoms cold; filtered deep offset 9,113 atoms;
  `!=` and `~(==)` differ on absent attributes; `None` joins `None`, `MISSING` and `None` group apart; ranges
  never cross type ranks; `True != 1`; `title_prefix("")` raises.

````

## Report of reader C, second task, verbatim

````markdown
# Review of the semantic-model tutorial's limits, as a newcomer (reviewer C, second task)

**Persona.** A Python and PostgreSQL programmer, new to object databases, who is considering `proto_db` as a
system of record.

**What I read.** `docs/tutorial/semantic-model/README.md`. For each chapter 00 to 15a: its opening, up to the
first `## ` heading, and its limits section. Where a chapter titles the limits section differently, I read the
equivalent:

| Chapter | Limits section read |
| --- | --- |
| 01 | "What a declaration does not enforce" |
| 02a | "What the language does not have" |
| 04 | "What is not checked" |
| 06 | "What a module cannot change" |
| 13 | "What is deferred, and why" |
| 13a | "What it costs, and what it does not do" |
| 14 | "What the model does not decide" |
| 15 | "What the server does not do" |
| 15a | "What this measures, and what it does not" |

I read more of a chapter only where a limit needed it: chapter 0's "What 'source of truth' means, precisely",
chapter 2's "A read of a name the model does not have", chapter 11's passage on raw writes, and chapter 13's
"Relationship keys". I used `glossary.md` for terms.

**What I did not do.** I ran no scripts and modified nothing. I read no source code, spec, test or
`docs/decisions.md`; several limits send the reader to `decisions.md` (see S2).

Findings are numbered S1, S2 and so on. The bracket after each number gives the chapter and the question (1 to 5
of the brief) it answers.

---

## Cross-cutting

**S1 [README, 0, 4, 13 against 3 and 11; question 3]. The central promise against what the chapters show.**

Several places say a structural rule is checked on every path that writes:

* README: "the database checks data against its structural rules at every commit".
* Chapter 0, item 3: "A write that breaks a structural rule is refused, on every path that writes, whoever wrote
  the program".
* Chapter 4's opening: rules are "checked on **every** path that writes".
* Chapter 13's opening: rules are "enforced on every path that writes".

Two chapters show a path that is not covered:

* Chapter 3: "A raw write of an opportunity's cell (`tr.set_mutable`) changes the amount and leaves the
  pipeline where it was, and nothing ever re-sums the relation".
* Chapter 11: "A record that only a raw write puts back in an old shape ... still fails on read".

So a raw transaction can write entity cells outside the semantic session. No limits section says whether such a
commit is checked against invariants, required fields and value types. If it is not, "every path" is false. If
it is, chapter 3 should say that only the aggregate is skipped. For a system of record this is the first
question I would ask, and the limits sections leave it open. They also do not say what to do: forbid raw writes
by convention, or audit for them.

**S2 [3, 5, 8, 9, 10, 11, 12, 13a; question 2]. Limits whose full statement is somewhere I cannot read.**

Many limits end in a pointer: decision D126, D65, D70, D75, D78, D80/D93, D82, D83, D108/D109/D111 in
`decisions.md`, or a section of a design spec. For a newcomer, a limits section should be self-contained. Twice
the pointer is the only explanation:

* Chapter 8: "A unit whose source is a related entity, or a name that is not a path, is reported as 'not
  checked' ([D80], [D93])".
* Chapter 13a: "Decisions D108, D109 and D111 give the rules in full".

**S3 [glossary; question 2]. `supersede` has two meanings, and the glossary gives one.**

* The glossary entry `supersede`, from chapter 9, is "What a replacement or an acceptance does to the statement
  it follows".
* Chapter 13a's limits use it as a valid-time operation: "Only `supersede` writes lineage links, one successor
  per change". The glossary entry `lineage` agrees with 13a: "`supersede` ends a record's period and links its
  successor to it".

When I looked up `supersede` while reading 13a, the entry I found described statements, not records.

**S4 [glossary; question 2]. "atom" has no glossary entry.** It is central to the limits of 3 ("a relationship
whose atoms have no identity of their own"), 13 and 13a ("An identified atom is a cell"). I could reconstruct it
only from 13a's opening ("a relationship that carries data an *atom*: found by its ends").

**S5 [question 3]. Features that are catalogued but not enforced, against chapter 13's own discipline.**

Chapter 13 says: "a meaning nothing checks or computes must not sit in the catalog as if it were a contract".
Three limits describe exactly such declarations:

* Chapter 2: a role's `on_delete` "is catalogued and nothing acts on it".
* Chapter 1a: an entity's `__key__` "is not checked".
* Chapter 1: an unnamed `Enum` "is description only".

Chapter 1 says `describe` reports whether a list or a value type is enforced. It does not say that `describe`
marks `on_delete` or an entity's `__key__` as not enforced. If it does not mark them, those two sit in the
catalog "as if" they were contracts.

---

## Per chapter

### Chapter 0, Why a model

**S6 [0; question 1].** I could not follow "That is why the three rows of the sample are equal" (under
`coverage`) without the sample. The rest is clear. Chapter 0's three non-authoritative points are the best
limits in the tutorial, because each shows the failure.

**S7 [0; question 5].** "The database does not find the copies" and "The verbalization ... the database does not
warn that one is missing" say what is missing. Neither says what to do: keep an inventory of the copies and
check them, as the "copy that drifts" check does. The reader has to infer it.

### Chapter 1a, Your first model

**S8 [1a against 2; question 3]. A strict reader: missing feature, or ruled out by design?**

* Chapter 1a: "the `read` helper is the recipe until `proto_db` has a strict reader". This says a strict reader
  is a missing feature to come.
* Chapter 2: "A read cannot refuse a name without breaking that [the evolution signal], so the name a program
  reads is its own to check". This says a strict reader is wrong by design.
* The glossary sides with neither: "proto_db has no strict reader built in".

**S9 [1a, 13; question 4]. There is no uniqueness for an entity's natural key.** `__key__` on an entity is not
checked: two members with card 1 are both stored. Chapter 13's keys hold only on relationships. As a SQL
programmer, the first constraint I would write is `UNIQUE (login)` or `UNIQUE (email)`. Nothing in any limits
section says how to get that for an entity, or that it cannot be had in the semantic model. The complete
tutorial's `unique=True` index belongs to plain collections. This is the limit I most expected and did not find
answered.

**S10 [1a; question 5].** "Nothing stops a book from being lent twice" says what to do (a count with an
invariant, chapters 3 and 4). It is a good example. Chapter 3's limit "A rule checked at every commit that reads
another entity is refused" made me doubt that the recipe works, until I worked out that a count over the book's
own loans does not read through a third entity. One sentence would remove the doubt.

**S11 [1a; question 4].** "`sensitivity="personal"` withholds the name from the agent interface only ... who may
open the database is decided outside the model." What is missing: whether a withheld field can be inferred
through a `where` (for example `name == "Pat Doe"`) or a `group_by` by the agent. Chapter 15's limits do not say
either.

### Chapter 1, Declaring a model

**S12 [1; question 2].** "nil and an unset field stay allowed". "nil" is not a Python word and not in the
glossary. I assume it means `None`.

**S13 [1; question 1].** The limit is inside a dense paragraph that lists everything checked. It names the opt-in
`UNKNOWN` and `NO_VALUE` (chapter 10) and promotions (chapters 11 and 13) before either is taught. The point,
"ask `describe` which statements are rules", is clear. The list of what is checked is hard to keep.

### Chapter 2, Entities and relations

**S14 [2, 7, 11; question 4]. Erasure of personal data is not covered anywhere.**

* Chapter 2: "No entity is deleted".
* Chapter 7: "The past is not corrected".
* Chapter 11: "Retiring is not erasing".

Together these mean a person's personal data, once committed, stays readable in every version forever. A grep
of every chapter for erase, GDPR, purge and compaction finds nothing. For a system of record holding people's
data, the right to erasure is a legal requirement. The tutorial should say plainly that it cannot be met, or
how it can. This is the most serious missing limit.

**S15 [2; question 5].** "Two relations that state the same fact are not kept in step ... and nothing would."
"Nothing would" reads as final. It does not say whether a structural rule or invariant could check it (chapter
3 suggests a rule reading another entity is refused) or that the fix is to model one relation, not two.

### Chapter 2a, Query reference

**S16 [2a against 8; question 3]. Chapter 8 points to 2a's list, and the list lacks chapter 8's limits.**

Chapter 8's limits refer to "[what the language does not have](02a-query-reference.md#...)" for HAVING. 2a's list
has four items: a ratio of two aggregates, an extent inside `via`, parameters, and joins on values. It does not
list:

* a condition over a group's result (HAVING);
* an offset ("a tree cannot ask for 'the next ten'");
* more than one aggregate per tree.

2a is the reference, so these belong in its list.

**S17 [2a, the queries tutorial; question 3]. Two query languages that differ silently.** The queries tutorial's
Python front end has `where` after `group_by` (HAVING), several `Agg`s at once, `skip`, and joins on values.
The semantic query tree has none of them. Neither tutorial says that the two languages differ, or which to use
for what. A reader of both, which the README path invites, will assume the semantic tree can do what
`from_collection` does.

**S18 [2a; question 5].** "joins on values ... are not related until the model says so" says what to do (declare
a relation). It does not say how to do so over existing data (chapter 13's opening points to a migration). A
pointer to `attribute_to_role` (chapter 11) would complete it.

### Chapter 3, Computed attributes and aggregates

**S19 [3; question 1].** "the four operations over int and decimal values". Chapter 1 declares `float` fields.
Can a computed attribute use a float field, and with what result? It is not said.

**S20 [3; question 5].** "Concurrent changes under one owner are not merged ... The choice between a maintained
and an unmaintained aggregate is the only lever." It says what to do. It does not say what an unmaintained
aggregate costs on read, which is the other side of the choice.

### Chapter 4, Validation and intents

**S21 [4; question 2].** "the kit's step 4 runs it on seven threads". "The kit" is not explained in the chapter
or the glossary. The README's reference list mentions a "semantic-model kit", but a reader of chapter 4 cannot
know that is what is meant.

**S22 [4 against 3; question 3].** Chapter 3 says a commit rule that reads another entity is refused "for the
same reason (chapter 4)". Chapter 4's "What is not checked" does not mention it. It lists only unnamed `Enum`s
and intents that are not locks. A reader going from 3 to 4 to find this limit does not find it.

**S23 [4; question 4].** "What is not checked" leaves out the biggest unchecked things that other chapters
name: operational rules (chapter 10), raw writes (S1) and cross-entity rules (S22). As the section that answers
"what is not checked", it promises completeness ("The model checks what it states as a structural rule, and
nothing else") and lists two items.

### Chapter 5, Modules and composition

**S24 [5; question 5].** "A module is never uninstalled" gives the reason and the alternative (a new version, or
an extension). "Behaviour is not part of the model ... nothing reports it" gives no alternative, for example "put
the value in a declared field". The same holds for "A later module may change what a computed attribute
computes, with no reason recorded". For a system of record that is a silent change of a business definition.
The obvious advice, make it a statement as in chapter 9, is not given.

**S25 [5 against 9 and 14; question 3].** That last limit says a computed attribute can be redefined "with no
reason recorded". Chapters 9 and 14 present changes of meaning as always attributed ("Every change of meaning in
the rest of this tutorial ... is one of them"; chapter 0 item 4: "Changes of meaning are attributed and kept").
The two claims hold only if "change of meaning" excludes a module install. Chapter 7 says that ("An installation
is not a recorded change of meaning"), but chapter 0's item 4 does not.

### Chapter 6, Schema evolution

**S26 [6; question 1].** "(beyond restating a stored level, above)". I could not work out which "level" (a rule
level?) or which passage "above" refers to.

**S27 [6 against 11; question 3]. What chapter 6 says to do for a structural change is not what chapter 11
does.**

Chapter 6 says: "It may not change an element's kind, value type ... that is refused at installation ('a
structural field is refused without a declared migration', chapter 5). Such a change is a new element (a new
field, a new relation) and a migration that moves the data." The quoted refusal implies the change is allowed
*with* a declared migration. Chapter 11 then does exactly that: `change_type` and `rename` change an existing
element, convert it on read, and need no new field. Chapter 6's advice is the opposite of chapter 11's tool.

**S28 [6; question 5].** "Deploy the module's code everywhere before installing it." This is good, concrete
advice, and the only deploy-order advice in the limits sections. A process started before the install keeps its
old registry, and `reload_registry` is mentioned. What a running process sees in the meantime (refusals?) is not
said.

### Chapter 7, History

**S29 [7 against 7's opening and the README; question 3]. "Never old data read through today's rules", yet the
modules run today's code.**

* The opening: an as-of read is "never old data read through today's rules".
* The limit: "The modules of then run today's code ... version 7's label is computed by the new code".

So behaviour, unlike declarations, is read through today's code. The opening overclaims, and only the limits
section corrects it.

**S30 [7, 13a; question 3]. A lineage role makes a read of an old version give a different answer on another
day.** Chapter 13a: "A session without a date reads every period, except through a lineage-bound role, which
reads at today's date." A read of a past version through a lineage role therefore depends on when it runs. That
breaks chapter 7's promise that rereading the version a report read gives the report's answer. Neither chapter
says so. Which clock and time zone "today" means is not said either.

**S31 [7; question 5].** "A version's `ref` is a name, not a credential" says what not to do ("never hand one to
a party that must not read every version"). It does not say what to use instead for a report shared outside.

### Chapter 8, One question, one tree

**S32 [8; question 2].** "A unit whose source is a related entity". *unit* is in the glossary, so this is fine.
"a name that is not a path" is not explained, and the full statement is in D80/D93 (S2).

**S33 [8; question 5].** "A `limit` neither skips nor narrows ... an ordered query conflicts with every write to
its source." It does not say what to do for paging (the queries tutorial's pager?) or for a top-k inside a
transaction that writes (read it from a snapshot?). Both are obvious needs.

**S34 [8; question 4].** No limit on the cost of a query tree: whether it uses the collection's indexes, and
whether a filter on a field scans every entity of the extent. The queries tutorial taught me to ask exactly
this. No limits section in the semantic tutorial answers it. Chapter 12's "a stored index that files records by
it" (S38) is the only hint that semantic types have indexes at all.

### Chapter 9, Statements and attribution

**S35 [9; question 1].** "four text fields, with `agent` required when one is given". At first I read this as
"`agent` is required when any field is given". The opening lists the four (who acted, on whose behalf, doing
what, from what source) but not by their field names.

**S36 [9; question 5].** "any writer may withdraw an open proposal". This is a real governance gap: anyone can
silently close someone else's proposal. Nothing is said about how to protect against it (a policy? an audit of
withdrawals?). The same holds for "It does not require attribution ... an application that needs one on every
commit checks it itself": how it checks is not shown.

### Chapter 10, Rules and reports

**S37 [10; question 5].** "A report names a sample, not every violator. It lists at most 20". It does not say how
to get them all, presumably a query with the rule's condition. "nothing audits on its own ... a regular audit
is an operator's job" is clear. A one-line recipe (a cron job calling `audit`) would help.

### Chapter 11, Migrations

**S38 [11; question 4].** "Nothing runs the backfill for you ... until it completes every read of an old record
converts." The cost of that conversion on every read, and whether queries over a half-backfilled type are
correct and complete, are not said. Neither is whether two backfills, or a backfill and a writer, can run
concurrently.

### Chapter 12, Data modules and notes

**S39 [12; question 1].** "It is refused for a field with a default, a list of values (enforced or not) or a
stored index that files records by it." I could not work out what "a stored index that files records by it"
means for a semantic field. This is the first mention of indexes on semantic types (S34).

**S40 [12 against 5 and 6; question 3]. Is a default code or data?**

* Chapter 12: "Behaviour still needs a release. An intent, a maintained aggregate or a default is code."
* Chapter 5 calls `currency` "a data default".
* Chapter 6 lists defaults with labels and meanings among what a later module may change.

That a constant default counts as "code" and cannot be in a data module is surprising, and no reason is given.

### Chapter 13, Richer models

**S41 [13; question 5]. Chapter 13 has no limits for what it teaches.** "What is deferred, and why" lists what is
not built (weak entities, OCL, behaviour diagrams). It says nothing about the limits of what the chapter *does*
add: multiplicity bounds, enumerations, abstract and disjoint types, relationship keys and lifecycles. For
example: are bounds checked under concurrency? Can a lifecycle be changed with entities mid-life? The section
equivalent to "What this does not do" is missing for this chapter.

**S42 [13; question 1].** "the choice between attributes-and-relations and an underlying fact model is kept as
it is". As a SQL programmer I did not know what "an underlying fact model" is, and the glossary does not define
it.

### Chapter 13a, Relationships with identity, and valid time

**S43 [13a; question 1].** "a commit that changes an end with a key reads the end's atoms". Is that a cost (reads)
or a conflict width (it declares all the atoms, in the queries tutorial's chapter 6 sense)? For a busy order with
many lines, the difference matters.

**S44 [13a; question 5].** "Converting them is a migration that is not built yet" and "Splitting ... or merging
... is not built yet" are honest. They leave a reader who already has stored relationships with no path at all.
Saying "declare a new identified relationship and copy the atoms" (if that works) would give one.

**S45 [13a; question 2].** "lineage-bound role": the glossary has `lineage` and `binding`, but the phrase itself
only by combination. "`get` of a handle reads the record as stored, whatever its period: a cell is one record."
I could not tell whether this means `get` ignores `valid_at`. I think so, and it surprised me.

### Chapter 14, One truth, many consumers

**S46 [14; question 4].** "What the model does not decide" repeats chapter 0's three limits and adds nothing about
the capstone itself. I expected limits about consumers outside `proto_db`: a dashboard that cached last week's
figure, a BI tool that cannot read the model (chapter 15 says the server "is not a SQL or BI endpoint"), and an
export already sent. Those are exactly the copies chapter 14's experiment cannot reach.

### Chapter 14a, A model over a legacy system of record

**S47 [14a; question 5].** This is the most useful limits section for my persona, and each limit says who must
act ("the job is your code", "the job must keep it"). One gap: "A sync is many commits ... one refused row would
then refuse all of it" states the trade-off, but not the middle way (batches, a refused-row queue).

**S48 [14a against 0 and the README; question 3].** "The mapping is a copy the model does not check" and "copies
stages as the CRM spells them, so a stage outside the model's list is refused". This is consistent. It does show
that on this path chapter 0's "facts no rule covers are only as good as whoever wrote them" becomes "only as good
as the mapping". The README's summary of 14a ("what it loses") does not list the mapping.

### Chapter 15, An agent over the model

**S49 [15; question 5].** "It does not authenticate ... whoever can start it with `--agent-name carla` can make
proposals in Carla's name." It does not say what to do: restrict who can start the server, run one server per
person, or check the host. "It is not a SQL or BI endpoint" also offers only the format spec or JSON trees,
which a BI tool cannot use. For my persona this means no reporting tool can read the system of record. That
deserves to be said as a limit of `proto_db`, not only of the server.

### Chapter 15a, Evaluating an agent

**S50 [15a; question 1].** The limits are clear and well judged. There is one small gap: "as the agent
experiment's protocol does" relies on a term that is in the glossary ("agent experiment"), but the protocol
itself is not reachable from the tutorial.

---

## Limits I expected as a system-of-record buyer and did not find (question 4), consolidated

**S51 [all chapters; question 4].** In order of how much they would block adoption:

1. The right to erasure of personal data (S14).
2. A unique constraint on an entity field (S9).
3. Whether raw writes bypass structural rules (S1).
4. Access control beyond "outside the model": no per-user or per-row permissions, and `sensitivity` covers the
   agent only (S11).
5. No SQL or BI access (S49).
6. Query cost and indexes for semantic queries (S34).
7. Growth of the history with no pruning: every version is kept forever (implied by 7 and 11, never stated as a
   cost).
8. Bulk loads: one commit per row in 14a, and the 1,024 fine-read escalation of the complete tutorial.
9. The clock and time zone of `committed_at` and of `valid_at`'s "today" (S30).
10. Backup and restore: in the complete tutorial's chapter 7, but not pointed to from any semantic limits
    section.
11. Concurrent acceptance of statements: two people accepting conflicting statements at once. Chapter 9 says a
    conflict is reported, but not whether a race is possible.

````

## Report of reader D, second task, verbatim

````markdown
# Expert review of the semantic model tutorial's limits (reader D, widened)

Persona: query planning and isolation, plus semantic layers (dbt Semantic Layer/MetricFlow, LookML), knowledge
graphs (RDF, OWL, SKOS, SHACL, PROV), data catalogs, temporal databases (valid time against transaction time) and
MCP.

Read: `docs/tutorial/semantic-model/README.md`; for each chapter 00 to 15a its opening and its limits section
("What this does not do", or the chapter's equivalent: 01 "What a declaration does not enforce", 02a "What the
language does not have", 04 "What is not checked", 06 "What a module cannot change", 13 "What is deferred, and
why", 13a "What it costs, and what it does not do", 14 "What the model does not decide", 15 "What the server does
not do", 15a "What this measures, and what it does not"). I read more where I needed it: 00 "What 'source of
truth' means, precisely" and "Where this sits", 01's screening example, 13 "Relationship keys", 13a in full, 14
"Where should a metric live?", 14a "What the copy loses", 15 "The boundary" and "Verified queries".

No source, spec, test or decision log was read, and none of the tutorial's scripts was run. I wrote two scratch
programs, using only API the chapters show (`semantic(tr)`, `operations.query`, `tr.get_mutable`/`set_mutable`
from the complete tutorial's chapter 3, `relate`, `supersede`, `valid_at`, `snapshot_at`). They import the
tutorial's example modules (`erp_model`, `erp_sales`, `erp_pricing`) on a `MemoryStorage`:

* `<scratch>/sem_probe.py`: how the agent screen handles personal attributes,
  and raw writes against structural rules;
* `<scratch>/sem_probe2.py`: what a lineage role reads with no date, its caveat,
  and the input `supersede` and `valid_at` accept.

Tags: **[1]** a limit stated wrongly, imprecisely or overstated; **[2]** a limit an expert expects that is
missing; **[3]** a contradiction with another chapter, the README or what a chapter shows; **[4]** a term used in an
unusual sense without saying so; **[5]** what to do instead is missing where a builder needs it. Each finding says
how I checked it: **text**, or **scratch**.

---

## The one that matters most

**S1. [1][3] Structural rules are not checked "on every path that writes": a raw cell write bypasses every one
of them.** (scratch, `sem_probe.py`)
The claim is made in many places. The README: "the database checks data against its structural rules at every
commit". Chapter 0, point 3: "A write that breaks a structural rule is refused, on every path that writes,
whoever wrote the program". Chapter 4's opening: "checked on **every** path that writes". Chapter 4's "What is not
checked": "The value type is checked on every write path". Chapter 6: "it holds on every write path". Chapter 13:
"enforced on every path that writes".
What I ran: in a database with `erp_model` installed, `tr.set_mutable(name, tr.get_mutable(name).with_(probability=Decimal("2")))`
commits through `db.run`, and the deal then reads probability `2`, though the invariant `probability_range` is
structural and chapter 0 shows this exact value refused through the session. `with_(number="seven")` also commits,
although chapter 1 shows `number` with an enforced value type refused as `erp.Opportunity.number.value_type`.
Only chapter 3 admits a raw write, and only for maintained aggregates ("A raw write of an opportunity's cell
(`tr.set_mutable`) changes the amount and leaves the pipeline where it was"). The guarantee is "checked on every
write made through a semantic session". That is a real guarantee, but a different one: any program or tool that
holds a transaction is a path that is not covered, and the database cannot tell afterwards that it happened.
Every list of limits (00, 01, 04, 06, 13) should state it. The fix a builder needs **[5]**: say how to keep raw
writers out (the plain API stays open to any program that opens the database), and whether an audit can
re-validate the structural rules over a version to find such writes. Chapter 10's `audit` is shown only for
operational rules.

## README and chapter 0

**S2. [3] "Every change of meaning is attributed and kept" (README; chapter 0, point 4) is contradicted by
chapters 5 and 9.** (text)
Chapter 5: "A later module may change what a computed attribute computes, with no reason recorded ... the only
trace is a second module in the element's provenance". Chapter 9: "It does not require attribution. A commit
without one is stored, and reads `None` in the history". So a module install can redefine `expected` with no
author and no reason. The README sentence holds for statements (chapter 9), not for code modules. Qualify it there,
and in chapter 0's point 4.

**S3. [1] Chapter 0's table, "Data catalog" row: "its descriptions are checked against that data at commit".**
(text)
This is overstated. What is checked is the structural rules (and, per S1, only on session writes). Most of a
description is not checked: meanings, units, unnamed `Enum`s (chapter 1), `__key__` on an entity (1a), `on_delete`
(chapter 2), and the words of a definition against its expression (chapter 0's own last limit). Chapter 1's "What
a declaration does not enforce" exists because most of a declaration is description. The row should say "its
structural rules are checked".

**S4. [2] Chapter 0's knowledge-graph comparison leaves out SHACL, the standard this design actually resembles.**
(text)
The row contrasts the model with OWL ("a rule is a check that refuses or reports, not an inference; no
reasoner"). That contrast is right, but the W3C standard for closed-world validation of a graph against shapes,
with `sh:Violation`/`sh:Warning`/`sh:Info` severities and validation reports, is SHACL. It maps closely onto
structural against operational rules, levels and validation reports (chapter 10). A knowledge-graph reader will
look for SHACL first; naming it would place the design more precisely than OWL does. Also missing from the row
**[2]**: there are no global identifiers (IRIs) and no export, so the model cannot be linked to an outside
vocabulary even by reference. "No RDF export" says part of this.

**S5. [1] Chapter 0's table, semantic-layer row: "changes of meaning are attributed statements in the database, not
commits to a repository".** (text)
This presents the difference as a gain in accountability. A dbt or LookML change goes through a repository's
authenticated commits, usually a reviewed pull request, and often signed commits. Here an attribution is "declared,
not authenticated" (chapter 0's own first limit, and chapter 9), and the acceptance policy belongs to whichever
process opens the database (S20). On authorship, the repository workflow is the stronger of the two. The row should
say what is actually gained: the statement lives with the data and is read as of a version. It is not a stronger
record of who made the change.

**S6. [3] Chapter 0's "What the model does ... agents that propose while people accept" is weaker than presented.**
(text)
"People accept" holds only because the MCP server has no `accept` tool (chapter 15). Any Python process that opens
the database can accept, under any name (chapter 9: no authentication; the policy is the process's own). The
boundary is the tool list of one server, not a property of the database. Chapter 15's "The boundary" is precise
about this; chapter 0's summary is not.

**S7. [4] "Ontology" (README, chapter 0's first paragraph: "derive the data from the ontology").** (text)
In the field, "ontology" brings OWL semantics with it: open world, classes defined by axioms, inference. The model
here is closed-world and has no reasoner, which chapter 0's table says three sections later. The README uses the
word in its first sentence with no qualifier. "Schema of record with meanings", or one clause ("an ontology in the
sense of a closed, checked schema, not an OWL one"), would stop a knowledge-graph reader from misreading it.

**S8. [1] Chapter 0's limit "`coverage` gives the source of an entity's newest version, not of each value" is right
and well put.** (text)
What a builder needs **[5]** is missing: how to get per-value provenance when it matters (from history, entry by
entry, as chapter 14a's `amounts_of_deal_1` does). The chapter says only that coverage is "a report to run on
demand".

## Chapters 1 and 1a

**S9. [4] "Key" (`__key__`) means two things, and on an entity type it does not mean uniqueness.** (text)
In 1a, `__key__` "says which fields identify an entity ... it is not checked. Two members with card 1 are both
stored". In chapter 13 a relationship's `__key__` is enforced at commit, but only among the relationships that one
entity of the first role holds. Everywhere else in the field, "key" implies uniqueness (candidate key, primary key,
`owl:hasKey`). 1a flags the first sense, which is good. Two things are still missing:
* **[2]** a statement that the semantic model has no uniqueness constraint on an entity attribute at all (a login,
  an e-mail, a card number);
* **[5]** what to do instead. The plain model has `EqualityIndex(unique=True)` (complete tutorial, chapter 5); can
  a semantic type use one? If not, the only pattern is keying something by the value. 1a says only that chapter 13
  "shows a key that the commit does enforce, on a relation".
This is the first constraint an ER or SQL modeller writes, and the gap should be in chapter 1's "What a declaration
does not enforce".

**S10. [4] "nil" (chapter 1: "nil and an unset field stay allowed").** (text)
"nil" is Smalltalk/Lisp/Ruby; in Python it is `None`. The tutorial elsewhere has `None`, `MISSING` (queries
tutorial), `UNKNOWN` and `NO_VALUE` (chapter 10): five words for absence, with "nil" appearing once, undefined. Use
`None` and point to chapter 10's table of absence.

**S11. [2] Chapter 1 and 1a: personal-data screening is robust, but its scope is not stated.** (scratch,
`sem_probe.py`)
1a's limit ("`sensitivity="personal"` withholds the name from the agent interface only ... not access control") is
correct. I tried to leak a personal attribute through the agent interface, and `operations.query` refused every
use: `where` on `name`; `where` through a relation (`owner.name` from deals); `order_by` on it; `group_by` on it;
`aggregate` `min` over it. A `select` of `contact.name` silently drops the column. That is stronger than the text
claims, and the text should say so: "any tree that reads the attribute, for any purpose, is refused". Missing
**[2]**:
* there is no row-level restriction: an agent sees every entity, with only some attributes hidden;
* the screen protects nothing through other channels: history, notes (S28), dry-run samples (chapter 11 says so),
  and the usage log (chapter 15a shows that the log stores whole trees, with the constants an operator's own
  verified queries bind).

## Chapter 2 and 2a

**S12. [3] `on_delete` is catalogued and does nothing (chapter 2), contradicting chapter 13's scope rule.** (text)
Chapter 13: "a meaning nothing checks or computes must not sit in the catalog as if it were a contract". Chapter 2:
"A role's `on_delete` is catalogued and nothing acts on it". 2a lists `on_delete` among the governance fields of
the catalog. Either `on_delete` should be flagged in `describe` as inert (as `values_enforced: False` flags an
unnamed `Enum`), or chapter 13's rule should admit the exceptions. An unnamed `Enum` and an entity `__key__` are the
same kind of exception, mitigated only where `describe` carries an enforcement flag.

**S13. [2][5] "No entity is deleted" (chapter 2), with no word on erasure.** (text)
An expert reads this together with chapter 7 ("old versions stay readable"), chapter 11 ("Retiring is not erasing
... stays in every earlier version") and the `sensitivity="personal"` marking. Personal data, once committed, can
never be removed from the database. A data-protection request (GDPR article 17, and its equivalents elsewhere) has
no answer. That is the limit a builder of a CRM or ERP on this design most needs to know, and no chapter states it
or says what to do (keep personal data outside, keep it encrypted with a destroyable key, or hold it in a store that
can forget).

**S14. [3] Chapter 14a's "a deal removed from the CRM is still in `proto_db` until a job that compares both sides
removes it" contradicts chapter 2's "No entity is deleted".** (text)
The job cannot remove it. What it can do is unlink it, or set a state the model declares, which chapter 2 names.
14a should say which, and that the "removed" deal stays an entity.

**S15. [5] Chapter 2: "Two relations that state the same fact are not kept in step ... nothing checks that a quote
goes to the deal's contact, and nothing would."** (text)
No alternative is given, and chapter 3 forbids the obvious one: "A rule checked at every commit that reads another
entity is refused". So the builder cannot declare `quote.recipient == quote.opportunity.contact` as a structural
rule. Can it be an operational rule found by an audit? Say which, or say that the model cannot state it.

**S16. [5] Chapter 2: "A role bound to a version keeps that version, mistakes included" gives no way out.** (text)
13a then builds exactly the way out: an identified relationship read with `binding="lineage"`, and
correction-in-place against `supersede`. Point to it from here.

**S17. [3] 2a's "What the language does not have" is not the complete list that other chapters treat it as.**
(text)
Chapter 8 links it as the list of missing words ("each is a word the language is missing ([what the language does
not have])"), and chapter 0's table links it for the ratio and the join on values. It lists four items. Missing from
it but stated elsewhere:
* one aggregate per tree, and no condition on a group's result (`HAVING`) (chapter 8);
* no offset (chapter 8);
* no conditional, no text or date functions, so no time grain (chapters 3 and 0);
* no quantifiers (`exists`, `all` reserved; chapter 3), which also means no "users with no deals" except perhaps
  through a count, never shown.
A reference page that is cited as the list must be the list.

## Chapter 3

**S18. [5] "nothing ever re-sums the relation to notice" (a raw write leaves a maintained aggregate wrong).**
(text, and scratch for the raw-write path)
No recovery is offered: no verify or rebuild call. The only full computation is the seed when a module adds an
aggregate (chapter 6). A builder needs either a check (compare the stored aggregate with an unmaintained aggregate
of the same expression, which the language can state) or a rebuild. Say which exists. Together with S1, a raw
writer can leave both the rules and the aggregates wrong with no trace.

**S19. [1] "The choice between a maintained and an unmaintained aggregate is the only lever" (concurrent changes
under one owner).** (text)
Within the semantic model this is presumably true. The complete tutorial's chapter 5, which chapter 3 relies on,
teaches the general remedies for a hot unit: split it into units that do not conflict (a key each, a counted set).
Say that none of them applies to a maintained aggregate, if that is the case. "The only lever" otherwise reads as
having forgotten them.

## Chapters 5 and 6

**S20. [2][5] Chapter 5: two modules that set the same free field, or that redefine a computed attribute, are "not
reported".** (text)
What a builder needs is a way to detect it. 2a describes a catalog comparison whose `changed` list includes
`expression`; chapter 5 could point to it as the check to run after an install. As it stands, the limit names a
silent failure and leaves it silent.

**S21. [1][5] Chapter 6: "Deploy the module's code everywhere before installing it" against "A process whose code
declares a listed module differently from the stored catalog ... is refused".** (text)
For a *new* module the advice is sound: unlisted code is harmless. For a new version of an installed module (the way
chapter 5 says a module evolves), a process that runs the new code before the install declares the listed module
differently, and is refused, while a process that runs the old code after the install is refused as well. The
chapters do not say how a module upgrade rolls out across several processes without a window in which some of them
are refused, or whether an additive change counts as "differently". A builder of a multi-process deployment needs the
procedure.

## Chapter 7 and the temporal chapters

**S22. [3] Chapter 7: "The modules of then run today's code" contradicts chapter 0's "reads of data as of an earlier
version with the definitions of that time".** (text)
The definitions stored in the catalog (expressions of the neutral language) are of that time. Anything written in
Python is not: a computed attribute given as a Python callable (chapter 3: "What needs more is a Python callable";
2a: "a computed attribute written in Python, whose code the catalog does not hold"), a behaviour method, a label.
So chapter 0's claim, repeated as a differentiator in its comparison table, holds only for definitions in the
expression language. What to do **[5]**: chapter 7 says "a report that must reproduce an old behaviour needs the
code of its time", but not how to get it (pin and record module versions with each report? keep Python out of
definitions that reports read?).

**S23. [1][3] A lineage-bound role read with no date reads at "today's date", so a version no longer fixes the
answer.** (scratch, `sem_probe2.py`)
13a: "A session without a date reads every period, except through a lineage-bound role, which reads at today's
date". What I ran: an agreement valid from 2026-01-01, superseded from 2030-01-01. A quote's `current.price` with no
date reads 10. With `valid_at=2031-01-01` it reads 99, and as-of an older snapshot with no date it reads 10. So the
same version, read with no date, will answer 99 from 2030 on, with no commit in between. That contradicts chapter 8's
premise ("what a query reads ... makes its answer a fact about one version") and chapter 0's "answers that name the
version they are true of".
Moreover, the query's caveat is `valid_time_unrestricted` (measured), although the lineage hop *was* restricted, to
the wall-clock date. The caveat misdescribes the read. Also unstated: whose clock and which time zone define
"today". The fix **[5]**: say that reproducible reports always pass `valid_at`, and make the caveat say "read at the
current date".

**S24. [2] 13a's limits leave out what a temporal-database reader expects.** (text, and scratch for the
`supersede` instant)
Measured: `supersede` refuses a change instant outside the atom's current period. The limits section states some of
the rest (period per record, not per field; no split or merge). Missing:
* **No sequenced ("portion of") update.** A correction that holds only for part of a period ("the price was wrong
  from March to May") must be built by hand from `supersede` calls, if it can be built at all. SQL:2011's
  `UPDATE ... FOR PORTION OF` is the reference point.
* **A correction in place rewrites the whole period.** It is a transaction-time change of a valid-time record, fine
  for a typo but not for a partial correction.
* **No temporal referential integrity.** Nothing relates a quote's date to the period of the agreement it names.
* **Aggregates over a type with a period.** Is a maintained `Aggregate` over periods time-sliced, or does it sum
  every period? Without a date, a query mixes periods (with a caveat); for a maintained aggregate there is no query
  and so no caveat.
* **Clock and time zone** for `kind="datetime"` (13a names only `kind="date"`, though `valid_at` accepts a datetime
  "of the kind of the periods").

**S25. [4] "Lineage" (13a).** (text)
In data catalogs and semantic layers, "lineage" is data lineage: where a derived value came from (dbt's lineage
graph, OpenLineage). Here it is the succession chain of valid-time records ("June's agreement succeeds January's").
A catalog reader will misread `binding="lineage"` and `lineage(agreement)`. Say so where the word is introduced, or
use "succession".

**S26. [4] "Atom" means two different things across the tutorials.** (text)
In 13a (and chapter 2) an atom is a relationship record with no identity of its own. In the queries tutorial's
chapter 7, "A stored object is an *atom*" (any stored object, counted by `atom_cache_stats`). 13a's cost note, "An
identified atom is a cell: one more stored object per atom", reads oddly to someone who learnt the other sense.

**S27. [1] Chapter 7's limit "A version says when the database learned a fact, not when it happened" is precise.**
(text)
It is exactly the transaction-time/valid-time distinction, and it is good. One missing piece **[2]**: as-of reads are
by version reference; is there an as-of by timestamp ("the database as it was at 2026-03-31 23:59")? Reports are
usually asked by date, and the chapter's own limit says that `committed_at` is the commit time, which invites the
question.

## Chapters 9 to 12

**S28. [3] The "why" of a data correction lives in a note, which no model reader can see.** (text)
13a records the reason of a price correction as `note(agreement, "correction", "...")`. Chapter 12's limit: "A note is
invisible to the model's readers. No query tree, rule, aggregate or `describe` reads it, and the agent server ...
does not show it". Attribution carries agent, on-whose-behalf, activity and source, but no reason. Statements carry a
reason, but they are for changes of meaning, not of data. So the tutorial's question "who changed it, and why?" has
an answer for definitions only. For a corrected fact, the why is in a namespace the agent and every query ignore. A
builder needs to be told where a data change's reason belongs **[5]**.

**S29. [1][5] Chapter 9: "`describe` names both under `conflicts` and applies neither, until a person resolves
it."** (text)
"Applies neither" is clear for a definition's words. For a `defined_concept` (chapter 14's revenue), two conflicting
accepted statements leave the concept with what expression? Do queries that use it fail, fall back to the previous
statement, or compute nothing? A consumer needs to know, and the operator needs to know how to detect such a state
before reports run.

**S30. [1] Chapter 9: "The acceptance policy is the process's, not the database's" is stated, but its consequence
is not.** (text)
Its consequence for governance: one process opened with a permissive policy can accept anything, including a data
module (chapter 12) that changes the model for every process, and no process can tell that a stricter policy was
bypassed. Together with "It does not authenticate", the review workflow of chapter 15 ("a reviewers' queue under a
stricter acceptance policy") is advisory. Say so where the policy is introduced, and say what to do (one writer
process holds the policy; other processes open read-only?) **[5]**.

**S31. [4] "Audit" means three things.** (text)
* Chapter 6: an install is "audited against the stored entities first" (a pre-check of a stricter declaration).
* Chapter 10: `audit(rule)` evaluates an operational rule over one version and stores a validation report; a rule
  "of level `audited`" is one checked only when someone calls it.
* The governance meaning every reader brings: an audit trail, a record of who did what. The tutorial delivers that
  meaning through attribution and history, and calls it something else.
The glossary defines it, but the chapters use "audit" and "audited" in all three senses within a page or two
(chapter 14: "an audit finance runs"). A note in chapter 10 would do.

**S32. [4] "Precondition" and "intent" collide with the concurrency vocabulary of the complete tutorial.** (text)
Chapter 4's "intents with preconditions": a domain operation and the condition under which it applies. The complete
tutorial's chapter 5, which chapter 3 here relies on, uses "precondition" for what a read leaves to be checked at
commit, and "intention" for a recorded write. A reader of both meets "intent precondition" against "precondition of a
read", and "intent" against "intention", in adjacent chapters. Database readers also know "intent lock" (IS/IX). One
sentence in chapter 4 disambiguating them is owed.

**S33. [4] "Statement" (chapter 9) is not an RDF statement.** (text)
In RDF a statement is a triple. Here a statement is an attributed, versioned assertion about one model element,
closer to RDF reification, a nanopublication or a Wikidata statement with qualifiers (and chapter 9 does have
"qualifiers"). A knowledge-graph reader will expect the RDF sense; one line would place it.

**S34. [1] Chapter 12: "Behaviour still needs a release. An intent, a maintained aggregate or a default is code".**
(text)
A default value is data (`default="silver"` in chapter 5's `KeyContact`), not behaviour. Presumably the limit means
that a default is applied by code at create time, or that a computed default is a callable. As written it is wrong
for a constant default. Say which defaults a data module may not declare and why.

**S35. [2] Chapter 11: conversions on read have a cost and an interplay that the limits omit.** (text)
Until the backfill completes, "every read of an old record converts". Missing:
* what that costs on a hot path;
* whether a `where` or `order_by` over a converted field compares converted values (it must, for the answer to be
  right), and what that does to any stored index that files records by the old value (chapter 12 mentions "a stored
  index that files records by it" as a reason to refuse a promotion, so indexes are in play);
* whether a maintained aggregate over a field whose type a migration changes stays correct.

## Chapter 13

**S36. [1] "What is deferred, and why" lists one item (weak entities); the deferral list an ER/UML/OWL modeller
expects is longer.** (text)
Several limits appear only scattered across the tutorial:
* uniqueness on entity attributes (S9);
* constraints that read another entity (chapter 3 refuses them at commit);
* cascades and deletion (chapter 2: `on_delete` inert, no deletion);
* temporal constraints (S24);
* quantifiers (chapter 3);
* n-ary relationships, if they are not supported (the chapter's examples are binary plus data, and it does not say).
A section titled "what is deferred" that lists one item, when the others are each refused somewhere else, gives a
false impression of completeness. Collect them, with a link each.

## Chapter 14 and 14a

**S37. [2] Chapter 14's "What the model does not decide" only repeats chapter 0's three limits; the chapter's own
limits are missing.** (text)
Expected:
* a `defined_concept` is "evaluated at each read" (the metric table), so a concept used in a hot query has a cost
  that a maintained aggregate would not; and is a concept ever indexed?
* a `replace` changes the figure for every live consumer at once, with no deprecation window or versioned metric
  name. A consumer that needs the old definition must read as of a version, and a verified query that uses the
  concept changes its answer (15a shows this after the fact);
* the words of a code-declared aggregate can be replaced by statement while its expression cannot (the metric
  table), which is chapter 0's last limit ("the words of a meaning are not checked against its expression")
  becoming a designed path. An agent reads the words.
The chapter is the capstone; its limits section should not be a back-reference.

**S38. [2] Chapter 14a: the copy's staleness is not signalled to its readers.** (text)
The limits cover deletions, mapping, non-atomic syncs and refused rows; "What the copy loses" covers writes that
bypass `proto_db`, history between syncs and upstream authorship. Missing: an answer from the copy names a
`proto_db` version, not the legacy state or the time of the last sync. A caveat, or a recipe for one ("as of sync
N, at time T"), is what a builder would add; nothing says the model can carry it. Also missing:
* transaction time in the copy is sync time, not the legacy write time, so chapter 7's "when the database learned it"
  becomes "when the job copied it";
* the copy cannot be written back: a correction made in `proto_db` is overwritten by the next sync, or refused, and
  the two systems drift. That is the drift the tutorial was written against, now built in.

**S39. [5] Chapter 14a: "A sync is many commits, not one state ... One commit for the whole sync would be atomic, and
one refused row would then refuse all of it."** (text)
That is the trade-off, stated well. What to do is left open: batches, or a staging root committed and then swapped,
or recording a sync marker that readers check. One recommended pattern would help.

## Chapters 15 and 15a (MCP)

**S40. [2] Chapter 15's "What the server does not do" omits the risks an MCP builder checks first.** (text)
* **Transport and authorization.** The chapter uses the stdio transport only. MCP defines authorization for HTTP
  transports (OAuth 2.1). The server has no per-user identity: one `--agent-name` per process, so every end user of
  a host shares one attribution and one view. "It does not authenticate" is stated; that every user of the host
  sees the same data, with no row-level restriction (S11), is not.
* **Prompt injection through data.** Titles, notes promoted to fields, meanings and statement texts proposed by
  other agents are returned to the language model verbatim. The server does not mark them as untrusted content. A
  builder must treat every tool result as data, not instructions; the chapter should say so.
* **Resource limits.** Nothing is said about a query's size, time or cost limits. An agent can ask for a whole
  extent, and the usage log records `response_bytes` but nothing caps it.
* **Which MCP features are served.** Tools only? Are resources and prompts served, and does the server send
  `listChanged` when the model changes? (The chapter shows another process following a change by re-asking, which
  is fine, but the protocol question is unanswered.)

**S41. [1] Chapter 15: "whoever can start it with `--agent-name carla` can make proposals in Carla's name (never
acceptances: there is no tool for that)".** (text)
Accurate for the server. Chapter 15a shows the trust of a verified answer as `"verified_by": {"agent": "carla"}`,
and that attribution is equally self-declared (chapter 9). So the "verified" an agent shows its user means "accepted
by a process that called itself carla". Say it where `trust: verified` is introduced.

**S42. [4] "Verified" (trust `verified`, "verified query").** (text)
In the field, "verified" suggests proven correct. Here it means a person accepted the tree as the agreed way of
asking: what Looker and dbt call "certified" or "endorsed", and what Snowflake calls a "verified query" too (so the
usage has precedent). Chapter 15a's "The same result, not the same definition" shows that a verified figure can be
matched by a tree that states something else. One sentence ("verified = accepted by an owner, not proven") would
prevent over-trust.

**S43. [2] Chapter 15a: on a question covered by a verified query, the agent can call the ground truth itself.**
(text)
The recorded run calls `("query", {"tree": {"verified": ids["won_by"], ...}})` (15a), and chapter 15 offers
`verified_queries` as a tool. For such a case, the score measures whether the agent *selected* the right verified
query (and bound its parameters), not whether it can compose an answer. "The agent must not see the set" protects the
questions, not the answers. The limits should say that a score on settled questions is mostly a retrieval score, and
that composition is measured only by questions whose verified query is withheld from the agent.

**S44. [1] Chapter 15a's limits are otherwise precise and honest** (one sample per run; five questions measure
nothing beyond themselves; the policy sentence is not graded; no model grades another). (text)
One addition **[2]**: no confidence interval or minimum set size is suggested, and "4 of 5" is printed with no
uncertainty. A sentence on how many questions and runs make a figure worth comparing would turn "repetition is the
operator's" into guidance **[5]**.

---

## Summary per item of the brief

* **(1) Limits stated wrongly or overstated:** S1, S3, S5, S6, S8, S19, S21, S23, S29, S30, S34, S36, S41, S44.
* **(2) Missing limits:** S4, S9, S11, S13, S17, S24, S27, S35, S37, S38, S40, S43, S44.
* **(3) Contradictions:** S1, S2, S6, S12, S14, S17, S22, S23, S28.
* **(4) Terms in an unusual sense:** S7, S9, S10, S25, S26, S31, S32, S33, S42.
* **(5) What to do instead, missing:** S1, S8, S9, S13, S15, S16, S18, S20, S21, S22, S23, S28, S29, S30, S39, S44.
  Sections that do say what to do, and well: 0 (`check_answerable`: split the question), 5 (evolve by a new version
  or an extension), 6 (deploy the code first, for a new module), 8 (keep a zero divisor out with `where`; use a
  checked query), 9 (check attribution in the application), 10 (schedule audits; filter violators in the question),
  11 (rename again; new field for a join), 14a (the job keeps the refused-rows list), 15 (`--checked`), 15a (run
  several times).

````

