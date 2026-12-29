# The tutorials as an immersion: gap analysis and plan

Date: 2026-12-29. Branch `tutorials-immersion`. The maintainer's request: "Read the protoBaseST tutorials, which
improved a lot over proto_db's originals. Take proto_db's tutorials down the same path, with the same depth and
intent, so that someone who does not know the subject gets an immersion in the concepts and topics. Match, improve
and complete as needed."

This document is the study and the plan. It was written and committed before any chapter changed.

## 1. What was read

- protoBaseST (`docs/tutorial/` of the Smalltalk sibling, read-only): the README; storage chapters 1 to 20; the
  model track `model/` (M0 to M10 and M12, the glossary, `reading-smalltalk.md`); `erp.md`, `gemstone.md`,
  `soil.md`; the concept guide `docs/concepts/`; the learner reviews `model/reviews/2026-12-phase0.md`,
  `phase2.md`, `phase3.md` and `reviews/2026-12-phase4.md`; the guards under `tests/docs/`
  (`tutorial_chapters_sync.sh`, `model_glossary_order.sh` and the rest).
- proto_db at this branch's HEAD (`641137d`, version 2.0.0rc7.dev0): `docs/tutorial/` (chapters 1 to 11, the
  queries tutorial, the semantic model tutorial 0 to 15a and its glossary), `examples/tutorial/`, and the tests that
  keep them honest (`tests/docs/test_markdown_tutorials.py`, `tests/unit/test_semantic_tutorial_modules.py`,
  `tests/integration/test_examples.py`); `docs/design-principles.md` and `docs/decisions.md`.

## 2. What protoBaseST's tutorials do that proto_db's do not

The semantic model tutorial of proto_db and protoBaseST's model track share an origin: proto_db's already states
each concept first, works a simple, a realistic and an edge example, asks the model, has "the copy that drifts" and
ends with exercises and worked solutions. The gap is mostly elsewhere: in proto_db's **complete tutorial**
(chapters 1 to 11) and its **queries tutorial**, which read as a guided reference, and in the apparatus around all
three tutorials.

### 2.1 Motivation first

Every protoBaseST model chapter, and its rewritten storage chapters 5 and 6, open with **The problem**: a concrete
situation in the running ERP where the obvious way fails, or where the truth is in two places and they disagree.
Then **the idea, in plain words**, and only then **its name**. A reader meets the need before the mechanism, and the
term after the idea.

proto_db's chapter 5 does this (whole-root locking, where it fails, the model). Chapters 1 to 4 and 6 to 10 start
from the API: "This chapter installs...", "A query is built with...". The reader is told what to type before being
told why anyone would want it.

### 2.2 One fixed shape per chapter

protoBaseST's model chapters have seven parts under fixed headings, in this order: the problem; three examples
(simple, realistic, at an edge); ask the model; the copy that drifts; where Python sees the same thing; exercises
with worked solutions; what this does not do. A reader learns where to look, and a reviewer can tell what is
missing. The storage chapters that were rewritten (5 and 6) follow the same shape, with "Ask the database" and a
"pitfall" box for the reader's prior habits.

proto_db's complete tutorial chapters have no common shape: no exercises, no "what this does not do" (only
chapter 5 has "Limits"), no "ask the database", and only chapter 5 shows the obvious solution and its failure.

### 2.3 Bridges from what the reader already knows

protoBaseST names its two readers (a Smalltalker who knows GemStone or Soil, and a programmer who knows some Python
and neither Smalltalk nor ontologies) and writes for both: a "For a Smalltalker" paragraph says where an idea looks
like something known, where the likeness holds and where it stops; `reading-smalltalk.md` is a key for the other
reader.

proto_db says nothing about who it is written for, and never bridges from the reader's likely background: SQL and
an ORM, or ZODB, Python's own object database.

### 2.4 Comparisons with other systems

`gemstone.md` and `soil.md` map another system's concepts, one table row each, to what protoBaseST does, does
differently or does not do. They cite their sources, mark what could not be confirmed **(not verified)**, say where
the other system is stronger, and offer protoBaseST as standing in a tradition, not as a better product.

proto_db has one comparison, with semantic layers and knowledge graphs, in semantic chapter 0. Nothing maps a
relational database, an ORM or ZODB to `proto_db`.

### 2.5 A glossary with an order, and a guard

protoBaseST's model glossary gives each term a plain definition, the chapter that teaches it and the nearest idea
the reader already knows; `tests/docs/model_glossary_order.sh` fails when a chapter uses, in prose, a term taught
by a later chapter, and when a term's chapter never uses it. A newcomer reading in order never meets a word before
its chapter.

proto_db's semantic glossary has the term and the chapter that teaches it, unchecked. The complete tutorial has no
glossary at all, although it introduces about seventy terms (root, base, precondition, conflict unit, planner,
pager, durability mode, term, lease...).

### 2.6 Ideas before code

protoBaseST's concept guide (`docs/concepts/`, seven pages) states the ideas without code and ends with a map from
each idea to the chapter that makes it run. Semantic chapter 0 plays that part for proto_db's model; nothing plays
it for the database itself.

### 2.7 The reader's path

protoBaseST's README says, for each reader, where to start, what to read alongside, and what can be skipped. The
model track's README has "For whom", "How each chapter works", "Where to start". proto_db's semantic README has
reading paths; the complete tutorial's README is a list of chapters, and still says "2.0.0rc5".

### 2.8 Reviews by readers

Each protoBaseST chapter was read by two fresh reviewers playing its two readers, who reported every sentence they
could not follow, every term needed before it was taught, what they could do at the end, and an answer in their own
words to the chapter's central question. The reports are kept verbatim, with a table of what was done about each
finding. proto_db's tutorials have never been reviewed that way.

### 2.9 Honesty about what is checked

protoBaseST says, on its index page, what a machine checks (the quoted code is the program's; the programs run) and
what it does not ("The prose is not checked by a machine"). proto_db's machinery is stronger (every `Output` is
compared with what the code printed, and each chapter is a generated, self-checking script), but the tutorials do
not say what is left unchecked.

### 2.10 What proto_db already does better

- **Every figure is run.** A protoBaseST chapter quotes a program; a proto_db chapter *is* the program, and an
  `Output` that differs from what the code printed fails the suite.
- **Measured claims** carry their hardware and are asserted as properties when timing varies (`Sample output`).
- **Depth that protoBaseST lacks** (section 4).

## 3. Topics protoBaseST covers that proto_db's tutorials do not

- **What is refused, and why** (protoBaseST chapter 12): one place that lists the refusals and the property each
  protects. proto_db's refusals are spread over chapters 2, 5 and 7. Plan: an "At an edge" example and a "What this
  does not do" section in each chapter; no new chapter.
- **The ideas behind cluster mode, with no code** (protoBaseST chapter 13: why share, the obvious lock on the
  storage, members and majorities, terms as ballots, leases, why timing never decides safety, fencing). proto_db's
  chapter 10 starts three nodes and stops at the read choice. Plan: chapter 10 gains "The problem" and an "ideas"
  part in plain words before its code, accurate to `docs/source/coordinator-protocol.rst`.
- **The cost of a version** (protoBaseST chapter 8) is in proto_db's chapter 2 (structural sharing, measured);
  kept.
- **Two languages, one directory** (protoBaseST chapter 11): protoBaseST reads and writes proto_db's files. Plan: a
  sentence in chapter 7 (the format) and in "Where to go next", stated only as far as protoBaseST's own documents
  say it.

## 4. Topics proto_db has that protoBaseST lacks, which keep their depth

None of these is shortened. The rewrite reorganises the complete tutorial's chapters around a problem, and adds
sections; it removes no example and no figure.

- Chapter 5's full precondition model: the conflict-unit table run line by line, one level only, blind writes, the
  checked reference, check-and-add with four ways of checking existence, unique indexes, `Database.run`.
- Chapter 7: durability modes, a process killed mid-commit, `verify`, backup and restore, damage that is loud, the
  format upgrade.
- Chapter 8: parents in C3 order, registry modules, `_super`, an explicit reload, as-of reads with the modules of
  their time.
- Chapter 9: vector search with backends, `near` combined with ordinary conditions.
- The queries tutorial: LINQ front end, aggregates and joins, the planner and `explain()`, pagination, range, vector
  and custom indexes, what a plan declares under concurrency, measured pitfalls.
- The semantic model tutorial, chapters 8 to 15a: one question as one tree, statements and attribution, rules and
  reports, migrations, data modules and notes, richer models, identity and valid time, a legacy system of record,
  one truth followed by many consumers, an agent over MCP, evaluating an agent.

## 5. The plan

### 5.1 The shape of a complete-tutorial chapter

Chapters 1 to 10 of the complete tutorial take this shape, under these headings, in this order. The structure guard
(5.6) checks the headings.

```text
# N. Title

[Tutorial](README.md) · [Glossary](glossary.md) · previous: ... · next: ...

One paragraph: where the story is, and the question this chapter answers.

## The problem
A concrete situation in the ERP (Ann, Bob and Cy at work), where the obvious way fails or the truth ends up in two
places. Then, in bold, "The idea, in plain words." and "Its name.", which links each new term to the glossary the
first time it is used. Optionally "If you know SQL or an ORM." (and, where it helps, "If you know ZODB."): where the
likeness holds and where it stops.

## Examples
### 1. Simple: ...
### 2. Realistic: ...
### 3. At an edge: ...
(every block of the old chapter is kept, in one of these, or in a later section)

## Ask the database
The question a person or a program answers from the database itself (history, explain(), the conflict's unit,
verify, installed_modules ...), with the code.

## The copy that drifts
The tempting way of keeping this truth by hand or outside the database (a denormalised name, a lookup dictionary
kept beside the collection, a version counter, an audit table, a second copy of an embedding), what goes wrong, and
what proto_db does instead. Run, where a few lines can show it.

## Exercises
Two or three, each with a worked solution that runs: a python block and its Output.

## What this does not do
The limits, honestly, with links to the reference pages and the decisions.

## What to take away
Three to five bullets.

Depth: ... · Next: ...
```

Rules for the prose, from protoBaseST's reviews:

- why before how; the idea in plain words before its name; one new idea at a time;
- no term before the chapter that teaches it (the glossary guard checks it); a forward reference says the idea in
  plain words and names the chapter, not the term;
- every claim is accurate to the code at HEAD; when unsure, run it; no API is invented;
- the running story is the ERP of `erp_app.py`: users Ann, Bob and Cy, groups, persons, opportunities;
- professional English; short sentences; no marketing.

### 5.2 Chapter by chapter, the complete tutorial

| Chapter | Match | Improve | Complete |
| --- | --- | --- | --- |
| 0. The ideas (new, `00-the-ideas.md`, no code) | protoBaseST's concept guide | | Seven ideas in plain words (values that never change; versions and history; a transaction is a snapshot plus intentions; what a commit checks; identity that outlives a value; indexes that are part of the value; the model kept in the database), each mapped to the chapter that makes it run |
| 1. First database | the problem: an application's state, and what happens when two people write it | the four nouns become the problem's answer, named after the idea | ask the database (`history`, `list_databases`); the copy that drifts (state kept in process memory and saved by hand); exercises; what it does not do (no server, no SQL, one process opens a file space) |
| 2. Values and collections | protoBaseST's "the trap" (a change discarded silently) | the trap first; structural sharing measured kept | the copy that drifts (a mutable cache of a stored value); exercises; refusals at an edge (unsupported values) |
| 3. Modelling | the problem: a renamed user whose old name is copied in every deal | values against entities made a story | ask the database (`describe`); the copy that drifts (the denormalised owner name); exercises; limits (no per-attribute merge, the plain model checks nothing) |
| 4. Indexes and queries | protoBaseST's "the obvious solution: walk", "keep the lookup yourself" | the planner explained before `explain()` | the copy that drifts (a lookup dictionary kept beside the collection); exercises; limits |
| 5. Concurrency | its shape already | add the missing parts only | ask the database (the conflict's unit); the pitfall for SQL programmers (isolation levels, `SELECT ... FOR UPDATE`); exercises; "Limits" and "The two deliberate gaps" become "What this does not do" |
| 6. Time | the problem: last Tuesday's pipeline, who changed deal 5 | | the copy that drifts (an audit table filled by triggers); exercises; limits (no valid time here: semantic 13a) |
| 7. Durability and operations | protoBaseST's chapter 10 framing (how a version is published) | the format section rewritten for the current release | ask the database (`verify`); the copy that drifts (a backup never restored); exercises; limits |
| 8. Extensible models | protoBaseST M8's "compared with inheritance" | | the problem (a CRM module that must not edit the sales module); ask the database (installed modules, load order); exercises; limits |
| 9. Vector search | | | the problem (deals like this one); the copy that drifts (embeddings kept in a separate vector store); exercises; limits (exact against approximate, numpy) |
| 10. Cluster | protoBaseST chapter 13's ideas, in plain words, before the code | | the problem; ask the database; exercises; limits |
| 11. Where to go next | | updated map | the new pages |

New pages beside the chapters (names chosen so the chapter parser ignores the ones without code):

- `docs/tutorial/glossary.md`: every term of the complete tutorial, with a plain definition, the chapter that
  teaches it and the nearest SQL or ORM idea (a help, not an equivalence).
- `docs/tutorial/coming-from-sql.md`: a relational database and an ORM (tables, rows, transactions, isolation
  levels, locks, migrations, triggers and audit tables, `EXPLAIN`), mapped to `proto_db`.
- `docs/tutorial/coming-from-zodb.md`: ZODB, the closest Python system (persistent objects, `transaction.commit()`,
  conflict errors and resolution, BTrees, FileStorage and packing, ZEO, historical connections), mapped the same
  way. Every statement about ZODB cites its source or is marked **(not verified)**; where ZODB is stronger, the page
  says so.

### 5.3 The queries tutorial

Its chapters keep their content and gain, each: a "The problem" opening (one ERP question the chapter makes
answerable), exercises with worked solutions, and "What this does not do". The README gains "For whom" and a
reader's path. The structure guard checks the three headings only, so the chapters keep their own sections.

### 5.4 The semantic model tutorial

It already has the shape. It gains, where a chapter lacks one, a "What this does not do" section, accurate to the
code (protoBaseST's seventh part), and its README states what is checked and what is not. Its chapter files are not
renamed. `15-agent-over-the-model.md` is edited as little as possible (only a "What this does not do" section if it
lacks one; it has "What the server does not do", which is kept as it is), because the parallel branch adds sections
to it.

### 5.5 The tutorials' index and the repository README

`docs/tutorial/README.md` is rewritten: what the three tutorials are, for whom, how a chapter works, what is checked
by a machine and what is not, reading paths (a newcomer; a SQL or ORM programmer; a ZODB user; a builder of agents),
the chapter list with chapter 0, the glossary and the two comparison pages. The repository README's chapter list
follows it.

### 5.6 Keeping it honest

- `tests/docs/test_markdown_tutorials.py` already runs every chapter, compares every `Output` and checks every
  generated script; new chapters and exercises run under it unchanged.
- A new `tests/docs/test_tutorial_glossary.py`, after protoBaseST's `model_glossary_order.sh`: the complete
  tutorial's glossary parses, is sorted, lists no term twice; a chapter 1 to 10 does not use, in prose, a term taught
  by a later chapter; a term is used in the chapter that teaches it. Prose is the text outside fenced blocks, inline
  code and HTML comments. An ordinary English word that happens to be a term is exempted in its paragraph by
  `<!-- glossary-ok: term -->`, never to use a concept early. Chapter 0, chapter 11, the README and the comparison
  pages are not checked: they map what is to come.
- A new `tests/docs/test_tutorial_structure.py`: the complete tutorial's chapters 1 to 10 have the headings of 5.1
  in order; the queries chapters have "The problem", "Exercises" and "What this does not do".

### 5.7 A learner review

After the rewrite, chapters 0 to 5 of the complete tutorial are read by two fresh reviewers, as protoBaseST's were:
persona A, a Python programmer who knows SQL and an ORM and has never used an object database; persona B, a
programmer who knows ZODB. Their reports go verbatim into `docs/tutorial/reviews/2026-12-complete-tutorial.md`,
with what was done about each finding.

## 6. Room for the agent-facing features of the parallel branch

A parallel branch is adding principals and scopes (who may see what), authenticated attribution, refusal codes and
hints, dry run, intents applied by agents, impact reports and an HTTP MCP demo. None of it exists on this branch, and
none of it is documented here. The structure leaves their place:

- **Semantic model tutorial, after chapter 15 and 15a**: a chapter **16, "Who may see what, and who answers for
  it"** (principals, scopes, authenticated attribution), and, if needed, a chapter **17, "An agent that acts"**
  (intents applied by agents, dry run, impact reports). The semantic README groups chapters 15 and 15a under a heading
  of their own, "The agent", to which these are appended. The numbering guard
  `test_the_semantic_model_chapters_are_numbered_00_to_15` will need `range(16)` raised by that branch; this branch
  does not touch it.
- **Chapter 15** keeps its sections and their order; refusal codes and hints, dry run and the HTTP MCP demo are
  sections the other branch adds to it. A lettered companion (`15b-...`) is another place for the HTTP demo; the
  companion guard (`["01a", "02a", "13a", "14a", "15a"]`) would then need that branch's update.
- **Complete tutorial**: nothing of these features belongs in it. Chapter 11's map has a line for the semantic
  chapters on agents, which will cover the new chapters without an edit.
- **Glossary of the semantic tutorial**: the other branch adds its terms (principal, scope, refusal code, dry run,
  impact report); no term of this branch's glossary takes those names.

## 7. Renames

None. Every existing page keeps its file name, so links from the other branch, the README and `docs/source` stay
valid. The new pages are `docs/tutorial/00-the-ideas.md`, `docs/tutorial/glossary.md`,
`docs/tutorial/coming-from-sql.md`, `docs/tutorial/coming-from-zodb.md` and the review under
`docs/tutorial/reviews/`. If a later step renames anything, it is listed here.

## 8. Not done, and why

- **The learner review covers chapters 0 to 5 of the complete tutorial** and the two comparison pages, not chapters 6
  to 11, the queries tutorial or the semantic chapters' new sections. Those were checked by their writers against the
  code and by the guards, not by readers; a second review round is the next step. *Done in the follow-up (section
  10).*
- **No concept guide beside chapter 0.** protoBaseST has seven concept pages; chapter 0 states the eight ideas on one
  page, and the semantic tutorial's chapter 0 does the same for the model. A page per idea was judged more than a
  newcomer needs before chapter 1.
- **The semantic glossary is not guarded for order.** The complete tutorial's glossary is; the semantic tutorial's
  glossary has a different format (headings, not a table) and its chapters were not audited for terms used early.
  Extending `tests/docs/test_tutorial_glossary.py` to it is a separate task. *Done in the follow-up (section 10).*
- **The queries tutorial has no "Ask the database" or "The copy that drifts" part.** Its chapters are deep
  references on one subject each; they gained the problem, exercises and limits (5.3), not the full shape.
- **Chapter 15 of the semantic tutorial is untouched** (section 6), and so is 15a.
- **Statements that will change with the parallel branch.** Semantic chapter 9's "What this does not do" says that
  attribution is declared, not authenticated, and chapter 11's that a dry run previews only a proposed migration:
  both are true here and will be wrong once authenticated attribution and dry run land. Chapter 7 prints the format
  versions the code reads and writes, so a new format version changes its `Output` and the test names the line.
- **A gap in the code found while writing** (semantic chapter 3, "What this does not do"): a maintained aggregate
  whose condition or term reads through a member's relation (`contact.company`) is accepted, and its stored total does
  not move when the related entity changes; the unmaintained form of the same aggregate does. The chapter states it;
  a guard in the code is left to the maintainer. *Fixed in the follow-up (section 10, decision D126).*

## 9. Review of the work

What was done, against the plan:

- **5.1, 5.2.** Chapters 1 to 10 of the complete tutorial have the shape, checked by
  `tests/docs/test_tutorial_structure.py`. Every block and figure of the old chapters is kept. Chapter 0
  (`00-the-ideas.md`), the glossary (69 terms, `tests/docs/test_tutorial_glossary.py`), `coming-from-sql.md`
  and `coming-from-zodb.md` (sourced, with **(not verified)** marks) are new. Chapter 11 maps the new pages.
- **5.3.** The queries chapters have "The problem", exercises and "What this does not do"; the README a reader's
  path.
- **5.4.** Twelve semantic chapters gained "What this does not do"; seven already had an equivalent section and kept
  it. Chapters 15 and 15a are untouched. The README groups them under "The agent" (section 6).
- **5.5.** The tutorials' index, the repository README's tutorial section and `docs/source/tutorials/complete.rst`
  are rewritten.
- **5.7.** The learner review of chapters 0 to 5 is in `docs/tutorial/reviews/2026-12-complete-tutorial.md`: two
  personas, 98 findings, each fixed or answered, the reports verbatim.

Writing against the code corrected statements the old chapters made or the plan assumed: a file space is shared by
several processes on one machine (the plan had assumed one process at a time); `close()` does not flush pending
records; a `HashDictionary` refuses list keys like a `Dictionary`; an AVL tree of 10,000 entries is 14 to 18 levels
deep; the planner uses an index on a collection of one member; a pager's token names its snapshot and query.

Renames: none (section 7).

Verification, at `f661b85`, with the free-threaded CPython 3.14.6 of the maintainer's venv, run serially:

- the documentation tests (`tests/docs`, `tests/unit/test_semantic_tutorial_modules.py`,
  `tests/integration/test_examples.py`, `tests/static`): 241 passed, 2 skipped (both need a full git checkout, not a
  worktree);
- the full suite (`tests/unit tests/property tests/conformance tests/docs tests/contracts tests/static
  tests/integration/test_examples.py`): 9643 passed, 6 skipped, 6 xfailed, in 34 minutes.

## 10. Follow-up (2026-12-29)

Four items section 8 left, done on this branch after `07665f9`:

1. **The code gap is closed (decision D126).** Composition refuses a maintained aggregate whose term or `where`
   reads beyond its member: a path through a role bound by identity or lineage, or an aggregate or a `via` evaluated
   on the member, directly or through computed attributes (`compose._beyond_member`). The message names the path and
   the ways out (keep the value on the member, or `maintained=False`); a version-bound role is still read through.
   Tests first reproduced the stale total (`tests/unit/test_semantic_compose.py`, the module `acme_through_role`).
   Semantic chapter 3 shows the refusal with `examples/tutorial/erp_customer_pipeline.py`, a module that never
   installs.
2. **The ERP enforces its deal stages.** `erp_model` declares `stage` with the named, enforced enumeration
   `erp.Stage`. The chapters that discussed stages show the refusal (complete 3; semantic 0, 1, 2a, 8, 13, 14a, 15);
   a membership's `role` is now the example of a list that is only described. Chapter 15 changed only where its
   outputs and the sentences about the stages required it.
3. **The second review round**, of chapters 6 to 11, the queries tutorial and the semantic chapters' limits, is in
   `docs/tutorial/reviews/2026-12-second-round.md`: four readers (two newcomers, two experts), 490 findings, each
   disposed of, the reports verbatim, and the code behaviours the review uncovered (listed there for the maintainer;
   none was changed in the library).
4. **The semantic glossary is guarded for order** by `tests/docs/test_semantic_glossary.py`, the complete
   tutorial's guard adapted to a heading-per-term glossary (the first `Taught in` link names the chapter; chapters
   follow file-name order, so `01a` comes after `01`; the text of a link to a chapter is not prose). The chapters it
   flagged were fixed: a glossary chapter corrected where an earlier chapter really teaches the term, a forward use
   reworded in plain words, or an ordinary English word escaped.

Verification of the follow-up, at `46fdc79`, with the free-threaded CPython 3.14.6 of the maintainer's venv, run
serially:

- the documentation tests (`tests/docs`, `tests/unit/test_semantic_tutorial_modules.py`,
  `tests/integration/test_examples.py`, `tests/static`): 244 passed, 2 skipped (both need a full git checkout);
- the full suite (`tests/unit tests/property tests/conformance tests/docs tests/contracts tests/static
  tests/integration/test_examples.py`): 9653 passed, 6 skipped, 6 xfailed, in 32 minutes.

Left open: chapter 15, which changed where the enforced stages required it, so the parallel branch's edits to it
may need a merge.

The library behaviours listed in the second review's record ("What the review found beyond the text") were then
fixed in the library, each with a decision, and the chapters that stated them as limits were corrected: `flush`
durability (D127), a `change_type` and the maintained aggregates over it (D128), opening a path that holds no space
(D129), conflicting defined concepts (D130), the caveat of a lineage hop read without a date (D131), vector query
refusals (D132), and the `Sort` above an index read in key order (D133). Left as they are, by the brief: installed
modules cannot change their declarations (R263), there is no erasure of personal data, and an entity's `__key__`
is not a uniqueness rule (no decision says it is: the spec and D84 make it the entity's rendering in messages; only
a relationship's `__key__` is a uniqueness rule).

## 11. Merge into the agent-ready branch (2026-12-29)

This branch was merged into `agent-ready` (decisions D112-D125, chapters 16 and 16a). What the merge decided:

- **Decision numbers.** The tutorial review's decisions, first numbered from D150 to stay clear of the other
  branch, are D126 to D133, in the same order, so the log is contiguous after D125. Every reference was renumbered.
- **`create=` and `read_only=`.** `FileStorage(path, read_only=True)` opens an existing space only: a missing
  directory or one without `space.root` is refused and nothing is created, and `read_only=True` with `create=True`
  is refused (D124 and D129 state it). The agent-ready callers that start a space pass `create=True`; the HTTP
  server, and the stdio server with `--read-only`, open the storage read-only.
- **Section 6, done.** Chapters 16 and 16a are listed under "The agent" in the semantic README, their terms are in
  the glossary with their "Taught in" links, and the glossary guard covers them. Its chapter-link pattern no longer
  spans a blank line, which had left part of chapter 15 unchecked. "Scope" is the glossary's "scope declaration,
  scoped session", since the earlier chapters use "scope" in its ordinary sense and for a qualifier's scope.
- **Section 8's statements that would change.** Chapters 0 and 9 now say that a commit made with a key records who
  presented it beside the declared attribution (W5, D117), and chapter 15's limits point to chapter 16. Chapter
  11's "a dry run previews only a proposed migration" is still true and is unchanged. Complete chapter 7 shows
  format 9 and protocol 18.
- **The temporary-directory check** of `tests/integration/test_examples.py` runs each script with a private
  `TMPDIR`, so a concurrent run elsewhere no longer fails it.
