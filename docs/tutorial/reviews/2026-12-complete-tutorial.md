# Learner review of the complete tutorial, chapters 0 to 5 (December 2026)

The learner review of section 5.7 of the
[tutorial immersion design](../../superpowers/specs/2026-12-29-tutorial-immersion-design.md), after the reviews of
protoBaseST's tutorials. **The maintainer has not reviewed the chapters;** this review was made by two reviewers
played by fresh subagents, with no other context. No outside reader has reviewed them yet.

## Protocol

Two fresh subagents were dispatched in parallel with one brief: read, in order, `docs/tutorial/README.md`, chapters
0 to 5 and the glossary, and the comparison page for their background; read no source code, spec or test; modify
nothing; a chapter's script may be run. Report (1) every place they could not follow, quoting the sentence; (2) every
term needed before it was explained; (3) what they could do at the end; (4) in their own words, from chapter 5 alone,
(a) why Ann and Bob, who change different deals of one dictionary, both commit, and (b) why two transactions that each
check that the login `dee` is free and then add it cannot both commit, and what decides the unit they conflict on;
(5) where prior knowledge helped or misled; (6) any statement they believe is wrong.

- **Persona A:** a Python programmer who knows SQL (PostgreSQL) and an ORM, and has never used an object database.
  Read `coming-from-sql.md` too.
- **Persona B:** a Python programmer who has built applications on ZODB for years, and knows little about relational
  isolation levels. Read `coming-from-zodb.md` too.

They read the chapters at commit `81461ab`. Their reports are below, verbatim. Every finding was checked against the
code (the facts that decided a disposition were run), then fixed in the text or answered by a sentence of it.

## Answers to the acceptance question

Both answers to (a) and (b) are right. Each says that a transaction records, per key it read or wrote, what it relied
on and what it wants; that the commit checks only those against the newest version and applies the change to it; and
that a check of existence is a read whose unit (a key, an index group, the whole collection) follows from how the
check was made. Both also found, unprompted, that the unit of a query follows from its plan, and the plan from the
size of the data; the chapter had implied it in a code comment only (A7, B36, fixed).

Each answer was vague where the chapter was: neither could say, from the first examples, why assigning the dictionary
back to its root does not replace it (A2, B12: the rule was stated only at the end of example 3), nor whether writes
count toward the escalation to the whole collection (B14: they do, checked by running 2,000 writes). Both are fixed.

## What the review changed beyond the findings

Checking the findings against the code corrected three statements no reviewer could have caught: the depth of an AVL
tree of 10,000 entries is 14 to 18 levels, not 14 to 19; the planner already uses an index on a collection of one
member (only an empty one is scanned), so the comment "50 existing members: enough for the planner to use an index"
was wrong; and a pager's token names its snapshot and query, not "where it stopped". A probe written to check A4 first
seemed to show a read that was not checked; it had rewritten an equal value, which keeps a precondition true, as the
chapter says. With a real change the read conflicts.

## Disposition of persona A's findings

| # | Finding | Disposition | Where |
| --- | --- | --- | --- |
| 1, 24 | "A short history" (rc4, rc5, D73) cannot be followed | Fixed: removed from the problem; one plain note for readers of earlier releases closes the limits | `05-concurrency.md`, What this does not do |
| 2 | Why assigning the dictionary back does not replace the root is said only at the end | Fixed: stated right after the idea, with what `get_root_object` alone records (`ROOT_PRESENCE`) | `05-concurrency.md`, The problem |
| 3 | The `insert_at` row's parenthesis | Fixed: who takes `WHOLE` and what refuses it | `05-concurrency.md`, the conflict units |
| 4, 32 | "Two transactions conflict when" is blind to commit order | Fixed: the column is "The later commit is refused when an earlier one ...", with a paragraph on order; the glossary's "conflict unit" too | `05-concurrency.md`; `glossary.md` |
| 5, 39 | "The lookup returned the leads themselves", for a `count()` | Fixed: a lookup declares its group, members' content included, whatever is done with the result; for a count it is an extra, safe conflict | `05-concurrency.md`, Reading the results |
| 6 | When `unit` is `None`; which unit kinds | Fixed: the four cases, and all fourteen `UnitKind` members | `05-concurrency.md`, Ask the database |
| 7, 37 | The unit of a check depends on the plan | Fixed: said where the results are read and beside the check-and-add table, with a block that shows a lookup and a scan; the wrong comment on 50 members corrected | `05-concurrency.md` |
| 8 | "The retry of a duplicate" is not a retry | Fixed: relabelled "a later duplicate, run alone" | `05-concurrency.md`, check and add |
| 9 | A collection inside a cell | Fixed: a dictionary in a cell is one `CELL` unit, run | `05-concurrency.md`, One level only |
| 10, 36 | "A list ... has no order" contradicts Python | Fixed: the rule is the database's key order (decision D17), not a property of lists; which values may be keys | `02-values-and-collections.md`, At an edge |
| 11 | "Atom" unexplained | Fixed: "one link of a relationship", explained | `03-modelling.md` |
| 12 | `STAGES` never shown | Fixed: the seed's rules, printed | `03-modelling.md`, example 2 |
| 13 | "Resumable token" | Fixed: what the token names and how a pager is resumed | `04-indexes-and-queries.md`, A stable report |
| 14 | The 12 of exercise 1 is not printed | Fixed: both estimates printed | `04-indexes-and-queries.md`, Exercises |
| 15 | Which indexes the seed builds | Fixed, in plain words (the term is chapter 4's) | `03-modelling.md`, example 2 |
| 16 | `quotes` absent from the excerpt | Fixed: the excerpt shows it | `03-modelling.md` |
| 17 | "LINQ" | Fixed: explained at first use in chapter 4; chapter 3 says it in plain words | `03-modelling.md`; `04-indexes-and-queries.md` |
| 18, 25 | `Invariant`, the level "structural" | Fixed: defined before the output that shows them | `03-modelling.md` |
| 19 | `.entity` explained 200 lines later | Fixed: where `s.get` is introduced | `03-modelling.md` |
| 20 | `binding="version"` | Fixed: explained and run (a renamed person, the quote keeps the old name) | `03-modelling.md`, At an edge |
| 21 | `remove_mutable` | Fixed | `05-concurrency.md` |
| 22 | `snapshot_ref` deferred | Answered: the chapter says the idea in plain words and names chapter 6 | `05-concurrency.md` |
| 23 | `ProtoLockingError` against "no locks" | Fixed: the family name of the concurrency errors; no lock on data is taken | `05-concurrency.md`, Ask the database |
| 26 | "Cell" linked again in chapter 5 | Answered: a reminder link, harmless | |
| 31 | Prior knowledge that misled: `set_root_object` as a table update; ORM change tracking; version columns; "no locks"; read-only `with` blocks; `READ COMMITTED` | Fixed or answered by 2, 33, 34, 35, B19; change tracking is chapter 2's trap | |
| 33 | "Nothing waits" against `space.lock` | Fixed: no locks on data, nothing waits during the work, commits checked and published one at a time | `00-the-ideas.md`; `05-concurrency.md`; `coming-from-sql.md` |
| 34 | "The analogue of `READ COMMITTED`" | Fixed: a plain description of a `Snapshot` against a transaction's base | `05-concurrency.md`; `coming-from-sql.md` |
| 35 | An ORM's version column is per row | Fixed | `05-concurrency.md`; `coming-from-sql.md` |
| 38 | `set_at(k)` alone takes `KEY` | Fixed: the check decides what the retry does | `05-concurrency.md`, check and add |
| 40 | 14 to 19 levels | Fixed: an AVL tree, 14 to 18 levels, both bounds justified | `02-values-and-collections.md` |
| 41 | The escalation at 1,024 is only in the limits | Fixed: a row and a run block (2,000 writes conflict on `WHOLE`) | `05-concurrency.md`, the conflict units |

## Disposition of persona B's findings

| # | Finding | Disposition | Where |
| --- | --- | --- | --- |
| 1 | What makes a cell differ from a root | Fixed: a record can hold a handle to a cell, never to a root; listed, read and conflicting differently, each checked | `03-modelling.md`, example 1; `00-the-ideas.md`, idea 5 |
| 2, 50 | Lists "have no order" | Fixed, as A10 | `02-values-and-collections.md` |
| 3 | Which tree | Fixed: an AVL tree, binary, one key per node, not a wide-bucket BTree | `02-values-and-collections.md` |
| 4, 48 | Cell identity: namespace, concurrent creation, the model's cell names | Fixed: names are per database; two concurrent `new_mutable` of one name conflict on `CELL`; the semantic model names cells by type and a UUID | `03-modelling.md` |
| 5, 22 | `.entity` | Fixed, as A19 | `03-modelling.md` |
| 6 | Is a maintained aggregate a hot spot? | Fixed: concurrent changes under one owner conflict on its cell and are retried | `05-concurrency.md`, What this does not do |
| 7, 24 | `binding="version"`, `Invariant`, "structural" | Fixed, as A18 and A20 | `03-modelling.md` |
| 8, 23 | `STAGES` | Fixed, as A12 | `03-modelling.md` |
| 9, 25 | Resumable token | Fixed, as A13 | `04-indexes-and-queries.md` |
| 10 | The 12 | Fixed, as A14 | `04-indexes-and-queries.md` |
| 11, 30 | "A short history" | Fixed, as A1 | `05-concurrency.md` |
| 12, 46 | A value kept from an older transaction | Fixed: example 3 runs it (the commits in between are erased) and states the rule, read and derive in the transaction that writes (principle P2) | `05-concurrency.md`, At an edge |
| 13 | What `get_root_object` of a collection costs | Fixed, as A2 | `05-concurrency.md` |
| 14 | Do writes count toward 1,024? | Fixed, as A41 | `05-concurrency.md` |
| 15, 26, 53 | `READ COMMITTED` | Fixed, as A34 | `05-concurrency.md` |
| 16 | "Building and saving" against publication | Fixed: what is done outside the lock, under it, and what a refusal leaves (records reachable from no version) | `05-concurrency.md`, What this does not do |
| 17, 28 | "Internal order form" | Fixed, as A6 | `05-concurrency.md` |
| 18, 29 | `ProtoLockingError`, "lock cells" | Fixed, as A23; the Depth line says "a cell used as a lock on work outside the database" | `05-concurrency.md` |
| 19 | Transactions left open | Answered: an open transaction registers nothing in the space and holds no lock, only memory | `05-concurrency.md` |
| 20 | "Write skew" | Fixed: defined in plain words where check and add explains it, and in the ZODB page | `05-concurrency.md`; `coming-from-zodb.md` |
| 21 | "Index group" | Fixed: defined in chapter 4 and in the glossary | `04-indexes-and-queries.md`; `glossary.md` |
| 27 | `snapshot_ref` | Answered, as A22 | |
| 31 | "Snapshot" in two senses | Fixed: a transaction's base against a `Snapshot` object, where the deliberate gap is stated | `05-concurrency.md` |
| 32 | The ZODB path front-loads terms | Answered: each is linked to the glossary, whose definitions the reader found enough | |
| 34 | Could not write a module of one's own | Answered: chapter 3 points to the semantic tutorial's chapter 1a | `03-modelling.md` |
| 43 | Nested collections are one unit, against ZODB intuition | Fixed: said in the short version of the ZODB page | `coming-from-zodb.md` |
| 44 | Reads have a cost | Answered: "Reading is declaring" in chapter 5, and the `readCurrent` row of the ZODB page | |
| 45 | A record inside a record stores a version | Fixed: said at the edge example | `03-modelling.md` |
| 47 | A refused commit ends the transaction | Answered: chapter 1 shows it (`is_active` false) | `01-first-database.md` |
| 49 | "No locks" overstated | Fixed, as A33 | |
| 51 | The duplicate labelled as a retry | Fixed, as A8 | |
| 52 | "Different keys always commit" is overgeneral | Fixed: the row gives its three conditions | `coming-from-zodb.md` |
| 54 | "No update is ever lost" needs a caveat | Fixed: chapter 0 states the condition, chapter 5 runs the case | `00-the-ideas.md`; `05-concurrency.md` |
| 55 | The lookup "returned the leads" | Fixed, as A5 | |
| 56 | The glossary's guarantee covers only its terms | Fixed: the introduction says so | `glossary.md` |
| 57 | The glossary's "conflict unit" and the ZODB page's unit list | Fixed: the definition names the operations that take no unit; the ZODB row lists every unit | `glossary.md`; `coming-from-zodb.md` |

Findings 33, 35 to 42 of persona B and 27 to 30 of persona A report what the readers could do and where their
knowledge helped; they ask for no change.

## Report of persona A, verbatim

````markdown
# Persona A review: a SQL/ORM programmer reads chapters 0 to 5 of the proto_db tutorial

I read these files in the order the brief gives: README, chapters 0 to 5, `glossary.md` and `coming-from-sql.md`. I read no source, specs or tests, and modified no file. I ran `examples/tutorial/05_concurrency.py` and it ended with `05_concurrency: OK`, with the outputs matching the chapter.

## (1) Places I could not follow

1. **05-concurrency.md, "A short history":** "a collection written without being read was merged by replaying its operations, but only under a condition the caller could not see; and a root or a cell written without being read was compared with nothing". I have never seen rc4, so I cannot rebuild what it did or what "a condition the caller could not see" was. I read this paragraph three times and still could not follow it. It also comes before the reader has the vocabulary (blind write, intention) that would make it readable. Either move it to the end or drop it.

2. **05-concurrency.md, how `set_root_object` relates to fine units.** All through example 1, `move` does `tr.set_root_object("opportunities", deals.set_at(...))`. To me that reads as "replace the whole table". In chapter 1 the same call on `company` conflicted, and chapter 1's "copy that drifts" says "They touched different roots, so neither commit had to be refused". That taught me the unit was the root. The answer comes only at the end of example 3: "Fine-grained intentions are recorded only on the collection that `get_root_object` returned (or a version derived from it), assigned back to the same root of the same transaction." That is the single most important fact for question 4(a). While reading example 1 I could not tell why both commits succeed. Bring this sentence forward to "The idea, in plain words" or to example 1.

3. **05-concurrency.md, conflict-unit table, the `insert_at` row:** "anything changed the list (for the transaction that inserted)". I could not tell what the parenthesis restricts. My guess is that the inserting transaction holds the WHOLE unit and the appending one holds none.

4. **05-concurrency.md, the "Two transactions conflict when" column:** "either changed it" (ROOT row), "either changed it, read or not" (CELL row), "both touch key `k` and one changes it" (KEY row). Commit order matters here and the column hides it. My reading of the model is this: if the transaction that commits first only *read* key k and the second changes it, the second's precondition still holds and both commit. So the wording should be "the earlier committer changed it, and the later one read or wrote it". As written I could not predict the outcome when the first transaction only reads (see also item 31).

5. **05-concurrency.md, reading the results:** "The lookup returned the leads themselves, so their content is what it read". The code in `after_query` only calls `.count()`, which returns nothing but a number. So why does a change to a lead's amount conflict? I suspect "coarser when in doubt" (a count over an index group also takes member content), but the text explains it as if the query returned rows.

6. **05-concurrency.md:** "`unit` is `None` when a conflict is not about one unit". The chapter never says when that happens. Also "`UnitKind`: `KEY`, ... `WHOLE` and a few more": which ones, and when do I meet them?

7. **05-concurrency.md, `by_lookup` setup comment:** "50 existing members: enough for the planner to use an index". From this I learned, without the chapter saying it, that **the conflict unit of a check depends on the plan, which depends on collection size**. With fewer members the same code would conflict on WHOLE. The consequences are never stated. The table "How existence is checked" says "by an equality index on the field → the group of that index key", which is only true when the planner chooses that index.

8. **05-concurrency.md, "the retry of a duplicate: ProtoValidationError".** `db.run(unique_no_read(3))` is a new, third run after the race, not the retry of the transaction that conflicted. The label made me look for a retry that is not there.

9. **05-concurrency.md, "One level only":** "Fine units apply to the collection that is the direct value of a root." What about a collection held in a mutable cell? The table gives the cell a single CELL unit, but chapter 3 says every semantic entity lives in a cell. I could not tell whether a dictionary in a cell has KEY units.

10. **02-values-and-collections.md:** "A list or a dictionary is accepted as a value, but it has no order either, so it cannot be a key of a `Dictionary`; a tuple can." To a Python programmer, lists order lexicographically just like tuples. The same paragraph also says "Every canonical value has one stored form, one order and one equality", and lists are canonical values. These two statements contradict each other, so I could not follow the stated reason.

11. **03-modelling.md:** "`s.relate(type, **roles)` creates one atom of a relationship". "Atom" is not explained.

12. **03-modelling.md:** "Opportunity 4 was imported at stage `STAGES[4 % 3]`". `STAGES` is never shown, and neither is the rule that the seed assigns stages by `number % 3`. I later needed this to know that deal 302 is a proposal in chapter 5, exercise 2.

13. **04-indexes-and-queries.md:** "Its conditions are `[path, operator, value]` lists, a form a resumable token can describe". I don't know what a resumable token is yet. The link points to the queries tutorial.

14. **04-indexes-and-queries.md, exercise 1:** "The amount range holds 12 opportunities (the `IndexRange`'s estimate)". The code prints only the `Filter`'s estimate (6.0), so I cannot check the 12.

15. **05-concurrency.md, the seed's indexes.** Chapter 5 relies on `by_stage` and `by_amount` existing after `erp_app.seed(db)`. Chapter 4 added them by hand after `seed(..., indexes=False)`. That `seed` builds these indexes by default (and which ones: is `by_owner` included?) is only inferable.

16. **03-modelling.md, the `Opportunity` excerpt.** It has no `quotes` attribute, but `describe` prints `quotes relation to erp.Quote, many`. I guessed that `Quote` declares the inverse, but the text does not say so.

## (2) Terms I needed before they were explained

17. **"LINQ" / "the LINQ front end":** used in 03-modelling.md ("queried with the LINQ front end (chapter 4)"). It is a .NET term that many Python programmers don't know, and chapter 4 only says "LINQ-style". It is not in the glossary.

18. **`Invariant`:** 03-modelling.md, "declares that a probability is between 0 and 1 (an `Invariant`)". It is not in the excerpt, not explained, and not in the glossary.

19. **`.entity`:** used in 03-modelling.md (`...contact.entity # the handle of Pat's cell`). It is explained only at the end of exercise 2: "`.entity` is the handle of the entity a read version belongs to."

20. **`binding="version"`:** 03-modelling.md, named and not explained.

21. **`remove_mutable`:** first used in 05-concurrency.md (`retire`). Chapter 3 introduced only `new_mutable`, `get_mutable` and `set_mutable`.

22. **`tr.snapshot_ref`:** 05-concurrency.md, deferred to chapter 6 (acceptable, but used as an instruction).

23. **`ProtoLockingError`:** 05-concurrency.md, "`ProtoConflictError` (a `ProtoLockingError`, so a `ProtoDBError`)". The name contradicts "There are no locks to take", and nothing explains it.

24. **"rc4", "rc5", "decision D73":** 05-concurrency.md. Release-history terms that mean nothing to a learner.

25. **"structural" (rule level):** 03-modelling.md. Only this one level is named, and the others are deferred.

26. **"cell" in chapter 5:** chapter 5 links "cell" to the glossary as if new, though chapter 3 taught it. Not a problem, just noted.

## (3) What I could do at the end, concretely

27. These are things I believe I could do without looking back:
- Open a memory or file space, create a database, and set and read roots with `with db.new_transaction()`, `commit` and `abort`.
- Read `history()` and `snapshot_at`.
- Build records with `new_object` and `with_`. Use `Dictionary`, `Set`, `List`, `CountedSet` and `HashDictionary`, always keeping the returned value.
- Know that a dropped answer gives `committed_version is None`.
- Model an entity as a cell with handles (`new_mutable`, `get_mutable`, `set_mutable`, `handle.get(tr)`), and a fact as a version chain through `previous`.
- Install a registry module, and use `semantic(tr).create`, `relate`, `get`, `link`, `unlink`, `describe` and `catalog`. I would know that enumerations are described, not enforced.
- Add `EqualityIndex` and `RangeIndex` and store the returned collection. Write `from_collection(...).where(F.x == ...)` with `order_by`, `take`, `select` and `group_by`, read `explain()`, and use `tr.pager`.
- Write transaction functions for `db.run`, with external effects after it returns.
- Predict, for the common operations, which unit a transaction depends on.
- Make "create if absent" safe by keying the dictionary by the identifier, or with `unique=True`.
- Turn `ProtoConflictError.unit` into a user message.
- Design for contention: give a contended part a root of its own, prefer sets and counted sets for concurrent adds, and avoid `len()` and iteration in write transactions.

What I could *not* yet do confidently:
- Predict conflicts when the first committer only read (item 4).
- Predict the unit of a query on a small collection (item 7).
- Know the behaviour of collections stored in cells (item 9).

## (4) From chapter 5 alone, in my own words

28. **(a) Why Ann and Bob, who change different deals of one dictionary, both commit.** Each transaction gets its opportunities dictionary with `get_root_object`, reads one key with `get_at(n)` and writes it with `set_at(n)`, then assigns the derived dictionary back to the same root. Because the dictionary is the direct value of a root and is a version derived from what `get_root_object` returned, the transaction does not record "I replace the root". It records two things per key:
- a **precondition**: "key n still holds the exact record I read in my base";
- an **intention**: "key n becomes this new record".

At commit, Bob's preconditions are checked against the *current* committed version, which already holds Ann's change to a different key. His key's precondition still holds, so his intention is applied to that current dictionary, and the published version contains both changes. This is safe because every unit Bob depended on has the same value now as in his base. Had he started at his commit point, he would have read the same values and produced the same intention, so the outcome equals a serial execution in commit order. If both had touched the same key, the second precondition would fail (`conflict on KEY n`), nothing of that transaction would be published, and `run` would redo it on the new version.

29. **(b) Why two "check dee is free, then add it" transactions cannot both commit, and what decides the unit.** The check is a read, and a read is a precondition on whatever the check looked at, including the *absence* of dee. Both transactions read the same base, in which dee is absent, and both add dee. The first commit puts dee into exactly the part of the state the second's check covered, so the second's precondition ("no dee here") no longer holds and it is refused. Its retry sees dee and refuses with a validation error.

What decides the unit is *how the existence was checked*:
- by key (`has("dee")` on a dictionary keyed by login): KEY `'dee'`;
- by an equality-index lookup: the INDEX_GROUP of key `'dee'`. This holds when the planner actually uses that index, which on a small collection it may not;
- by a scan or `any(... values())`: WHOLE, so it conflicts with any change in the collection;
- with a declared `unique=True` index: the engine imposes the INDEX_GROUP of the written key even when nobody reads first.

The coarser the unit, the more unrelated writers also cause retries. Correctness is the same in every case.

## (5) Where my prior knowledge helped, and where it misled me

30. **Helped:**
- PostgreSQL SSI and read sets made "precondition" immediate.
- Predicate and phantom protection (index-range locking) made INDEX_GROUP and RANGE natural, including that "absence" is protected.
- The serialization-failure-plus-retry pattern made `Database.run` obvious.
- EXPLAIN and residual filters mapped one to one onto chapter 4.
- Write skew from snapshot isolation (mentioned in coming-from-sql) explained why reads must be validated.
- Knowing that two UPDATEs of different columns of one row also contend made "a record is one unit" unsurprising.

31. **Misled:**
- **`set_root_object(...)` looks like a whole-table UPDATE.** Together with chapter 1's root-level conflicts, this made me expect that any two writers to `opportunities` conflict. The truth is in example 3 (item 2).
- **ORM change tracking.** In SQLAlchemy, mutating an attribute is enough. Here a dropped answer is silently nothing. Chapter 2 handles this well, but the habit is strong.
- **"Version column".** In SQLAlchemy (`version_id_col`) and in most ORMs, the version counter is *per row*, which is a fine unit. It is also maintained automatically by the ORM for every ORM write. Chapter 5's "obvious answer" is a counter per *collection*, and the SQL note says "An ORM's version column is the obvious answer above". That made me map a per-row mechanism onto a per-table one. Coming-from-sql repeats it ("measures why a version per collection is too coarse").
- **"No locks" / "nothing ever waits".** I took this literally. But chapter 1 says commits "take turns on an operating-system lock of the file `space.lock`", and chapter 5 says "Validation and publication of one space run one at a time". There is a commit-time mutex, and commits do wait briefly. (Data is not locked, which is presumably what is meant.)
- **`with db.new_transaction() as tr:` for read-only work.** Chapter 4 uses it for pagers. Chapter 1 says a read-only transaction should be aborted. And chapter 5 repeatedly leaves read transactions unended: `db.new_transaction().get_root_object(...)` is never aborted. From SQL I worry about open transactions, so I could not tell whether leaving one open matters.
- **The `READ COMMITTED` analogy** (item 34) made me expect statement-level freshness from a snapshot read, which is the opposite of what a snapshot gives.

## (6) Statements I believe are wrong or misleading

Each item says whether it is reasoned or observed. I did not read source code or run my own experiments.

32. **05-concurrency.md table, glossary "conflict unit".** "Two transactions conflict only when they touch the same unit and one changes it", and "either changed it". These are order-insensitive. By the chapter's own rule (preconditions of the *later* committer are checked against the *current* state), a first committer that only read cannot refuse a later writer. The condition should name the earlier committer as the changer. This is reasoned from the chapter, not verified.

33. **00-the-ideas.md:** "nobody waits for a lock, because there are none". **05-concurrency.md:** "nothing ever waits for another transaction". **coming-from-sql.md:** "No transaction ever waits for another". Chapter 1 contradicts these ("commits take turns on an operating-system lock of the file `space.lock`"), and so does chapter 5 ("One ordering point per space"). Suggested wording: "no locks on data; commits are briefly serialized".

34. **05-concurrency.md and coming-from-sql.md:** reading from a `Snapshot` is "the analogue of `READ COMMITTED`". `READ COMMITTED` means each statement sees the latest committed data. A `Snapshot` is a fixed old version that is not validated. It is closer to an unvalidated snapshot read: a REPEATABLE READ/snapshot-isolation read without SSI's read tracking. Coming-from-sql's own next row says "No statement-level snapshot". The analogy points the wrong way.

35. **05-concurrency.md:** "An ORM's version column is the obvious answer above", and coming-from-sql.md ties the ORM version column to "a version per collection". ORM version columns are per row (item 31), so the per-collection counter is not what an ORM user writes.

36. **02-values-and-collections.md:** "a list ... has no order either". Python lists are ordered and comparable. The stated reason for refusing a list as a key does not hold as written, and it contradicts "Every canonical value has one stored form, one order and one equality". The real reason may be specific to `FrozenList`; the text should say so.

37. **05-concurrency.md, the check-and-add table.** "by an equality index on the field → the group of that index key" is presented as fixed. Per the chapter's own comment ("enough for the planner to use an index") and chapter 4 ("on a small collection a scan can win"), the unit can be WHOLE for the same code. That is still correct, but the table overstates how deterministic the unit is.

38. **05-concurrency.md, "by key, has(k)".** The text says the conflict comes from "how the existence was checked". But by the chapter's own table, `set_at(k)` alone already takes the KEY unit. So two *blind* `set_at("dee")` calls on the keyed dictionary would conflict without any check. The check matters for the retry's refusal, not for the conflict itself. This is reasoned from the table, not verified.

39. **05-concurrency.md:** "The lookup returned the leads themselves". The code counted them; it returned no leads (item 5). The behaviour is probably right, but the explanation does not match the code.

40. **02-values-and-collections.md:** "a balanced tree of 10,000 entries is 14 to 19 levels deep (2 to the 14th power is 16,384)". The parenthesis justifies about 14 (log2 10,000 ≈ 13.3) but not the 19 (presumably the AVL bound of about 1.44 × log2 n). It is incomplete rather than wrong.

41. **05-concurrency.md, the 1,024-precondition escalation.** "a transaction that records more than 1,024 fine preconditions on one root has them replaced by the whole collection". This is lock escalation in SQL terms, and it changes the unit of every bulk transaction. It appears only in "What this does not do" and is missing from the conflict-unit table. A reader who predicts units from the table will be wrong for bulk updates. It is an omission rather than a false statement.
````

## Report of persona B, verbatim

````markdown
# Review of the draft tutorial, as persona B (a ZODB programmer)

I read, in this order: `README.md`, `coming-from-zodb.md` (the README's reading path for ZODB users puts it first), `00-the-ideas.md`, `01-first-database.md`, `02-values-and-collections.md`, `03-modelling.md`, `04-indexes-and-queries.md`, `05-concurrency.md` and `glossary.md`, all under `/home/gamarino/Documentos/proyectos/ProtoBase-tutorials/docs/tutorial/`. I ran `examples/tutorial/05_concurrency.py`, and it ended `05_concurrency: OK`. I read no source code, spec or test, and I modified no file. Where I say something is "reasoned, not verified", I worked it out from the prose and did not run it.

---

## (1) Places I could not follow

1. **`00-the-ideas.md`, idea 5:** "`proto_db` keeps ... the second in a named place whose value a commit replaces". A root is also "a name bound to a stored value" that a commit replaces (`01-first-database.md`). I could not tell what makes a "named place" (a cell) different from a root. Chapter 3 introduces cells without contrasting them with roots. In the chapter 5 unit table, a record root (`ROOT`) and a cell (`CELL`) behave the same way. The only difference I could find is that a cell has a handle (`MutableObject`) and a root does not. No chapter says so.

2. **`02-values-and-collections.md`:** "A list or a dictionary is accepted as a value, but it has no order either, so it cannot be a key of a `Dictionary`; a tuple can." As a Python programmer, I know lists compare and sort perfectly well, and tuples work the same way. The paragraph had just said "Every canonical value has one stored form, one order and one equality", and lists are canonical values. I could not reconcile the two sentences (see 6.2).

3. **`02-values-and-collections.md`:** "a balanced tree of 10,000 entries is 14 to 19 levels deep (2 to the 14th power is 16,384)". The figures only make sense for a binary tree (the minimum height of a binary tree, up to the AVL bound of about 1.44·log2 n). Coming from ZODB, I assumed "balanced tree" meant a wide-fanout B-tree like `OOBTree`, which would be 2 to 4 levels deep. The chapter never says what kind of tree it is.

4. **`03-modelling.md`:** "`erp_app.user(login)` builds the handle of a user's cell from the cell's name, without reading it", and later "`MutableObject("user:zed")` is accepted". So a cell's identity is a string I choose. I could not find out:
   - which namespace it lives in (the database? the space?);
   - what happens if two transactions call `new_mutable("user:dee", ...)` concurrently, which is the obvious "check and add" for entities;
   - how the semantic model names the cells it creates, given that "every entity, an opportunity included, lives in a cell of its own".

   In ZODB, identity is an oid I never choose. This is the biggest gap in the model for me.

5. **`03-modelling.md`:** "`pat = next(iter(semantic(tr).get(ann).opportunities)).contact.entity   # the handle of Pat's cell`". `.entity` is explained only about 200 lines later, in exercise 2: "`.entity` is the handle of the entity a read version belongs to". Until then I could not parse the line.

6. **`03-modelling.md`:** "a *maintained* aggregate is stored and updated by every change of the relation, in the same transaction". My ZODB reflex (`BTrees.Length`, catalog counters) says this is a hot spot: two concurrent creations of opportunities owned by Ann both update Ann's `pipeline`. The chapter then says "Both commit through the same transactions and the same rules for concurrent writers (chapter 5)", but chapter 5 never mentions the semantic model, entities in cells, or maintained aggregates. I cannot tell whether two salespeople creating deals for the same owner conflict.

7. **`03-modelling.md`:** "its `Quote` binds its recipient to the person's version of that moment (`binding="version"` in `erp_model.py`)". It is never shown or explained.

8. **`03-modelling.md`, exercise 1:** "Opportunity 4 was imported at stage `STAGES[4 % 3]`". `STAGES` was never shown (it reappears as `erp_app.STAGES` in chapter 4). I had to infer its order, `lead, qualified, proposal`, from the outputs. I needed that order to check chapter 5's examples, which depend on which deals are leads.

9. **`04-indexes-and-queries.md`:** "Its conditions are `[path, operator, value]` lists, a form a resumable token can describe". I don't know what a resumable token is or why it matters here.

10. **`04-indexes-and-queries.md`, exercise 1:** "The amount range holds 12 opportunities (the `IndexRange`'s estimate)". The code prints only the root `Filter`'s estimate (6.0), so the 12 appears nowhere in the output. I had to take it on trust.

11. **`05-concurrency.md`, "A short history":** "a collection written without being read was merged by replaying its operations, but only under a condition the caller could not see". I could not tell what this means, and it reads as a changelog note for previous users rather than something a learner needs.

12. **`05-concurrency.md`:** "Fine-grained intentions are recorded only on the collection that `get_root_object` returned (or a version derived from it), assigned back to the same root of the same transaction." This implies a value remembers which transaction and root it was derived from. I could not tell what happens in two cases:
    - I derive a dictionary in one transaction and assign it in another;
    - I keep `before` (as in chapter 2's exercise 3), open a new transaction and assign `before.set_at(...)`.

    The chapter later says "A value read before `run` belongs to an older snapshot, and nothing checks it at commit", which suggests the second case silently publishes an old dictionary (see 6.6). This is exactly the kind of thing a ZODB user does: hold objects across transactions and expect invalidation.

13. **`05-concurrency.md`, unit table:** the first row covers "read or write a record, number or string root". Nothing says what `get_root_object` itself costs when the root is a collection. From the examples I worked out that it takes no unit and only the operations on the collection do, but I had to infer that.

14. **`05-concurrency.md`:** "a transaction that records more than 1,024 fine preconditions on one root has them replaced by the whole collection". It doesn't say whether writes (`set_at` takes a `KEY` unit per the table) count toward the 1,024. If they do, a bulk import of 2,000 deals conflicts with every concurrent writer of the root. That matters for imports, and I cannot tell.

15. **`05-concurrency.md`, "What this does not do":** "that is the deliberate way out, the analogue of `READ COMMITTED`." This is outside the SQL callout. As a ZODB user I don't know what `READ COMMITTED` is, so the sentence told me nothing (see also 6.5).

16. **`05-concurrency.md`:** "**One ordering point per space.** Validation and publication of one space run one at a time ... Building and saving the work does run in parallel." I don't know what "saving the work" is, as opposed to publication. Are records written to storage before validation, and then left orphaned when validation fails?

17. **`05-concurrency.md`, "Ask the database":** "`key` is the range itself (a `KeyRange`), whose bounds are kept in an internal order form, not as the amounts the query wrote". I don't know what an internal order form is.

18. **`05-concurrency.md`:** "`ProtoConflictError` (a `ProtoLockingError`, so a `ProtoDBError`)". The chapter insists "There are **no locks to take**", yet the conflict error is a "locking" error. The "Depth" line also points to "lock cells". I could not square either with "no locks".

19. **`05-concurrency.md`, Problem section and elsewhere:** `db.new_transaction().get_root_object(...)` with no `abort()`. Chapter 1 says "A transaction that only read should be aborted". `04-indexes-and-queries.md` also runs its pager reads inside a committing `with` block. I don't know what an open, never-ended transaction costs, or whether committing a read-only transaction validates its reads.

## (2) Terms I needed before they were explained

20. **write skew**, in `coming-from-zodb.md` ("Not verified": "it makes no claim that ZODB permits write skew"). It is defined nowhere and is not in the glossary. It is exactly the anomaly that chapter 5's "check, then add" is about, and it is never named there.

21. **index group / group of an index key.** It is first used in `04-indexes-and-queries.md` ("in rows produced and index groups visited", "reads every group of the stage index except the leads"). It becomes central in chapter 5 (`INDEX_GROUP`) and is mentioned inside the glossary's "conflict unit" entry, but it has no glossary entry of its own and no "Its name" definition. I understood it as "the elements sharing one key value of an equality index" only by inference.

22. **`.entity`**: used at line 321 of `03-modelling.md`, explained at line 519 (see finding 5).

23. **`STAGES`**: used in `03-modelling.md` (exercise 1) and `04-indexes-and-queries.md` (example 3), never shown (see finding 8).

24. **`binding="version"`**, `Invariant` and the rule level `structural` in `03-modelling.md`. `structural` is explained after the output that shows it ("`structural` is refused at the write"). `binding` is never explained.

25. **resumable token** in `04-indexes-and-queries.md` (see finding 9).

26. **`READ COMMITTED`** in `05-concurrency.md`, "What this does not do" (see finding 15).

27. **`snapshot_ref` / snapshot reference.** It is used in `05-concurrency.md` and deferred to chapter 6, and the glossary says "Taught in 6". The chapter at least says so.

28. **`KeyRange`, "internal order form"** in `05-concurrency.md` (see finding 17).

29. **lock cells** in `05-concurrency.md`'s "Depth" line (see finding 18).

30. **rc4, rc5, D73** in `05-concurrency.md`. These are version numbers and a decision number with no meaning for a newcomer.

31. **snapshot.** The word is defined in chapter 1 (glossary: "A read-only view of one committed version"), but chapter 5 uses it in two senses:
    - "each transaction reads one snapshot, its base", where reads *are* recorded;
    - "Reading from a `Snapshot` records nothing", where they are not.

    The glossary's analogue for snapshot is "a read-only transaction", and the transaction entry says "A snapshot of one database plus the changes". I nearly concluded that reads through my transaction's snapshot record nothing either. The distinction (a `Snapshot` object from `snapshot_at`, as opposed to a transaction's base) should be made where the deliberate way out is stated.

32. **"canonical values", "path copying", "handle", "precondition", "intention", "conflict unit".** I met all of these first in `coming-from-zodb.md`, which the README tells ZODB users to read first. They all link to the glossary, and the glossary definitions were enough to get through the page. This is not a defect, only a note that the recommended path front-loads terms.

## (3) What I could do at the end, concretely

33. I could do the following:
    - Open a space on `MemoryStorage` or `FileStorage`, create and open databases, set and read roots, and commit or abort a transaction, by hand or in a `with` block.
    - Write transaction functions for `Database.run`, keeping external effects until after it returns.
    - List `db.history()` and read any version with `snapshot_at`.
    - Build records with `new_object` and change them with `with_`. Use `Dictionary`, `Set`, `List`, `HashDictionary` and `CountedSet`, always keeping each method's returned value and assigning the last one back.
    - Recognise a "dropped answer" by `committed_version is None`.
    - Model a thing as an entity in a cell, referenced through a `MutableObject` handle, or as a value with a hand-kept `previous` chain, and say which a quote and a user should be.
    - Install the tutorial's `erp_model`, then `create`, `relate`, `link`, `unlink` and `get` entities, and ask `describe` and `catalog` what is checked.
    - Add `EqualityIndex`, `RangeIndex` and `unique=True` indexes, write LINQ queries, read `explain()`, use `group_by` and a pager.
    - For each common operation, predict its conflict unit (`ROOT`, `CELL`, `KEY`, `ELEMENT`, `POSITION`, `INDEX_GROUP`, `RANGE`, `WHOLE`), and read `error.unit` to tell a user what changed under them.
    - Design around hot units: key by identifier, give each concurrently written part its own root, use sets for membership, counted sets for counters, and a unique index for "create if absent".

34. I could not:
    - write my own semantic model module (only an excerpt, without imports, was shown);
    - generate unique identifiers or cell names without a shared counter (deferred to another tutorial);
    - know whether maintained aggregates or entity cells become hot units;
    - know how to safely port a ZODB application that keeps persistent objects across transactions.

## (4) Chapter 5 in my own words

35. **(a) Ann and Bob change different deals of one dictionary, and both commit.** Each `move` reads `deals.get_at(n)` and writes `deals.set_at(n, ...)` on the dictionary that `get_root_object` returned, and assigns it back. So the transaction records two things:
    - a precondition at the unit `KEY n` ("key n still holds the record I read in my base");
    - an intention ("key n becomes this new record").

    It does not record "the opportunities dictionary is as I read it". When Ann commits deal 8, nothing about key 9 changes. When Bob commits, the engine checks only his precondition on key 9 against the newest version, and it holds. The engine then applies his intention to the dictionary as Ann left it, indexes included, so the published dictionary has both changes.

    This is safe because every unit Bob depended on holds the same value now as in his base. Had Bob started after Ann's commit, he would have read the same things, made the same decisions and produced the same intention. The result therefore equals running Ann, then Bob, one after the other.

    The two writers also update index groups (deal 8 leaves `proposal` and enters `won`), but index maintenance by a writer takes no unit; only a `unique=True` index makes writes take one. In the four-thread test, all 100 moves into the `won` group committed at the first attempt. Two caveats from the chapter:
    - This holds only for a collection that is the direct value of a root ("One level only").
    - It holds only if the transaction doesn't also read more (a scan or `len()` takes `WHOLE`).

36. **(b) Two transactions that each "check that the login dee is free, then add it" cannot both commit.** The check is a read, and a read is a precondition: "the place where dee would be is empty". Both transactions read from the same base and find dee absent. The first commits and adds dee. Now the second's precondition no longer holds, because what it read is no longer empty, so its commit is refused even when it writes a different key, as `by_lookup` writes seat 2 and the first writes seat 1. On retry it sees dee and refuses with its own validation error.

    What decides the unit is **how the existence was checked**:
    - **`has("dee")` or `get_at("dee")` on a dictionary keyed by login:** the unit is `KEY 'dee'`. Both also write that key, so the writes alone would collide.
    - **A query answered by an equality index on `login`:** the unit is the `INDEX_GROUP 'dee'` of that index. The group was empty in the base, and the first commit put an element in it.
    - **A unique index:** the engine imposes the same `INDEX_GROUP` on the write itself, even if the program never read.
    - **A scan, `any(...)` over `values()`, or a query no equality index answers:** the unit is `WHOLE`, the entire collection.

    One subtlety follows from chapter 4 and from the comment "50 existing members: enough for the planner to use an index". For a query, the unit is decided by the plan the planner picks, and the planner picks by estimated cost, that is, by the size of the data. The same `where(F.login == "dee")` on a three-element collection would be scanned and conflict on `WHOLE`. Correctness doesn't change, only how many other writers you conflict with, and `explain()` is how you find out. Finally, all of this needs the collection to be a root's direct value and the transaction to stay under the 1,024-precondition limit, past which it escalates to `WHOLE`.

## (5) Where my ZODB knowledge helped, and where it misled me

37. **Helped: the base.** It is ZODB's per-transaction consistent view. "Readers never block writers" was immediately familiar.

38. **Helped: retries.** `Database.run` with retries is the `transaction.manager.attempts()` discipline, including "external effects go after it returns".

39. **Helped: per-key conflicts.** BTrees bucket conflict resolution primed me for "different keys both commit". The claim that the outcome "does not depend on how keys fall into buckets or on a concurrent split" (`coming-from-zodb.md`) is a real improvement I could appreciate.

40. **Helped: counted sets.** `BTrees.Length` maps directly to `CountedSet` (commutative additions).

41. **Helped most: `readCurrent`.** The `readCurrent` row of `coming-from-zodb.md` ("What ZODB lets an application ask for, object by object, `proto_db` does for every read") was the single most useful sentence for understanding chapter 5.

42. **Helped: `_p_changed`.** Knowing that trap made the opposite trap of chapter 2 ("keep the answer") easy to remember.

43. **Misled: nested collections.** In ZODB, every persistent sub-object (an `OOTreeSet` inside an `OOBTree`) is its own conflict unit. My natural model of groups (a BTree of sets) is exactly what `05-concurrency.md`, "One level only", says conflicts: "nested set, two adds: conflict on KEY 'sales'". The ZODB intuition says the opposite. `coming-from-zodb.md` warns about it, but only at the end of a long table cell.

44. **Misled: reading has a cost.** In ZODB, iterating a BTree in a write transaction to compute something (for example, scanning for "dee") costs no conflicts. That is what lets write skew through, and also why I never worried about it. Here the same habit makes the transaction conflict with every change to the collection (`WHOLE`). I had to unlearn "reads are free" ("do not read what the logic does not need").

45. **Misled: references.** In ZODB, storing `deal.owner = ann` keeps a live reference to a persistent object. Here, storing a record inside a record stores that version's value, and only a handle to a cell follows changes (`03-modelling.md`, "The copy that drifts"). My first instinct would have produced the stale-owner bug.

46. **Misled: objects across transactions.** In ZODB, objects I hold are invalidated and reloaded at transaction boundaries. Here a value from an older transaction is just an old value, and assigning a derivative of it is a blind write compared with the *new* base (see 6.6). ZODB habits make this an easy mistake.

47. **Misled: a failed commit.** In ZODB, after a `ConflictError` I call `abort()`. Here a refused commit ends the transaction itself (`Bob's transaction is active: False`). This is harmless but different.

48. **Misled: identity.** ZODB gives identity through oids I never manage. Here I name cells myself with strings ("user:ann"), which raised the unanswered questions in finding 4.

## (6) Statements I believe are wrong, or wrong as stated

49. **6.1, "no locks" is overstated.** `00-the-ideas.md` says: "nobody waits for a lock, because there are none". `05-concurrency.md` says: "nothing ever waits for another transaction". But `01-first-database.md` says "commits take turns on an operating-system lock of the file `space.lock`". `05-concurrency.md` itself says "Validation and publication of one space run one at a time", and its error class is `ProtoLockingError`. The accurate claim is that there are no application-level locks, nothing waits during the work, and commits are serialized briefly at one ordering point. As written, the absolute claims contradict the chapters that follow them.

50. **6.2, lists "have no order".** `02-values-and-collections.md` says: "A list or a dictionary is accepted as a value, but it has no order either". This contradicts the same paragraph ("Every canonical value has one stored form, one order and one equality") and Python, where lists are ordered and comparable, as tuples are. Presumably a frozen list is simply not accepted as a key (the error is "FrozenList is not an orderable key"). If so, the reason should be stated as a rule of the key order, not as "lists have no order". For dictionaries the claim is fine.

51. **6.3, a sequential duplicate is labelled as a retry.** In `05-concurrency.md`, `db.run(unique_no_read(3))` prints "the retry of a duplicate: ProtoValidationError". Nothing here is a retry. It is a fresh, sequential run that meets an already committed dee and fails at its first attempt ("ProtoValidationError at once"). The prose claim "after a concurrent duplicate, the retry through `run` sees it and fails the same way" is plausible but is not what this code shows. Either rename the output, or race two `run` calls.

52. **6.4, "different keys always commit" is overgeneral.** `coming-from-zodb.md` says: "Two transactions that touch different keys of a dictionary root both commit, whatever the size or shape of the tree". By chapter 5 this holds only if three conditions are met:
    - neither also reads the collection as a whole;
    - neither records more than 1,024 fine preconditions on the root;
    - both assign back a dictionary derived, in the same transaction, from what `get_root_object` returned (a separately built dictionary is a blind replacement and conflicts).

    The row mentions "One level only" but not these.

53. **6.5, "the analogue of `READ COMMITTED`" (`05-concurrency.md`).** I don't know relational isolation levels, so I mark this as doubtful rather than wrong. As I understand the word "committed", `READ COMMITTED` would see the latest committed data at each statement. A `Snapshot` from `snapshot_at` reads one fixed old version and validates nothing. That sounds closer to "a read that is never checked" than to `READ COMMITTED`. A plain description would serve every reader better than the analogy.

54. **6.6, "No update is ever lost" needs a caveat.** `00-the-ideas.md` makes this claim, and `05-concurrency.md` says "there is no silent last writer". Reasoned, not verified: suppose I keep a dictionary from an old transaction (as chapter 2's exercise 3 does with `before`), open a new transaction and assign `before.set_at(...)`. By chapter 5's rules this is a blind write compared with the *new* base, which hasn't changed, so it commits and silently erases every commit made between the old snapshot and the new base. Chapter 5 half-admits this: "A value read before `run` belongs to an older snapshot, and nothing checks it at commit", and "A read-modify-write split across two transactions is not seen". Formally it is serializable, since the transaction just writes a value. In practice it is a lost update, and it is the one a ZODB user is most likely to commit. The absolute claims in chapter 0 should carry this caveat.

55. **6.7, "the lookup returned the leads themselves".** `05-concurrency.md` says: "The lookup returned the leads themselves, so their content is what it read". The query in `after_query` is `.count()`, which returned a number, not the leads. The conflict on a lead's amount change is then an extra conflict: a serial order would not need it, since the count can't change. That fits "coarser when in doubt", but the sentence's justification is inaccurate for `count()`. The same applies to exercise 2: Cy's lead count would conflict with any lead's amount change, though the count is unaffected, and the chapter doesn't say so.

56. **6.8, the glossary claims a guarantee it doesn't keep.** `glossary.md` says "a reader who follows the chapters in order never meets a word before its explanation". `.entity`, `STAGES`, "index group" and "write skew" (findings 20 to 23) show the guarantee covers only terms that have glossary entries. The sentence should be limited to glossary terms.

57. **6.9 (minor), terms missing from the glossary's "conflict unit" entry.** It reads "Two transactions conflict only when they touch the same unit and one changes it". That is accurate only if one knows that set and counted-set adds and list appends take no unit. Two adds to one set certainly "change" it. The entry should mention the unit-free commutative operations. The `coming-from-zodb.md` `ConflictError` row also lists the units without `ROOT` and `POSITION`.
````
