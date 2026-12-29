# 6. Time: as-of reads, audits and stable pages

[Tutorial](README.md) · [Glossary](glossary.md) · previous: [5. Concurrency](05-concurrency.md) ·
next: [7. Durability and operations](07-durability-and-operations.md)

Chapter 5 showed what a commit checks. This chapter is about what a commit leaves behind. A commit never
overwrites: every version of the database stays readable, and each version of a record can point at the one it
replaced. The question here is: **how does an ERP answer questions about the past, and read a long report while
people keep working, without any extra machinery?**

## The problem

It is Friday. Three questions reach the ERP in the same hour:

* The sales manager asks: *what did the pipeline look like last Tuesday*, before the week's deals moved?
* An auditor asks about deal 3: *who changed it, and what was it before?*
* Cy runs the report of every open opportunity (a lead, qualified or a proposal: neither won nor lost), 250 rows
  per page, while Ann and Bob keep closing deals:
  *every row exactly once*, although the data changes between pages.

A relational table answers with its current state. The old row versions that a database such as PostgreSQL
keeps for its running transactions are cleaned up behind them, and are not there to be queried later. So each
question needs machinery of its own. The past pipeline needs a history table per table, filled by triggers on
every `UPDATE` and `DELETE`, or the system's temporal tables where they exist. The audit needs an audit table with who and when, filled by the same
triggers, or by every writer of the application. The stable report needs a server-side cursor, or a long
transaction held open across requests, which keeps the database from cleaning up behind it. The common
shortcut, a new query per page with an offset, skips a row that moves up across a page boundary, and shows a row
twice when one enters the result above it. Keyset pagination (`WHERE amount < :last_seen`) repeats and skips
nothing that stays in the result, but its pages are still read at different moments.

**The idea, in plain words.** Nothing has to be added, because nothing was removed. Each commit publishes a new
version and keeps the old one, as it was, readable. A question about last Tuesday is an ordinary query run on
the version that was current last Tuesday. A record that remembers the record it replaced carries its own
past. And a report that reads one version, and only that one, page after page, sees the same rows however much
the newest version changes. All that is needed is a way to say *which* version, and a small value that names a
version and can be kept, passed to another request, and used to open it again.

<!-- glossary-ok: term -->
**Its name.** Reading the database, or one record, as it was at an earlier version is an
[as-of read](glossary.md). The small value that names the version a transaction started on, and reopens it
later, is a [snapshot reference](glossary.md). Both build on terms of earlier chapters: the
[history](glossary.md) of a database (chapter 1), a [snapshot](glossary.md) (chapter 1), the
[version chain](glossary.md) of a record (chapter 3) and the [pager](glossary.md) (chapter 4).

> **If you know SQL or an ORM.** The nearest idea is a system-versioned temporal table of SQL:2011
> (`SELECT ... FOR SYSTEM_TIME AS OF ...`), which some databases offer and others emulate with history tables
> and triggers. The likeness holds for the reading: one query, one moment. It stops at three places. Here every
> root and every cell of every database is versioned, with nothing to switch on per table. One version is the
> whole database at one moment, so an as-of read across several roots is consistent with no extra care.
> And there is no retention period: nothing is removed, ever (see "What this does not do"). An audit table and
> a server-side cursor have no equivalent here because they are not needed; the examples show what takes their
> place.

## Examples

### 1. Simple: the pipeline as of a moment

The week's work: Ann and Bob move deal 3 through three stages, Cy loses deal 4, and Ann qualifies deal 6. The
program notes the clock before the week and in the middle of it:

```python
import datetime as dt
import time

from proto_db import F, MemoryStorage, ObjectSpace, from_collection

import erp_app

space = ObjectSpace(MemoryStorage())
db = space.new_database("erp")
erp_app.seed(db)

def work_on(number, stage, who, **changes):
    erp_app.advance(db, number, stage, who, **changes)
    time.sleep(0.01)                                  # so that no two commits share a timestamp (see below)

before_week = dt.datetime.now(dt.timezone.utc)
time.sleep(0.02)
work_on(3, "qualified", "ann")
work_on(3, "proposal", "ann", amount=7500)
work_on(3, "won", "bob")
work_on(4, "lost", "cy")
mid_week = dt.datetime.now(dt.timezone.utc)
time.sleep(0.02)
work_on(6, "qualified", "ann")
print(len(db.history()), "versions:", [entry.version for entry in db.history()])
```

Output:

```text
7 versions: [6, 5, 4, 3, 2, 1, 0]
```

Seven versions: version 0, the empty database; version 1, the seed of `erp_app`; and one per commit of the week.

`Database.history()` lists the versions, newest first, each with its `committed_at` (UTC). The version in
force at a moment is the newest one committed at or before it, and `snapshot_at` opens it, read-only, with
the same reading API as a transaction:

```python
def as_of(moment):
    """The database as it was at ``moment``."""
    for entry in db.history():                        # newest first
        if entry.committed_at <= moment:
            return db.snapshot_at(entry)
    raise LookupError("the database did not exist yet")

now = db.new_transaction()
print("now:     ", erp_app.pipeline(now.get_root_object("opportunities")))
print("mid-week:", erp_app.pipeline(as_of(mid_week).get_root_object("opportunities")))
print("before:  ", erp_app.pipeline(as_of(before_week).get_root_object("opportunities")))
now.abort()
```

Output:

```text
now:      [('lead', 332, 1806488), ('lost', 1, 1148), ('proposal', 333, 1795500), ('qualified', 333, 1783253), ('won', 1, 7500)]
mid-week: [('lead', 333, 1807710), ('lost', 1, 1148), ('proposal', 333, 1795500), ('qualified', 332, 1782031), ('won', 1, 7500)]
before:   [('lead', 334, 1808821), ('proposal', 333, 1795500), ('qualified', 333, 1783179)]
```

Each tuple is `(stage, count, total amount)`, the pipeline of `erp_app` (chapter 3). The same function ran on
three versions of the data. Nothing was rewritten for the past: a snapshot of an old version *is* the database
as it was, indexes included, so an as-of query uses the indexes it had then.

### 2. Realistic: who changed deal 3, and what was it before

`erp_app` gives each opportunity two fields of its own for this, which `erp_app.advance` fills in on every
change (chapter 3): `previous`, the version it replaced, and `changed_by`, who made the change. They are fields
of the application, not something the database adds. Followed back, they are the audit trail:

```python
def audit(deal):
    """Every version of an opportunity, oldest first: (stage, amount, changed_by)."""
    trail = []
    while deal is not None:
        trail.append((deal.stage, deal.amount, deal.changed_by))
        deal = deal.previous
    return list(reversed(trail))

tr = db.new_transaction()
for row in audit(tr.get_root_object("opportunities").get_at(3)):
    print(row)
tr.abort()
```

Output:

```text
('lead', 1111, 'import')
('qualified', 1111, 'ann')
('proposal', 7500, 'ann')
('won', 7500, 'bob')
```

Users are entities, so a correction of a user is a new value of the user's cell, and a snapshot reads the
cell as it was:

```python
with db.new_transaction() as tr:
    tr.set_mutable("user:ann", tr.get_mutable("user:ann").with_(name="Ann Lee-Smith"))

tr = db.new_transaction()
deal = tr.get_root_object("opportunities").get_at(3)
print("owner now:", deal.owner.get(tr).name, "| before the week:", as_of(before_week).get_mutable("user:ann").name)
tr.abort()
```

Output:

```text
owner now: Ann Lee-Smith | before the week: Ann Lee
```

What the trail does not hold, it cannot tell: *who* and *when* exist only if a version stores them (here
`changed_by`; the commit time is in `history()`). Nothing is ever deleted either, so data that must be erased
for legal reasons needs another mechanism (encryption with an external key, for instance).

### 3. At an edge: a long report while people keep working

A report of the open opportunities, the most valuable first, 250 rows per page, while Cy keeps closing deals.
The usual way, a new query per page with an offset, moves rows across page boundaries when the data changes
between pages. Here deals leave the result, so the example shows the skipped rows:

```python
OPEN = ["lead", "qualified", "proposal"]                # neither won nor lost

def top_open(source):
    return (from_collection(source).where(F.stage.in_(OPEN))
            .order_by(F.amount, descending=True).then_by(F.number))

def offset_page(k, size=250):
    with db.new_transaction() as tr:                  # a fresh snapshot per page, as a web request would
        return [d.number for d in top_open(tr.get_root_object("opportunities")).skip(k * size).take(size).to_list()]

with db.new_transaction() as tr:
    truth = [d.number for d in top_open(tr.get_root_object("opportunities")).to_list()]
seen = offset_page(0)
for number in seen[:40]:                              # Cy wins the 40 best deals meanwhile
    erp_app.advance(db, number, "won", "cy")
seen += offset_page(1)
print(len(seen), "rows in two offset pages;", len(set(truth[:500]) - set(seen)), "of the first 500 never shown")
```

Output:

```text
500 rows in two offset pages; 40 of the first 500 never shown
```

A **pager** is bound to one snapshot when it is made, so every page comes from the same version. Its token is
a portable reference to that snapshot and query, which another request, or another process, can resume:

```python
with db.new_transaction() as tr:
    pager = tr.pager("opportunities", where=[["stage", "in", OPEN]], order_by=[("amount", True), "number"],
                     page_size=250)
    report = [d.number for d in pager.page(0)]
    token = pager.token()
    rows_at_start = pager.rows

for number in report[:40]:                            # the 40 best deals of this report are won meanwhile
    erp_app.advance(db, number, "won", "cy")

resumed = db.resume_pager(token)                      # a later request
for k in range(1, resumed.pages):
    report += [d.number for d in resumed.page(k)]
print(len(report), "rows,", len(set(report)), "distinct,", rows_at_start, "at the start")
```

Output:

```text
958 rows, 958 distinct, 958 at the start
```

The report holds exactly the rows that were open when it started, none repeated and none skipped. There is
no cursor held open on a server and no long transaction: a snapshot is stable because versions never change.
The price is that the report is as old as its first page: the 40 deals won meanwhile are reported as open. That
is right for a report of a moment, and wrong for a work queue, which should read the newest version.

The pager's token carries a query. Without one, the value that names a version is the snapshot reference of a
transaction, `tr.snapshot_ref`: a few bytes, which can be stored, sent to another request or another process,
and given to `Database.snapshot_at` to open that version again, read-only, however many commits came after.
Here the report keeps the reference of the version it started on, Bob wins five more deals, and the version is
opened again from the reference alone:

```python
with db.new_transaction() as tr:
    ref = tr.snapshot_ref                             # bytes: keep them anywhere

for number in report[40:45]:
    erp_app.advance(db, number, "won", "bob")

again = db.snapshot_at(ref)
open_then = from_collection(again.get_root_object("opportunities")).where(F.stage.in_(OPEN)).count()
with db.new_transaction() as tr:
    open_now = from_collection(tr.get_root_object("opportunities")).where(F.stage.in_(OPEN)).count()
print(type(ref).__name__, "| opened version", again.version, "while the newest is", db.history()[0].version,
      "| open then:", open_then, "| open now:", open_now)
```

Output:

```text
bytes | opened version 87 while the newest is 92 | open then: 918 | open now: 913
```

A transaction that writes nothing publishes no version, so the `with` block that read `ref` added none: the
newest version is the reference's version plus the five commits of Bob. A reference is not a copy of anything:
it names a version, and the version is already kept.

## Ask the database

Three questions about time are answered by the database itself, with no table kept for them.

**Which versions exist, and when were they committed?** `db.history()` lists `HistoryEntry` objects, newest
first. Each has a `version` (0 at creation, one more per commit), a `committed_at` (an aware UTC time) and an
[**attribution**](glossary.md): who the commit says made it, when the writer gave one (`None` here: `erp_app` commits without
one). A snapshot answers the same `version` and `committed_at`, and its `ref`, the reference of its version:

```python
entries = db.history()
newest, oldest = entries[0], entries[-1]
print("versions:", len(entries), "| newest:", newest.version, "| oldest:", oldest.version,
      "| attribution:", newest.attribution)
print("ordered in time:", all(a.committed_at >= b.committed_at for a, b in zip(entries, entries[1:])))
snap = db.snapshot_at(newest)
print("the snapshot reads version", snap.version, "| same moment:", snap.committed_at == newest.committed_at,
      "| reopened from its ref:", db.snapshot_at(snap.ref).version)
```

Output:

```text
versions: 93 | newest: 92 | oldest: 0 | attribution: None
ordered in time: True
the snapshot reads version 92 | same moment: True | reopened from its ref: 92
```

`ordered in time` is a rule, not luck. `committed_at` is read from the clock of the machine that commits, under
the commit's lock, and a commit stamps the later of that clock and the previous version's time, so the times
never decrease along the history. Two versions can share a time, on a coarse clock or after the clock was set
back; `as_of` then opens the newer of them, which is why example 1 sleeps between commits. With several
machines (chapter 10), each version carries the time of the machine that committed it: still in order, but only
as accurate as their clocks.

A history entry also reads its version without a snapshot: `entry.root_names` lists its roots and
`entry.get_mutable(name)` reads a cell as that version held it, with the modules installed now unless it is
read inside `with db.snapshot_at(entry):` (chapter 8). To read what a root holds, or to run a query, open the
version with `db.snapshot_at(entry)`.

The attribution is given by the writer, as `db.new_transaction(attribution={...})` or
`db.run(fn, attribution={...})`, with at least an `agent`; it belongs to that version only:

```python
with db.new_transaction(attribution={"agent": "ann", "activity": "price review"}) as tr:
    tr.set_root_object("reviewed", "the prices of December")
print([entry.attribution for entry in db.history()[:2]])
```

Output:

```text
[{'agent': 'ann', 'activity': 'price review'}, None]
```

The database stores what the writer declared; it does not check it. The semantic model's
[chapter 9](semantic-model/09-statements-and-attribution.md) builds on it.

**In which versions did deal 3 change?** The version chain of the record says what it was and who changed it;
the history says when. Reading deal 3 in every version, oldest first, gives the versions in which it changed:

```python
def changes_of(number):
    """[(version, stage, changed_by)] for every version in which deal ``number`` changed, oldest first."""
    found, last = [], None
    for entry in reversed(db.history()):
        deals = db.snapshot_at(entry).get_root_object("opportunities")
        deal = deals.get_at(number) if deals is not None else None
        seen = None if deal is None else (deal.stage, deal.amount, deal.changed_by)
        if seen != last and seen is not None:
            found.append((entry.version,) + seen)
        last = seen
    return found

for row in changes_of(3):
    print(row)
```

Output:

```text
(1, 'lead', 1111, 'import')
(2, 'qualified', 1111, 'ann')
(3, 'proposal', 7500, 'ann')
(4, 'won', 7500, 'bob')
```

**What was this record before?** Its version chain, `deal.previous`, as `audit` reads it in example 2. Each
link is the record itself as it was stored, not a description of a change.

## The copy that drifts

The tempting way to answer "who changed deal 9" is an audit table: a root `audit` holding one row per change,
appended by every writer in the same transaction as the change. It is a second copy of what happened, and it
is only as complete as the least careful writer. Here the sales screen writes the audit row, and a quick fix
run from a script, through plain `erp_app.advance`, does not:

```python
with db.new_transaction() as tr:
    tr.set_root_object("audit", tr.new_list())

def advance_with_audit(number, stage, who):
    """The sales screen: the change and its audit row, in one transaction."""
    def work(tr):
        deals = tr.get_root_object("opportunities")
        current = deals.get_at(number)
        tr.set_root_object("opportunities", deals.set_at(number, current.with_(previous=current, stage=stage,
                                                                               changed_by=who)))
        row = tr.new_object(deal=number, stage=stage, who=who)
        tr.set_root_object("audit", tr.get_root_object("audit").append_last(row))
    db.run(work)

advance_with_audit(9, "qualified", "ann")
erp_app.advance(db, 9, "lost", "bob")                 # a quick fix that forgot the audit row
advance_with_audit(9, "proposal", "ann")

tr = db.new_transaction()
print("audit table:", [(row.stage, row.who) for row in tr.get_root_object("audit") if row.deal == 9])
print("chain:      ", [(stage, who) for stage, amount, who in audit(tr.get_root_object("opportunities").get_at(9))])
print("history:    ", [(stage, who) for version, stage, amount, who in changes_of(9)])
tr.abort()
```

Output:

```text
audit table: [('qualified', 'ann'), ('proposal', 'ann')]
chain:       [('lead', 'import'), ('qualified', 'ann'), ('lost', 'bob'), ('proposal', 'ann')]
history:     [('lead', 'import'), ('qualified', 'ann'), ('lost', 'bob'), ('proposal', 'ann')]
```

The audit table has a gap: Bob's change is missing, and nothing says so. The chain did better here, because
both writers built the new version of deal 9 from the current one with `previous=current`. But the chain is
also kept by the writers, and is only as complete as the least careful of them. A writer that leaves out
`previous=current` cuts it. A writer that leaves out `changed_by=` is worse: `with_` keeps every attribute it is
not given, so the new version silently names the previous person.

Only the history has no gap. No writer can commit without making a version, so reading deal 9 in every
version, as `changes_of` does, finds every committed change of the attributes it compares, whoever made it and
however it was built. What the history guarantees is *that* a version was committed, and *when*. *Who* is only
what a version stores, or what its commit declared as its attribution, and the database checks neither: if no
version of deal 9 names who changed it, or names the wrong person, no reading of the past will correct it.

## Exercises

1. What stage did deal 4 have at `mid_week`, and who gave it that stage?
2. Ann wants the pipeline "as of the end of the month" to stay available after more work. Keep the snapshot
   reference of now in a root `month_end`, let Cy win deal 10, and compute, from the stored reference alone,
   the stage deal 10 had at the month's end and the stage it has now.
3. Ann's user was renamed in example 2. In how many versions does `user:ann` still hold the old name, "Ann Lee"?
   (`entry.get_mutable(name)`, from "Ask the database", reads a cell as that version held it.)

Solution. **1.** An as-of read of deal 4, through the `as_of` of example 1:

```python
deal = as_of(mid_week).get_root_object("opportunities").get_at(4)
print("deal 4 at mid-week:", deal.stage, "by", deal.changed_by)
```

Output:

```text
deal 4 at mid-week: lost by cy
```

Solution. **2.** A snapshot reference is bytes, a value a root can hold:

```python
with db.new_transaction() as tr:
    tr.set_root_object("month_end", tr.snapshot_ref)
erp_app.advance(db, 10, "won", "cy")

with db.new_transaction() as tr:
    month_end = db.snapshot_at(tr.get_root_object("month_end"))
    print("deal 10 at the month's end:", month_end.get_root_object("opportunities").get_at(10).stage,
          "| now:", tr.get_root_object("opportunities").get_at(10).stage)
```

Output:

```text
deal 10 at the month's end: qualified | now: won
```

The reference stored in `month_end` is the base of the transaction that stored it: the version before that
commit, which is the state at the month's end. The commit that stored it, and the root `month_end` it added,
come after; they are bookkeeping, not part of the month.

Solution. **3.** Every version from the seed up to the one before the rename holds the old name; version 0, before the seed, has
no user at all:

```python
old_name = [entry.version for entry in db.history()
            if entry.get_mutable("user:ann") is not None and entry.get_mutable("user:ann").name == "Ann Lee"]
print(len(old_name), "versions, from", min(old_name), "to", max(old_name))
space.close()
```

Output:

```text
6 versions, from 1 to 6
```

## What this does not do

* **Transaction time only.** A version records when the database learned something, its
  [transaction time](glossary.md), not when it was true in the world. "Bob's discount applied from the first of
  the month, entered on the tenth" is [valid time](glossary.md), which
  the database does not keep for you; the semantic model's
  [chapter 13a](semantic-model/13a-identity-and-valid-time.md) models it.
* **History is never deleted.** Every version stays, so the space grows with every commit. Structural sharing
  (chapter 2) copies only the changed path of each changed collection, but that path, its index nodes and the
  commit's own bookkeeping are more than the changed record: the
  [ERP example](../source/tutorials/erp.rst) measures about 14 KB per edit of one opportunity, and even a commit
  of one small root costs about a kilobyte. There is no retention period and no purge.
* **No erasure.** The database cannot forget a value. The only way out is for the application to encrypt, before
  storing, every value that may have to be erased, and to destroy the key when it must be; an encrypted value
  cannot then be ordered, compared by range or searched by similarity, and every copy the application derived in
  clear (a name copied into a record, a total) stays.
* **Not a tamper-evident log.** The history says which versions were committed and when. The short
  fingerprint each record carries (chapter 7) detects damage, not deliberate change: whoever can write the files can write another history, and
  an attribution is what the writer declared. An audit that must hold against the people who run the system
  needs signatures or a copy kept elsewhere.
* **Finding a version by time walks the history.** `as_of` above reads `history()` from the newest version
  back; there is no index of versions by time.
* **Auditing a record reads every version.** `changes_of` opens one snapshot per version of the database to
  follow one record, and sees only the attributes it compares; on a database with years of commits, follow the
  record's own `previous` chain, or store what an audit needs as it happens.
* **A reference is not a permission.** A snapshot reference carries no secret and no signature: whoever holds
  it, and can open the space, reads that version. Never hand one to a party that must not read every version.
* **Reading the past records nothing.** What a transaction reads through a snapshot is not checked at its
  commit (chapter 5, "What this does not do"). A transaction that reads deal 5 from an old snapshot, and writes
  "deal 5 is a proposal" from it, commits even if deal 5 was lost since: read what a write depends on through
  the transaction itself.
* **The model of the time.** Reading the semantic model of the business as it was, with its definitions of
  then, is the semantic model's [chapter 7](semantic-model/07-history.md).

## What to take away

* A commit never overwrites: every version stays readable, and `history()` lists them.
* An as-of read is an ordinary read of an older version, opened with `snapshot_at`; queries and indexes work
  on it as on the current one.
* A record that points at the one it replaced carries its own audit trail, as complete as its writers keep it;
  the history records every commit, so it has no gap, but it knows *who* only from what was stored or declared.
* A pager, or a snapshot reference, binds a long report to one version, so every row appears exactly once
  while others write.

Depth: [the ERP example](../source/tutorials/erp.rst) (the same three questions, with the storage cost of
history measured), [pagination in the queries tutorial](queries/04-pagination.md),
[history links in the design guide](../source/design-guide/history-links.rst).

Next: [7. Durability and operations](07-durability-and-operations.md)
