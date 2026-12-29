# 5. Concurrency: preconditions and intentions

[Tutorial](README.md) · [Glossary](glossary.md) · previous: [4. Indexes and queries](04-indexes-and-queries.md) ·
next: [6. Time](06-time.md)

Until now one person wrote at a time. In a real ERP, Ann qualifies a lead while Bob closes a deal and Cy
corrects a contact, each in a transaction of their own, and the commits arrive in some order. This chapter
answers the question every database that accepts concurrent writers has to answer: **which of those commits may
all succeed, and which must be refused?** It shows the obvious answer, where it fails, and the answer `proto_db`
uses instead.

The rules behind every result here are stated in [the concurrency model](../source/concurrency-model.rst);
the [concurrency tutorial](../source/tutorials/concurrency.rst) has more patterns.

## The problem

It is Monday morning. Ann, Bob and Cy all work on the opportunities at once. Each of them runs a transaction,
and each transaction reads one [snapshot](glossary.md), its [base](glossary.md), taken when it starts
(chapter 1). A commit by someone else never changes what an open transaction reads, and nothing a transaction
writes is visible to anyone else before it commits. Readers never block writers, and writers never block
readers:

```python
import threading

from proto_db import MemoryStorage, ObjectSpace, ProtoConflictError, ProtoValidationError

import erp_app

space = ObjectSpace(MemoryStorage())
db = space.new_database("erp")
erp_app.seed(db)

report = db.new_transaction()                         # a long report starts
erp_app.advance(db, 3, "won", "bob")                  # Bob closes deal 3 meanwhile
print("the report sees deal 3 as", report.get_root_object("opportunities").get_at(3).stage)
report.abort()
print("a new transaction sees it as", db.new_transaction().get_root_object("opportunities").get_at(3).stage)
```

Output:

```text
the report sees deal 3 as lead
a new transaction sees it as won
```

The last line opens a transaction only to read, and never ends it. That is harmless: an open transaction
registers nothing in the space and holds no lock; it is an object in memory, with its base, that Python
frees when nothing refers to it any more. This chapter reads the newest state that way several times.

A snapshot alone is not enough. If Ann and Bob both read deal 5 and each writes a new version of it, both
worked on a consistent snapshot, and yet publishing both would lose one of the two changes: the second
version would be built from a deal 5 that no longer exists. Something must be checked at commit. The question
is what.

To look at one decision at a time, the helper below runs two transactions on the **same** snapshot, commits
the first, then tries the second, and reports what happened to it. `ProtoConflictError` is the error a refused
commit raises; its `unit` says what the refusal was about, and this chapter explains every part of it. `move`
is the transaction function of a typical change: the next version of one deal, which remembers the one it
replaces (chapter 3).

```python
def race(first, second):
    """Run first(tr) and second(tr) on one snapshot; commit first, then second; say what happened."""
    a, b = db.new_transaction(), db.new_transaction()
    first(a)
    second(b)
    a.commit()
    try:
        b.commit()
        return "both committed"
    except ProtoConflictError as error:
        unit = error.unit
        name = unit.root if unit.kind.name == "ROOT" else unit.key
        key = "" if name is None or unit.kind.name == "RANGE" else f" {name!r}"
        index = f" of index {unit.index!r}" if unit.index else ""
        return f"conflict on {unit.kind.name}{key}{index}"

def move(number, stage):
    """A transaction function: the next version of opportunity ``number``, at ``stage``."""
    def work(tr):
        deals = tr.get_root_object("opportunities")
        current = deals.get_at(number)
        tr.set_root_object("opportunities", deals.set_at(number, current.with_(previous=current, stage=stage)))
    return work
```

### The obvious answer: one version number per root

The classic answer is optimistic locking on what a transaction reads: remember the version of every root you
read, and refuse the commit if any of them changed. It is simple and it is correct. Written by hand, it is a
version number per root, kept in a [cell](glossary.md), that every writer reads and increments:

```python
with db.new_transaction() as tr:
    tr.new_mutable("version:opportunities", 0)

def whole_root(work):
    """The obvious approach: the transaction depends on the whole root, through its version number."""
    def guarded(tr):
        version = tr.get_mutable("version:opportunities")
        work(tr)
        tr.set_mutable("version:opportunities", version + 1)
    return guarded

print("whole root, different deals:", race(whole_root(move(6, "won")), whole_root(move(7, "won"))))
```

Output:

```text
whole root, different deals: conflict on CELL 'version:opportunities'
```

Ann and Bob changed **different** opportunities, and one of them was refused anyway. That is the failure: **a
collection conflicts as a whole**. The opportunities are one root, so every writer of any opportunity
conflicts with every other, and a busy collection serializes all of its writers. Retrying makes it correct,
not cheap. Four users, each moving 25 deals of their own, in four threads (`Database.run`, which retries a
refused transaction, is explained in example 2):

```python
def concurrent_moves(wrap, first_deal):
    """Four threads, 25 moves each, of deals no other thread touches; return the attempts run needed."""
    attempts = []

    def worker(t):
        for i in range(25):
            def work(tr, number=first_deal + 100 * t + i):
                attempts.append(1)                        # counts every attempt, retries included
                move(number, "won")(tr)
            db.run(wrap(work), retries=10_000)

    threads = [threading.Thread(target=worker, args=(t,)) for t in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    return len(attempts)

whole = concurrent_moves(whole_root, first_deal=100)
fine = concurrent_moves(lambda work: work, first_deal=500)
deals = db.new_transaction().get_root_object("opportunities")
assert all(deals.get_at(100 + 100 * t + i).stage == "won" and deals.get_at(500 + 100 * t + i).stage == "won"
           for t in range(4) for i in range(25))
assert fine == 100                                     # deals no other thread touches never conflict
print(f"100 commits: {whole} attempts with a version per root, {fine} with the precondition model")
```

Sample output (one run on the machine this sample was taken on, an AMD Ryzen 5 5500U, CPython 3.14.6
free-threaded; the first count varies from run to run, about 110 to 150 there; the second is always 100):

```text
100 commits: 128 attempts with a version per root, 100 with the precondition model
```

Every attempt beyond 100 is work redone because of a change to a deal it never looked at. The second figure
is the model this chapter builds up to: the same 100 moves, each committed at its first attempt.

**The idea, in plain words.** Do not protect "the opportunities". Protect exactly what each transaction looked
at. While a transaction works, every operation notes what it saw ("deal 5 was this version") and what it wants
to change ("deal 5 becomes this new version"). At commit, the notes are checked against the newest committed
version: if everything the transaction saw is still as it saw it, its changes are applied to that newest
version, even though the transaction never saw it. If one note fails, nothing is published, and the
transaction is redone on a new base. Ann and Bob moving different deals saw different things, so both commit.
Ann and Bob moving the same deal saw the same thing, and the second one's note fails.

Where the notes are taken matters, and every example of this chapter follows one pattern: read the collection
with `get_root_object`, read and change it through its methods (`get_at`, `set_at`, a query), and assign the
result back to **the same root, in the same transaction**, with `set_root_object`. The fine notes ("key 5")
are recorded on that collection and on the versions derived from it. `get_root_object` alone notes almost
nothing: only that the root still exists and holds a collection of the same kind, so a transaction that reads
the opportunities and then touches no deal conflicts with no change of a deal. A collection built elsewhere
(`tr.new_dictionary()`, or one kept from another transaction) and assigned to the root carries no notes: it
**replaces** the root as a whole, and example 3 shows what that costs.

<!-- glossary-ok: term -->
**Its name.** What an operation saw of its base, which must still hold at commit, is a
[precondition](glossary.md). The change it wants to make, recorded as data, is an [intention](glossary.md).
The part of the state one precondition protects (a key, a cell, an element, the group of an index key, a range
of keys, a whole collection) is its [conflict unit](glossary.md). The check has a direction: a commit is
refused when another commit, published after its base and before it, changed a unit it depends on. The
guarantee is that committed transactions are [serializable](glossary.md) in commit order. The rest of the
chapter adds two more terms: a [blind write](glossary.md) (example 3) and a [unique index](glossary.md)
(example 2).

> **If you know SQL or an ORM.** A relational database lets you pick an isolation level. At `READ COMMITTED`,
> the default of PostgreSQL, a read-then-write loses updates unless you take a lock first with
> `SELECT ... FOR UPDATE`, which makes the other writer wait. At `SERIALIZABLE`, the database watches what you
> read and aborts one transaction with a serialization failure, which your code retries. `proto_db` has one
> level, the second one: every transaction is serializable. The one deliberate way out is a read-only
> `Snapshot` opened with `db.snapshot_at`, whose reads are never checked ("What this does not do"). There are
> **no locks on data**, so there is no `FOR UPDATE` and no deadlock: while a transaction works, it never waits
> for another. It runs on its base, the check happens at commit, and the loser redoes its work. The one wait
> is short and at the end: the commits of one space are checked and published one at a time (chapter 1
> named the lock on the file `space.lock` that orders them between processes). The likeness stops at the
> unit: it is not a row, a page or a table, but exactly what the operation read (one key, one group of an
> index, one range of keys), and it follows from the call you make, not from a lock you declare. An ORM's
> version column is close to the obvious answer above, but finer: it counts the changes of one row, where the
> counter above counts the changes of the whole collection. The units of this chapter are finer still, and
> need no column; "The copy that drifts" shows what happens when one writer forgets a counter.

## Examples

### 1. Simple: two deals, then one deal

Ann wins deal 8 while Bob loses deal 9, on the same snapshot:

```python
print("different deals:", race(move(8, "won"), move(9, "lost")))
deals = db.new_transaction().get_root_object("opportunities")
print("deal 8:", deals.get_at(8).stage, "| deal 9:", deals.get_at(9).stage)
```

Output:

```text
different deals: both committed
deal 8: won | deal 9: lost
```

The second transaction's base did not hold deal 8 as won. It did not have to: its precondition was about key
9 only ("key 9 still holds the version I read"), which held, and its intention ("key 9 becomes this version")
was applied to the dictionary as the first commit left it. The published dictionary has both changes. Nothing
was merged by guessing: an intention says exactly which key gets which value.

Now Ann and Bob move the **same** deal:

```python
print("Ann and Bob move the same deal:", race(move(5, "qualified"), move(5, "lost")))
```

Output:

```text
Ann and Bob move the same deal: conflict on KEY 5
```

The second commit was refused, and nothing of it was published. Its retry (example 2) sees Ann's version
first.

At commit, every precondition is checked against the **current** state, the newest committed version. If
they all hold, the intentions are **reapplied on the current state**, and that is what is published. If any
fails, the whole transaction fails with `ProtoConflictError`, which names the precondition that failed, and
nothing is published.

The guarantee is that committed transactions are **serializable in commit order**: each one read what a
serial execution of all of them, in that order, would have shown it. The test suite checks this with threads
of randomly generated transactions, re-run serially and compared
(`tests/concurrency/test_serializability.py`).

#### Why reapplying is safe

Publishing intentions on a state the transaction never saw looks like guessing. It is not, because of one
invariant: **at commit, every unit the transaction depended on holds, in the current state, the value it had
in the transaction's base.** Had the transaction started at its commit point instead, it would have read the
same values, taken the same decisions and produced the same intentions. Applying those intentions to the current
state is therefore exactly its effect in a serial execution placed at its commit.

Three rules keep the invariant exact:

* **The base is fixed.** A precondition compares against the snapshot the transaction started on, never
  against a value it happened to see later.
* **Comparison is exact, not by meaning.** A unit is compared through a token of its exact content, by
  pointer for a stored record. If a unit is back to exactly its base before the commit (a cell holding the
  same number again, a key holding the same stored record again), its precondition holds, and that is
  correct: nothing the transaction read differs. Changing a record and then restoring it with `with_` does
  not bring it back: it stores a new record with equal content, so the precondition conflicts. That is an
  extra conflict, a retry the transaction did not strictly need; it is safe, and it never gives a wrong
  result.
* **All or nothing.** If any precondition fails, no intention is applied and nothing is published.

What makes the invariant cover the transaction's logic is the next section's first rule: what a transaction
read is what it depended on.

### The conflict units, one by one

A precondition protects a **unit**: the smallest part of the state the operation depends on. Which unit an
operation takes depends on the operation and on the value of the root:

The last column is about order. A transaction's commit is checked against the commits published **after its
base and before it**; a commit that came earlier is part of what it should have read. So the column says
when the **later** commit is refused, because an earlier, concurrent commit changed its unit. The earlier one
is never refused by a later one: a transaction that only read deal 1 and committed first does not stop a
later writer of deal 1.

| You do | The unit | The later commit is refused when an earlier one |
|---|---|---|
| read or write a record, number or string root | the root (`ROOT`) | changed the root |
| read or write a mutable cell | the cell (`CELL`) | changed the cell, whether the later one read it or only wrote it |
| `get_at(k)`, `has(k)`, `set_at(k)`, `remove_at(k)` on a dictionary root | the key (`KEY`) | changed key `k` (wrote it, added it or removed it) |
| `add(e)` to a set | none | never: every order leaves `e` present |
| `remove(e)` from a set | the element (`ELEMENT`) | changed whether `e` is in the set |
| `add` to a counted set | none | never: counts compose |
| `append_last` to a list | none | never: appends land in commit order |
| `set_at(i)` of an existing list position | the position (`POSITION`) | changed position `i` |
| `insert_at`, `remove_at`, `append_first` on a list | the whole list (`WHOLE`), taken by the transaction that inserts or removes | changed the list in any way, an append included |
| a query answered by an equality index | the group of the key (`INDEX_GROUP`) | made an element enter or leave the group, or changed a member |
| a query answered by a range index | the key range (`RANGE`) | added, removed or changed an element with a key inside the range |
| a write to a collection with a `unique=True` index | the group of the written key (`INDEX_GROUP`) | wrote an element with the same key, whether either of them read first or not |
| `len`, iteration, `keys()`, `values()`, a scan | the whole collection (`WHOLE`) | changed anything in it |
| more than 1,024 of the fine units above (`KEY`, `ELEMENT`, `POSITION`, `INDEX_GROUP`, ...) on one collection root, **writes included** | the whole collection (`WHOLE`), instead of all of them | changed anything in it |

"Changed" means changed exactly: a commit that writes back the very value the unit already held (the same
number in a cell, the same stored record at a key) leaves the precondition true ("Why reapplying is safe"
above).

The last row matters for bulk work. Each `set_at(k)` declares its key, because a write that was not read is
checked too (example 3). A transaction that writes more than 1,024 keys of one root, a bulk import for
example, therefore depends on the whole collection, and any concurrent change of any element refuses it.
Import in batches of fewer than 1,024 keys per transaction when others write the same collection meanwhile:

```python
def import_new_deals(tr):
    """An import of 2,000 new deals in one transaction: 2,000 KEY preconditions, so one WHOLE."""
    deals = tr.get_root_object("opportunities")
    for number in range(2001, 4001):
        deals = deals.set_at(number, tr.new_object(title=f"import {number}", stage="lead", amount=100))
    tr.set_root_object("opportunities", deals)

print("an import of 2,000 deals; one deal changes:", race(move(17, "won"), import_new_deals))
```

Output:

```text
an import of 2,000 deals; one deal changes: conflict on WHOLE
```

The import did not touch deal 17, and was refused anyway. Split in two transactions of 1,000 deals each, it
would have committed.

Two rules shape the table. **Reading is declaring**: whatever a transaction read is taken as necessary for
its logic, and must be unchanged at commit, so do not read what the logic does not need. And **coarser when
in doubt**: an operation whose fine unit is not proven safe takes a larger one, in the end the whole
collection. An extra conflict costs a retry; a result that no serial order produces is never acceptable.

The races below run each line of the table on the ERP. The first block adds a few roots of other kinds: the
company record, a set of members of the sales group, a counted set of the stages reached, and an activity list.
`F` and `from_collection` are the query front end of chapter 4:

```python
from proto_db import F, from_collection

with db.new_transaction() as tr:
    tr.set_root_object("company", tr.new_object(name="ACME", currency="ARS", fiscal_year=2026))
    tr.set_root_object("group:sales", tr.new_set().add("ann").add("bob"))
    tr.set_root_object("reached", tr.new_counted_set())
    tr.set_root_object("activity", tr.new_list().append_last("import"))

def on_root(name, change):
    return lambda tr: tr.set_root_object(name, change(tr.get_root_object(name)))

def on_company(**changes):
    return on_root("company", lambda company: company.with_(**changes))

def rename_user(login, name):
    return lambda tr: tr.set_mutable(f"user:{login}", tr.get_mutable(f"user:{login}").with_(name=name))

def rewrite(number, **changes):
    """A transaction function: a new version of deal ``number`` with ``changes`` (its stage kept)."""
    def work(tr):
        deals = tr.get_root_object("opportunities")
        tr.set_root_object("opportunities", deals.set_at(number, deals.get_at(number).with_(**changes)))
    return work

def after_query(query, number, stage):
    """Read with ``query``, then write deal ``number``: the commit depends on what the query read."""
    def work(tr):
        query(tr.get_root_object("opportunities")).count()
        move(number, stage)(tr)
    return work

leads = lambda deals: from_collection(deals).where(F.stage == "lead")
largest = lambda deals: from_collection(deals).where(F.amount >= 9900)
by_title = lambda deals: from_collection(deals).where(F.title == "opportunity 7")      # no index: a scan

cases = [
    ("record root, two attributes", on_company(currency="USD"), on_company(fiscal_year=2027)),
    ("cell, two corrections", rename_user("cy", "Cy Park Jr."), rename_user("cy", "C. Park")),
    ("set, two adds", on_root("group:sales", lambda s: s.add("dee")), on_root("group:sales", lambda s: s.add("eve"))),
    ("set, two removes", on_root("group:sales", lambda s: s.remove("bob")), on_root("group:sales", lambda s: s.remove("bob"))),
    ("counted set, two adds", on_root("reached", lambda c: c.add("won")), on_root("reached", lambda c: c.add("won"))),
    ("list, two appends", on_root("activity", lambda l: l.append_last("a")), on_root("activity", lambda l: l.append_last("b"))),
    ("list, append and insert", on_root("activity", lambda l: l.append_last("c")), on_root("activity", lambda l: l.insert_at(0, "x"))),
    ("lead lookup; a proposal is lost", move(11, "lost"), after_query(leads, 20, "qualified")),
    ("lead lookup; a lead is qualified", move(12, "qualified"), after_query(leads, 21, "qualified")),
    ("lead lookup; a lead's amount changes", rewrite(15, amount=4321), after_query(leads, 25, "qualified")),
    ("amount >= 9900; a small deal changes", move(13, "won"), after_query(largest, 22, "won")),
    ("amount >= 9900; a large deal changes", move(242, "won"), after_query(largest, 23, "won")),
    ("title scan; any deal changes", move(14, "won"), after_query(by_title, 24, "won")),
]
for label, first, second in cases:
    print(f"{label:38} {race(first, second)}")
```

Output:

```text
record root, two attributes            conflict on ROOT 'company'
cell, two corrections                  conflict on CELL 'user:cy'
set, two adds                          both committed
set, two removes                       conflict on ELEMENT 'bob'
counted set, two adds                  both committed
list, two appends                      both committed
list, append and insert                conflict on WHOLE
lead lookup; a proposal is lost        both committed
lead lookup; a lead is qualified       conflict on INDEX_GROUP 'lead' of index 'by_stage'
lead lookup; a lead's amount changes   conflict on INDEX_GROUP 'lead' of index 'by_stage'
amount >= 9900; a small deal changes   both committed
amount >= 9900; a large deal changes   conflict on RANGE of index 'by_amount'
title scan; any deal changes           conflict on WHOLE
```

Reading the results:

* A **record** is one unit: two transactions that change different attributes of the company conflict.
  There is no per-attribute merge; if two attributes change independently, they belong in two roots or cells.
* A **set** and a **counted set** let concurrent adders all commit, because every serial order gives the same
  result. Two removes of the same member conflict: each declared "bob is still here".
* A **list** appends in commit order; an insertion shifts every later position, so it takes the whole list.
* A **query** declares what its plan read. A query answered by an equality lookup declares the group of its
  key, the content of the members included, whatever is then done with the result: here only a count. It
  conflicts when a deal enters or leaves the `lead` group (deal 12 left it) and when a lead changes while
  staying one (deal 15's amount), but not when a deal outside the group changes (deal 11). For a count, the
  content of the members is more than the query needed: deal 15's new amount did not change the count. That
  conflict is an extra one, a retry that was not strictly needed, and it is the rule "coarser when in doubt"
  below at work: safe, never wrong. The range query conflicts with any change of an element whose amount is
  in its range, also one that keeps its amount (deal 242 only changed its stage), and not with a small deal
  (deal 13). A scan conflicts with anything.
* **The unit of a query depends on its plan**, and the [planner](glossary.md) of chapter 4 chooses the plan by
  its estimated cost, from the collection as it is. The same `where(F.login == "dee")` that reads one index
  group on a populated collection is answered by a scan on an empty one, where a scan costs nothing, and then
  takes the whole collection ("Check and add" below shows it). Indexes narrow conflicts as well as reads, and
  `explain()` tells you which plan, and so which unit, a query will use.

### 2. Realistic: verify before you write

Most business rules have the shape "check, then write": assign a deal only to a user who exists; create a login
only if it is free. The check is a read, so it is a precondition, and that is exactly what makes the rule hold
under concurrency.

#### Checking a reference

Some conflicts are the point. Assigning an opportunity to Cy is valid only while Cy's user exists. If the
assigning transaction reads Cy's cell, that read is a precondition, and a concurrent removal of the user
becomes a conflict instead of a dangling owner. `tr.remove_mutable(name)` deletes the cell `name` when the
transaction commits; like a write, it is checked against the cell's value in the base:

```python
def retire(login):
    return lambda tr: tr.remove_mutable(f"user:{login}")

def assign(number, login, check):
    def work(tr):
        if check and tr.get_mutable(f"user:{login}") is None:
            raise ProtoValidationError(f"no user {login!r}")
        deals = tr.get_root_object("opportunities")
        tr.set_root_object("opportunities", deals.set_at(number, deals.get_at(number).with_(owner=erp_app.user(login))))
    return work

print("unchecked:", race(retire("cy"), assign(30, "cy", check=False)))
with db.new_transaction() as tr:
    tr.new_mutable("user:cy", tr.new_object(login="cy", name="Cy Park"))
print("checked:  ", race(retire("cy"), assign(31, "cy", check=True)))
```

Output:

```text
unchecked: both committed
checked:   conflict on CELL 'user:cy'
```

The unchecked assignment committed, and deal 30 now names a user that no longer exists. The checked one
conflicted on Cy's cell, and its retry would find no user and refuse.

#### Check and add

The most common concurrency question is "create it if it does not exist yet": a user with a new login, a
contact with a new e-mail. Two transactions that both check, find nothing and add must not both commit. A
database that checks only what transactions wrote would let them: when the two new members land on different
keys (seats 1 and 2 below), neither wrote what the other wrote, and each kept the rule "one dee" on its own
snapshot. That anomaly has a name, **write skew**: two transactions each read the same thing, each write
something different, and together they break a rule that each of them kept. Here the check is a read, so it
is a precondition, and the later of the two is refused. What they conflict on depends on **how the existence
was checked**. `EqualityIndex(..., unique=True)` declares a
[unique index](glossary.md): an equality index (chapter 4) that refuses two elements with the same key:

```python
from proto_db import EqualityIndex

with db.new_transaction() as tr:
    tr.set_root_object("logins", tr.new_dictionary())                                   # keyed by login
    tr.set_root_object("staff", tr.new_dictionary().add_index(EqualityIndex("by_login", "login")))
    tr.set_root_object("accounts", tr.new_dictionary().add_index(EqualityIndex("by_login", "login", unique=True)))
    tr.set_root_object("people", tr.new_dictionary())                                   # no index
    for root in ("staff", "people"):                  # 50 existing members (an empty collection is scanned)
        members = tr.get_root_object(root)
        for seat in range(100, 150):
            members = members.set_at(seat, tr.new_object(login=f"user{seat}"))
        tr.set_root_object(root, members)

def by_key(n):
    def work(tr):
        logins = tr.get_root_object("logins")
        if logins.has("dee"):
            raise ProtoValidationError("dee exists")
        tr.set_root_object("logins", logins.set_at("dee", tr.new_object(login="dee", seat=n)))
    return work

def by_lookup(n):
    def work(tr):
        staff = tr.get_root_object("staff")
        if from_collection(staff).where(F.login == "dee").count():
            raise ProtoValidationError("dee exists")
        tr.set_root_object("staff", staff.set_at(n, tr.new_object(login="dee")))
    return work

def unique_no_read(n):
    def work(tr):
        accounts = tr.get_root_object("accounts")
        tr.set_root_object("accounts", accounts.set_at(n, tr.new_object(login="dee")))
    return work

def by_scan(n):
    def work(tr):
        people = tr.get_root_object("people")
        if any(person.login == "dee" for person in people.values()):
            raise ProtoValidationError("dee exists")
        tr.set_root_object("people", people.set_at(n, tr.new_object(login="dee")))
    return work

for label, make in (("by key, has(k)", by_key), ("by an equality lookup", by_lookup),
                    ("unique index, no read", unique_no_read), ("by a scan", by_scan)):
    print(f"{label:24} {race(make(1), make(2))}")
try:
    db.run(unique_no_read(3))
except ProtoValidationError:
    print("a later duplicate, run alone: ProtoValidationError")
```

Output:

```text
by key, has(k)           conflict on KEY 'dee'
by an equality lookup    conflict on INDEX_GROUP 'dee' of index 'by_login'
unique index, no read    conflict on INDEX_GROUP 'dee' of index 'by_login'
by a scan                conflict on WHOLE
a later duplicate, run alone: ProtoValidationError
```

| How existence is checked | The conflict unit |
|---|---|
| by key or element (`get_at(k)`, `has(k)`, `has(e)`) | that key or that element |
| by an equality index on the field, when the planner uses that index | the group of that index key |
| with a declared unique index | the group, imposed by the engine even when the application does not read first |
| by a traversal, or a query no equality index answers | the whole collection |

All four are correct; they differ in what else they conflict with. Keying the collection by the identifier, or
declaring a unique index on it, keeps the conflict to the one identifier. A unique index also refuses a
duplicate as soon as it is written (`ProtoValidationError`, at `set_at`): the last line above is a later
transaction, run alone after `dee` was committed, and it is refused at once. The retry of the refused
transaction of the race, through `run`, meets exactly that.

Keyed by the login, the check is not even what makes the two writers conflict: `set_at("dee")` alone declares
the key, because a write that was not read is checked too (example 3). Without the `has` test, the second
writer would still be refused on `KEY 'dee'`. The check decides what its retry then does: with it, the retry
sees `dee` and refuses; without it, the retry overwrites the first writer's `dee` with its own.

The lookup's unit holds only while the planner answers it from the index. On an empty collection a scan costs
nothing, so the planner scans, and the same check takes the whole collection:

```python
with db.new_transaction() as tr:
    tr.set_root_object("guests", tr.new_dictionary().add_index(EqualityIndex("by_login", "login")))

def plan_of(root):
    with db.new_transaction() as tr:
        return from_collection(tr.get_root_object(root)).where(F.login == "dee").explain()["plan"]

print("plan on staff (51 members):", plan_of("staff"), "| plan on guests (empty):", plan_of("guests"))
```

Output:

```text
plan on staff (51 members): IndexLookup | plan on guests (empty): Filter
```

`Filter` is a scan with a condition (chapter 4). Here that costs nothing: no transaction writes `guests`
meanwhile. On a busy collection that starts empty, two such checks conflict on `WHOLE` until it has members.

#### `Database.run` retries

A conflict is not an error in your program. It says "someone else changed what you relied on; redo the work
on the new state". `Database.run(fn)` does that: it calls `fn(tr)` in a fresh transaction, commits, and on a
conflict calls `fn` again on a new snapshot, with a bounded exponential back-off with jitter, up to `retries`
times (10 by default). Here Bob's move of deal 40 conflicts with Ann's, which commits while Bob's first
attempt runs:

```python
attempts, notices = [], []

def bob_closes(tr):
    attempts.append(len(attempts) + 1)
    if len(attempts) == 1:                            # Ann commits while Bob's first attempt runs
        erp_app.advance(db, 40, "proposal", "ann")
    deals = tr.get_root_object("opportunities")
    current = deals.get_at(40)
    tr.set_root_object("opportunities", deals.set_at(40, current.with_(previous=current, stage="won",
                                                                       changed_by="bob")))
    return f"deal 40 won after {current.stage}"

notices.append(db.run(bob_closes))                    # the external effect: after run returned, once
deal = db.new_transaction().get_root_object("opportunities").get_at(40)
chain = []
while deal is not None:
    chain.append(f"{deal.stage} ({deal.changed_by})")
    deal = deal.previous
print("attempts:", attempts, "| notices:", notices)
print("history of deal 40:", " -> ".join(reversed(chain)))
```

Output:

```text
attempts: [1, 2] | notices: ['deal 40 won after proposal']
history of deal 40: qualified (import) -> proposal (ann) -> won (bob)
```

Bob's second attempt read Ann's version, so his new version points at it: no update was lost, and the history
holds both. Three rules for the function given to `run`:

* It may run **several times**, so external effects (an e-mail, an API call, a message) go **after** `run`
  returns, from what it returned.
* It does its reading **inside**, through the `tr` it receives. A value read before `run` belongs to an
  older snapshot, and nothing checks it at commit.
* `run` re-raises the conflict after `retries` retries (`retries + 1` attempts). A unit that many writers hit
  needs a design where they touch different units (a key each, a set, a counted set), not more retries.

`ProtoOutcomeUnknownError` (a commit that may or may not have been applied, on cloud storage and on a space
that several machines run together, chapter 10) is never retried: a retry could apply the work twice.

### 3. At an edge: writes you did not read, and collections inside others

#### Writes you did not read are checked too

A transaction may write a root or a cell without reading it first: a [blind write](glossary.md). It is a
precondition as well: the commit still compares it with the value it had in the transaction's base, so the
last writer never wins silently:

```python
first, second = db.new_transaction(), db.new_transaction()
first.set_root_object("company", first.new_object(name="ACME", currency="USD"))    # neither read the root
second.set_root_object("company", second.new_object(name="ACME", currency="EUR"))
first.commit()
try:
    second.commit()
except ProtoConflictError as error:
    print("blind write refused:", error)
print("currency:", db.new_transaction().get_root_object("company").currency)
```

Output:

```text
blind write refused: Root 'company' of database 'erp' was changed by a concurrent commit (unit ROOT)
currency: USD
```

A collection built separately (`tr.new_dictionary()`) and assigned to an existing root is such a blind write
too: it **replaces** the root, compared against the base value. Fine-grained intentions are recorded only on
the collection that `get_root_object` returned (or a version derived from it), assigned back to the same root
of the same transaction.

#### A collection kept from an older transaction

The check compares with the base of the transaction that commits, and nothing else. A collection read in one
transaction and assigned in a later one is, for the later one, a collection built elsewhere: a blind write
whose base is the newest version, which nobody changed since. It commits, and it erases what was committed in
between. Ann reads the follow-up list, Bob adds deal 2 to it, and Ann's program, still holding the version it
read, adds deal 3 in a new transaction:

```python
with db.new_transaction() as tr:
    tr.set_root_object("follow_up", tr.new_dictionary().set_at(1, "call back"))

kept = db.new_transaction().get_root_object("follow_up")                 # Ann reads, and keeps the value
db.run(lambda tr: tr.set_root_object("follow_up", tr.get_root_object("follow_up").set_at(2, "send quote")))
db.run(lambda tr: tr.set_root_object("follow_up", kept.set_at(3, "visit")))   # Ann writes from what she kept
print("deals to follow up:", list(db.new_transaction().get_root_object("follow_up").keys()))
```

Output:

```text
deals to follow up: [1, 3]
```

Bob's deal 2 is gone, and nothing was refused: the second transaction never read what it changed, so it had
nothing to compare. The rule is to **read and derive inside the transaction that writes**, through the `tr`
it receives; `run` makes that the natural shape, and with it Ann's function would read the list again and
keep deal 2. This is a gap the model documents rather than polices ("reusing objects" and "a read-modify-write
split across two transactions", principle P2 of [the design principles](../design-principles.md)).

#### One level only

Fine units apply to the collection that is the **direct value of a root**. A collection inside another
collection, or inside a record, has no units of its own: changing it is writing the unit that contains it.
`erp_app` keeps the groups as sets inside one dictionary, so two adds to the same group are two writes of
the same key:

```python
def add_member(login):
    def work(tr):
        groups = tr.get_root_object("groups")
        tr.set_root_object("groups", groups.set_at("sales", groups.get_at("sales").add(login)))
    return work

print("nested set, two adds:", race(add_member("dee"), add_member("eve")))
print("set root, two adds:  ", race(on_root("group:sales", lambda s: s.add("fay")),
                                     on_root("group:sales", lambda s: s.add("gus"))))
```

Output:

```text
nested set, two adds: conflict on KEY 'sales'
set root, two adds:   both committed
```

A mutable cell is one unit whatever it holds. A dictionary kept in a cell has no keys of its own for the
model: the sales settings below are one cell, so two transactions that change different settings both write
the cell, and the later one is refused:

```python
with db.new_transaction() as tr:
    tr.new_mutable("settings:sales", {"currency": "ARS", "quota": 100})

def set_setting(name, value):
    def work(tr):
        settings = dict(tr.get_mutable("settings:sales"))    # a stored dict is frozen: copy, change, write back
        settings[name] = value
        tr.set_mutable("settings:sales", settings)
    return work

print("a dictionary in a cell, two keys:", race(set_setting("currency", "USD"), set_setting("quota", 120)))
```

Output:

```text
a dictionary in a cell, two keys: conflict on CELL 'settings:sales'
```

When concurrent writers are expected inside one part of the model, give that part a root of its own: a
dictionary root keyed by the setting, here, would let both commit.

#### A record holding the deals

The same holds the other way round: storing a collection obtained from `get_root_object` (or a version
derived from it) inside a record, another root or a cell records the **whole** collection, because the stored
value depends on all of it. A report record that keeps "the deals as they were" conflicts with any change of
any deal:

```python
keep = lambda tr: tr.set_root_object("report", tr.new_object(deals=tr.get_root_object("opportunities")))
print("a record holding the deals:", race(move(16, "won"), keep))
```

Output:

```text
a record holding the deals: conflict on WHOLE
```

To keep a picture of a collection without depending on it, keep a reference to the version instead:
`tr.snapshot_ref` names the version the transaction started on, and `Database.snapshot_at` reopens it,
read-only, at any later time. Chapter 6 is about that reference.

## Ask the database

When a commit is refused, the error says what was refused and why. `ProtoConflictError` is a
`ProtoLockingError`, which is a `ProtoDBError`. `ProtoLockingError` is only the family name of the errors of
concurrent access: despite the name, no lock on data is ever taken. Its other member,
`ProtoTimeoutError`, is raised when a commit cannot get its turn to be checked and published (the storage's
root lock) within the space's `lock_timeout`. A `ProtoConflictError` carries:

* `unit`: the conflict unit whose precondition failed, a `Unit` with four fields: `kind`, `root` (the root
  it belongs to; `None` for a cell and for the name sets), `key` (the key, the element, the cell's name or the
  index key) and `index` (the index, for `INDEX_GROUP` and `RANGE`). `kind` is a `UnitKind`, one of `ROOT` (a
  record, number or string root), `ROOT_PRESENCE` (a collection root still exists and holds a collection of
  the same kind: what `get_root_object` of a collection records), `ROOT_NAMES` (the set of root names),
  `CELL`, `CELL_NAMES` (the set of cell names), `KEY`, `ELEMENT`, `COUNT` (the count of one element of a
  counted set), `RECORDS` (the records of one key of a dictionary with repeated keys), `POSITION`, `WHOLE`,
  `INDEX_DEFS` (the index definitions of a collection), `INDEX_GROUP` and `RANGE`;
* `unit` is `None` when the refusal is not about a part of the data: the database no longer exists in the
  newest version, modules were installed concurrently (chapter 8), the storage refused the publication of
  the new version itself because another one was published at the same moment, or, on several machines, the
  commit could not be ordered in time (chapter 10). The message says which;
* `database`: the name of the database;
* `code`: a stable number for the kind of error, 70100 for a conflict;
* its message, which says the same in a sentence.

```python
def refusal(first, second):
    """Like race, but return the ProtoConflictError itself (None when both committed)."""
    a, b = db.new_transaction(), db.new_transaction()
    first(a)
    second(b)
    a.commit()
    try:
        b.commit()
    except ProtoConflictError as error:
        return error

error = refusal(move(60, "won"), move(60, "lost"))
print("database:", error.database, "| code:", error.code)
print("unit:", error.unit)
print("message:", error)
```

Output:

```text
database: erp | code: 70100
unit: Unit(kind=<UnitKind.KEY: 'key'>, root='opportunities', key=60, index=None)
message: Key 60 of root 'opportunities' of database 'erp' was changed by a concurrent commit (unit KEY)
```

A program turns the unit into a message for the person who was refused, instead of "please try again":

```python
def for_people(error):
    """What changed under the user, from the unit of a conflict."""
    unit = error.unit
    if unit is None:
        return "someone changed data you relied on"
    kind = unit.kind.name
    if kind == "KEY" and unit.root == "opportunities":
        return f"deal {unit.key} was changed by someone else"
    if kind == "CELL":
        return f"{unit.key} was changed by someone else"
    if kind == "INDEX_GROUP":
        return f"the {unit.root} whose {unit.index} key is {unit.key!r} changed"
    if kind == "RANGE":
        return f"a value in the range your query read ({unit.index}) changed"
    if kind == "WHOLE":
        return f"something in {unit.root} changed while you read all of it"
    return f"{unit.root} was changed by someone else"

for first, second in ((move(61, "won"), move(61, "lost")),
                      (rename_user("ann", "Ann L."), rename_user("ann", "A. Lee")),
                      (move(63, "qualified"), after_query(leads, 66, "qualified")),
                      (move(484, "won"), after_query(largest, 65, "won")),
                      (move(67, "won"), after_query(by_title, 68, "won"))):
    print(for_people(refusal(first, second)))
```

Output:

```text
deal 61 was changed by someone else
user:ann was changed by someone else
the opportunities whose by_stage key is 'lead' changed
a value in the range your query read (by_amount) changed
something in opportunities changed while you read all of it
```

For a `RANGE`, `key` is the range itself (a `KeyRange`). Its bounds, `low` and `high`, are not the amounts
the query wrote but their order keys, an encoding the engine compares without running any code of yours;
a message for people names the index, not the bounds. The error is data, not text to parse: a
caller that wants to retry checks the type, and one that wants to explain reads the unit.

## The copy that drifts

The obvious answer of "The problem" is a version number kept by hand: a cell `version:opportunities` that
every writer must read and increment. It is a second copy of a fact the database already holds ("the
opportunities changed"), and like every copy kept by hand, it is only as true as the least careful writer.
An import script that changes a deal through plain `move`, without the wrapper, changes the opportunities and
leaves the counter as it was:

```python
before = db.new_transaction()
counter_seen = before.get_mutable("version:opportunities")
before.abort()
db.run(move(50, "won"))                               # an import that forgot the counter
after = db.new_transaction()
print("the counter changed:", after.get_mutable("version:opportunities") != counter_seen,
      "| deal 50 changed:", after.get_root_object("opportunities").get_at(50).stage)
after.abort()
```

Output:

```text
the counter changed: False | deal 50 changed: won
```

A cache, a screen or a second process that trusts the counter now believes nothing changed. In a relational
database with a version column, the writer that trusts it would also overwrite the import's change: its
`UPDATE ... WHERE version = n` still matches. Here the counter is not what protects the data. The
transaction's own reads are, whether or not anybody remembered the counter:

```python
print("counter guard after the import:", race(move(51, "won"), whole_root(move(51, "lost"))))
```

Output:

```text
counter guard after the import: conflict on KEY 51
```

The guarded writer read the counter, which held, and deal 51, which did not. The commit refused it on deal 51.
Nothing has to be kept beside the data, so nothing can drift from it: the preconditions are recorded by the
operations themselves, for every writer, the forgetful one included.

## Exercises

1. The root `group:sales` is a set. Ann adds `"hal"` to it while Bob removes `"ann"` from it, on the same
   snapshot. Do both commit?
2. Cy counts the leads with an equality lookup and stores the count in a root `lead_count`, while Ann wins
   deal 302 (a proposal). Does Cy commit? And if Cy had counted all the deals with `len()`?
3. Turn the conflict of the second case of exercise 2 into a sentence with `for_people`.

Solution. **1.** Yes. An add has no unit, and the remove's unit is the element `"ann"`, which Ann's add did
not change:

```python
print("add and remove of different members:",
      race(on_root("group:sales", lambda s: s.add("hal")), on_root("group:sales", lambda s: s.remove("ann"))))
members = db.new_transaction().get_root_object("group:sales")
print("hal:", members.has("hal"), "| ann:", members.has("ann"))
```

Output:

```text
add and remove of different members: both committed
hal: True | ann: False
```

Solution. **2.** The lookup reads the group of the key `lead` of the index `by_stage`. Deal 302 was a proposal
and becomes won: it never enters or leaves that group, so Cy commits. `len()` reads the whole collection, so
any change of any deal refuses it:

```python
def count_leads(tr):
    tr.set_root_object("lead_count", leads(tr.get_root_object("opportunities")).count())

def count_all(tr):
    tr.set_root_object("lead_count", len(tr.get_root_object("opportunities")))

print("lookup:", race(move(302, "won"), count_leads))
print("len():", race(move(305, "won"), count_all))
```

Output:

```text
lookup: both committed
len(): conflict on WHOLE
```

Solution. **3.**

```python
print(for_people(refusal(move(308, "won"), count_all)))
space.close()
```

Output:

```text
something in opportunities changed while you read all of it
```

## What this does not do

The model checks what a transaction read and wrote, and nothing else. Two gaps are deliberate:

* **Reading from a `Snapshot` records nothing.** Two kinds of reading must not be confused. What a
  transaction reads comes from its base, and is checked at its commit. A `Snapshot`, the read-only object
  `db.snapshot_at(...)` returns, reads one fixed version, and its reads are never checked: a summary that a
  transaction computes from a snapshot and writes is not refused when the snapshot's data changes meanwhile.
  That is the deliberate way out, for a long report that must not conflict with every change it reads.
* **A read-modify-write split across two transactions is not seen.** If one transaction reads and a later one
  writes a value computed from that read, the second commit has nothing to compare with ("A collection kept
  from an older transaction", example 3). Read and write in the same transaction, which is what `run` makes
  natural.

These limits follow from the model; none of them can produce a result that no serial order produces:

* **Hot units.** A [hot unit](glossary.md) is one that many transactions change at once. Of N concurrent
  transactions on the same unit, one commits per attempt and the others redo their work. Commutative
  operations (`Set.add`, counted sets, `List.append_last`) do not have this limit.
* **Traversals.** A transaction that iterates a collection and then writes conflicts with any concurrent change
  of it; a range query, with any change inside its range.
* **No merge inside a record.** Two changes of different attributes of one record conflict; nothing merges
  them.
* **Extra conflicts.** A record restored with `with_` is a new record; a count answered by an equality lookup
  depends on the content of the group's members; and a transaction that records more than 1,024 fine
  preconditions on one root, its writes included, has them replaced by the whole collection ("The conflict
  units, one by one"). All of them cost a retry, never a wrong result.
* **No locks on data, and no fairness.** Nothing can reserve a unit in advance, and a long transaction over a
  heavily written unit can exhaust its retries.
* **Entities and aggregates under one owner.** An [entity](glossary.md) lives in a mutable cell (chapter 3),
  so it is one `CELL` unit: two transactions that change the same entity conflict, whichever attributes they
  change. The semantic model stores a maintained aggregate (the total of a user's opportunities, say) on its
  owner, so two transactions that change different opportunities of the same user both write the user's cell,
  and the later one is refused and retried ([semantic chapter 3](semantic-model/03-computed-and-aggregates.md),
  "The price: the aggregate's owner is written").
* **One ordering point per space.** Each commit first prepares in parallel with the others, outside any lock:
  it computes the index keys of its changes, saves every new record it wrote to the storage, and checks its
  preconditions against the newest version it can read. Then it takes its turn, the one lock of the space
  (the storage's root lock): it checks only what was committed since that pre-check, applies its intentions,
  saves the new version's root and publishes it. Those turns run one at a time, briefly, so the commit rate of
  one space does not grow with cores. A commit refused at either step leaves the records it saved in the
  storage, reachable from no version: nothing reads them, and the storage, which only grows (chapter 1), does
  not reclaim them.

Every rule, the commit protocol and the known limits are in [the concurrency model](../source/concurrency-model.rst);
the decision is D73 in [the decisions](../decisions.md).

For readers of earlier releases: up to 2.0.0rc4, `proto_db` checked conflicts per root, as the hand-written
counter of "The problem" does, and a write that was not read was not checked at all, so the last writer
could win without notice. Since 2.0.0rc5 it uses the model of this chapter.

## What to take away

* A transaction reads one fixed base; at commit, what it read must still hold, and then its changes are
  reapplied on the newest version.
* The conflict unit follows from the call: a key, an element, an index group, a range, or the whole collection.
  Read only what the logic needs.
* Writes that were not read are checked too; there is no silent last writer.
* "Check, then write" is safe when the check is a read in the same transaction; key the collection or declare a
  unique index to keep the conflict to one identifier.
* A conflict means "redo it": let `Database.run` retry, and do external effects after it returns.

Depth: [the concurrency tutorial](../source/tutorials/concurrency.rst) (identifiers without a shared counter,
and a cell used as a lock on work outside the database, with an owner and an expiry), [the concurrency model](../source/concurrency-model.rst)
(every rule, the commit protocol, the known limits), and
[queries under concurrency](queries/06-queries-under-concurrency.md).

Next: [6. Time](06-time.md)
