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

**A short history.** Until 2.0.0rc4, `proto_db` itself worked this way: its unit of conflict was the named
root. It tried to soften the coarse unit, and the softening brought two defects of its own, which are not
properties of version-per-root locking (the hand-written version above reads its cell on every write, so it
never loses an update): a collection written without being read was merged by replaying its operations, but
only under a condition the caller could not see; and a root or a cell written without being read was compared
with nothing, so the last writer won, silently. 2.0.0rc5 replaced the coarse unit and both defects with the
model of this chapter ([decision D73](../decisions.md)), which every later version, the current one included,
uses.

**The idea, in plain words.** Do not protect "the opportunities". Protect exactly what each transaction looked
at. While a transaction works, every operation notes what it saw ("deal 5 was this version") and what it wants
to change ("deal 5 becomes this new version"). At commit, the notes are checked against the newest committed
version: if everything the transaction saw is still as it saw it, its changes are applied to that newest
version, even though the transaction never saw it. If one note fails, nothing is published, and the
transaction is redone on a new base. Ann and Bob moving different deals saw different things, so both commit.
Ann and Bob moving the same deal saw the same thing, and the second one's note fails.

**Its name.** What an operation saw of its base, which must still hold at commit, is a
[precondition](glossary.md). The change it wants to make, recorded as data, is an [intention](glossary.md).
The part of the state one precondition protects (a key, a cell, an element, the group of an index key, a range
of keys, a whole collection) is its [conflict unit](glossary.md). The guarantee is that committed transactions
are [serializable](glossary.md) in commit order. The rest of the chapter adds two more terms: a
[blind write](glossary.md) (example 3) and a [unique index](glossary.md) (example 2).

> **If you know SQL or an ORM.** A relational database lets you pick an isolation level. At `READ COMMITTED`,
> the default of PostgreSQL, a read-then-write loses updates unless you take a lock first with
> `SELECT ... FOR UPDATE`, which makes the other writer wait. At `SERIALIZABLE`, the database watches what you
> read and aborts one transaction with a serialization failure, which your code retries. `proto_db` has one
> level, the second one: every transaction is serializable, and reading through a snapshot (below, "What this
> does not do") is the one deliberate way out. There are **no locks to take**, so there is no `FOR UPDATE` and
> no deadlock: nothing ever waits for another transaction. A transaction runs on its base, the check happens
> at commit, and the loser redoes its work. The likeness stops at the unit: it is not a row, a page or a
> table, but exactly what the operation read (one key, one group of an index, one range of keys), and it
> follows from the call you make, not from a lock you declare. An ORM's version column is the obvious answer
> above; "The copy that drifts" shows what happens when one writer forgets it.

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

| You do | The unit | Two transactions conflict when |
|---|---|---|
| read or write a record, number or string root | the root (`ROOT`) | either changed it |
| read or write a mutable cell | the cell (`CELL`) | either changed it, read or not |
| `get_at(k)`, `has(k)`, `set_at(k)`, `remove_at(k)` on a dictionary root | the key (`KEY`) | both touch key `k` and one changes it |
| `add(e)` to a set | none | never: every order leaves `e` present |
| `remove(e)` from a set | the element (`ELEMENT`) | `e` changed concurrently |
| `add` to a counted set | none | never: counts compose |
| `append_last` to a list | none | never: appends land in commit order |
| `set_at(i)` of an existing list position | the position (`POSITION`) | both change position `i` |
| `insert_at`, `remove_at`, `append_first` on a list | the whole list (`WHOLE`) | anything changed the list (for the transaction that inserted) |
| a query answered by an equality index | the group of the key (`INDEX_GROUP`) | an element entered or left the group, or a member changed |
| a query answered by a range index | the key range (`RANGE`) | an element with a key inside the range was added, removed or changed |
| a write to a collection with a `unique=True` index | the group of the written key (`INDEX_GROUP`) | another transaction wrote an element with the same key, read or not |
| `len`, iteration, `keys()`, `values()`, a scan | the whole collection (`WHOLE`) | anything in it changed |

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
* A **query** declares what its plan read. The lookup returned the leads themselves, so their content is what
  it read: it conflicts when a deal enters or leaves the `lead` group (deal 12 left it) and when a lead changes
  while staying one (deal 15's amount), but not when a deal outside the group changes (deal 11). The range query
  conflicts with any change of an element whose amount is in its range, also one that keeps its amount (deal
  242 only changed its stage), and not with a small deal (deal 13). A scan conflicts with anything. Indexes
  narrow conflicts as well as reads, and `explain()` tells you which plan, and so which unit, a query will
  use.

### 2. Realistic: verify before you write

Most business rules have the shape "check, then write": assign a deal only to a user who exists; create a login
only if it is free. The check is a read, so it is a precondition, and that is exactly what makes the rule hold
under concurrency.

#### Checking a reference

Some conflicts are the point. Assigning an opportunity to Cy is valid only while Cy's user exists. If the
assigning transaction reads Cy's cell, that read is a precondition, and a concurrent removal of the user
becomes a conflict instead of a dangling owner:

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
contact with a new e-mail. Two transactions that both check, find nothing and add must not both commit. What
they conflict on depends on **how the existence was checked**. `EqualityIndex(..., unique=True)` declares a
[unique index](glossary.md): an equality index (chapter 4) that refuses two elements with the same key:

```python
from proto_db import EqualityIndex

with db.new_transaction() as tr:
    tr.set_root_object("logins", tr.new_dictionary())                                   # keyed by login
    tr.set_root_object("staff", tr.new_dictionary().add_index(EqualityIndex("by_login", "login")))
    tr.set_root_object("accounts", tr.new_dictionary().add_index(EqualityIndex("by_login", "login", unique=True)))
    tr.set_root_object("people", tr.new_dictionary())                                   # no index
    for root in ("staff", "people"):                  # 50 existing members: enough for the planner to use an index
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
    print("the retry of a duplicate: ProtoValidationError")
```

Output:

```text
by key, has(k)           conflict on KEY 'dee'
by an equality lookup    conflict on INDEX_GROUP 'dee' of index 'by_login'
unique index, no read    conflict on INDEX_GROUP 'dee' of index 'by_login'
by a scan                conflict on WHOLE
the retry of a duplicate: ProtoValidationError
```

| How existence is checked | The conflict unit |
|---|---|
| by key or element (`get_at(k)`, `has(k)`, `has(e)`) | that key or that element |
| by an equality index on the field | the group of that index key |
| with a declared unique index | the group, imposed by the engine even when the application does not read first |
| by a traversal, or a query no equality index answers | the whole collection |

All four are correct; they differ in what else they conflict with. Keying the collection by the identifier, or
declaring a unique index on it, keeps the conflict to the one identifier. A unique index also refuses a
duplicate within the transaction (`ProtoValidationError` at once) and, after a concurrent duplicate, the
retry through `run` sees it and fails the same way.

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
precondition as well: the commit still compares it with the value it had in the transaction's base. The
silent last writer of rc4 does not exist:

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

When concurrent writers are expected inside one part of the model, give that part a root of its own.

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

When a commit is refused, the error says what was refused and why. `ProtoConflictError` (a
`ProtoLockingError`, so a `ProtoDBError`) carries:

* `unit`: the conflict unit whose precondition failed, a `Unit` with four fields: `kind` (a `UnitKind`:
  `KEY`, `CELL`, `ROOT`, `ELEMENT`, `POSITION`, `INDEX_GROUP`, `RANGE`, `WHOLE` and a few more), `root` (the root
  it belongs to; `None` for a cell), `key` (the key, the element, the cell's name or the index key) and `index`
  (the index, for `INDEX_GROUP` and `RANGE`). `unit` is `None` when a conflict is not about one unit;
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

For a `RANGE`, `key` is the range itself (a `KeyRange`), whose bounds are kept in an internal order form,
not as the amounts the query wrote; name the index, not the bounds. The error is data, not text to parse: a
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

* **Reading from a `Snapshot` records nothing.** A summary computed from `db.snapshot_at(...)` is not refused
  when its source changes; that is the deliberate way out, the analogue of `READ COMMITTED`.
* **A read-modify-write split across two transactions is not seen.** If one transaction reads and a later one
  writes a value computed from that read, the second commit has nothing to compare with. Read and write in the
  same transaction, which is what `run` makes natural.

These limits follow from the model; none of them can produce a result that no serial order produces:

* **Hot units.** A [hot unit](glossary.md) is one that many transactions change at once. Of N concurrent
  transactions on the same unit, one commits per attempt and the others redo their work. Commutative
  operations (`Set.add`, counted sets, `List.append_last`) do not have this limit.
* **Traversals.** A transaction that iterates a collection and then writes conflicts with any concurrent change
  of it; a range query, with any change inside its range.
* **No merge inside a record.** Two changes of different attributes of one record conflict; nothing merges
  them.
* **Extra conflicts.** A record restored with `with_` is a new record, and a transaction that records more
  than 1,024 fine preconditions on one root has them replaced by the whole collection; both cost a retry,
  never a wrong result.
* **No locks, and no fairness.** Nothing can reserve a unit in advance, and a long transaction over a heavily
  written unit can exhaust its retries.
* **One ordering point per space.** Validation and publication of one space run one at a time; the commit
  rate does not grow with cores. Building and saving the work does run in parallel.

Every rule, the commit protocol and the known limits are in [the concurrency model](../source/concurrency-model.rst);
the decision is D73 in [the decisions](../decisions.md).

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
lock cells), [the concurrency model](../source/concurrency-model.rst)
(every rule, the commit protocol, the known limits), and
[queries under concurrency](queries/06-queries-under-concurrency.md).

Next: [6. Time](06-time.md)
