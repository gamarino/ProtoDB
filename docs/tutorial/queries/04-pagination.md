# 4. Pagination

A report of a thousand opportunities is read a page at a time. `proto_db` gives three ways to do it, and they
answer different questions: an **offset window** (`skip` and `take`), a **pager** bound to one snapshot, and
**keyset pagination**, which continues after the last key shown (`keys(after=k)` on a `Dictionary`, or a range
condition on the order's own index), with positional access (`key_at_position`, `position_of`) beside it.

## The problem

Ann browses the opportunities in the web application, largest first, five a page; each page is a new request,
and Bob and Cy commit changes between her clicks. The obvious way is to answer request *k* with
`skip(k * 5).take(5)` on the current version. If, between two of her clicks, a deal moves from her second page
to her first, the row that was last on page 1 moves down to page 2 and she sees it twice; if one moves the other
way, she never sees one. Nothing fails: the pages are simply not pages of one list.

**The idea, in plain words.** There are two ways out. Read every page from the same version of the database,
the one the first page was read from, and hand the request a small reference to that version and that query so
that the next request can come back to it. Or remember the last value shown of the order (the last amount, or
the last key) and ask for what comes after it: a change elsewhere cannot shift what comes next.

**Its name.** The first is a *pager* and its *token*; the second is *keyset pagination*. The window by count,
`skip` and `take`, is an *offset window*.

**If you know SQL or an ORM.** `skip` and `take` are `OFFSET` and `LIMIT`, with the same drift but not always
the same cost: over a walk of an index, the offset is found in the index tree without reading the rows before
it. Keyset pagination is `WHERE amount < :last ORDER BY amount DESC LIMIT n`, as in SQL. A pager is closest to a
cursor `WITH HOLD` over a snapshot that other sessions can join (PostgreSQL's `pg_export_snapshot`), except that
its token is plain bytes that any later request or process resumes, with no session kept open.

## The data

```python
from proto_db import F, MemoryStorage, ObjectSpace, from_collection

import erp_app
from erp_app import plan_of

space = ObjectSpace(MemoryStorage())
db = space.new_database("erp")
erp_app.seed(db)
```

The examples change the data with `erp_app.advance(db, number, stage, who, **changes)`, which commits the next
version of opportunity `number`: the given stage, `changed_by=who`, and any other attribute given (`amount=...`).

## Offset windows

`skip(n).take(size)` is a window over the ordered result. Over a range index it is answered from the index in
key order, and the window is found by *rank* (a row's position in the order, which the index tree's counts give):
page 150 does not read the 750 rows before it, and `explain()` marks such a `Limit` with `by_rank`. A window over
a sort, or over an index walk with a residual filter (chapter 3), reads every row before it instead (chapter 7
counts them):

```python
def page(k, size=5):
    with db.new_transaction() as tr:
        query = (from_collection(tr.get_root_object("opportunities"))
                 .order_by(F.amount, descending=True).skip(k * size).take(size))
        return plan_of(query), [(d.number, d.amount) for d in query.to_list()]

for k in (0, 1, 150):
    print(k, *page(k))
```

Output:

```text
0 Limit <- IndexOrderedScan [(243, 9991), (486, 9982), (729, 9973), (972, 9964), (242, 9954)]
1 Limit <- IndexOrderedScan [(485, 9945), (728, 9936), (971, 9927), (241, 9917), (484, 9908)]
150 Limit <- IndexOrderedScan [(542, 3054), (785, 3045), (55, 3035), (298, 3026), (541, 3017)]
```

An offset window is fine for a result that does not change while it is read. Each page above ran in its own
transaction, as a web request would, so a commit between two pages moves rows across the boundary: a row can
be skipped or shown twice. Exercise 3 reproduces it.

## A pager: every page from one snapshot

`Transaction.pager(root, where=..., order_by=..., page_size=...)` binds the query to the transaction's
snapshot. It takes the name of a root, and its conditions must be written in the *list form*, plain data a token
can carry: `[path, operator, value]` per condition, the conditions of one list joined by an implicit "and". The
operators are strings (`"=="`, `"!="`, `"<"`, `">="`, `"in"`, `"contains"`, `"between[]"` with two
values, `"?N"` for `is_none`), and `["|", a, b]` and `["!", a]` write an "or" and a "not". An `F` condition or a
lambda is refused with `ProtoValidationError`. `order_by` takes paths, or `(path, True)` for descending:

```python
with db.new_transaction() as tr:
    pager = tr.pager("opportunities", where=[["stage", "==", "proposal"], ["amount", ">=", 5000]],
                     order_by=[("amount", True), "number"], page_size=50)
    first = [(d.number, d.amount) for d in pager.page(0)][:3]
    token = pager.token()
    print(pager.rows, "rows,", pager.pages, "pages; first rows:", first, "| token:", type(token).__name__,
          "| by rank:", pager.by_rank)

erp_app.advance(db, 242, "won", "cy")                 # the best proposal is won meanwhile

resumed = db.resume_pager(token)                      # a later request, or another process
print("page 0 again:", [(d.number, d.amount) for d in resumed.page(0)][:3])
print("last page:", len(resumed.page(resumed.pages - 1)), "rows")
with db.new_transaction() as tr:
    print("a new query now finds", from_collection(tr.get_root_object("opportunities"))
          .where((F.stage == "proposal") & (F.amount >= 5000)).count(), "rows")
```

Output:

```text
180 rows, 4 pages; first rows: [(242, 9954), (485, 9945), (728, 9936)] | token: bytes | by rank: False
page 0 again: [(242, 9954), (485, 9945), (728, 9936)]
last page: 30 rows
a new query now finds 179 rows
```

The resumed pager still answers from the snapshot the token names, so the report is consistent from its
first page to its last, while a new query sees the change. A token is bytes: store it in a session or a URL
and resume it anywhere `db` is open, in this process or another, after a restart too. Every version stays
readable in this release (nothing reclaims old versions, decision D56), so a token does not expire.

**What a pager costs.** `by_rank` says how pages are served. When the plan can seek (no condition, or one
condition answered by the index of the order), each page is found by rank. Otherwise, as here (two conditions
and two order keys), the pager reads its whole result once, when it is created, and slices it; a pager resumed
from a token in a process that has not read that result reads it again. Measured cold, by chapter 7's method,
on 5,000 opportunities: a pager by amount with no condition costs 114 stored objects for its first page; one over
the leads, by amount, costs 15,010 at creation, more than a full scan (10,008), and as much again when resumed
in a fresh process; its later pages cost nothing more there. For a web application whose requests land on
different processes, prefer a condition the order's own index answers, or keyset pagination below. The
[pager and rank](../../source/design-guide/pager-and-rank.rst) page of the design guide explains how a page is
found by rank.

```python
with db.new_transaction() as tr:
    by_amount = tr.pager("opportunities", where=[["amount", ">=", 5000]], order_by=[("amount", True)], page_size=50)
    print(by_amount.rows, "rows, by rank:", by_amount.by_rank)
```

Output:

```text
540 rows, by rank: True
```

## Keyset pagination

Ann's list is ordered by amount, and every amount differs. Her next page is the five largest amounts below the
last one she saw: a range condition on the amount index, which the planner answers by rank:

```python
def page_after(last_amount, size=5):
    with db.new_transaction() as tr:
        query = (from_collection(tr.get_root_object("opportunities"))
                 .where(F.amount < last_amount).order_by(F.amount, descending=True).take(size))
        return plan_of(query), query.explain()["by_rank"], [(d.number, d.amount) for d in query.to_list()]

print(*page_after(9954))
```

Output:

```text
Limit <- Filter <- IndexOrderedScan True [(485, 9945), (728, 9936), (971, 9927), (241, 9917), (484, 9908)]
```

When the order has ties, the last value seen does not say where to resume: the order needs a unique key, such as
a tuple `(amount, number)` held in a range index over a computed key (chapter 5).

A `Dictionary` is ordered by its own key, so it can also be walked from a key and addressed by position:

```python
with db.new_transaction() as tr:
    deals = tr.get_root_object("opportunities")
    keys = deals.keys(after=995)
    print("keys from 995:", list(keys))
    print("key at position 10:", deals.key_at_position(10), "| position of key 500:", deals.position_of(500))
```

Output:

```text
keys from 995: [996, 997, 998, 999]
key at position 10: 10 | position of key 500: 500
```

`keys(after=k)` returns the keys after `k`, in order, lazily: it reads only as many as are taken. Keyset
pagination remembers the last key of a page and asks for the keys after it: the walk starts at that key in the
tree, without counting the rows before it, and a concurrent insertion never shifts the next page. Each page is
read from the version current then, so the pages together are not one snapshot: no row repeats, no row that
existed throughout is skipped, but a row inserted before the cursor is never seen, and a removed one simply
does not come. Positional access runs in O(log n) from the tree's node counts.

## Which to use

| Need | Use |
|---|---|
| a short result, or one that does not change while it is read | `skip` / `take` |
| a long report that must not repeat or skip rows while others write | a pager and its token |
| a long list browsed page after page, ordered by an indexed unique value | keyset: a range condition, or `keys(after=k)` |
| "row number 10" of a dictionary | `key_at_position` / `position_of` |

Under concurrency the choice also decides what a read declares, inside a transaction that writes (chapter 6). A
window over a `Dictionary` by offset declares every key before it, and the whole collection when it reaches the
end. `keys(after=k)` declares the keys from `k` to the last one it returned, and to the end of the dictionary
when it reached the end. A pager, positional access and an ordered walk of an index (keyset by amount
included) declare the whole collection. A transaction that only reads declares nothing that matters: it never
conflicts ([chapter 6](06-queries-under-concurrency.md)).

## Exercises

**1.** Walk the keys of the opportunities after 990, four a page, by keyset pagination, until the end, each page
in its own transaction. After the first page, another user adds opportunity 1000. Does any page shift?

Solution. `keys(after=k)` is lazy: `islice` takes the first four, and the last key of a page is where the next
one starts:

```python
from itertools import islice

def add_opportunity(tr, number):
    users = {login: erp_app.user(login) for login in erp_app.LOGINS}
    deals = tr.get_root_object("opportunities")
    tr.set_root_object("opportunities", deals.set_at(number, erp_app.opportunity_record(tr, number, users)))

last = 990
while True:
    with db.new_transaction() as tr:
        page_keys = list(islice(tr.get_root_object("opportunities").keys(after=last), 4))
    if not page_keys:
        break
    print(page_keys)
    if last == 990:
        db.run(lambda tr: add_opportunity(tr, 1000))
    last = page_keys[-1]
```

Output:

```text
[991, 992, 993, 994]
[995, 996, 997, 998]
[999, 1000]
```

No page shifts: the new key comes after the cursor, so it appears on the last page, and the pages before it are
unchanged.

**2.** Make a pager over the leads of 9,000 or more, ten a page, by amount descending. How many rows and pages?
Then lead 723 is lost. Does a resumed pager give the same second page, and does a new one?

Solution. The conditions use the list form, which a token can describe:

```python
with db.new_transaction() as tr:
    leads = tr.pager("opportunities", where=[["stage", "==", "lead"], ["amount", ">=", 9000]],
                     order_by=[("amount", True)], page_size=10)
    second = [d.number for d in leads.page(1)]
    print(leads.rows, "rows,", leads.pages, "pages; page 1:", second)
    lead_token = leads.token()
erp_app.advance(db, 723, "lost", "ann")
print("resumed page 1 is the same:", [d.number for d in db.resume_pager(lead_token).page(1)] == second)
with db.new_transaction() as tr:
    fresh = tr.pager("opportunities", where=[["stage", "==", "lead"], ["amount", ">=", 9000]],
                     order_by=[("amount", True)], page_size=10)
    print("a new pager:", fresh.rows, "rows; page 1:", [d.number for d in fresh.page(1)])
```

Output:

```text
36 rows, 4 pages; page 1: [723, 966, 234, 477, 720, 963, 231, 474, 717, 960]
resumed page 1 is the same: True
a new pager: 35 rows; page 1: [966, 234, 477, 720, 963, 231, 474, 717, 960, 228]
```

The resumed pager reads the version its token names, before the loss; a new pager reads the current one, where
723 is no longer a lead and every later row moves up by one.

**3.** Reproduce Ann's problem: read page 0 with `page`, commit a change that moves a small deal to the top,
then read page 1. Which row does she see twice?

Solution. `page` is the helper of "Offset windows"; each call is its own transaction. The last line closes what
the chapter opened:

```python
first_page = page(0)[1]
erp_app.advance(db, 7, "qualified", "bob", amount=9999)   # deal 7 (1259) becomes the largest
second_page = page(1)[1]
print("page 0:", first_page)
print("page 1:", second_page)
print("seen twice:", sorted(set(first_page) & set(second_page)))
space.close()
```

Output:

```text
page 0: [(243, 9991), (486, 9982), (729, 9973), (972, 9964), (242, 9954)]
page 1: [(242, 9954), (485, 9945), (728, 9936), (971, 9927), (241, 9917)]
seen twice: [(242, 9954)]
```

A pager made before the change would not have shown it: all its pages come from one version.

## What this does not do

* An offset window has no memory: each request is a new query on the version current then. It never fails; it
  drifts.
* A token carries no signature and no access check: whoever holds it reads the snapshot it names. Do not hand
  one to a party that may not read every version of the database
  ([the query planner](../../source/query-planner.rst), "Results, caching and pages").
* A token is refused (`ProtoStalePagerError`) when the process that resumes it would plan its query differently:
  another release of the library (its query semantics or its planner) or another version of an extractor the
  plan names. It is refused rather than paged in another order, because rows that tie on the order come in the
  plan's order (chapter 3); ending the order with a unique key, as `"number"` above, keeps the order total.
* A pager pins a version: the report it gives is consistent and, by design, does not show later commits.
* A pager pages a root by name, with list-form conditions. It cannot carry a lambda, a nested collection, a
  join or a `group_by`. `Queryable.pager(page_size)` pages any query, but only in its own process: it has no
  token.
* A pager whose plan cannot seek reads its whole result at creation, and again on resume in a fresh process
  ("What a pager costs").
* Keyset pagination needs an order with no ties; `keys(after=k)` walks a `Dictionary` by its own key only.
* Inside a transaction that writes, a pager, positional access and an ordered index walk declare the whole
  collection ("Which to use").

Next: [5. Range, vector and custom indexes](05-range-vector-and-custom-indexes.md)
