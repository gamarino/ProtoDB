# 4. Pagination

A report of a thousand opportunities is read a page at a time. `proto_db` gives three ways to do it, and they
answer different questions: an **offset window** (`skip` and `take`), a **pager** bound to one snapshot, and
**key-ordered access** on a `Dictionary` (`keys(after=k)`, `key_at_position`, `position_of`).

## The problem

Ann browses the opportunities in the web application, largest first, five a page; each page is a new request,
and Bob and Cy commit changes between her clicks. The obvious way is to answer request *k* with
`skip(k * 5).take(5)` on the current version. If, between two of her clicks, a deal moves from her second page
to her first, the row that was last on page 1 moves down to page 2 and she sees it twice; if one moves the other
way, she never sees one. Nothing fails: the pages are simply not pages of one list.

**The idea, in plain words.** There are two ways out. Read every page from the same version of the database,
the one the first page was read from, and hand the request a small reference to that version and that query so
that the next request can come back to it. Or, when the list is ordered by a key, remember the last key shown
and ask for the keys after it: a change elsewhere cannot shift what comes next.

**Its name.** The first is a *pager* and its *token*; the second is *keyset pagination*. The window by count,
`skip` and `take`, is an *offset window*.

**If you know SQL or an ORM.** `skip` and `take` are `OFFSET` and `LIMIT`, with the same drift; keyset
pagination is `WHERE key > :last ORDER BY key LIMIT n`. A pager has no direct SQL equivalent: it is closest to
a cursor in a long `REPEATABLE READ` transaction, except that its token can be resumed by another request or
another process.

## The data

```python
from proto_db import F, MemoryStorage, ObjectSpace, from_collection

import erp_app
from erp_app import plan_of

space = ObjectSpace(MemoryStorage())
db = space.new_database("erp")
erp_app.seed(db)
```

## Offset windows

`skip(n).take(size)` is a window over the ordered result. Over a range index it is answered from the index in
key order, so a deep page does not sort the whole collection:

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
be skipped or shown twice. The [Time chapter](../06-time.md) of the complete tutorial measures it.

## A pager: every page from one snapshot

`Transaction.pager(root, where=..., order_by=..., page_size=...)` binds the query to the transaction's
snapshot. Its conditions use the list form (`[path, operator, value]`), which a token can describe; `order_by`
takes paths, or `(path, True)` for descending:

```python
with db.new_transaction() as tr:
    pager = tr.pager("opportunities", where=[["stage", "==", "proposal"], ["amount", ">=", 5000]],
                     order_by=[("amount", True), "number"], page_size=50)
    first = [(d.number, d.amount) for d in pager.page(0)][:3]
    token = pager.token()
    print(pager.rows, "rows,", pager.pages, "pages; first rows:", first, "| token:", type(token).__name__)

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
180 rows, 4 pages; first rows: [(242, 9954), (485, 9945), (728, 9936)] | token: bytes
page 0 again: [(242, 9954), (485, 9945), (728, 9936)]
last page: 30 rows
a new query now finds 179 rows
```

The resumed pager still answers from the snapshot the token names, so the report is consistent from its
first page to its last, while a new query sees the change. A token is bytes: store it in a session or a URL
and resume it anywhere `db` is open. The [pager and rank](../../source/design-guide/pager-and-rank.rst)
page of the design guide explains how a page is found without reading the pages before it.

## Key-ordered access on a Dictionary

A `Dictionary` is ordered by key, so it can be walked from a key (*keyset* pagination) and addressed by
position:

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

`keys(after=k)` returns the keys after `k`, in order. Keyset pagination remembers the last key of a page and
asks for the keys after it: the walk starts at that key in the tree, without counting the rows before it, and
a concurrent insertion never shifts the next page. Positional access runs in O(log n) from the tree's node counts.

## Which to use

| Need | Use |
|---|---|
| a short result, or one that does not change while it is read | `skip` / `take` |
| a long report that must not repeat or skip rows while others write | a pager and its token |
| walking a dictionary in key order, page after page | `keys(after=k)` |
| "row number 10" of a dictionary | `key_at_position` / `position_of` |

Under concurrency the choice also decides what a read declares: a window over a `Dictionary` by offset depends
on every key before it, `keys(after=k)` only on the keys it read, and positional access on the whole
collection ([chapter 6](06-queries-under-concurrency.md)).

## Exercises

**1.** Walk the keys of the opportunities after 990, four a page, by keyset pagination, until the end.

Solution. `keys(after=k)` is lazy: `islice` takes the first four, and the last key of a page is where the next
one starts:

```python
from itertools import islice

with db.new_transaction() as tr:
    deals, last = tr.get_root_object("opportunities"), 990
    while page_keys := list(islice(deals.keys(after=last), 4)):
        print(page_keys)
        last = page_keys[-1]
```

Output:

```text
[991, 992, 993, 994]
[995, 996, 997, 998]
[999]
```

**2.** Make a pager over the leads of 9,000 or more, ten a page, by amount descending. How many rows and pages?
Does a resumed pager give the same second page?

Solution. The conditions use the list form, which a token can describe:

```python
with db.new_transaction() as tr:
    leads = tr.pager("opportunities", where=[["stage", "==", "lead"], ["amount", ">=", 9000]],
                     order_by=[("amount", True)], page_size=10)
    second = [d.number for d in leads.page(1)]
    print(leads.rows, "rows,", leads.pages, "pages; page 1:", second)
    lead_token = leads.token()
print("resumed page 1 is the same:", [d.number for d in db.resume_pager(lead_token).page(1)] == second)
```

Output:

```text
36 rows, 4 pages; page 1: [723, 966, 234, 477, 720, 963, 231, 474, 717, 960]
resumed page 1 is the same: True
```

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
* A token is refused (`ProtoStalePagerError`) when its query would now plan differently, for example after an
  extractor's version changed; it is never paged in another order.
* A pager pins a version: the report it gives is consistent and, by design, does not show later commits.
* Keyset pagination with `keys(after=k)` walks a `Dictionary` by its key only. For another order, use a pager.

Next: [5. Range, vector and custom indexes](05-range-vector-and-custom-indexes.md)
