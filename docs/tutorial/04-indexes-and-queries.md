# 4. Indexes and queries

[Tutorial](README.md) · [Glossary](glossary.md) · previous: [3. Modelling](03-modelling.md) · next: [5. Concurrency](05-concurrency.md)

Chapter 3 gave the ERP its shape: 1,000 opportunities, each owned by a user. Every morning Ann asks
for the proposals, Bob for the large deals, Cy for the deals Cy owns. This chapter answers the question every
one of them asks without saying it: **how does the database find the opportunities a question is about without
reading them all, and how do you see what it did?** It shows the two obvious answers, where they stop working,
and what `proto_db` does instead. The [queries tutorial](queries/README.md) covers every operator, reading the
database's choice in full, pagination, custom ways of finding data, queries under concurrency and the
performance pitfalls.

## The problem

### The obvious solution: walk

The ERP of chapter 3, built with nothing to help a search (`indexes=False`; what that is, is the subject of
this chapter). The obvious way to find the proposals is to read every opportunity and keep the ones that match:

```python
from proto_db import F, MemoryStorage, ObjectSpace, from_collection

import erp_app

space = ObjectSpace(MemoryStorage())
db = space.new_database("erp")
erp_app.seed(db, indexes=False)

def walk(deals, stage):
    """The obvious search: read every opportunity, keep those at ``stage``."""
    read, found = 0, []
    for deal in deals.values():
        read += 1
        if deal.stage == stage:
            found.append(deal.number)
    return read, found

tr = db.new_transaction()
read, found = walk(tr.get_root_object("opportunities"), "proposal")
print(f"read {read} opportunities to find {len(found)} proposals")
read, found = walk(tr.get_root_object("opportunities"), "won")
print(f"read {read} opportunities to find {len(found)} won")
tr.abort()
```

Output:

```text
read 1000 opportunities to find 333 proposals
read 1000 opportunities to find 0 won
```

It is correct, and for 1,000 opportunities read once it is the right answer. Its cost is the size of the
collection, whatever the answer: finding no won deal at all read all 1,000, and finding one deal among a
million reads a million records. On a file storage each of them is also a load from disk and a decode. The
[queries tutorial's chapter 7](queries/07-performance-pitfalls.md) measures that cost.

### The next obvious solution: keep the lookup yourself

The second idea is to keep, beside the opportunities, a dictionary from each stage to the numbers of the
opportunities at that stage, built once and updated by every program that changes a stage. A search then reads
one entry of the dictionary instead of the whole collection:

```python
with db.new_transaction() as tr:
    by_stage = tr.new_dictionary()
    for number, deal in tr.get_root_object("opportunities").items():
        numbers = by_stage.get_at(deal.stage) if by_stage.has(deal.stage) else tr.new_set()
        by_stage = by_stage.set_at(deal.stage, numbers.add(number))
    tr.set_root_object("deals_by_stage", by_stage)

tr = db.new_transaction()
print("proposals, from the hand-kept lookup:", len(tr.get_root_object("deals_by_stage").get_at("proposal")))
tr.abort()
```

Output:

```text
proposals, from the hand-kept lookup: 333
```

It is fast, and today it is right. But to the database, `deals_by_stage` and `opportunities` are two
unrelated roots. Every writer of an opportunity, in every program, forever, must remember to update both, and
nothing tells the one that forgets. The section "The copy that drifts" runs that writer.

**The idea, in plain words.** Keep the lookup, but make it part of the collection itself, so that the change
that stores an opportunity is also the change that updates the lookup, in the same step, with no second root
that a writer could forget. And let a question say only *what* it wants ("the proposals"), not *how* to find
them: the database looks at the lookups the collection carries, estimates what each way of answering would
cost, picks the cheapest, and can show the choice it made.

**Its name.** A lookup kept inside a collection is an [**index**](glossary.md). An
[**equality index**](glossary.md) answers "is equal to" (`==`, `in`); a [**range index**](glossary.md) also
answers "less than", "at least", "between", and yields its elements in order. Reading every element, the walk
above, is a [**full scan**](glossary.md). The part of the database that chooses how to answer a question is
the [**planner**](glossary.md); what it chose, the steps from an index or a scan up to the answer, is the
[**query plan**](glossary.md). A condition the plan checks on each element it read, because no index answered
it, is a [**residual filter**](glossary.md).

**If you know SQL or an ORM.** This is `CREATE INDEX` and `EXPLAIN`, and the likeness holds well: you declare
indexes, the planner picks among them by estimated cost, and the answer never depends on the choice. It stops
in three places. An index here is part of the collection's value: `add_index` returns a new collection, which
you store like any other change, and every older version of the collection keeps the indexes it had. There is
no separate statistics job: the estimates come from the indexes' own counts, kept current by every write.
And a query is built in Python (`from_collection(...).where(...)`), not in a string.

## Examples

### 1. Simple: a query with no index

A query is built by chaining method calls, each returning a new query, in the style of C#'s LINQ
(Language-Integrated Query); this chapter calls that the LINQ front end. `from_collection(collection)` starts it,
`.where(condition)` narrows it, and `.count()` or `.to_list()` runs it. `F.stage` names an attribute; comparisons,
`&`, `|` and `~` combine conditions. `query.explain()` returns the query plan as nested dictionaries; the small
helper `plan_of` (also in `erp_app.py`) prints its node names from the top down:

```python
def plan_of(query):
    """The node names of a query's plan, from the root down."""
    names, node = [], query.explain()
    while node:
        names.append(node["plan"])
        node = node["children"][0] if node.get("children") else None
    return " <- ".join(names)

tr = db.new_transaction()
deals = tr.get_root_object("opportunities")
proposals = from_collection(deals).where(F.stage == "proposal")
print(plan_of(proposals), "->", proposals.count(), "of", len(deals))
tr.abort()
```

Output:

```text
Filter <- CollectionScan -> 333 of 1000
```

With no index, the only access path is a scan of every element, with the condition as a `Filter` over it.
Read it from the right: the `CollectionScan` reads all 1,000 opportunities, and the `Filter` keeps the 333
proposals. It is the walk of "The problem", written as a question.

### 2. Realistic: the indexes of the ERP

An index belongs to a collection. `add_index` builds it over the elements the collection holds and returns a
new version of the collection; from then on every change updates the index in the same step.

```python
from proto_db import EqualityIndex, RangeIndex

with db.new_transaction() as tr:
    deals = (tr.get_root_object("opportunities")
             .add_index(EqualityIndex("by_stage", "stage"))
             .add_index(RangeIndex("by_amount", "amount"))
             .add_index(EqualityIndex("by_owner", "owner")))
    tr.set_root_object("opportunities", deals)

tr = db.new_transaction()
deals = tr.get_root_object("opportunities")
print(deals.index_names())
for label, query in [
    ("stage == proposal", from_collection(deals).where(F.stage == "proposal")),
    ("amount >= 9000", from_collection(deals).where(F.amount >= 9000)),
    ("owned by Ann", from_collection(deals).where(F.owner == erp_app.user("ann"))),
    ("proposal and amount >= 9000", from_collection(deals).where((F.stage == "proposal") & (F.amount >= 9000))),
]:
    print(f"{label:28} {plan_of(query):24} {query.count()} rows")
tr.abort()
```

Output:

```text
['by_amount', 'by_owner', 'by_stage']
stage == proposal            IndexLookup              333 rows
amount >= 9000               IndexRange               108 rows
owned by Ann                 IndexLookup              334 rows
proposal and amount >= 9000  Filter <- IndexRange     36 rows
```

* An `EqualityIndex` answers `==` and `in`; a `RangeIndex` also answers `<`, `<=`, `>`, `>=` and `between`,
  and yields its elements in key order.
* An equality index keeps, for each key, the elements that have it: the 333 proposals are one group of
  `by_stage`, Ann's 334 opportunities one group of `by_owner`. The elements that share one key of an equality
  index are an [**index group**](glossary.md), and a lookup reads one group without touching the others.
* `F.owner == erp_app.user("ann")` compares a `MutableObject` handle: it indexes by the entity's identity, so
  "Ann's opportunities" is a lookup however often Ann's record changes.
* With two conditions, the planner used the index it estimated cheaper (the 108 amounts of 9,000 or more) and kept
  the stage as a residual `Filter`. It never drops a condition.

An index is used because the planner estimated it cheaper, not because it exists: on a small collection a
scan can win. Whatever the plan, the answer is the same set of elements a full scan gives; the test suite
checks that invariant on generated data (`tests/property/test_index_equals_scan.py`).

### 3. At an edge: when the index is not used

Three questions the indexes do not answer by a lookup: a condition on an attribute no index covers, a "not
equal" on a collection of three, and the same "not equal" on the thousand:

```python
with db.new_transaction() as tr:
    small = tr.new_dictionary().add_index(EqualityIndex("by_stage", "stage"))
    for n in range(3):
        small = small.set_at(n, tr.new_object(number=n, stage=erp_app.STAGES[n % 3]))
    tr.set_root_object("small", small)

tr = db.new_transaction()
deals, small = tr.get_root_object("opportunities"), tr.get_root_object("small")
for label, query in [
    ("title == opportunity 5", from_collection(deals).where(F.title == "opportunity 5")),
    ("3 deals, stage != lead", from_collection(small).where(F.stage != "lead")),
    ("1000 deals, stage != lead", from_collection(deals).where(F.stage != "lead")),
    ("proposal or amount > 9000", from_collection(deals).where((F.stage == "proposal") | (F.amount > 9000))),
]:
    print(f"{label:26} {plan_of(query):24} {query.count()} rows")
tr.abort()
```

Output:

```text
title == opportunity 5     Filter <- CollectionScan 1 rows
3 deals, stage != lead     Filter <- CollectionScan 2 rows
1000 deals, stage != lead  IndexComplement          666 rows
proposal or amount > 9000  Union <- IndexLookup     405 rows
```

* No index covers `title`, so the only plan is a full scan with the condition as a residual filter: 1,000
  reads for one row. The answer is right; only the cost tells.
* On three elements, reading them all is cheaper than going through the index, and the planner says so. On a
  thousand, the same condition reads every group of the stage index except the leads (`IndexComplement`).
* An "or" of two conditions that each have an index is a `Union` of two index plans (`plan_of` follows only
  the first child). If one side had no index, the only plan would be a scan filtered by the whole "or".

## Shaping the result

`order_by`, `then_by`, `skip`, `take` and `select` shape the result; `group_by` aggregates.

```python
from proto_db import Agg

tr = db.new_transaction()
deals = tr.get_root_object("opportunities")
top = (from_collection(deals).where(F.stage == "proposal")
       .order_by(F.amount, descending=True).then_by(F.number).take(3)
       .select({"number": F.number, "amount": F.amount}))
print(top.to_list())
per_owner = (from_collection(deals)
             .group_by(F.owner, {"owner": Agg.key(), "n": Agg.count(), "largest": Agg.max(F.amount)})
             .to_list())
print(sorted((row["owner"].get(tr).name, row["n"], row["largest"]) for row in per_owner))
print(erp_app.pipeline(deals))
tr.abort()
```

Output:

```text
[{'number': 242, 'amount': 9954}, {'number': 485, 'amount': 9945}, {'number': 728, 'amount': 9936}]
[('Ann Lee', 334, 9991), ('Bob Ruiz', 333, 9917), ('Cy Park', 333, 9954)]
[('lead', 334, 1808821), ('proposal', 333, 1795500), ('qualified', 333, 1783179)]
```

The same front end works over plain Python iterables (`from_collection([...])`), which makes it easy to try a
query before any data is stored.

## Ask the database

Before anything runs, the planner turns the question into a plan. For each condition it lists the ways the
collection's indexes offer to answer it, and always the full scan; it estimates the cost of each, in rows
produced and index groups visited; it takes the cheapest, and every condition the chosen index does not answer
becomes a residual filter above it. It never drops a condition, and it keeps no plan from one query to the
next: each plan is worked out from the collection version the transaction reads.

`explain()` asks the database which plan it chose, without running it. It returns the plan as a dictionary:
the node, the index it reads, the planner's estimate and the children.

```python
tr = db.new_transaction()
plan = from_collection(tr.get_root_object("opportunities")).where(F.amount.between(9000, 9100)).explain()
print(plan["plan"], plan["index"]["index"], plan["index"]["kind"], "| estimated rows:", plan["estimate"]["rows"])
tr.abort()
```

Output:

```text
IndexRange by_amount RangeIndex | estimated rows: 11.0
```

With two conditions, the tree has two nodes, and the estimates are worth reading against what the query
returns:

```python
tr = db.new_transaction()
query = from_collection(tr.get_root_object("opportunities")).where((F.stage == "proposal") & (F.amount >= 9000))
node = query.explain()
while node:
    detail = node.get("predicate") or node.get("term")
    print(f"{node['plan']:12} {node.get('index', {}).get('index', ''):10} {detail}  estimated rows {node['estimate']['rows']}")
    node = node["children"][0] if node["children"] else None
print("actual rows:", query.count())
tr.abort()
```

Output:

```text
Filter                  {'path': 'stage', 'op': '==', 'value': 'proposal'}  estimated rows 54.0
IndexRange   by_amount  {'path': 'amount', 'op': '>=', 'value': 9000}  estimated rows 108.0
actual rows: 36
```

Read it from the bottom up. The `IndexRange` on `by_amount` reads the opportunities of 9,000 or more (its
`term`), and its estimate, 108, is exact here. An equality index counts the elements of the group it would
read; a range index counts the distinct keys in the range and multiplies by the average number of elements per
key, which is exact when, as here, every amount is different. The
`Filter` above it is the residual filter (its `predicate`): it keeps the proposals among the 108. Its estimate,
54, is a guess (half of what it reads), and the query returns 36. The planner chose `by_amount` because 108
rows to filter cost less than the 333 proposals of `by_stage`.

The [queries tutorial](queries/03-indexes-and-the-planner.md) reads every field of it, and
[its chapter 6](queries/06-queries-under-concurrency.md) shows how the plan decides what a query declares to a
concurrent commit.

## A stable report

A long report read page by page while other people commit is a [**pager**](glossary.md): it is bound to one
snapshot, so no page repeats or skips a row, whatever is committed between pages. Its conditions are
`[path, operator, value]` lists rather than `F` expressions, because a list is plain data: from it the pager
can give a token (`pager.token()`, a few bytes) that names its snapshot and its query, and
`db.resume_pager(token)`, in a later request or another process, serves the same pages
([queries chapter 4](queries/04-pagination.md)). `tr.pager(root, where=..., order_by=..., page_size=...)`
plans the query once; `order_by` lists attributes, a pair `(attribute, True)` meaning descending; `pager.rows`
and `pager.pages` say how much there is, and `pager.page(n)` reads page `n`, from 0:

```python
with db.new_transaction() as tr:
    pager = tr.pager("opportunities", where=[["stage", "==", "proposal"]], order_by=[("amount", True), "number"],
                     page_size=100)
    print(pager.rows, "rows in", pager.pages, "pages; the first starts with", pager.page(0)[0].number)
```

Output:

```text
333 rows in 4 pages; the first starts with 242
```

Chapter 6 shows the pager while another user keeps writing.

## The copy that drifts

The hand-kept lookup of "The problem" is right as long as every writer remembers it. Cy imports a new
proposal, opportunity 1000, with a program written a year later by someone who never heard of
`deals_by_stage`. It stores the opportunity, as it should, and touches nothing else:

```python
def cy_imports(tr):
    deals = tr.get_root_object("opportunities")
    deal = tr.new_object(number=1000, title="opportunity 1000", stage="proposal", amount=5_000,
                         owner=erp_app.user("cy"), contact=0, changed_by="cy", previous=None)
    tr.set_root_object("opportunities", deals.set_at(1000, deal))

db.run(cy_imports)

tr = db.new_transaction()
deals = tr.get_root_object("opportunities")
read, found = walk(deals, "proposal")
print("the walk:            ", len(found), "proposals")
print("the hand-kept lookup:", len(tr.get_root_object("deals_by_stage").get_at("proposal")), "proposals")
query = from_collection(deals).where(F.stage == "proposal")
print("the index:           ", query.count(), "proposals, by", plan_of(query))
tr.abort()
```

Output:

```text
the walk:             334 proposals
the hand-kept lookup: 333 proposals
the index:            334 proposals, by IndexLookup
```

The commit was accepted, and rightly so: it changed only `opportunities`, and nothing in the database says
that `deals_by_stage` describes it. No check of the commit could have helped, and nothing compares the two
roots afterwards. The stale count is a valid answer to the database; it is found later, by someone else, as a
wrong report.

The index did not need Cy's program to know about it. `set_at` computed the new version of the dictionary and
the new version of each of its indexes in one step, in the writer's own transaction, so there is no way to
store an opportunity and leave `by_stage` behind. That is what "the index is part of the collection" buys: not
speed alone, but a lookup that cannot disagree with its data.

## Exercises

**1.** Bob wants his opportunities between 5,000 and 5,100. Before you run it, say which index the planner
reads and which condition becomes the residual filter. Then check, and compare the estimate with the count.

Solution.

```python
tr = db.new_transaction()
query = from_collection(tr.get_root_object("opportunities")).where(
    (F.owner == erp_app.user("bob")) & F.amount.between(5000, 5100))
plan = query.explain()
index_node = plan["children"][0]
print(plan_of(query), "| index:", index_node["index"]["index"], "| range estimated", index_node["estimate"]["rows"],
      "| filter estimated", plan["estimate"]["rows"], "| actual", query.count())
tr.abort()
```

Output:

```text
Filter <- IndexRange | index: by_amount | range estimated 12.0 | filter estimated 6.0 | actual 4
```

The amount range holds 12 opportunities (the `IndexRange`'s estimate, exact again because every amount is
different) and Bob's group of the owner index 333: the range is cheaper, and the owner is the residual filter. The `Filter`'s estimate, 6, is again half
of what it reads; 4 of the 12 are Bob's.

**2.** Make "the opportunities of contact 7" a lookup instead of a scan. Show the plan before and after.

Solution.

```python
def contact_7(tr):
    return from_collection(tr.get_root_object("opportunities")).where(F.contact == 7)

tr = db.new_transaction()
print("before:", plan_of(contact_7(tr)), contact_7(tr).count())
tr.abort()

with db.new_transaction() as tr:
    tr.set_root_object("opportunities",
                       tr.get_root_object("opportunities").add_index(EqualityIndex("by_contact", "contact")))

tr = db.new_transaction()
print("after: ", plan_of(contact_7(tr)), contact_7(tr).count())
tr.abort()
```

Output:

```text
before: Filter <- CollectionScan 5
after:  IndexLookup 5
```

`add_index` returned a new collection, which had to be stored with `set_root_object`, like any change of
chapter 2. The answer is the same; only the plan changed.

**3.** Page through Bob's opportunities of 9,000 or more, the largest first, ten to a page. How many pages are
there, and what is on the last one?

Solution.

```python
with db.new_transaction() as tr:
    pager = tr.pager("opportunities", where=[["owner", "==", erp_app.user("bob")], ["amount", ">=", 9000]],
                     order_by=[("amount", True), "number"], page_size=10)
    print(pager.rows, "rows in", pager.pages, "pages; the last:",
          [(deal.number, deal.amount) for deal in pager.page(pager.pages - 1)])
space.close()
```

Output:

```text
36 rows in 4 pages; the last: [(706, 9122), (949, 9113), (217, 9029), (460, 9020), (703, 9011), (946, 9002)]
```

## What this does not do

* **Estimates are estimates.** An equality index's estimate is a count; a range index's assumes that its keys
  hold the same number of elements each; a residual filter's is a fixed guess (half of what it reads), and the planner can choose a slower plan because of it. It can only be slow, never
  wrong: every plan answers what a full scan answers. `explain()` is how you find out.
* **A small collection may be scanned.** On a few elements a scan can cost less than an index, and the planner
  then scans (the "not equal" on three opportunities above). An index there buys little, and still costs
  every write.
* **An index costs every write.** Each change of an indexed collection also writes a new version of each of its
  indexes. Index what you query, and nothing else; the
  [performance pitfalls](queries/07-performance-pitfalls.md) measure the cost.
* **A query declares what it read.** When the transaction that ran a query commits, what the query read (one
  index group, a range, or the whole collection for a scan) is checked against concurrent commits, so the plan
  also decides which other writers can force a retry. Chapter 5 explains what a commit checks, and
  [queries chapter 6](queries/06-queries-under-concurrency.md) shows it plan by plan.
* **No SQL.** A query is built in Python, with the LINQ front end, or as lists of conditions like the pager's;
  joins and aggregates are in [the queries tutorial](queries/02-aggregates-and-joins.md), and
  [the query planner](../source/query-planner.rst) lists every plan it can run.

## What to take away

* A walk over every element is correct and costs the size of the collection; a lookup kept by hand beside the
  collection drifts the day one writer forgets it.
* An index is part of the collection: the change that stores an element updates every index in the same step.
* A query says what it wants; the planner chooses how, by estimated cost, and keeps every condition it did not
  answer by an index as a residual filter.
* `explain()` shows the plan that runs, with its estimates; the answer is the same whatever the plan.
* A pager reads a long result page by page from one snapshot.

Depth: [the queries tutorial](queries/README.md), [indexing and
querying](../source/tutorials/indexing-querying.rst), [the query planner](../source/query-planner.rst).

Next: [5. Concurrency](05-concurrency.md)
