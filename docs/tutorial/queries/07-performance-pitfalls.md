# 7. Performance pitfalls

Every figure in this chapter is measured: either here, by the code beside it, or by the repository's
performance suite, cited with its source. Most of the time a query spends reading goes to the stored objects it
has to decode (an object as stored is an *atom*), so the chapter counts those first:
`ObjectSpace.atom_cache_stats()["loads"]` is the number of atoms read from storage and decoded, and a freshly
opened space starts with an empty cache, which makes the count exact and repeatable. Times follow as samples,
all taken on one machine: an AMD Ryzen 5 5500U, CPython 3.14.6 free-threaded, the spaces in a temporary
directory on tmpfs, with this tree (`2.0.0rc7.dev0`). The atom counts are checked against the code every time the
chapter's tests run; the times are not, so they describe the tree they name. The suite figures cited come from
another commit and are labelled with it.

**About the cited suite figures.** The repository's performance suite was last run at commit `57fd351`
(2.0.0.dev0, on the same model of machine, spaces on ZFS), **before the precondition model**: none of its
figures measures the 2.0.0rc5 commit path, and they are to be re-measured before 2.0.0
([performance](../../source/performance.rst), "How to read these numbers"). They are cited here for the
shape of a cost (an index against a scan, a page by rank), not as the cost in this release.

## The problem

The pipeline screen of the ERP has a search box: the opportunities whose title starts with what the user typed.
On 5,000 opportunities it takes most of a second to answer, while the screen next to it, the five largest
opportunities, opens in a few milliseconds. The obvious way to find out why is to time each query. Times are a poor guide on
their own: they change with the machine, with what is already in memory, and from one run to the next, and a
query that is fast on a developer's hundred records can be slow on a customer's hundred thousand.

**The idea, in plain words.** Most of what a query costs is the number of stored objects it has to read from
storage and decode. Count those, on a space opened afresh so that nothing is in memory yet: the count is exact,
the same on every machine, and it grows with the data in a way you can predict. Then time it, to see what the
count costs here.

**Its name.** A stored object is an *atom*; the count is `ObjectSpace.atom_cache_stats()["loads"]`, and a read
on a freshly opened space is a *cold* read. Cold here means that the process's atom cache is empty; the files
themselves are on tmpfs, so no disk is read, and on a real disk a cold file costs more. Each pitfall below is a
query shape whose atom count grows with the collection when it need not. The search box is pitfall 1, and
exercise 3 fixes it.

**If you know SQL or an ORM.** The atom count plays the part of the buffers read in PostgreSQL's
`EXPLAIN (ANALYZE, BUFFERS)`. Where it stops: it is one counter for the whole query, read before and after,
with no figure per plan node; there is no server and no shared buffer pool to warm, the cache is the process's
own. And the collections are balanced binary trees with one element per node, not B-trees with hundreds of
keys per page, so a lookup reads more atoms than a B-tree reads pages.

## The space

5,000 opportunities on disk, with the indexes of the ERP (`by_stage`, `by_amount`, `by_owner`). Every
measurement opens it afresh and only reads it, except exercise 3, which adds an index at the end; pitfall 4
builds spaces of its own:

```python
import os
import tempfile
import time

from proto_db import F, FileStorage, ObjectSpace, RangeIndex, from_collection

import erp_app
from erp_app import plan_of

workdir = tempfile.TemporaryDirectory(prefix="proto_db-tutorial-")   # this chapter's own directory
home = os.getcwd()
os.chdir(workdir.name)                                # its files stay out of yours

space = ObjectSpace(FileStorage("perf-space", create=True))
erp_app.seed(space.new_database("erp"), opportunities=5000)
space.close()

def cold(read, path="perf-space"):
    """Open the space afresh, run ``read`` on the opportunities; return (result, atoms decoded, seconds)."""
    fresh = ObjectSpace(FileStorage(path))
    tr = fresh.open_database("erp").new_transaction()
    deals = tr.get_root_object("opportunities")
    before, start = fresh.atom_cache_stats()["loads"], time.perf_counter()
    result = read(deals)
    elapsed = time.perf_counter() - start
    loads = fresh.atom_cache_stats()["loads"] - before
    tr.abort()
    fresh.close()
    return result, loads, elapsed

with ObjectSpace(FileStorage("perf-space")) as opened:
    print(len(opened.open_database("erp").new_transaction().get_root_object("opportunities")), "opportunities")
```

Output:

```text
5000 opportunities
```

## Pitfall 1: a scan where an index would do

The same question, through an index and through a scan:

```python
shapes = {
    "amount == 9991 (range index)":     lambda d: from_collection(d).where(F.amount == 9991).count(),
    "title == ... (no index: a scan)":  lambda d: from_collection(d).where(F.title == "opportunity 4242").count(),
    "a lambda (a PythonFilter)":        lambda d: from_collection(d).where(lambda o: o.amount == 9991).count(),
    "title.startswith (a PythonFilter)": lambda d: from_collection(d).where(F.title.startswith("opportunity 4242")).count(),
}
measured = {label: cold(read) for label, read in shapes.items()}
for label, (rows, loads, _) in measured.items():
    print(f"{label:36} {rows:3} rows, {loads:6} atoms decoded")
```

Output:

```text
amount == 9991 (range index)           1 rows,     16 atoms decoded
title == ... (no index: a scan)        1 rows,  10007 atoms decoded
a lambda (a PythonFilter)              1 rows,  10007 atoms decoded
title.startswith (a PythonFilter)      1 rows,  10007 atoms decoded
```

```python
for label, (_, _, elapsed) in measured.items():
    print(f"{label:36} {elapsed * 1000:8.1f} ms (cold)")
```

Sample output (one run on the machine described above; the atom counts above are exact):

```text
amount == 9991 (range index)              1.7 ms (cold)
title == ... (no index: a scan)         636.4 ms (cold)
a lambda (a PythonFilter)               585.5 ms (cold)
title.startswith (a PythonFilter)       607.7 ms (cold)
```

A lookup decodes the few tree nodes on the path to its key; a scan decodes every element, two atoms each (the
element's node in the collection's tree, and the record), plus seven that any query on this space decodes
first (pitfall 3 shows them): 2 x 5,000 + 7 = 10,007. A Python predicate, however selective, is a scan: the time
goes to reading and decoding, and the three scans cost about the same.

That is how a count predicts: a space with a fifth of the opportunities gives a fifth of the scan, and the same
lookup:

```python
small = ObjectSpace(FileStorage("small-space", create=True))
erp_app.seed(small.new_database("erp"), opportunities=1000)
small.close()
for label in ("amount == 9991 (range index)", "title == ... (no index: a scan)"):
    _, loads, _ = cold(shapes[label], path="small-space")
    print(f"{label:36} {loads:6} atoms on 1,000, {measured[label][1]:6} on 5,000")
```

Output:

```text
amount == 9991 (range index)             16 atoms on 1,000,     16 on 5,000
title == ... (no index: a scan)        2007 atoms on 1,000,  10007 on 5,000
```

The scan grows with the collection, 2n + 7 atoms; the lookup did not move. On a customer's 100,000
opportunities the scan would decode 200,007 atoms. The suite shows the same shape at
20,000 records: a point read through a secondary index at 78.1 us per query, the same read with no index
at 47.1 ms ([performance](../../source/performance.rst), "Point reads"; commit `57fd351`, before the precondition
model). Index what you query, and write conditions with `F` and a value so that an index can answer them.

## Pitfall 2: sorting what an index already orders

```python
for label, read in (("order_by(amount).take(10)", lambda d: from_collection(d).order_by(F.amount).take(10).to_list()),
                    ("order_by(title).take(10)", lambda d: from_collection(d).order_by(F.title).take(10).to_list())):
    rows, loads, _ = cold(read)
    print(f"{label:28} {len(rows)} rows, {loads:6} atoms decoded")
```

Output:

```text
order_by(amount).take(10)    10 rows,     35 atoms decoded
order_by(title).take(10)     10 rows,  10007 atoms decoded
```

The amount index yields its elements in order and stops after ten; ordering by an attribute without a range
index reads and sorts everything before it keeps ten. Add a `RangeIndex` on the attributes your reports sort
by.

## Pitfall 3: listing to count

```python
for label, read in (("len(collection)", len), ("query count, no condition", lambda d: from_collection(d).count()),
                    ("count of a lookup", lambda d: from_collection(d).where(F.stage == "lead").count()),
                    ("len of the lookup, listed", lambda d: len(from_collection(d).where(F.stage == "lead").to_list()))):
    rows, loads, _ = cold(read)
    print(f"{label:28} {rows:5}, {loads:6} atoms decoded")
```

Output:

```text
len(collection)               5000,      0 atoms decoded
query count, no condition     5000,      7 atoms decoded
count of a lookup             1667,      9 atoms decoded
len of the lookup, listed     1667,   1676 atoms decoded
```

A collection knows its size: `len` reads the count the root node already holds, and a `count()` with no condition
and a `count()` answered by a lookup read only a few nodes, because the planner counts from the tree and the
index instead of reading elements. Listing the same lookup to take its length decodes every lead, one atom
each. Ask for `count()`, not for `len(... .to_list())`. A count over a scan is expensive too (pitfall 1). Inside
a transaction that writes, `len`, and a `count()` with no condition, declare the whole collection (chapter 6).

## Pitfall 4: indexes cost every write

An index is updated in the same step as its collection, so every write pays for every index. The block times
200 single-opportunity updates, each its own commit, with no index and with the ERP's three (durability
`none`, so that the device's `fsync` does not hide the difference). The last line changes only the title, which
no index uses:

```python
def update_cost(indexes, **change):
    path = f"writes-{indexes}-{'-'.join(change)}"
    store = ObjectSpace(FileStorage(path, durability="none", create=True))
    db = store.new_database("erp")
    erp_app.seed(db, opportunities=5000, indexes=indexes)
    size, start = sum(os.path.getsize(os.path.join(path, n)) for n in os.listdir(path)), time.perf_counter()
    for n in range(200):
        with db.new_transaction() as tr:
            deals = tr.get_root_object("opportunities")
            tr.set_root_object("opportunities", deals.set_at(n, deals.get_at(n).with_(**change)))
    elapsed = time.perf_counter() - start
    grown = sum(os.path.getsize(os.path.join(path, n)) for n in os.listdir(path)) - size
    store.close()
    return elapsed / 200, grown / 200

plain = update_cost(False, amount=1234, stage="won")
indexed = update_cost(True, amount=1234, stage="won")
title_only = update_cost(True, title="renamed")
assert indexed[1] > plain[1] and title_only[1] > plain[1]     # the indexes' paths are written too
print(f"no index:              {plain[0] * 1e6:6.0f} us and {plain[1]:6.0f} bytes per update")
print(f"3 indexes:             {indexed[0] * 1e6:6.0f} us and {indexed[1]:6.0f} bytes per update")
print(f"3 indexes, title only: {title_only[0] * 1e6:6.0f} us and {title_only[1]:6.0f} bytes per update")
```

Sample output (one run on the machine described above; the bytes vary slightly because each version stores
its commit time):

```text
no index:                2464 us and   3050 bytes per update
3 indexes:              11314 us and  19601 bytes per update
3 indexes, title only:  11497 us and  17910 bytes per update
```

In this run three indexes made each update about four and a half times slower and six times larger: each
index adds to every commit the path from its root to the changed entry. Changing only the title costs almost
as much: an index files the record itself under its key, and a changed record is a new record, so every index
of the collection is rewritten even when its key did not change (PostgreSQL's HOT updates avoid that when no
indexed column changes; there is no equivalent here). Over three runs, an update took 2,464 to 2,617 us with no
index, 10,847 to 11,479 us with three, and 9,947 to 11,497 us with three when only the title changed. The
figures are these runs', at this size and with `durability="none"`; the suite measures other workloads and is
not comparable. Index what you query, not every attribute.

## Pitfall 5: reads that widen conflicts

Under concurrency, a read costs more than its time: it is a precondition. This pitfall has no figure of its own:
chapter 6 measured the reads that declare the whole collection (scans, `len`, `explain()` of a scan, `!=`, a
counted window, and the ordered index walks and pagers that this chapter recommends for reading) and the
escalation past 1,024 fine units per root. A transaction that scans and then writes conflicts with every concurrent
writer of that collection and redoes its work on each retry; the [concurrency chapter of the complete
tutorial](../05-concurrency.md) measured the attempts.

## Pitfall 6: deep offsets over a sort or a filter

A deep page by `skip` is cheap over an ordered index with no condition (chapter 4 shows the plan): the walk
seeks to the offset by rank. Two shapes lose that. An offset over a sort the planner has to do itself (an
`order_by` on an attribute without a range index) reads the whole result for every page. And an offset over an
ordered walk with a condition checks the condition on every element before the offset, so a deep page reads
almost everything, although an index is there:

```python
_, loads_ordered, _ = cold(lambda d: from_collection(d).order_by(F.amount).skip(4000).take(10).to_list())
_, loads_sorted, _ = cold(lambda d: from_collection(d).order_by(F.title).skip(4000).take(10).to_list())
leads_by_amount = lambda d: from_collection(d).where(F.stage == "lead").order_by(F.amount)
_, loads_first, _ = cold(lambda d: leads_by_amount(d).take(10).to_list())
_, loads_deep, _ = cold(lambda d: leads_by_amount(d).skip(1000).take(10).to_list())
print(f"page at offset 4000: {loads_ordered} atoms over the amount index, {loads_sorted} sorting by title")
with ObjectSpace(FileStorage("perf-space")) as opened:
    print("leads by amount:", plan_of(leads_by_amount(opened.open_database("erp").new_transaction()
                                                      .get_root_object("opportunities")).skip(1000).take(10)))
print(f"leads by amount: {loads_first} atoms for the first page, {loads_deep} at offset 1000")
```

Output:

```text
page at offset 4000: 40 atoms over the amount index, 10007 sorting by title
leads by amount: Limit <- Filter <- IndexOrderedScan
leads by amount: 120 atoms for the first page, 9113 at offset 1000
```

A pager does not cure these two shapes. It seeks by rank when its plan can (an index lookup, a range or an
ordered walk with no condition, a Dictionary scan): the suite shows a pager page at 222-251 us from offset 0 to
offset 900,000 on 10^6 rows ([performance](../../source/performance.rst), "Deep pages"; commit `57fd351`, before
the precondition model; that pager's order was indexed and it had no condition). Any other plan is computed
whole when the pager is created, and again when its token is resumed in a process that has not cached it
([the query planner](../../source/query-planner.rst), "Results, caching and pages"). For the leads by amount,
index the pair: order by a range index over the tuple `(stage, amount)` (chapter 5), restricted to the range of
the leads, and the walk starts at the first lead, so a deep page stays cheap.

## Exercises

**1.** Count the proposals two ways, through the stage index and through a lambda. How many atoms does each
decode?

Solution. `cold` is the helper of "The space":

```python
for label, read in (("F.stage == 'proposal'", lambda d: from_collection(d).where(F.stage == "proposal").count()),
                    ("lambda o: o.stage == 'proposal'", lambda d: from_collection(d).where(lambda o: o.stage == "proposal").count())):
    rows, loads, _ = cold(read)
    print(f"{label:32} {rows} rows, {loads:6} atoms decoded")
```

Output:

```text
F.stage == 'proposal'            1666 rows,      8 atoms decoded
lambda o: o.stage == 'proposal'  1666 rows,  10007 atoms decoded
```

The lookup counts from the index's group without reading the proposals, as the count of a lookup did in
pitfall 3; the lambda decodes every opportunity to evaluate it.

**2.** The screen next to the search shows the five largest opportunities. How many atoms does that decode,
and with which plan?

Solution. A descending order on the amount walks the range index from its end:

```python
five, loads, _ = cold(lambda d: [o.amount for o in from_collection(d).order_by(F.amount, descending=True).take(5).to_list()])
with ObjectSpace(FileStorage("perf-space")) as opened:
    largest = from_collection(opened.open_database("erp").new_transaction().get_root_object("opportunities"))
    print(plan_of(largest.order_by(F.amount, descending=True).take(5)), "|", five, "|", loads, "atoms")
```

Output:

```text
Limit <- IndexOrderedScan | [9995, 9994, 9993, 9992, 9991] | 30 atoms
```

The ordered scan starts at the largest amount and stops after five, as "Pitfall 2" did from the smallest.

**3.** The search box of the problem filters titles by prefix with `startswith`, a scan (pitfall 1). Make it
cheap with what [chapter 5](05-range-vector-and-custom-indexes.md) taught, and count the atoms.

Solution. A `RangeIndex` on the title, and the prefix written as a range. The last lines leave the chapter's
directory and remove it:

```python
with ObjectSpace(FileStorage("perf-space")) as opened:
    with opened.open_database("erp").new_transaction() as wtr:
        wtr.set_root_object("opportunities", wtr.get_root_object("opportunities").add_index(RangeIndex("by_title", "title")))

prefix = "opportunity 4242"
rows, loads, _ = cold(lambda d: from_collection(d).where(F.title.range(prefix, prefix[:-1] + chr(ord(prefix[-1]) + 1), "[)")).count())
print(f"prefix as a range: {rows} rows, {loads} atoms decoded")

os.chdir(home)
workdir.cleanup()                                     # removes only the directory this chapter created
```

Output:

```text
prefix as a range: 1 rows, 27 atoms decoded
```

27 atoms against the 10,007 of the `startswith` scan in "Pitfall 1", for the same row: the search box of the
problem answers in a few milliseconds.

## What this does not do

* The atom counts are exact for this data and this layout; they are not times. They measure reading, which
  dominates the shapes measured here. They do not measure what a query spends after decoding: a `Sort` of
  rows already read, the table of a join, the groups of a `group_by`. The times in the Sample outputs are runs
  on one machine with `2.0.0rc7.dev0`, and the suite figures cited predate the precondition model
  ([performance](../../source/performance.rst), "How to read these numbers").
* Not measured here, though chapter 2 uses them: a `group_by` or a `join` reads all of its input, so over a
  whole collection it reads like a scan, whatever index exists; a residual `Filter` above an index read decodes
  every candidate the index returns (the leads by amount in pitfall 6); `select` and `distinct` add work per
  row to the reads of their input.
* Nothing warns at run time that a query scans. `explain()` says so before it runs; reading it is up to you.
* The atom cache is per process. A cold read in a new process pays the decoding again; nothing is shared between
  processes but the storage.
* The pitfalls are the shapes this chapter measures, not a complete list: the costs of a cluster, of history
  and of the query result cache are on the [performance](../../source/performance.rst) page.

## Checklist

* `explain()` every query that runs often, in a transaction that only reads (in one that writes, `explain()`
  of a scan declares the whole collection: chapter 6): a
  `CollectionScan` or `PythonFilter` in a hot path is the first thing to fix, and a `Filter` above an
  `IndexOrderedScan` with a deep `skip` the second.
* Index the attributes your conditions and your sorts use, and no others.
* Prefer `F` comparisons with values to lambdas, `startswith` and computed values; a computed key with an index
  answers most of what a lambda would.
* Use `len` or `count()` to size a result, a pager for long reports whose plan seeks by rank, `keys(after=k)`
  to walk a dictionary.
* Inside a transaction that writes, read only what the decision needs.

Back to [the queries tutorial](README.md).
