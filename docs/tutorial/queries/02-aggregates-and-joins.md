# 2. Aggregates, joins and relations

This chapter groups and aggregates, joins two collections, follows relations between records, and flattens
nested collections. These operators run after the planner's access path: the planner chooses how to read
(chapter 3), and the operators of this chapter are plan nodes stacked on top of that read.

## The problem

Bob prepares the quarterly review. He needs two tables: for each stage, how many opportunities and how much
money; and, for the largest opportunities, the company of each one's contact. The obvious way is two loops: one
that keeps running totals in a dictionary keyed by stage, and one that, for each large opportunity, looks for
its contact among the persons. Both give the right numbers. But each new table is another accumulator written by
hand; a search through the persons for every opportunity costs persons times opportunities; and what comes out
is a plain dictionary, which the operators of chapter 1 can no longer filter, sort or page.

**The idea, in plain words.** Make "put the rows with the same key together and summarise each pile" and "pair
each row with the rows of another collection that share a key" operators of the query itself. Their output is
rows again, so a condition, an order or a window can follow them, and they sit on top of whatever read the
planner chose for the rows below.

**Its name.** The first is *grouping* with *aggregations* (`group_by` and `Agg`), the second a *join* (`join`);
following a reference from one record to another, and *flattening* a collection held by each row
(`select_many`), complete the chapter.

**If you know SQL or an ORM.** `group_by` with `Agg` is `GROUP BY` with `COUNT`, `SUM`, `AVG`, `MIN`, `MAX`; a
`where` after it is `HAVING`; `join` is an inner or left equi-join. Where it stops: a relation in the plain model
is an attribute you follow yourself, not a foreign key the database knows, and nothing keeps the two sides in
step (the semantic model tutorial does). Nothing chooses for you either: the planner does not reorder a join or
read the right side through its index, and an absent value is not SQL's `NULL` in a group or a join ("Absent
values in groups and joins" below).

## The data

The ERP of chapter 1, with its persons and groups:

```python
from proto_db import Agg, F, MemoryStorage, ObjectSpace, from_collection

import erp_app
from erp_app import plan_of

space = ObjectSpace(MemoryStorage())
db = space.new_database("erp")
erp_app.seed(db)
tr = db.new_transaction()
deals, persons, groups = (tr.get_root_object(name) for name in ("opportunities", "persons", "groups"))
print(len(deals), "opportunities,", len(persons), "persons,", len(groups), "groups;",
      "persons indexed by", persons.index_names())
```

Output:

```text
1000 opportunities, 200 persons, 3 groups; persons indexed by ['by_company']
```

The seed follows simple rules, which the exercises rely on: opportunity *n* has the stage `("lead", "qualified",
"proposal")[n % 3]`, the owner `("ann", "bob", "cy")[n % 3]` (so owner and stage go together), the amount
`1000 + (n * 37) % 9000` (every amount differs) and the contact `n % 200`; person *p* works at company `p % 20`.

## Grouping and aggregating

`group_by(key, aggregations)` yields one dictionary per group, in the order the plan below first met each key:
that order changes when the plan does, so end with an `order_by` when it matters. The aggregations are
`Agg.key()` (the group's key), `Agg.count()`, `Agg.sum(path)`, `Agg.avg(path)`, `Agg.min(path)`,
`Agg.max(path)` and `Agg.collect(path)`:

```python
by_stage = (from_collection(deals)
            .group_by(F.stage, {"stage": Agg.key(), "n": Agg.count(), "total": Agg.sum(F.amount),
                                "average": Agg.avg(F.amount), "smallest": Agg.min(F.amount)})
            .order_by(F.stage))
for row in by_stage.to_list():
    print(row)
print(plan_of(by_stage))
```

Output:

```text
{'stage': 'lead', 'n': 334, 'total': 1808821, 'average': 5415.631736526946, 'smallest': 1000}
{'stage': 'proposal', 'n': 333, 'total': 1795500, 'average': 5391.891891891892, 'smallest': 1038}
{'stage': 'qualified', 'n': 333, 'total': 1783179, 'average': 5354.891891891892, 'smallest': 1001}
Sort <- Project <- GroupBy <- CollectionScan
```

Read the plan from the bottom up. `group_by` groups whatever the read below it yields; it never reads an index to
form its groups, so with no `where` the read is a full scan, even though an index by stage exists. A `where`
before it is planned as in chapter 1 (`where(F.stage == "lead").group_by(...)` reads one index group). The
`Project` renames each group's fields to the names of the mapping, and the `Sort` is the `order_by`.

A group is a row like any other, so a `where` after `group_by` filters groups (SQL's `HAVING`), and
`order_by` sorts them. Without aggregations, each group is `{"key": k, "items": (...)}`:

```python
big_contacts = (from_collection(deals)
                .group_by(F.contact, {"contact": Agg.key(), "total": Agg.sum(F.amount), "numbers": Agg.collect(F.number)})
                .where(F.total >= 32_500).order_by(F.total, descending=True))
print(big_contacts.to_list())
first_group = from_collection(deals).where(F.amount > 9980).group_by(F.stage).order_by(F.key).first()
print(first_group["key"], [d.number for d in first_group["items"]])
```

Output:

```text
[{'contact': 43, 'total': 32955, 'numbers': (43, 243, 443, 643, 843)}, {'contact': 42, 'total': 32770, 'numbers': (42, 242, 442, 642, 842)}, {'contact': 41, 'total': 32585, 'numbers': (41, 241, 441, 641, 841)}]
lead [486, 243]
```

The items of a group come in the order the plan read them. In the second query the amount index answered
`amount > 9980` and yields in key order, so deal 486 (9,982) comes before deal 243 (9,991).

## Joins

`join(other, left_key, right_key, kind)` is an equi-join: it yields `(left, right)` pairs whose keys are equal.
`kind` is `"inner"` by default; `kind="left"` keeps a left element without a match, paired with `MISSING`. An
opportunity's `contact` is a person's `number`:

```python
large = from_collection(deals).where(F.amount >= 9950).order_by(F.number)
pairs = large.join(persons, F.contact, F.number).select(lambda pair: (pair[0].number, pair[1].name, pair[1].company))
print(pairs.to_list())
print(plan_of(pairs))

sales_logins = ["ann", "bob"]                         # Cy is not in sales
with_seller = large.join(sales_logins, lambda d: d.owner.name.split(":")[1], F(), kind="left")
print([(d.number, login) for d, login in with_seller.to_list()][:3])
```

Output:

```text
[(242, 'person 42', 'company 2'), (243, 'person 43', 'company 3'), (486, 'person 86', 'company 6'), (729, 'person 129', 'company 9'), (972, 'person 172', 'company 12')]
Project <- Join <- Sort <- IndexRange
[(242, MISSING), (243, 'ann'), (486, 'ann')]
```

The second join pairs each deal with its owner's login when that login is in a plain list of the sales team.
`d.owner` is the handle of the user's cell, and `d.owner.name` is the handle's own name, `"user:cy"`, not the
user's name: reading it needs no read of the cell (the next section reads the cell). Deal 242 is Cy's, and Cy is
not in the list, so the left join pairs it with `MISSING`.

The right side can be any source: a collection, a query or a plain list. A join is a hash join: each run reads
the whole right side once into a table in memory, then streams the left side through it, in the left side's
order. It does not use the right side's indexes, and the planner never swaps the sides: filter the right side
when you can, and put the smaller side on the right yourself.

## Following relations

In the plain model a relation is an attribute that names another record: a key (`contact`), or the handle of
an entity's cell (`owner`). Following it is a read, one per row: `d.owner.get(tr)` reads the cell's value as
the transaction sees it (its base version, plus what it wrote itself), so a later correction of the user's
record shows wherever the handle is held:

```python
rows = (from_collection(deals).where(F.amount >= 9960).order_by(F.number)
        .select(lambda d: (d.number, d.owner.get(tr).name, persons.get_at(d.contact).company)))
print(rows.to_list())

per_owner = (from_collection(deals).where(F.amount >= 9000)
             .group_by(F.owner, {"owner": Agg.key(), "n": Agg.count()}).to_list())
print(sorted((row["owner"].get(tr).name, row["n"]) for row in per_owner))
```

Output:

```text
[(243, 'Ann Lee', 'company 3'), (486, 'Ann Lee', 'company 6'), (729, 'Ann Lee', 'company 9'), (972, 'Ann Lee', 'company 12')]
[('Ann Lee', 36), ('Bob Ruiz', 36), ('Cy Park', 36)]
```

Grouping by the handle groups by entity identity, however often the user's record changes, and an
`EqualityIndex` on the handle answers "the opportunities of this user" (chapter 3). Following a relation row by
row is SQL's N+1 pattern: one key read per row. Inside a transaction that writes, each read is also a check made
at commit, and past 1,024 of them on one root the transaction checks the whole root instead
([chapter 6](06-queries-under-concurrency.md)). In the semantic model a
relation is declared with its inverse and navigable from both sides; its queries are in the
[semantic model tutorial](../semantic-model/02-entities-and-relations.md).

## Flattening

`select_many(path)` flattens a list, a tuple or a collection held by each element; with `with_parent=True` it
yields `(parent, item)` pairs. `distinct()` keeps the first occurrence of each value:

```python
memberships = (from_collection(groups.items())
               .select_many(lambda item: [(item[0], login) for login in sorted(item[1])]))
print(memberships.to_list())
print(from_collection(groups.values()).select_many(F()).distinct().order_by(F()).to_list())
```

Output:

```text
[('managers', 'ann'), ('sales', 'ann'), ('sales', 'bob'), ('support', 'cy')]
['ann', 'bob', 'cy']
```

## Absent values in groups and joins

An absent attribute and `None` are two different keys, in a group and in a join, and the aggregates skip both:

```python
from proto_db import MISSING

rows = [{"k": 1, "x": 5}, {"k": 2}, {"k": 3, "x": None}]
print("groups:", [group["key"] for group in from_collection(rows).group_by(F.x).to_list()])
print("aggregates:", from_collection(rows).group_by(lambda row: "all", {
    "rows": Agg.count(), "sum": Agg.sum(F.x), "avg": Agg.avg(F.x), "values": Agg.collect(F.x)}).first())
matched = from_collection(rows).join(rows, F.x, F.x, kind="left")
print("join:", [(left["k"], MISSING if right is MISSING else right["k"]) for left, right in matched.to_list()])
```

Output:

```text
groups: [5, MISSING, None]
aggregates: {'key': 'all', 'rows': 3, 'sum': 5, 'avg': 5.0, 'values': (5,)}
join: [(1, 1), (2, MISSING), (3, 3)]
```

SQL puts every `NULL` in one group; here an absent `x` and `x=None` form two. `Agg.count()` counts rows, like
`COUNT(*)`; `sum`, `avg`, `min`, `max` and `collect` skip absent values and `None`, as SQL skips `NULL`. There is
no `COUNT(x)`: filter with `where(F.x.not_none())` first. In a join an absent key matches nothing, as in SQL, but
`None` matches `None`, unlike SQL (and like LINQ to Objects).

## Exercises

**1.** For each owner, how many opportunities and what total amount? Name each owner by the current name of
the user.

Solution. Group by the owner's handle, then read each handle's current record. Owner and stage go together in
the seed, so the counts and totals are those of "Grouping and aggregating", under the owners' names:

```python
per_owner = from_collection(deals).group_by(F.owner, {"owner": Agg.key(), "n": Agg.count(), "total": Agg.sum(F.amount)})
print(sorted((row["owner"].get(tr).name, row["n"], row["total"]) for row in per_owner.to_list()))
```

Output:

```text
[('Ann Lee', 334, 1808821), ('Bob Ruiz', 333, 1783179), ('Cy Park', 333, 1795500)]
```

**2.** Which stages have an average amount above 5,380?

Solution. A `where` after `group_by` filters the groups, SQL's `HAVING`:

```python
rich = (from_collection(deals).group_by(F.stage, {"stage": Agg.key(), "average": Agg.avg(F.amount)})
        .where(F.average > 5380).order_by(F.stage).select(F.stage))
print(rich.to_list())
```

Output:

```text
['lead', 'proposal']
```

**3.** Which opportunities of 9,500 or more have a contact who works at company 3?

Solution. Filter the right side first, as "Joins" advises: only the persons of company 3 go into the join's
table, read through the persons' `by_company` index. `order_by` takes a function as well as a path; here it
sorts the joined rows by their first item. The last lines close what the chapter opened:

```python
company_3 = from_collection(persons).where(F.company == "company 3")
found = (from_collection(deals).where(F.amount >= 9500).join(company_3, F.contact, F.number)
         .select(lambda pair: (pair[0].number, pair[0].amount, pair[1].name)).order_by(lambda row: row[0]))
print(plan_of(company_3), "|", found.to_list())
tr.abort()
space.close()
```

Output:

```text
IndexLookup | [(243, 9991, 'person 43'), (483, 9871, 'person 83'), (723, 9751, 'person 123'), (963, 9631, 'person 163')]
```

## What this does not do

* A join is an equi-join: keys equal, nothing else (no `<` join). Its kinds are `"inner"` and `"left"`; for a
  right join, swap the sides; there is no full outer join. It reads its right side whole into a table in memory
  on every run, does not use that side's indexes, and is never reordered: joining ten deals to a million-row
  right side reads the million rows.
* `group_by` and the aggregations compute their result each time the query runs, in memory, from every row the
  plan below them reads: nothing bounds that memory or spills it to disk, and nothing keeps a total up to date
  between runs.
* `group_by` never reads an index to form its groups, and a `where` after it filters groups without an index.
* A relation in the plain model is a value (a key, a handle) the application follows. Nothing checks that the
  person a `contact` names exists, and nothing finds the opportunities of a person unless an index or a query
  says so. Declared, checked relations with their inverses are the
  [semantic model tutorial](../semantic-model/02-entities-and-relations.md).
* A `select` or a key given as a lambda (as in the joins above) is a Python callable: its query is not cached
  ([the query planner](../../source/query-planner.rst), "Results, caching and pages").

Next: [3. Indexes and the planner](03-indexes-and-the-planner.md)
