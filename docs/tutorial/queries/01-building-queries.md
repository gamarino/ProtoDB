# 1. Building queries

A query starts with `from_collection(source)` and is refined by operators, each of which returns a **new**
query: a `Queryable` is immutable and lazy, and nothing runs until it is listed, counted, iterated or asked for
its first element. This chapter covers the conditions (`where` and the `F` builder), the projections
(`select`), the order and the window (`order_by`, `then_by`, `skip`, `take`) and the ways to run a query.

## The problem

Monday's pipeline meeting needs one list: the proposals of 9,000 or more, largest first, with their number and
amount. The obvious way is a loop over the collection:
`sorted((d for d in deals.values() if d.stage == "proposal" and d.amount >= 9000), key=lambda d: -d.amount)`.
It gives the right rows, and it has three costs. It reads all 1,000 opportunities, because nothing can look
inside the `if` and see that an index on the stage or on the amount could answer it. Nobody can ask it how it
will read before it runs. And the next question (the same list, ten rows a page, or counted) is another loop,
written again by hand.

**The idea, in plain words.** Write the question as a description instead of as a loop: which elements to keep,
how to shape them, in what order, how many. The description is a value. It runs only when you ask for rows, and
the database, which knows the collection's indexes, decides how to read it. Because the description is data,
it can be shown (`explain()`, chapter 3), counted, paged (chapter 4) and run again.

**Its name.** That description is a *query*. In `proto_db` it is a `Queryable`, started by
`from_collection(source)` and refined by *operators* (`where`, `select`, `order_by`, `then_by`, `skip`,
`take`), each of which returns a new query and leaves the old one as it was.

**If you know SQL or an ORM.** `where` is SQL's `WHERE`, `select` its column list, `order_by` and `then_by` its
`ORDER BY`, `skip` and `take` its `OFFSET` and `LIMIT`; a `Queryable` is lazy like a Django `QuerySet` or a
SQLAlchemy `Select`. The likeness stops at the text: there is no SQL string and no parser, the conditions are
Python expressions built with `F`, and the rows are the stored records themselves, not copies.

## The data

The ERP of the [complete tutorial](../README.md): 1,000 opportunities with `number`, `title`, `stage`,
`amount`, an `owner` (a user's cell handle) and a `contact` (a person's number), and 200 persons.

```python
from proto_db import F, MISSING, MemoryStorage, ObjectSpace, ProtoUserError, from_collection

import erp_app
from erp_app import plan_of

space = ObjectSpace(MemoryStorage())
db = space.new_database("erp")
erp_app.seed(db)
tr = db.new_transaction()
deals = tr.get_root_object("opportunities")
print(len(deals), "opportunities; one of them:", deals.get_at(7).title, deals.get_at(7).stage, deals.get_at(7).amount)
```

Output:

```text
1000 opportunities; one of them: opportunity 7 qualified 1259
```

## Conditions

`F.name` names an attribute (`F.a.b` a nested path, `F()` the element itself). A comparison with a value
builds a predicate; `&`, `|` and `~` combine predicates:

```python
def numbers(query, limit=6):
    return [d.number for d in query.order_by(F.number).take(limit).to_list()]

queries = {
    "stage == 'won' (none yet)":         from_collection(deals).where(F.stage == "won"),
    "amount > 9990":                     from_collection(deals).where(F.amount > 9990),
    "stage in (lead, proposal)":         from_collection(deals).where(F.stage.in_(["lead", "proposal"])),
    "amount between 5000 and 5010":      from_collection(deals).where(F.amount.between(5000, 5010)),
    "lead and amount < 1100":            from_collection(deals).where((F.stage == "lead") & (F.amount < 1100)),
    "amount < 1010 or amount > 9990":    from_collection(deals).where((F.amount < 1010) | (F.amount > 9990)),
    "not a lead, amount < 1100":         from_collection(deals).where(~(F.stage == "lead") & (F.amount < 1100)),
}
for label, query in queries.items():
    print(f"{label:34} {query.count():4}  first: {numbers(query)}")
```

Output:

```text
stage == 'won' (none yet)             0  first: []
amount > 9990                         1  first: [243]
stage in (lead, proposal)           667  first: [0, 2, 3, 5, 6, 8]
amount between 5000 and 5010          1  first: [838]
lead and amount < 1100                4  first: [0, 489, 732, 975]
amount < 1010 or amount > 9990        3  first: [0, 243, 973]
not a lead, amount < 1100            10  first: [1, 2, 244, 245, 487, 488]
```

The other operators: `!=`, `<=`, `>=`, the `between` family (`between_open`, `between_left_open`,
`between_right_open`, or `range(low, high, "[)")`), `contains` (a substring of a string, or an item of a
list), `is_none` / `not_none` and `is_true` / `not_true`. In a query, an attribute that a record does not
have is `MISSING`, not `None` (reading it as `record.fax` still gives `None`, as chapter 2 of the complete
tutorial shows); the presence tests and the comparisons treat it differently:

```python
print("previous is None:", from_collection(deals).where(F.previous.is_none()).count(),
      "| fax is None:", from_collection(deals).where(F.fax.is_none()).count(),
      "| fax > 0:", from_collection(deals).where(F.fax > 0).count())
```

Output:

```text
previous is None: 1000 | fax is None: 1000 | fax > 0: 0
```

Every opportunity holds `previous=None`, and none has a `fax`. `is_none()` matches both an explicit `None`
and an absent attribute; a comparison is never true for an absent one. To tell the two apart on one record,
use `has_defined_attr`.

Two Python habits do not work, and both fail loudly instead of answering wrongly:

```python
try:
    (F.stage == "lead") and (F.amount > 5000)           # Python would silently keep only one side
except ProtoUserError as error:
    print("and:", type(error).__name__)
try:
    F.stage in ["lead", "won"]                          # compares each item and asks for a truth value
except ProtoUserError as error:
    print("in: ", type(error).__name__, "- write F.stage.in_([...])")
```

Output:

```text
and: ProtoUserError
in:  ProtoUserError - write F.stage.in_([...])
```

## Conditions the planner cannot read

`startswith`, `endswith`, the computed values (`lower()`, `upper()`, `length()`, `abs()`, arithmetic),
comparisons between two fields, and any Python callable still work. They run element by element in Python,
and the plan says so with a `PythonFilter` node:

```python
for label, query in [
    ("== a value (index)", from_collection(deals).where(F.amount == 9991)),
    ("startswith", from_collection(deals).where(F.title.startswith("opportunity 99"))),
    ("a lambda", from_collection(deals).where(lambda d: d.amount % 1000 == 0)),
    ("amount * 2 > 19900", from_collection(deals).where(F.amount * 2 > 19900)),
]:
    print(f"{label:20} {plan_of(query):32} {query.count()} rows")
```

Output:

```text
== a value (index)   IndexLookup                      1 rows
startswith           PythonFilter <- CollectionScan   11 rows
a lambda             PythonFilter <- CollectionScan   1 rows
amount * 2 > 19900   PythonFilter <- CollectionScan   5 rows
```

A `PythonFilter` cannot use an index and cannot be described by a pager token. Prefer `F` comparisons with a
value where the question allows it.

## Projections

`select` shapes each row: one path gives its value, several paths or a mapping give a dictionary, a function
gives its result.

```python
top = from_collection(deals).where(F.amount > 9950).order_by(F.number)
print(top.select(F.number).to_list())
print(top.select({"n": F.number, "stage": F.stage}).take(2).to_list())
print(top.select(lambda d: f"#{d.number}: {d.amount}").take(2).to_list())
print(from_collection(deals).where(F.number == 3).select(F.fax).to_list(), MISSING is not None)
```

Output:

```text
[242, 243, 486, 729, 972]
[{'n': 242, 'stage': 'proposal'}, {'n': 243, 'stage': 'lead'}]
['#242: 9954', '#243: 9991']
[MISSING] True
```

A path that a record does not have projects to `MISSING` (falsy, and distinct from `None`); in a mapping,
absent values are left out.

## Order and window

`order_by` sorts stably by one total order across types (`MISSING` first, then `None`, then the value ranks of
the [concepts](../../source/concepts.rst)); `then_by` breaks ties and must follow `order_by`; `skip` and
`take` cut a window:

```python
ranked = (from_collection(deals).where(F.stage == "proposal")
          .order_by(F.amount, descending=True).then_by(F.number))
print([(d.number, d.amount) for d in ranked.take(3).to_list()])
print([(d.number, d.amount) for d in ranked.skip(3).take(3).to_list()])
try:
    from_collection(deals).where(F.amount > 0).then_by(F.number)
except ProtoUserError as error:
    print(error)
```

Output:

```text
[(242, 9954), (485, 9945), (728, 9936)]
[(971, 9927), (239, 9843), (482, 9834)]
then_by must directly follow order_by or then_by
```

## Running a query

`to_list()`, iteration, `count()`, `first()` and `first_or_none()` run it; each run executes the plan again on
the same source, so a query object can be kept and rerun:

```python
proposals = from_collection(deals).where(F.stage == "proposal").order_by(F.amount)
print(proposals.count(), proposals.first().number, proposals.first_or_none(lambda d: d.amount > 99_999))
print(sum(1 for _ in proposals), proposals.count(lambda d: d.amount >= 9000))
print(proposals)
```

Output:

```text
333 974 None
333 36
Queryable(Dictionary, ['where', 'order'])
```

## Plain Python data

`from_collection` takes any iterable as well, copied once into a scan (never indexed). A dictionary is
refused: iterate `.items()` or `.values()` explicitly.

```python
rows = [{"login": "ann", "deals": 334}, {"login": "bob", "deals": 333}, {"login": "cy", "deals": 333}]
print(from_collection(rows).where(F.deals > 333).select(F.login).to_list())
```

Output:

```text
['ann']
```

## Exercises

**1.** How many opportunities have an amount between 2,000 and 2,100, both included, and which are the first
three by number?

Solution. `between` includes both bounds; `numbers` is the helper of "Conditions" (ordered by number, first
`limit` rows):

```python
band = from_collection(deals).where(F.amount.between(2000, 2100))
print(band.count(), numbers(band, 3))
```

Output:

```text
10 [28, 29, 271]
```

**2.** Monday's list of "The problem": the proposals of 9,000 or more, largest first, as dictionaries with the
number and the amount. Keep the first three.

Solution. One `where` with `&` and a descending `order_by`, kept without a window so that `count()` counts
every row; a mapping `select` and a `take` shape only the rows listed:

```python
monday = (from_collection(deals).where((F.stage == "proposal") & (F.amount >= 9000))
          .order_by(F.amount, descending=True))
print(monday.count(), "rows in all; the first three:",
      monday.select({"number": F.number, "amount": F.amount}).take(3).to_list())
```

Output:

```text
36 rows in all; the first three: [{'number': 242, 'amount': 9954}, {'number': 485, 'amount': 9945}, {'number': 728, 'amount': 9936}]
```

**3.** Which opportunities have a title that ends with `"00"`? Which plan answers the question, and why can no
index help?

Solution. `endswith` is one of the conditions the planner cannot read: it runs in Python on every element,
and the plan says so. The last lines close what the chapter opened:

```python
round_titles = from_collection(deals).where(F.title.endswith("00"))
print(plan_of(round_titles), "|", numbers(round_titles, 10))
tr.abort()
space.close()
```

Output:

```text
PythonFilter <- CollectionScan | [100, 200, 300, 400, 500, 600, 700, 800, 900]
```

No index here is keyed by the end of a title, and an index on the title would not help either: it orders
titles from their first character. Chapter 5 shows how a prefix becomes a range an index can answer, and how a
computed key indexes any function of the element.

## What this does not do

* A query only reads. There is no update or delete through it: a change is a new version written back to the
  collection, as the complete tutorial shows.
* There is no query text. A condition is a Python expression built with `F` (or the list form of chapter 4);
  `and`, `or`, `not` and `in` cannot be overloaded, so they are refused instead of answering wrongly.
* An attribute name is not checked. A misspelled `F.stag == "lead"` is `MISSING` on every record and matches
  nothing, without an error; there is no schema to check it against in the plain model.
* A Python callable, `startswith`, `endswith` and the computed values run element by element: they cannot use
  an index, a pager token cannot describe them, and the query result cache refuses them
  ([the query planner](../../source/query-planner.rst), "Results, caching and pages").
* `from_collection` over a plain Python list copies it once and scans it; it is never indexed.

Next: [2. Aggregates, joins and relations](02-aggregates-and-joins.md)
