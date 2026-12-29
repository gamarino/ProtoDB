# 2a. Query reference

A **[query tree](glossary.md#query-tree)** is how every consumer asks the model a question: a program through the
[semantic session](glossary.md#semantic-session) (`semantic(tr).query(tree)`), an AI agent through the
[agent interface](glossary.md#agent-interface) (`operations.query(db, tree)`, or the `query` tool of the
[MCP server](15-agent-over-the-model.md)), a program in another language by sending the same tree as JSON. One
grammar, one engine, one answer: that is what keeps a question from becoming a copy of its answer (chapter 8).

This page is the reference of that grammar, one section per part, each with a small example that runs. It is a
companion of [chapter 2](02-entities-and-relations.md), which introduces queries, and of
[chapter 8](08-one-question-one-tree.md), which explains why grouping, ordering, limits and division are in the
language. Read it once after chapter 2; come back to it when you write a query of a new shape.

The examples use one small ERP: two users, a contact, the sales group, and five deals.

```python
from datetime import date
from decimal import Decimal

from proto_db import MemoryStorage, ObjectSpace, ProtoValidationError
from proto_db.semantic import semantic

space = ObjectSpace(MemoryStorage())
db = space.new_database("erp")
db.run(lambda tr: tr.install_module("erp_model"))
db.run(lambda tr: tr.install_module("erp_forecast"))      # adds close_date, an optional date

def load(tr):
    s = semantic(tr)
    ann = s.create("erp.User", login="ann", name="Ann Lee")
    bob = s.create("erp.User", login="bob", name="Bob Ruiz")
    pat = s.create("erp.Person", name="Pat Doe", company="Globex")
    sales = s.create("erp.Group", name="sales")
    s.relate("erp.Membership", user=ann, group=sales, role="manager")
    s.relate("erp.Membership", user=bob, group=sales)
    deals = []
    for number, owner, amount, stage, probability, closed in (
            (1, ann, "12000", "proposal", "0.5", date(2026, 12, 20)), (2, ann, "3000", "won", "1", date(2026, 10, 2)),
            (3, bob, "8000", "lost", "0", None), (4, bob, "5000", "lead", "0.1", None),
            (5, bob, "9000", "won", "1", None)):
        dated = {"close_date": closed} if closed else {}
        deals.append(s.create("erp.Opportunity", number=number, title=f"deal {number}", amount=Decimal(amount),
                              stage=stage, probability=Decimal(probability), owner=owner, contact=pat, **dated))
    tr.set_root_object("watchlist", tr.new_list().append_last(deals[0]).append_last(deals[3]))
    return ann, bob, sales, deals

ann, bob, sales, deals = db.run(load)
tr = db.new_transaction()
s = semantic(tr)
```

## The shape of a tree

A tree is a dictionary. Only `from` is required:

| Key | Says | Default |
|---|---|---|
| `from` | where the members come from: an [origin](#origins-from) | (required) |
| `of_type` | keep only members of this type or of a subclass of it (chapter 5) | every member |
| `where` | keep only members for which this [expression](#expressions-where) is true | every member |
| `select` | which attributes to return per member, as dotted paths (`"owner.login"`) | every attribute the type declares |
| `aggregate` | one value instead of rows: `["count"]`, `["sum", term]`, `["min", term]`, `["max", term]`, `["avg", term]` | rows |
| `group_by` | one aggregate per group of these terms (needs `aggregate`) | one group |
| `order_by` | `[[term, "asc" \| "desc"], ...]`; in a grouped query a term is a group term or `"aggregate"` | the order of `from` |
| `limit` | keep the first n rows after ordering (n >= 1) | every row |
| `as_of` | read the version an earlier answer named (its `version["ref"]`) | the current version |
| `since` | the version a series started at (a `ref`, or a version number): the answer flags every element it reads whose declaration changed after that version | no comparison |

Two spellings of a path appear, and they are not a mistake: `select` lists *names* to return, so a path is a
dotted string (`"owner.login"`); everywhere else a path is a *term* of an expression, so it is a list
(`["attr", "owner", "login"]`), because an expression is a tree that can combine it with other terms.

Every answer is a dictionary with the same keys:

```python
answer = s.query({"from": ["extent", "erp.User"], "select": ["login"], "order_by": [[["attr", "login"], "asc"]]})
print(sorted(answer))
print(answer["rows"])
print(answer["version"]["number"], answer["explain"], [term["name"] for term in answer["terms"]])
```

Output:

```text
['explain', 'query', 'rows', 'terms', 'version']
[{'login': 'ann'}, {'login': 'bob'}]
3 {'from': ['extent', 'erp.User'], 'plan': None, 'indexed': [], 'residual': []} ['login']
```

`rows` is the answer; `version` names the version it read (`number`, and `ref`, which `as_of` takes back);
`explain` says how it was read (an index plan or a scan, and which conditions were residual); `terms` lists every
catalog element the query used, so an answer can be checked against the model.

## Origins (`from`)

There are three origins, and a `via` that walks relations from one of the entity origins.

**`["extent", type]`: every entity of a type**, subclasses included, in cell-name order. This is the origin of "all
the X" questions: all deals, all users.

```python
print(s.query({"from": ["extent", "erp.Opportunity"], "aggregate": ["count"]})["rows"])
```

Output:

```text
[{'count': 5}]
```

**`["via", ["cell", name], role, role, ...]`: the members reached from one entity.** `name` is the name of the
entity's cell, which is the handle's `.name` (chapter 2, "Handles, versions and records"), not a field called
`name`. Each role after it is a relation step; the members are what the last step reaches:

```python
print(s.query({"from": ["via", ["cell", ann.name], "opportunities"], "select": ["number"],
               "order_by": [[["attr", "number"], "asc"]]})["rows"])
print(s.query({"from": ["via", ["cell", sales.name], "memberships", "user"], "select": ["login"],
               "order_by": [[["attr", "login"], "asc"]]})["rows"])
```

Output:

```text
[{'number': 1}, {'number': 2}]
[{'login': 'ann'}, {'login': 'bob'}]
```

**`["root", name]`: the members of a named root**, a collection the application keeps under a name (here a
watch list of two deals). A root is not part of the model: the catalog does not describe roots, so a query that
starts at one can name only what the members' types declare. `via` may start at a root too:

```python
print(s.query({"from": ["root", "watchlist"], "select": ["number"]})["rows"])
print(s.query({"from": ["via", ["root", "watchlist"], "owner"], "select": ["login"]})["rows"])
```

Output:

```text
[{'number': 1}, {'number': 4}]
[{'login': 'ann'}, {'login': 'bob'}]
```

Which origin to choose follows from the question. "All deals" is an extent. "Ann's deals" is a `via` from Ann: it
reads only her deals, so only a concurrent write to one of them makes its transaction fail and retry (chapter 8,
"What the reads record"), where the extent with a `where` on the owner would read every deal. A root is for a
collection your application curates. Inside a transaction, an extent is a read of the whole table of cell names: a
transaction that queried one and writes fails at commit on any concurrent creation of a cell, of any type, and
retries (correct, and coarse; decision D79). An extent is an origin of `from` only: it cannot start a `via` or appear
inside an expression.

**`of_type`** keeps the members of one type (and of its subclasses), for an origin that may hold several:

```python
db.run(lambda tr: semantic(tr).reclassify(semantic(tr).create("erp.Person", name="Kim Ito"), "erp.KeyContact"))
tr.abort()
tr = db.new_transaction()
s = semantic(tr)
print(s.query({"from": ["extent", "erp.Person"], "aggregate": ["count"]})["rows"],
      s.query({"from": ["extent", "erp.Person"], "of_type": "erp.KeyContact", "aggregate": ["count"]})["rows"])
```

Output:

```text
[{'count': 2}] [{'count': 1}]
```

## Expressions (`where`)

An expression is a list whose first element is its operator. The same language is used by `where`, by the terms of
`aggregate`, `group_by` and `order_by`, and by the model itself (computed attributes, rules), which is why an
expression of the model can be pasted into a query unchanged (chapter 4 does it with the condition a named operation
requires).

| Operator | Example | Means |
|---|---|---|
| `attr` | `["attr", "owner", "login"]` | the value at the path from the member; a step through a `many` end is refused |
| `const` | `["const", "won"]` | a constant |
| `==` `!=` `<` `<=` `>` `>=` | `[">", ["attr", "amount"], ["const", 5000]]` | a comparison |
| `and` `or` `not` | `["and", a, b, ...]`, `["not", a]` | logic, left to right, stopping early |
| `in` | `["in", ["attr", "stage"], ["const", ["won", "lost"]]]` | the value is one of a list of constants |
| `+` `-` `*` `/` | `["*", ["attr", "amount"], ["attr", "probability"]]` | exact arithmetic over int and decimal values (a `float` operand is refused); `/` is exact to 28 digits and refuses division by zero |
| `is_missing` | `["is_missing", ["attr", "close_date"]]` | the member has no value there |
| `is_unknown`, `has_no_value` | `["is_unknown", ["attr", "expected_close"]]` | the opt-in unknown and no-value of chapter 10 |
| `param` | `["==", ["attr", "owner", "login"], ["param", "login"]]` | a parameter of a [verified query](glossary.md#verified_query), filled when the query is run by reference; valid only in a verified query's tree (chapter 9) |

```python
from proto_db.agent import operations
from proto_db.semantic.diagnostics import diagnose

DEALS = ["extent", "erp.Opportunity"]

def numbers(where):
    return [row["number"] for row in s.query({"from": DEALS, "where": where, "select": ["number"],
                                              "order_by": [[["attr", "number"], "asc"]]})["rows"]]

print("amount > 5000:      ", numbers([">", ["attr", "amount"], ["const", 5000]]))
print("won or lost:        ", numbers(["in", ["attr", "stage"], ["const", ["won", "lost"]]]))
print("open and Ann's:     ", numbers(["and", ["not", ["in", ["attr", "stage"], ["const", ["won", "lost"]]]],
                                       ["==", ["attr", "owner", "login"], ["const", "ann"]]]))
print("expected >= 5000:   ", numbers([">=", ["*", ["attr", "amount"], ["attr", "probability"]], ["const", 5000]]))
print("a model's term:     ", numbers([">=", ["attr", "expected"], ["const", 5000]]))
print("no close date:      ", numbers(["is_missing", ["attr", "close_date"]]))
```

Output:

```text
amount > 5000:       [1, 3, 5]
won or lost:         [2, 3, 5]
open and Ann's:      [1]
expected >= 5000:    [1, 5]
a model's term:      [1, 5]
no close date:       [3, 4, 5]
```

The fourth and fifth lines ask the same question. The fifth names the model's `expected` instead of restating
`amount * probability`, which is the habit this tutorial trains: when the model has a term, use the term.

A name the model does not declare is refused before anything is read, naming the type and the name. A step
through a `many` end inside an `attr` does not name one value either (a user has many opportunities, so "the
user's opportunity's amount" is not one number); the members of a `many` end are reached with `via`:

```python
for tree in ({"from": DEALS, "where": ["==", ["attr", "stagee"], ["const", "won"]]},
             {"from": ["extent", "erp.User"], "where": [">", ["attr", "opportunities", "amount"], ["const", 0]]}):
    try:
        s.query(tree)
    except ProtoValidationError as error:
        print("refused:", error)
print([finding["repair"] for finding in diagnose(s, tree)])
```

Output:

```text
refused: the query's 'where': the type 'erp.Opportunity' declares no attribute or role 'stagee'
refused: the query's 'where': erp.User.opportunities is a many end, so the path does not name one value: use a via over 'opportunities' (and read the attribute of its members)
["erp.User.opportunities is a many end, so the path does not name one value: use a via over 'opportunities' (and read the attribute of its members)"]
```

Both are refused by a check of the tree against the model, before anything is read, so neither can turn into an
empty answer: over users who have no deals at all, the second tree is refused just the same. The second message
names the `many` end and says what to write instead, and it is word for word the repair that the checks of
[Checking before running](#checking-before-running) give for the same tree (printed last). A `via` over
`opportunities` from one user reaches that user's deals; for every user's deals at once the members are simply the
deals, and the user is a step from each deal (`owner` is a `one` end, so `["attr", "owner", "login"]` names one
value):

```python
deals_per_owner = {"from": DEALS, "where": [">", ["attr", "amount"], ["const", 0]], "aggregate": ["count"],
                   "group_by": [["attr", "owner", "login"]], "order_by": [[["attr", "owner", "login"], "asc"]]}
print(s.query(deals_per_owner)["rows"])
```

Output:

```text
[{'group': ['ann'], 'count': 2}, {'group': ['bob'], 'count': 3}]
```


## Missing values

A member may have no value at a path: an optional field never written (`close_date` of deals 3 to 5), or a
relation step with nothing at its end. The language treats that as **MISSING**, with fixed rules:

* every comparison with MISSING is false, `==` and `!=` alike, so a missing value is neither equal nor unequal to
  anything; `not` of a missing comparison is therefore true;
* `is_missing` is the only test that is true for it;
* arithmetic with MISSING gives MISSING;
* `sum`, `min`, `max` and `avg` skip a MISSING term, and `count` counts members, not values;
* `order_by` sorts a missing value last, and `group_by` puts the members without a value in a group whose value is
  `None`.

```python
print("closes after Nov 1: ", numbers([">", ["attr", "close_date"], ["const", date(2026, 11, 1)]]))
print("not that:           ", numbers(["not", [">", ["attr", "close_date"], ["const", date(2026, 11, 1)]]]))
print("earliest close:     ", s.query({"from": DEALS, "aggregate": ["min", ["attr", "close_date"]]})["rows"])
print("by close date:      ", [row["number"] for row in s.query({"from": DEALS, "select": ["number"],
                               "order_by": [[["attr", "close_date"], "asc"], [["attr", "number"], "asc"]]})["rows"]])
print("grouped:            ", s.query({"from": DEALS, "aggregate": ["count"], "group_by": [["attr", "close_date"]],
                                       "order_by": [[["attr", "close_date"], "asc"]]})["rows"])
```

Output:

```text
closes after Nov 1:  [1]
not that:            [2, 3, 4, 5]
earliest close:      [{'min': datetime.date(2026, 10, 2)}]
by close date:       [2, 1, 3, 4, 5]
grouped:             [{'group': [datetime.date(2026, 10, 2)], 'count': 1}, {'group': [datetime.date(2026, 12, 20)], 'count': 1}, {'group': [None], 'count': 3}]
```

The second line is the trap: "not after November 1" includes the three deals with no date at all. A question that
means "dated, and not after November 1" says both parts. On reads outside a query the rule is the same in Python:
a field never written reads as its declared default, or `None` (chapter 2).

## Projection (`select`)

`select` lists dotted paths, each read per member. Without `select` (and without an aggregate), the session
returns each member's [version](glossary.md#version) as its row, to read any attribute from, and the agent
interface returns every attribute the agent may read:

```python
print(s.query({"from": DEALS, "where": ["==", ["attr", "number"], ["const", 1]],
               "select": ["title", "owner.login", "contact.company", "expected"]})["rows"])
ANN = {"from": ["extent", "erp.User"], "where": ["==", ["attr", "login"], ["const", "ann"]]}
[row] = s.query(ANN)["rows"]
print(type(row).__name__, row.login, row.pipeline)
print(sorted(operations.query(db, ANN)["rows"][0]["values"]))
```

Output:

```text
[{'title': 'deal 1', 'owner.login': 'ann', 'contact.company': 'Globex', 'expected': Decimal('6000.0')}]
Version ann 15000
['login', 'pipeline']
```

## Aggregates, groups, order and limit

An aggregate turns the rows into one value, or one value per group. Grouped rows are `{"group": [...], op: value}`:

```python
print(s.query({"from": DEALS, "aggregate": ["sum", ["attr", "amount"]]})["rows"])
for op in ("min", "max", "avg"):
    print(op, s.query({"from": DEALS, "aggregate": [op, ["attr", "amount"]]})["rows"])
print(s.query({"from": DEALS, "aggregate": ["sum", ["attr", "amount"]], "group_by": [["attr", "owner", "login"]],
               "order_by": [["aggregate", "desc"]]})["rows"])
print(s.query({"from": DEALS, "aggregate": ["count"], "group_by": [["attr", "owner", "login"], ["attr", "stage"]],
               "order_by": [[["attr", "owner", "login"], "asc"], [["attr", "stage"], "asc"]]})["rows"])
print(s.query({"from": DEALS, "select": ["number", "amount"], "order_by": [[["attr", "amount"], "desc"]],
               "limit": 2})["rows"])
```

Output:

```text
[{'sum': Decimal('37000')}]
min [{'min': Decimal('3000')}]
max [{'max': Decimal('12000')}]
avg [{'avg': Decimal('7400')}]
[{'group': ['bob'], 'sum': Decimal('22000')}, {'group': ['ann'], 'sum': Decimal('15000')}]
[{'group': ['ann', 'proposal'], 'count': 1}, {'group': ['ann', 'won'], 'count': 1}, {'group': ['bob', 'lead'], 'count': 1}, {'group': ['bob', 'lost'], 'count': 1}, {'group': ['bob', 'won'], 'count': 1}]
[{'number': 1, 'amount': Decimal('12000')}, {'number': 5, 'amount': Decimal('9000')}]
```

The rules the [chapter 8](08-one-question-one-tree.md) reasons through: ties keep the order of `from`; in a grouped
query `order_by` names a group term or `"aggregate"`; `limit` is at least 1 and is applied after ordering, and it
shortens what is returned, never what the answer read.

**What is not one word yet.** A ratio of two aggregates ("the share of won deals in the total") cannot be written
as one tree. The accepted pattern is two aggregates read **in one transaction**, so that both describe one version,
and one exact division of the two results, reported with that version:

```python
[won] = s.query({"from": DEALS, "where": ["==", ["attr", "stage"], ["const", "won"]],
                 "aggregate": ["sum", ["attr", "amount"]]})["rows"]
total = s.query({"from": DEALS, "aggregate": ["sum", ["attr", "amount"]]})
print(won["sum"], "of", total["rows"][0]["sum"], "=", won["sum"] / total["rows"][0]["sum"],
      "at version", total["version"]["number"])
print(s.query({"from": DEALS, "where": ["==", ["attr", "stage"], ["const", "won"]],
               "aggregate": ["sum", ["/", ["attr", "amount"], ["const", total["rows"][0]["sum"]]]]})["rows"])
```

Output:

```text
12000 of 37000 = 0.3243243243243243243243243243 at version 4
[{'sum': Decimal('0.32432432432432432432432432428')}]
```

The first line divides the two sums once. The second is the tempting single tree, a sum of each won amount divided
by the total: every quotient is rounded to 28 digits before they are added, so the last digit drifts (`...428`
against `...432`). Divide once, after both sums.

## A version (`as_of`)

Every answer names its version. Its `ref` reads that version again, with the model of that time, from any process
and at any later date. A program opens a session over `db.snapshot_at(ref)` (a transaction's session reads the one
version it started from, and refuses `as_of`); a tree sent to the agent interface, or as JSON, carries
`"as_of": ref`. The `ref` is text so that it travels in JSON, and `snapshot_at` takes it as it is:

```python
first = s.query({"from": DEALS, "aggregate": ["sum", ["attr", "amount"]]})
tr.abort()
db.run(lambda tr: semantic(tr).update(deals[3], amount=Decimal("50000")))
tr = db.new_transaction()
s = semantic(tr)
print("now:       ", s.query({"from": DEALS, "aggregate": ["sum", ["attr", "amount"]]})["rows"])
then = semantic(db.snapshot_at(first["version"]["ref"]))       # a session over that version
print("as before: ", then.query({"from": DEALS, "aggregate": ["sum", ["attr", "amount"]]})["rows"],
      "at version", then.version()["number"])
print("as_of:     ", operations.query(db, {"from": DEALS, "aggregate": ["sum", ["attr", "amount"]],
                                           "as_of": first["version"]["ref"]})["rows"])
```

Output:

```text
now:        [{'sum': Decimal('82000')}]
as before:  [{'sum': Decimal('37000')}] at version 4
as_of:      [{'sum': '37000'}]
```

## A series across versions (`since`)

A trend plots one query at several versions, and each point is true of its own version. When what an element of the
model means or computes changes between two points, the series jumps with no change in the business. `since` names
the version the series started at: the `ref` an earlier answer gave, or a version number of the database (an `int`),
no later than the version the query reads and one of its ancestors. The answer then carries, after the warnings about
rules, one warning per model element the query reads (through the expressions of the computed attributes it reads, as
the warnings about rules follow them) whose declaration differs between the catalog at `since` and the catalog it
reads, in element-name order (chapter 7):

```text
{"kind": "definition_changed", "element": "erp.User.forecast",
 "since": {"number", "ref"}, "version": {"number", "ref"},
 "changed": ["expression"],
 "paths": ["/aggregate/1"],
 "statements": [{"id", "kind", "status", "version": {"number"}, "attribution", "reason"}]}
```

`changed` lists, sorted, the catalog fields of the element that differ (`expression`, `meaning`, `unit`, `values`,
`default`, `kind`, `value_type`, `target`, `cardinality` and every other field the catalog states, a field a later
release adds included), plus `qualified_definitions` when a meaning stated for one business scope changed (chapter
9), and `provenance` for a computed attribute written in Python, whose code the catalog does not hold (the modules
that contributed it; a label is not one); or `added` or `removed` when only one of the two catalogs has the element.
Presentation (`label`, `help`, `synonyms`, `examples`, `group`, `order`), governance (`sensitivity`, `certification`,
`deprecated`, `caveats`, `required`, `transitions`, `indexed`, `on_delete`, the enforcement and level markers: who
may read a value, how it is found and how writes are checked, never what it means) and names (`name`, `aliases`,
`storage`) are not compared, so a rename, or a rule made stricter, alone carries nothing. The elements compared are
those the terms read on every type a member may have (an element a subclass restates is named on the subclass; a
subclass added or removed in between changes nothing it only inherits), and the roles of a `via` origin (paths
`/from/<i>`). `paths` are the terms of the tree that read the element. `statements` are the attributed records of
chapter 9 that changed what is in force about it (accepted, replaced and retracted meanings, defined concepts,
declared changes of the model's shape, fields declared as data; not open or withdrawn proposals) committed after
`since` and up to the version read: who changed it, when and why; empty when a module install made the change. The
meaning of one value (`value_meaning`) is not compared. A `since` equal to the version read carries nothing (inside a
transaction that installed a module or changed a recorded meaning, its own catalog is compared with that version); a
later one, one of another database, or a value that is no version is refused with `ProtoValidationError`, and so is
`since` in raw mode, which has no catalog to compare. Every point of a series passes the first point's version, so
the point after a change carries the warning. Chapter 7 runs a forecast series across such a change ([a series across
a change of definition](07-history.md#a-series-across-a-change-of-definition)).

## The members themselves (`members=True`)

A program that wants to go on working with the entities a query found asks for them: `members=True` adds
`members`, the [version](glossary.md#version) of each row's entity, in row order. `.entity` of a version is the
entity's handle, which `update` and `link` take:

```python
answer = s.query({"from": DEALS, "where": ["==", ["attr", "stage"], ["const", "lead"]], "select": ["number"]},
                 members=True)
[lead] = answer["members"]
print(answer["rows"], lead.title, lead.entity == deals[3])
```

Output:

```text
[{'number': 4}] deal 4 True
```

This is the session's form. The agent interface always returns the member's cell in each row instead (below).

## Checking before running

Three ways to look at a query without trusting its rows:

* `explain` (in every answer) says how it ran: the index plan, or a scan, and which conditions were left residual;
* `check_query` (the agent interface; `diagnose` in a session) checks a well-formed tree against the meaning of the
  model before it runs, and answers diagnostics, each with a repair (chapter 8): units that do not add up, a value
  outside a declared list, a relation followed the wrong way, a path through a `many` end, a term an operational rule
  warns about (chapter 10), terms of two kinds compared or computed together. A plain `query` runs part of this
  itself, before reading: it refuses undeclared names, kinds compared or computed together, and a comparison that can
  never match, and it carries a value outside a list the model does not enforce as a warning in its `diagnostics`. It
  also runs the unit check of a `sum`, `min`, `max` or `avg` (a probe of the data) and carries its finding there too,
  an error included: a plain query answers, and only a checked one stops. So a program reads `diagnostics` beside
  `rows`, or asks `diagnose` first (the `checked_query` of [chapter 1a](01a-your-first-model.md));
* a query whose answer depends on a rule that is not structural carries `caveats` beside its rows (chapter 10).

```python
closed = {"from": DEALS, "where": ["==", ["attr", "stage"], ["const", "closed"]], "aggregate": ["count"]}
for finding in diagnose(s, closed):
    print(finding["code"], finding["severity"], finding["path"], "|", finding["repair"])
print(operations.check_query(db, closed)["ok"])
try:
    s.query(closed)
except ProtoValidationError:
    print("the query is refused before reading")
print(s.query({"from": DEALS, "where": ["==", ["attr", "stage"], ["const", "won"]]})["explain"])
```

Output:

```text
undeclared_value error /where | erp.Opportunity.stage takes only 'lead', 'qualified', 'proposal', 'won', 'lost', and the values are enforced (no stored value lies outside them); 'closed' is not one of them, so this comparison can never hold, whatever is stored, and the filter requires it: compare with one of them
False
the query is refused before reading
{'from': ['extent', 'erp.Opportunity'], 'plan': None, 'indexed': [], 'residual': [['==', ['attr', 'stage'], ['const', 'won']]]}
```

The `undeclared_value` finding compares a constant with the attribute's declared list of values. The stages are an
enforced list (chapter 1): no stored deal can hold a stage outside it, so `stage == "closed"` can never hold, and the
finding is an error. An `==` with such a constant, or an `in` that lists only such constants, can never hold; when
the filter requires it (the whole `where`, or one of its `and` conjuncts) the query can never match, and every query
refuses it before reading. A membership's `role` is a list the model does not enforce (chapter 1), so a stored
membership may hold a role outside it, and `role == "owner"` is a probable mistake, not an impossible value: the
finding is a warning, and every query that compares with it runs and carries the warning in its answer
(`diagnostics`), so its `0` is never silent. Anything that leaves the answer to the data (`!=`, an ordering, an `in`
that also lists a declared value, a branch of an `or`, a `not`) runs, with the warning over a list the model does not
enforce. The question an auditor means, "which memberships hold a role outside the list?", is asked with `not in`,
which raises nothing:

```python
tr.abort()
db.run(lambda tr: semantic(tr).relate("erp.Membership", user=ann, group=sales, role="owner"))   # not in the list
tr = db.new_transaction()
s = semantic(tr)
owners = {"from": ["via", ["cell", sales.name], "memberships"], "where": ["==", ["attr", "role"], ["const", "owner"]],
          "aggregate": ["count"]}
answer = s.query(owners)
print(answer["rows"], [(d["code"], d["severity"]) for d in answer["diagnostics"]])
off_list = {"from": ["via", ["cell", sales.name], "memberships"],
            "where": ["not", ["in", ["attr", "role"], ["const", ["member", "manager"]]]], "select": ["user.login", "role"]}
print(operations.check_query(db, off_list)["ok"], s.query(off_list)["rows"])
```

Output:

```text
[{'count': 1}] [('undeclared_value', 'warning')]
True [{'user.login': 'ann', 'role': 'owner'}]
```

## The same tree from an agent or another language

The tree an agent sends is the same dictionary, as JSON. Three differences come from JSON itself and from the
agent's boundary:

* **Constants JSON cannot spell are one-key objects**: `{"decimal": "10.50"}`, `{"date": "2026-06-01"}`,
  `{"datetime": ...}`, `{"time": ...}`, `{"cell": name}`. `operations.from_json` reads them.
* **Answers are JSON**: decimals come back as strings (exactly as stored, never as a float), dates in ISO 8601, and
  an aggregate answers in its term's declared kind, so a sum of a decimal attribute over no member is the decimal
  `"0"`, a string like every other sum of that attribute, never the number `0`. A row is `{"entity": {"cell": name}, "type_name": ..., "values": {...}}`, so the agent knows which entity each row
  is about. Personal and secret attributes are left out of `values`.
* **The agent's boundary refuses silent empty answers**: naming a root or a cell that does not exist is refused,
  where a program's query answers empty. Comparing terms of two kinds the model declares (a date with a text) is
  refused by every query, a program's and the agent's, before anything is read, whatever is stored. So is a filter that can
  never match because it requires a value outside a field's enforced values (an `==`, or an `in` listing only such
  values, as the `where` or one of its `and` conjuncts); any other comparison with a value outside the field's values answers with an `undeclared_value` warning.

```python
tree = operations.from_json({"from": ["extent", "erp.Opportunity"],
                             "where": [">", ["attr", "close_date"], ["const", {"date": "2026-11-01"}]],
                             "select": ["number", "amount", "close_date"]})
for row in operations.query(db, tree)["rows"]:
    print(row["type_name"], row["values"], row["entity"]["cell"].split("#")[0])
as_text = {"from": DEALS, "where": [">", ["attr", "close_date"], ["const", "2026-11-01"]]}
try:
    operations.query(db, as_text)
except ProtoValidationError as error:
    refused = error
    print("refused:", error)
try:
    s.query(as_text)
except ProtoValidationError as error:
    print("the program's query, refused too:", str(error) == str(refused))
print([finding["code"] for finding in operations.check_query(db, as_text)["diagnostics"]],
      [finding["code"] for finding in diagnose(s, as_text)])
print(operations.query(db, {"from": ["extent", "erp.User"], "select": ["login", "name"],
                            "order_by": [[["attr", "login"], "asc"]]})["rows"][0]["values"])
tr.abort()
space.close()
```

Output:

```text
erp.Opportunity {'number': 1, 'amount': '12000', 'close_date': '2026-12-20'} erp.Opportunity
refused: the query's 'where' at /where: operator '>' compares 'close_date', a date, with a constant, a text: values of different kinds are never equal or ordered, so the comparison is false for every value; instead, write the constant as a date (in JSON, {"date": "YYYY-MM-DD"})
the program's query, refused too: True
['wrong_kind'] ['wrong_kind']
{'login': 'ann'}
```

The second query wrote the date as text. Compared with a date, a text is never equal and never ordered, so the
comparison would be false for every value and the answer "no rows", a confident wrong answer. Every query over the
model refuses it instead, the agent's and a program's with the same message, and the repair says how to spell a
date in JSON. Every refusal is written that way: it names what was refused and why, in words, so a person or an
agent can act on it without another document. `check_query` reports the same mistake as a `wrong_kind` error, and
so does `diagnose` in a program. How far it reaches:

* **The refusal is decided by the declared kinds, before anything is read.** `close_date` is declared a date, so
  the tree is refused over any deals, over deals that have no `close_date`, and over no deal at all: the answer
  never depends on what happens to be stored. The same holds for an `in` whose list holds a constant of another
  kind, for arithmetic, `sum` or `avg` over a kind they do not take (a sum of a text), and for `and`, `or`, `not`
  over a value that is not a boolean.
* **Where the model states no kind, the comparison keeps its meaning: false.** A term the catalog does not type (a
  root origin, a record the model does not describe) is compared as it is read: a program's query answers false
  there, and the agent's is refused when it meets values of two kinds. The rules, computed attributes and
  aggregates the model declares keep that meaning too, so an index and a scan never disagree.
* **The agent's interface adds what a program does not need**: the screening of personal data, and the refusal of
  a root or a cell that does not exist. `operations.query(db, tree)` is an ordinary Python function; a program
  that builds trees from user input can run them through it.

## What the language does not have

Stated so that nobody works around it by accident:

* **a ratio of two aggregates** in one tree: two queries in one transaction, as above;
* **an extent inside `via` or inside an expression**: an extent is an origin of `from` only;
* **parameters in a tree an agent or a program writes**: such a tree is fixed, and a question about "this user"
  writes the user's login as a constant. Parameters belong to [verified queries](glossary.md#verified_query): a
  person who verifies a question may declare typed parameters, which its tree reads as `["param", name]` and
  which are filled, and judged by their declared kind, when the query is run by reference (chapters 9 and 15);
* **joins on values**: entities are connected by declared relations, and a query follows them; two entities that only
  share a value (a company *name* typed on a person) are not related until the model says so. Over stored data, an
  `attribute_to_role` change declared in the database (chapter 11) turns a field that holds the other entity's cell
  name into a relation;
* **more than one total per tree, or a condition over a group's result** (SQL's `HAVING`): two queries, or a
  filter over the returned groups in the program (chapter 8);
* **an offset**: `limit` keeps the first rows, and nothing skips rows ("the next ten" is a `where` on the ordered
  value past the last row read, chapter 8);
* **a conditional, a text function or a date function**, so no time grain (a sum per month) and no text match
  (chapter 3);
* **a quantifier**: `exists` and `all` are reserved and refused (chapter 3); a count over the relation compared
  with zero states "has none".

This language is not the Python query front end of the [queries tutorial](../queries/README.md)
(`from_collection(...)`), which runs over plain collections and has a condition after `group_by`, several
totals at once, `skip` and joins on values. A query tree reads the model, through declared names and relations,
and is the form a program in another language or an agent sends; the front end reads a collection's stored values,
from Python only.

Back to [2. Entities and relations](02-entities-and-relations.md) · Next: [3. Computed attributes and
aggregates](03-computed-and-aggregates.md)
