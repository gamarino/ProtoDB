# 3. Computed attributes and aggregates

Some of the most argued-about numbers in a business are not stored by anyone: they follow from other data. The
expected value of a deal is its amount weighted by its chance of winning; a salesperson's pipeline is the total of
their deals that are not lost. The obvious way to provide them is to compute them where they are needed: the
dashboard multiplies, the report sums, the agent is told the formula in its prompt. That is chapter 0's drift story
exactly, one formula and three copies of it. The other obvious way, a stored total that the application adds to and
subtracts from, is a copy too: correct while every program that changes a deal remembers to update it.

The semantic model states such a value once, as part of the model. A **[`Computed`](glossary.md#computed-attribute)**
attribute is an expression over the entity's own fields, evaluated when it is read. An
**[`Aggregate`](glossary.md#aggregate)** sums or counts over a relation; a
**[maintained](glossary.md#maintained-aggregate)** aggregate is stored on the entity and moved by every change of the
relation, in the same transaction, by the database rather than by the application. Both are declared in the catalog
as expressions of a small neutral language, so a program in another language reads, and evaluates, the same formulas.

The examples start from Ann's three deals, one of them lost; `show` prints her pipeline and the expected values of
her deals after each change:

```python
from decimal import Decimal

from proto_db import MemoryStorage, ObjectSpace, ProtoConflictError
from proto_db.semantic import semantic

space = ObjectSpace(MemoryStorage())
db = space.new_database("erp")
db.run(lambda tr: tr.install_module("erp_model"))

def load(tr):
    s = semantic(tr)
    ann = s.create("erp.User", login="ann", name="Ann Lee")
    pat = s.create("erp.Person", name="Pat Doe", company="Globex")
    deals = [s.create("erp.Opportunity", number=n, title=f"deal {n}", amount=Decimal(amount), stage=stage,
                      probability=Decimal(p), owner=ann, contact=pat)
             for n, amount, stage, p in ((1, "12000", "proposal", "0.5"), (2, "3000", "lead", "0.1"),
                                         (3, "8000", "lost", "0"))]
    return ann, pat, deals

ann, pat, (first, second, third) = db.run(load)

def show(label):
    tr = db.new_transaction()
    s = semantic(tr)
    user = s.get(ann)
    print(f"{label:28} pipeline {user.pipeline:>6} | expected {sorted(o.expected for o in user.opportunities)}")
    tr.abort()

show("after the load")
```

Output:

```text
after the load               pipeline  15000 | expected [Decimal('0'), Decimal('300.0'), Decimal('6000.0')]
```

## Computed attributes

`expected = Computed("amount * probability")` is evaluated on each read, from the version being read. The
expression language is a small neutral subset, the same in every language: attribute paths, constants, `+`,
`-`, `*` and `/` (exact arithmetic; [chapter 8](08-one-question-one-tree.md) explains why division is exact), the
six comparisons, `and`, `or` and `not`. Arithmetic takes int and decimal values only, so the install checks every
expression against the kinds the model declares: a computed attribute that computes with a `float` field
(`Computed("area / rows")` over `area = Field(float)`) is refused when its module is installed, with a message
that says to declare the field as a decimal (or an int); it never installs to fail on every read. An attribute the
version does not store reads as its declared default. The catalog stores the parsed tree, not the text:

```python
tr = db.new_transaction()
expected = next(a for a in semantic(tr).describe("erp.Opportunity")["attributes"] if a["name"] == "expected")
print(expected["kind"], expected["expression"]["ast"])
tr.abort()
```

Output:

```text
computed ['*', ['attr', 'amount'], ['attr', 'probability']]
```

A `Computed` may also be a Python callable. Then it is catalogued as Python-only, with no expression: Python
programs evaluate it and others see that they cannot. Prefer an expression whenever one can say it.

## Maintained aggregates

`pipeline = Aggregate(over="opportunities", where="stage != 'lost'", sum="amount", maintained=True)` is the
total of the user's opportunities that are not lost. Every operation that changes what it sums moves it by the
difference, in the same transaction:

```python
db.run(lambda tr: semantic(tr).update(first, amount=Decimal("15000")))
show("first deal raised to 15000")
db.run(lambda tr: semantic(tr).update(second, stage="lost"))
show("second deal lost")
db.run(lambda tr: semantic(tr).update(third, stage="qualified"))
show("third deal revived")

def unassign(tr):
    s = semantic(tr)
    s.unlink(third, "owner", ann)
    bob = s.create("erp.User", login="bob", name="Bob Ruiz")
    s.link(third, "owner", bob)
    return bob

bob = db.run(unassign)
show("third deal handed to bob")
tr = db.new_transaction()
print("bob's pipeline:", semantic(tr).get(bob).pipeline, "| stored on ann's record:",
      semantic(tr).get(ann).record.has_defined_attr("pipeline"))
tr.abort()
```

Output:

```text
first deal raised to 15000   pipeline  18000 | expected [Decimal('0'), Decimal('300.0'), Decimal('7500.0')]
second deal lost             pipeline  15000 | expected [Decimal('0'), Decimal('300.0'), Decimal('7500.0')]
third deal revived           pipeline  23000 | expected [Decimal('0'), Decimal('300.0'), Decimal('7500.0')]
third deal handed to bob     pipeline  15000 | expected [Decimal('300.0'), Decimal('7500.0')]
bob's pipeline: 8000 | stored on ann's record: True
```

The value is stored on the user's record, so reading it costs nothing however many opportunities the user
has; a non-maintained aggregate (`maintained=False`, the default) is computed by walking the relation on each
read instead. The terms of a maintained aggregate must be neutral all the way down: summing a Python-only
computed attribute is refused when the model is composed.

They must also be the member's own. The pipeline moves when a deal joins, leaves or changes, and only then.
`examples/tutorial/erp_customer_pipeline.py` declares a user's pipeline with Globex,
`Aggregate(over="opportunities", where="contact.company == 'Globex'", sum="amount", maintained=True)`: its condition
reads the company of the deal's contact, a person. If Pat moved to another company, no deal would change, so nothing
would move the stored total, and it would go on counting Pat's deals as Globex's. A stored figure that is quietly
wrong is worse than none, so the model refuses it when it is composed:

```python
from proto_db import ProtoValidationError

try:
    db.run(lambda tr: tr.install_module("erp_customer_pipeline"))
except ProtoValidationError as error:
    print(str(error).split(": ", 1)[1])
```

Output:

```text
type 'erp.User', maintained aggregate 'globex_pipeline': it is moved only by changes of its members, and it reads 'contact.company', which reads through the role 'contact' of 'erp.Opportunity' into 'erp.Person'; a change there would leave the stored value stale. Keep what it reads on 'erp.Opportunity' itself, or declare the aggregate maintained=False, computed at each read
```

The way out is in the message. Declared `maintained=False`, the same aggregate is computed by walking the user's
deals at each read, so it sees Pat's move. A maintained one may read anything the deal itself holds: its fields, its
computed attributes over them, and which person its `contact` is, because changing that is a change of the deal.

## The price: the aggregate's owner is written

<!-- glossary-ok: conflict -->
A maintained aggregate turns a change of an opportunity into a write of its owner as well. Two transactions that each
change a different opportunity of the same user both write that user's cell, and under the [precondition
model](../05-concurrency.md) each records what it read as a **precondition** of its commit, so the second to commit
is refused with a **write conflict** on that cell:

```python
writers = [db.new_transaction() for _ in range(2)]
semantic(writers[0]).update(first, amount=Decimal("16000"))
semantic(writers[1]).update(second, amount=Decimal("3500"))
writers[0].commit()
try:
    writers[1].commit()
except ProtoConflictError as error:
    print("second commit:", error.unit.kind.name, "on", error.unit.key.split("#")[0])

attempts = []
def raise_second(tr):
    attempts.append(1)
    if len(attempts) == 1:                            # the first deal changes again meanwhile
        db.run(lambda other: semantic(other).update(first, amount=Decimal("16500")))
    semantic(tr).update(second, amount=Decimal("3500"))
db.run(raise_second)
print("through Database.run:", len(attempts), "attempts")
show("both changes in")
```

Output:

```text
second commit: CELL on erp.User
through Database.run: 2 attempts
both changes in              pipeline  16500 | expected [Decimal('350.0'), Decimal('8250.0')]
```

`second` is lost, so its amount does not count in the pipeline, but the update still read and wrote Ann's record.
`Database.run` retries a refused commit by running the function again on the new version, which is the normal way to
write semantic entities; [the concurrency chapter](../05-concurrency.md) of the complete tutorial explains the retry
and its limits. When a hot entity collects many concurrent changes (a busy user, a company with every order), a
maintained aggregate serialises them; leave it unmaintained, and pay the walk on reads, if that contention costs more
than the reads do.

## Ask the model: is it stored, and what does it count?

An analyst about to build a dashboard asks three questions of every number on it: what it means, how it is
computed, and whether reading it for a thousand users is cheap. The model answers all three:

```python
tr = db.new_transaction()
s = semantic(tr)
for type_name, name in (("erp.Opportunity", "expected"), ("erp.User", "pipeline")):
    element = next(a for a in s.describe(type_name)["attributes"] if a["name"] == name)
    print(f"{name}: {element['kind']} | {element['meaning']}")
    print(f"  {element['expression']['ast']}")
tr.abort()
```

Output:

```text
expected: computed | The amount weighted by the chance of winning
  ['*', ['attr', 'amount'], ['attr', 'probability']]
pipeline: computed_stored | The total amount of the user's opportunities that are not lost
  ['sum', 'opportunities', ['attr', 'amount'], ['!=', ['attr', 'stage'], ['const', 'lost']]]
```

`expected` is `computed`: evaluated on each read from the deal's own fields, which is cheap. `pipeline` is
`computed_stored`, a maintained aggregate: stored on the user, so reading it for a thousand users reads a thousand
records and walks no relation. The condition, `stage != 'lost'`, says that a won deal counts. The dashboard reads
these attributes; it does not re-derive them.

> **The copy that drifts.** The tempting design for a total is a field the application keeps up to date: add the
> amount when a deal is created, subtract it when the deal is lost. The script that bulk-imports deals, the
> correction made by hand and the operation written next year each have to remember it, and the one that forgets
> leaves a total that no longer matches its deals, with nothing to say so. In the model the total has one writer, the
> database, and no program can write it at all:

```python
from proto_db import ProtoValidationError

try:
    db.run(lambda tr: semantic(tr).update(ann, pipeline=Decimal("99999")))
except ProtoValidationError as error:
    print("refused:", str(error).split(": ", 1)[1])
```

Output:

```text
refused: 'pipeline' of 'erp.User' is a maintained aggregate; it is never written
```

The same holds for `expected`. Every program that changes a deal moves the pipeline by the same rule, because
the rule is applied by the commit, not by the program.

## What this does not do

- **A maintained aggregate is not moved by what its members point to.** A `where` or a term that reads through a
  member's relation to a third entity is refused, as shown above (decision D126 in
  [`decisions.md`](../../decisions.md)), instead of being maintained by following every such relation back. A rule
  checked at every commit that reads another entity is refused for the same reason (chapter 4).
- **It is moved only by the semantic session.** The deltas are applied by `create`, `update`, `link` and `unlink` of
  a semantic session. A raw write of an opportunity's cell (`tr.set_mutable`) changes the amount and leaves the
  pipeline where it was, and nothing ever re-sums the relation to notice. The one full computation is the seed of an
  aggregate a later module adds to existing entities (chapter 6); no call recomputes it later. A query of the same
  sum over the relation (chapter 8) reads the members and shows the difference.
- **A declared aggregate is a sum or a count.** `Aggregate` takes `sum=` or `count=True`; a minimum, a maximum or an
  average is asked in a query ([chapter 8](08-one-question-one-tree.md)), computed when it runs. A maintained one
  runs over one of its owner's `many` ends; over a `one` end, or on a relationship whose records have no identity of
  their own (chapter 13a), it is refused with `ProtoNotSupportedError`.
- **Concurrent changes under one owner are not merged.** Two deltas to the same pipeline are not added together at
  commit: the second commit is refused on the owner's cell and `Database.run` runs it again, as shown above. The
  complete tutorial's remedies for a busy value (chapter 5: split it into parts that do not collide) do not apply,
  because the total is one stored value in the owner's cell. The choice between a maintained and an unmaintained
  aggregate is the lever: an unmaintained one writes nothing, and is computed at each read by reading every member of
  the relation.
- **The expression language is small on purpose.** It has paths, constants, the four operations over int and decimal
  values (an expression that computes with a `float` field is refused at install: a float has no exact arithmetic),
  comparisons, `in`, `and`, `or` and `not`, and the aggregates over a relation. It has no conditional, no text or
  date function, and no quantifier: `exists` and `all` are reserved and raise `ProtoNotSupportedError`. What needs
  more is a Python callable, which only Python programs evaluate and a maintained aggregate refuses to read. The tree
  is decision D65 in [`decisions.md`](../../decisions.md).

## Exercises

**1.** Bob's deal 3 is won. Predict Bob's pipeline from the model before running it, then check.

<details>
<summary>Solution</summary>

The pipeline's condition is `stage != 'lost'`, so a won deal still counts: Bob's pipeline stays at its amount,
8000.

```python
db.run(lambda tr: semantic(tr).update(third, stage="won"))
tr = db.new_transaction()
print("bob's pipeline:", semantic(tr).get(bob).pipeline)
tr.abort()
```

Output:

```text
bob's pipeline: 8000
```

</details>

**2.** What is the total expected value of Ann's deals? Answer with one query tree, so that the sum is the
engine's and carries the version it read.

<details>
<summary>Solution</summary>

`expected` is an attribute of the model, so a query aggregates it like a stored one:

```python
tr = db.new_transaction()
answer = semantic(tr).query({"from": ["via", ["cell", ann.name], "opportunities"],
                             "aggregate": ["sum", ["attr", "expected"]]})
print(answer["rows"], "at version", answer["version"]["number"])
tr.abort()
```

Output:

```text
[{'sum': Decimal('8600.0')}] at version 10
```

Deal 1 is 16500 at 0.5 (8250) and deal 2 is 3500 at 0.1 (350). The lost deal is included, because the question
did not exclude it; its expected value is what its probability makes it.

</details>

**3.** An edge case: a deal created without a probability. What is its expected value, and where does the factor
come from?

<details>
<summary>Solution</summary>

A field the version does not store reads as its declared default, and the expression reads it the same way.
The model declares `probability` with the default 0.1:

```python
def without_probability(tr):
    s = semantic(tr)
    return s.create("erp.Opportunity", number=4, title="deal 4", amount=Decimal("2000"), owner=ann, contact=pat)

fourth = db.run(without_probability)
tr = db.new_transaction()
s = semantic(tr)
default = next(a["default"] for a in s.describe("erp.Opportunity")["attributes"] if a["name"] == "probability")
print(s.get(fourth).expected, "| the default:", default, "| stored:", s.get(fourth).record.has_defined_attr("probability"))
tr.abort()
space.close()
```

Output:

```text
200.0 | the default: 0.1 | stored: False
```

The factor is the model's default, not a value the deal stores. If the model's default changes, this deal's
expected value changes with it; a deal that must keep its probability stores it.

</details>

Next: [4. Validation and intents](04-validation-and-intents.md)
