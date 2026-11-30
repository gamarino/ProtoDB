# 8. One question, one tree

> **Draft.** The samples of this chapter are generated into the chapter's script and run: query keys, division,
> what the reads record and `check_query`'s diagnostics. The prose is complete.

Chapter 2 ended with the query tree: a path of relations, a condition, a projection or one aggregate. That is
enough to ask "what is this user's opportunity worth?". It is not enough to ask "which owner has the largest
open pipeline?", and the way it fails is the subject of this chapter. The design is the [evolving semantic
model](../../superpowers/specs/2026-11-30-semantic-model-evolution-design.md), section 8.1 and 8.2; this
chapter gives its reasoning, and the samples run against the code.

The chapter keeps the ERP of the previous ones. Its data, five opportunities of two owners:

```python
from decimal import Decimal

from proto_db import MemoryStorage, ObjectSpace, ProtoValidationError
from proto_db.semantic import semantic

space = ObjectSpace(MemoryStorage())
db = space.new_database("erp")
db.run(lambda tr: tr.install_module("erp_model"))

def load(tr):
    s = semantic(tr)
    ann = s.create("erp.User", login="ann", name="Ann Lee")
    bob = s.create("erp.User", login="bob", name="Bob Ruiz")
    pat = s.create("erp.Person", name="Pat Doe", company="Globex")
    sales = s.create("erp.Group", name="sales")
    for user in (ann, bob):
        s.relate("erp.Membership", user=user, group=sales)
    for number, owner, amount, stage, probability in (
            (1, ann, "12000", "proposal", "0.4"), (2, ann, "3000", "won", "1"),
            (3, bob, "5000", "won", "1"), (4, bob, "2500", "lost", "0"), (5, bob, "8000", "proposal", "0.25")):
        s.create("erp.Opportunity", number=number, title=f"deal {number}", amount=Decimal(amount), stage=stage,
                 probability=Decimal(probability), owner=owner, contact=pat)
    return sales

sales = db.run(load)
PIPELINE = ["via", ["cell", sales.name], "memberships", "user", "opportunities"]
```

## The sum the agent did by hand

On 2026-11-18 the [agent experiment](../../kit/semantic/agent-experiment.md) put 24 questions to a model that
could only call the query tool. It answered 23 of them with the catalog and all 24 without it. The one miss was
question 20, "what do the orders of the year add up to?". The agent asked for the 18 orders, received each
total correctly, added them in its head and answered `1165.50`. They add up to `1165.00`. The engine's own
`sum` had the right answer; the agent never asked it.

The obvious reading is "the model cannot add". That is true and beside the point. Look at what the agent was
given: a tree that selects, filters and aggregates *one* value. Many questions people ask are not one value.
"Which owner is furthest ahead?" is a sum **per owner**, then an ordering, then the first. A query language that
cannot group has only one way to answer it: fetch the rows, and let the caller do the rest. The rest is
arithmetic and comparison, which is exactly the part of the work where a language model, a hurried script, or a
person with a spreadsheet makes slips, and where the database was already the reliable party.

So the failure is structural, and it has a cost beyond accuracy:

* **The answer is no longer a function of one version.** The rows came from a version; the sum was made
  elsewhere, later, by something the engine cannot check. A report that says "pipeline 15500, version 8" claims
  more than it can back.
* **The reads are not the ones the answer depends on.** The conflict machinery of
  [concurrency](../05-concurrency.md) knows what a query read. It cannot know that the caller also summed it.
* **Each caller reimplements it, differently.** One truncates a decimal, another adds floats.

The alternatives are the usual ones. Teach the agent to be careful: that is a prompt, and the experiment is
the measurement of how far prompts go. Give the agent a calculator tool: that moves the same arithmetic to a
second place and leaves grouping unsolved. Make the query language complete for the questions the
domain asks: that is the one that removes the step instead of watching it. The rule the design adopts is that
**every question of the experiment is one tree**: if a question needs a client-side step, the language is
missing a word, not the caller a skill.

## Grouping, ordering, limits

Three keys and three aggregates close the gap. `group_by` names the terms that split the rows into groups;
`aggregate` is computed per group; `order_by` is a list of `[term, "asc" | "desc"]`; `limit` keeps the first
rows after ordering. Aggregates are now `sum`, `min`, `max`, `avg` and `count`.

```python
tr = db.new_transaction()
s = semantic(tr)

by_stage = s.query({"from": PIPELINE, "aggregate": ["sum", ["attr", "amount"]],
                    "group_by": [["attr", "stage"]], "order_by": [["aggregate", "desc"]]})
print(by_stage["rows"])

leader = s.query({"from": PIPELINE, "aggregate": ["sum", ["attr", "amount"]],
                  "group_by": [["attr", "owner", "login"]], "order_by": [["aggregate", "desc"]], "limit": 1})
print(leader["rows"])

for op in ("min", "max", "avg"):
    print(op, s.query({"from": PIPELINE, "aggregate": [op, ["attr", "amount"]]})["rows"])
tr.abort()
```

Output:

```text
[{'group': ['proposal'], 'sum': Decimal('20000')}, {'group': ['won'], 'sum': Decimal('8000')}, {'group': ['lost'], 'sum': Decimal('2500')}]
[{'group': ['bob'], 'sum': Decimal('15500')}]
min [{'min': Decimal('2500')}]
max [{'max': Decimal('12000')}]
avg [{'avg': Decimal('6100')}]
```

A few choices in that grammar deserve their reasons.

**A grouped row is `{"group": [...], op: value}`.** The group terms are a list because a question may split
by two things (owner and stage). Putting them under one key keeps the aggregate's name free, so a row never
has to guess whether `sum` is a group value or a result.

**In a grouped query `order_by` talks about groups.** Its term is one of the group terms or the word
`"aggregate"`. Ordering a grouped answer by an attribute no group carries would have to choose, silently,
which member's value to use; the design refuses the question instead (`check_query` rejects it). In an
ungrouped query the terms are evaluated per member, so "the deal furthest from closing" is an `order_by` over
an expression and a `limit` of one, with no aggregate at all.

**Ties keep the order of `from`.** An ordering has to be stable for the answer to be reproducible; the order
of the source collection is the only order every process sees alike. A question whose answer a tie would
decide is a badly posed question, and the experiment's harness checks that no ordered answer depends on one.

**`limit` is applied after ordering, and is at least one.** A limit of zero would be a way to ask for nothing;
it is refused as a probable mistake. A limit before ordering would return an arbitrary subset.

## Why division has an error value

Averages and shares need division, and so `/` joins the expression language. Two answers to "what is
`x / 0`" are common, and both are wrong for a database.

The first is the float's: positive infinity, or not-a-number. It looks harmless and is not. Infinity compares
greater than every amount, so it wins any `max`; it sums to infinity, and an average over a column that
contains one is infinity. The one bad row has not failed, it has *become the answer*, with no mark that says it
did. And the database is exact elsewhere: amounts are decimals, and a total that was right to the cent must not
turn into a binary float on its way through a division.

The second is to return `None` or zero for the row. That is the same silent substitution, and `None` already
means "absent" in this model (chapter 10 comes back to why that must not be overloaded).

So the design takes the third: **division is exact decimal arithmetic at a fixed 28 significant digits, and
dividing by zero is an error value the query reports**. An integer divided by an integer is a decimal, not a
truncated integer: the share of a deal in the pipeline is not zero.

```python
tr = db.new_transaction()
s = semantic(tr)
share = s.query({"from": PIPELINE, "where": ["==", ["attr", "number"], ["const", 2]],
                 "aggregate": ["max", ["/", ["attr", "amount"], ["const", Decimal("30500")]]]})
print(share["rows"])
try:
    s.query({"from": PIPELINE, "aggregate": ["sum", ["/", ["attr", "amount"], ["attr", "probability"]]]})
except ProtoValidationError as error:
    print("refused:", str(error).split(": ", 1)[-1])
tr.abort()
```

Output:

```text
[{'max': Decimal('0.09836065573770491803278688525')}]
refused: division by zero in '/'
```

The 28 digits are the precision of Python's default decimal context; a tutorial of reasons can say why a number
and not "enough": a fixed precision makes the result a function of the two operands alone, so two processes
and two languages that implement the same arithmetic agree on every digit. The error names the operator, so a
query that fails says which part of the tree to repair; it does not echo an operand's value.

## What the reads record

A query is a transaction like any other, and the [concurrency chapter](../05-concurrency.md) of the complete
tutorial says what that means: what a transaction read is what its commit is checked against. The new keys have
to say what they read, and the temptation is a mistake.

The obvious optimisation is "a `limit` of one needs only the first row, so it reads only the first row". It is
wrong. The answer "bob, 15500" is true only if *no other owner* has more. A concurrent write to any other
owner's deal could change the leader, and a transaction that recorded only the winning row would never see the
conflict. The answer would be correct at the version it read and stale at the version it commits, with
nothing to say so.

So the rule is the one [D73](../../decisions.md) already states for every scan: **a scan reads every member of
its source, whatever the `limit` keeps**. `limit` shortens what is returned, never what the answer depends on.
A query that wants a narrow read set asks a narrow question (a `where`, a `via` from one cell); a query that
orders everything has read everything, and says so by conflicting with every write to it. The price is stated
where it is paid, and is the same one an `ORDER BY ... LIMIT 1` pays in any serialisable database.

## Asking before answering: check_query

Everything so far makes a correct question *expressible*. The experiment shows a second need: a question that
is expressible and wrong. An agent that sums amounts in different currencies, compares a stage with a word the
model never declared, or follows a relation in the wrong direction gets an answer, because every one of those
trees is a well-formed query. The result is a number that means nothing, delivered with the confidence of a
correct one.

The obvious repair is documentation: write the pitfalls in the model's meanings and trust the reader. That is
what the catalog already does, and the experiment found no measured gain from it on these questions. The one
technique that the proposal behind the design found with an external measurement is checking the *query*
against the model before running it. `check_query(tree)` does that. It returns `ok`, or a list of diagnostics,
each with the path of the node in the tree, the element involved, what the catalog says about it (its meaning,
cardinality, unit or rule level) and a suggested repair:

| Code | Severity | What it catches | Repair it suggests |
|---|---|---|---|
| `mixed_units` | error | a `sum`, `min`, `max` or `avg` over an attribute whose `unit` varies inside one group (`currency:company` over opportunities of two companies) | group by the unit's source, or convert first |
| `undeclared_value` | error | a comparison with a constant outside the attribute's declared `values` (`stage == "maybe"`) | the declared values |
| `wrong_direction` | error | a step that is not a relation of this type but is the inverse of one (`opportunity` from an `erp.Opportunity`, where `quotes` is meant) | the inverse's name |
| `many_step` | error | an `attr` path that goes through a `many` end before its last step (`quotes.amount`) | a `via` over the relation, which yields the members |
| `caveat` | warning | a term that reads an attribute whose catalog carries `caveats` | none: the caveat itself |

```python
from proto_db.semantic.diagnostics import diagnose

tr = db.new_transaction()
s = semantic(tr)
for tree in ({"from": PIPELINE, "where": ["==", ["attr", "stage"], ["const", "maybe"]]},
             {"from": PIPELINE, "aggregate": ["sum", ["attr", "quotes", "amount"]]},
             {"from": PIPELINE, "select": ["opportunity"]}):
    for diagnostic in diagnose(s, tree):
        print(diagnostic["code"], diagnostic["path"], "|", diagnostic["repair"])
tr.abort()
space.close()
```

Output:

```text
undeclared_value /where | erp.Opportunity.stage takes only 'lead', 'qualified', 'proposal', 'won', 'lost'; 'maybe' is not one of them
many_step /aggregate/1/1 | erp.Opportunity.quotes is a many end, so the path does not name one value: use a via over 'quotes' (and read the attribute of its members)
wrong_direction /select/0/1 | erp.Opportunity has no 'opportunity'; erp.Quote.opportunity points at erp.Opportunity, which reaches erp.Quote through its own role 'quotes' (the inverse): follow 'quotes' instead
```

**Why errors and warnings differ.** An error means the answer cannot mean what the question meant: summing
two currencies has no value to be right about. The query is refused, and the diagnostics come back in place of
rows, so the agent repairs and asks again. A warning means the answer is *meaningful but qualified*: the amount
excludes taxes, as its `caveats` say, and the rows are returned with that sentence attached. Turning a warning
into a refusal would make every question over such an attribute unanswerable, which is worse than answering
with the qualification; turning an error into a warning would deliver the meaningless number that the check
exists to stop. The line is whether a correct reading of the answer *exists*.

**What the check does not claim.** It reads the tree and the catalog, and the data only where a unit says it must:
a unit `currency:currency` is a statement that the amount's currency is the member's `currency`, and the only
way to know whether a group mixes two is one probing query on the same version. It never reads a value out
loud: the diagnostic says that a group mixes units, not which ones. It cannot know that the agent meant the
other currency, only that the tree sums two. A unit whose source is an entity (`currency:order`) names a
dependency the catalog does not state; the check warns about it only in a grouped query, where the members of
one group reach more than one such entity, because an ungrouped total over many orders is the ordinary case and
a warning on every sum would teach the agent to ignore warnings. Its job is to remove the questions that no one
could have meant, and the experiment has a third mode (`checked`: the catalog plus this tool) to measure whether
that is worth a tool call; that measurement is not made yet.

Next: [9. Statements and attribution](09-statements-and-attribution.md)
