# 8. One question, one tree

Chapters 1 to 7 put the vocabulary of the business into the model: what a deal is, what its expected value is, what a
pipeline sums. A meaning stated in the model is only half of a source of truth. The other half is that the *answers*
are computed from it, by the database, and not re-derived by whoever asks. If a question can only be answered by
fetching rows and finishing the work in the caller (a sum in a spreadsheet, a loop in a script, an addition in an
agent's head), then the caller holds a second copy of part of the answer, and the copy is where the mistakes are
made.

This chapter makes the **[query tree](glossary.md#query-tree)** of chapter 2 complete for the questions people
ask: grouping, ordering and limits, more [aggregates](glossary.md#aggregate), and an exact division. It says what
a query *reads* (which is what makes its answer a fact about one [version](glossary.md#version)), and it shows
**[check_query](glossary.md#check_query)**, which checks a well-formed question against the model before it runs.
The rule the chapter trains is one sentence: **if a question needs a step outside the tree, the language is
missing a word, not the caller a skill.**

The chapter keeps the ERP of the previous ones. Its data, five opportunities of two owners:

```python
from decimal import Decimal

from proto_db import MemoryStorage, ObjectSpace, ProtoConflictError, ProtoValidationError
from proto_db.semantic import semantic

space = ObjectSpace(MemoryStorage())
db = space.new_database("erp")
db.run(lambda tr: tr.install_module("erp_model"))

def load(tr):
    s = semantic(tr)
    ann = s.create("erp.User", login="ann", name="Ann Lee")
    bob = s.create("erp.User", login="bob", name="Bob Ruiz")
    pat = s.create("erp.Person", name="Pat Doe", company="Globex")
    deals = [s.create("erp.Opportunity", number=number, title=f"deal {number}", amount=Decimal(amount),
                      stage=stage, probability=Decimal(probability), owner=owner, contact=pat)
             for number, owner, amount, stage, probability in (
                 (1, ann, "12000", "proposal", "0.4"), (2, ann, "3000", "won", "1"),
                 (3, bob, "5000", "won", "1"), (4, bob, "2500", "lost", "0"), (5, bob, "8000", "proposal", "0.25"))]
    return deals

deals = db.run(load)
DEALS = ["extent", "erp.Opportunity"]
```

`DEALS` is the origin "every opportunity", the [extent](glossary.md#extent) of the type: every query of this chapter
starts from it. (The [query reference](02a-query-reference.md) lists every part of a tree; this chapter is about the
parts that let one tree answer a whole question.)

## The sum the agent did by hand

On 2026-11-18 the [agent experiment](../../kit/semantic/agent-experiment.md) put 24 questions to a language model
that could only call the database's query tool, once with the catalog (the meanings, units and computed
attributes) and once without it (the stored names only). It answered 23 of them correctly with the catalog and all
24 without it. The one miss was question 20, "what do the orders of the year add up to?". The agent asked for the
18 orders, received each total correctly, added them in its head and answered `1165.50`. They add up to
`1165.00`. The engine's own `sum` had the right answer; the agent never asked it.

The obvious reading is "the model cannot add". That is true and beside the point. Look at what the agent was
given: a tree that selects, filters and aggregates *one* value. Many questions people ask are not one value.
"Which owner is furthest ahead?" is a sum **per owner**, then an ordering, then the first. A query language that
cannot group has only one way to answer it: fetch the rows, and let the caller do the rest. The rest is
arithmetic and comparison, which is exactly the part of the work where a language model, a hurried script, or a
person with a spreadsheet makes slips, and where the database was already the reliable party.

So the failure is structural, and it has a cost beyond accuracy:

* **The answer is no longer a function of one version.** The rows came from a version; the sum was made elsewhere,
  later, by something the engine cannot check. A report that says "pipeline 15500, version 8" claims more than it can
  back.
* **The reads are not the ones the answer depends on.** The concurrency control of the complete tutorial
  ([concurrency](../05-concurrency.md)) knows what a query read. It cannot know that the caller also summed it.
* **Each caller reimplements it, differently.** One truncates a decimal, another adds floats.

The alternatives are the usual ones. Teach the agent to be careful: that is a prompt, and the experiment is
the measurement of how far prompts go. Give the agent a calculator tool: that moves the same arithmetic to a
second place and leaves grouping unsolved. Make the query language complete for the questions the
domain asks: that is the one that removes the step instead of watching it. The rule the design adopts is that
**every question of the experiment is one tree**: if a question needs a client-side step, the language is
missing a word, not the caller a skill.

**What the experiment measured, and what it did not.** A reader who builds agents will notice that the agent did
*better* without the catalog (24 against 23), and should not be told otherwise. The run measured one thing: whether
the catalog makes one language model answer 24 one-shot questions more accurately, on a small domain whose stored
names (`credit_limit`, `price`, `customer`) already say what they mean. On those questions it did not, and the one
miss was arithmetic, which this chapter moves into the engine. It is one run per question, of one model; this
tutorial claims no more than that ([E6](glossary.md#e1-e6), evidence before mechanism).

What the run could not measure is what this tutorial argues for: a meaning that **changes** and every consumer
following it (chapter 14), a word whose meaning depends on **scope** ("amount" for retail or for projects, chapter
9), a **name that does not say** what it holds (an order state coded `A`, `H`, `X`, `C`, chapter 13), a question with
a **word the model does not have**, refused instead of guessed (`check_answerable`, `check_query`), and **caveats**
that travel with an answer (chapter 10). Those are the conditions under which the model is expected to help. A
question set built for them exists (the ERP set of the [experiment's page](../../kit/semantic/agent-experiment.md):
answers that depend on meaning the names do not state), and it has not been run; neither has the `checked` mode
below. Until they are, the case for the model rests on what the chapters show (consistency between consumers,
refusals, history), not on a measured accuracy gain.¹

¹ For comparability, the agent interface keeps serving the interface of that run: `describe(..., baseline=True)` and
the server's `--baseline` answer exactly as on 2026-11-18, without the additions of the later design, so a later run
compares like with like.

## Grouping, ordering, limits

Three keys and three aggregates close the gap (the [query reference](02a-query-reference.md) has each of them
with the rest of the grammar, including the `in` operator the exercises use). `group_by` names the terms that split the rows into groups;
`aggregate` is computed per group; `order_by` is a list of `[term, "asc" | "desc"]`; `limit` keeps the first
rows after ordering. Aggregates are now `sum`, `min`, `max`, `avg` and `count`.

The simple case is one split: the deals by stage. The realistic case is the question the agent could not ask,
"which owner has the largest pipeline?", as one tree: a sum per owner, ordered, the first kept:

```python
tr = db.new_transaction()
s = semantic(tr)

by_stage = s.query({"from": DEALS, "aggregate": ["sum", ["attr", "amount"]],
                    "group_by": [["attr", "stage"]], "order_by": [["aggregate", "desc"]]})
print(by_stage["rows"])

leader = s.query({"from": DEALS, "aggregate": ["sum", ["attr", "amount"]],
                  "group_by": [["attr", "owner", "login"]], "order_by": [["aggregate", "desc"]], "limit": 1})
print(leader["rows"])

for op in ("min", "max", "avg"):
    print(op, s.query({"from": DEALS, "aggregate": [op, ["attr", "amount"]]})["rows"])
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
which member's value to use; the design refuses the question instead. In an ungrouped query the terms are
evaluated per member, so "the largest deal" is an `order_by` over an attribute and a `limit` of one, with no
aggregate at all.

**Ties keep the order of `from`.** An ordering has to be stable for the answer to be reproducible; the order
of the source collection is the only order every process sees alike. A question whose answer a tie would
decide is a badly posed question, and the experiment's harness checks that no ordered answer depends on one.

**`limit` is applied after ordering, and is at least one.** A limit of zero would be a way to ask for nothing;
it is refused as a probable mistake. A limit before ordering would return an arbitrary subset.

The edge cases, run: the largest deal without an aggregate; a grouped answer ordered by a member's attribute,
which is refused because no group has one value of it; and a limit of zero:

```python
tr = db.new_transaction()
s = semantic(tr)
print(s.query({"from": DEALS, "select": ["number", "amount"], "order_by": [[["attr", "amount"], "desc"]],
               "limit": 1})["rows"])
for tree in ({"from": DEALS, "aggregate": ["sum", ["attr", "amount"]], "group_by": [["attr", "stage"]],
              "order_by": [[["attr", "number"], "asc"]]},
             {"from": DEALS, "aggregate": ["count"], "limit": 0}):
    try:
        s.query(tree)
    except ProtoValidationError as error:
        print("refused:", error)
tr.abort()
```

Output:

```text
[{'number': 1, 'amount': Decimal('12000')}]
refused: A grouped query's 'order_by' terms are its group terms or 'aggregate', not ['attr', 'number']
refused: A query's 'limit' is an int of at least 1, not 0
```

## Why division has an error value

Averages and shares need division, and so `/` joins the [expression language](glossary.md#expression-language).
Two answers to "what is `x / 0`" are common, and both are wrong for a database.

The first is the float's: positive infinity, or not-a-number. It looks harmless and is not. Infinity compares
greater than every amount, so it wins any `max`; it sums to infinity, and an average over a column that
contains one is infinity. The one bad row has not failed, it has *become the answer*, with no mark that says it
did. And the database is exact elsewhere: amounts are decimals, and a total that was right to the cent must not
turn into a binary float on its way through a division.

The second is to return `None` or zero for the row. That is the same silent substitution, and `None` already
means "absent" in this model (chapter 10 comes back to why that must not be overloaded).

So the design takes the third: **division is exact decimal arithmetic at a fixed 28 significant digits, and
dividing by zero is an error value the query reports**. An integer divided by an integer is a decimal, not a
truncated integer: a third of 1000 is not 333. A natural use is a report in thousands:

```python
tr = db.new_transaction()
s = semantic(tr)
in_thousands = s.query({"from": DEALS, "aggregate": ["avg", ["/", ["attr", "amount"], ["const", 1000]]]})
print(in_thousands["rows"])
try:
    s.query({"from": DEALS, "aggregate": ["sum", ["/", ["attr", "amount"], ["attr", "probability"]]]})
except ProtoValidationError as error:
    print("refused:", str(error).split(": ", 1)[-1])
tr.abort()
```

Output:

```text
[{'avg': Decimal('6.1')}]
refused: division by zero in '/'
```

The second query divides by each deal's probability, and the lost deal's is 0. The whole query is refused, not
the one row: a total that silently left a deal out would be a wrong total with no mark on it.

The 28 digits are the precision of Python's default decimal context; a tutorial of reasons can say why a number
and not "enough": a fixed precision makes the result a function of the two operands alone, so two processes
and two languages that implement the same arithmetic agree on every digit. The error names the operator, so a
query that fails says which part of the tree to repair; it does not echo an operand's value.

## What the reads record

A query is a transaction like any other, and the [concurrency chapter](../05-concurrency.md) of the complete
tutorial says what that means: what a transaction read is what its commit is checked against (its
[preconditions](glossary.md#precondition)). The new keys have to say what they read, and the temptation is a
mistake.

The obvious optimisation is "a `limit` of one needs only the first row, so it reads only the first row". It is wrong.
The answer "bob, 15500" is true only if *no other owner* has more. A concurrent write to any other owner's deal could
change the leader, and a transaction that recorded only the winning row would never see the change. The answer would
be correct at the version it read and stale at the version it commits, with nothing to say so.

So the rule is the one the database already applies to every scan: **a scan reads every member of its source,
whatever the `limit` keeps**. `limit` shortens what is returned, never what the answer depends on. Here a transaction
finds the leader and marks the leader's largest deal; meanwhile Ann's deal 1 grows to 20000, which makes *her* the
leader. The deal that changed is not one the answer returned, and the commit is still refused:

```python
LEADER = {"from": DEALS, "aggregate": ["sum", ["attr", "amount"]],
          "group_by": [["attr", "owner", "login"]], "order_by": [["aggregate", "desc"]], "limit": 1}

marking = db.new_transaction()
s = semantic(marking)
print("leader read:", s.query(LEADER)["rows"])
db.run(lambda tr: semantic(tr).update(deals[0], amount=Decimal("20000")))    # another writer, Ann's deal
s.update(deals[4], title="deal 5, leader's largest")
try:
    marking.commit()
except ProtoConflictError:
    print("the marking conflicts: a deal it read changed")
tr = db.new_transaction()
print("leader now:", semantic(tr).query(LEADER)["rows"])
tr.abort()
```

Output:

```text
leader read: [{'group': ['bob'], 'sum': Decimal('15500')}]
the marking conflicts: a deal it read changed
leader now: [{'group': ['ann'], 'sum': Decimal('23000')}]
```

A query that wants a narrow read set starts narrow (a `via` from one cell, not an extent filtered by `where`); a query that
orders everything has read everything, and says so by conflicting with every write to it. The price is stated
where it is paid, and is the same one an `ORDER BY ... LIMIT 1` pays in any serialisable database.

## Asking before answering: check_query

Everything so far makes a correct question *expressible*. The experiment shows a second need: a question that
is expressible and wrong. An agent that sums amounts in different currencies, compares a stage with a word the
model never declared, or follows a relation in the wrong direction gets an answer, because every one of those
trees is a well-formed query. The result is a number that means nothing, delivered with the confidence of a
correct one.

The obvious repair is documentation: write the pitfalls in the model's meanings and rely on the reader. That is what
the catalog already does, and the experiment found no measured gain from it on these questions. The design's answer
is to check the *query* against the model before running it, which catches a wrong question whether or not the reader
read the meanings. Whether that helps an agent measurably is argued here, not measured: the experiment's mode that
would measure it has not been run (below, "What the check does not claim"). `check_query(tree)` does that check. It
returns `ok`, or a list of diagnostics, each with the path of the node in the tree, the element involved, what the
catalog says about it (its meaning, cardinality, unit, or how strongly a rule holds: chapter 10) and a suggested
repair:

| Code | Severity | What it catches | Repair it suggests |
|---|---|---|---|
| `mixed_units` | error | a `sum`, `min`, `max` or `avg` over an attribute whose `unit` names a source that varies inside one group (`currency:currency` over payments in two currencies) | group by the unit's source, or convert first |
| `mixed_units` | warning | the same aggregate over a unit the catalog **cannot check** (the table [below](#when-does-a-unit-warning-appear) says exactly when) | none: the repair starts "unit not checked" and says why |
| `undeclared_value` | error or warning | a comparison with a constant outside the attribute's declared `values` (`stage == "maybe"`): an error only when the values are enforced and the filter can never match (an `==`, or an `in` listing only such constants, in the `where` or one of its `and` conjuncts); otherwise a warning, and the query runs | the declared values |
| `wrong_direction` | error | a step that is not a relation of this type but is the inverse of one (`opportunity` from an `erp.Opportunity`, where `quotes` is meant) | the inverse's name |
| `many_step` | error | an `attr` path that goes through a `many` end before its last step (`quotes.amount`) | a `via` over the relation, which yields the members |
| `caveat` | warning | a term that reads an attribute whose catalog carries `caveats` | none: the caveat itself |
| `wrong_kind` | error | terms of two declared kinds compared (`close_date > "2026-11-01"`, a date with a text: false for every value), or arithmetic, `sum` or `avg` over a kind they do not take | the kind to write the constant in, and its JSON spelling |
| `not_computed` | error | a name that only a defined concept scoped to one business unit gives (one an older development build stored; chapter 9 says why it is refused now): no query computes it | take it back and state it again unscoped |

A name the model does not declare at all (a `from` step or an attribute that is not there) is not a diagnostic:
it is refused, by `query` and by `check_query` alike, as chapter 2 showed with `deals`. The diagnostics are for
the trees that name real elements and still cannot mean what they seem to. The session's `diagnose` returns them
for a tree, without the agent interface around it:

```python
from proto_db.semantic.diagnostics import diagnose

tr = db.new_transaction()
s = semantic(tr)
for tree in ({"from": DEALS, "where": ["==", ["attr", "stage"], ["const", "maybe"]]},
             {"from": DEALS, "aggregate": ["sum", ["attr", "quotes", "amount"]]},
             {"from": DEALS, "select": ["opportunity"]}):
    for diagnostic in diagnose(s, tree):
        print(diagnostic["code"], diagnostic["path"], "|", diagnostic["repair"])
tr.abort()
```

Output:

```text
undeclared_value /where | erp.Opportunity.stage takes only 'lead', 'qualified', 'proposal', 'won', 'lost', and the values are enforced (no stored value lies outside them); 'maybe' is not one of them, so this comparison can never hold, whatever is stored, and the filter requires it: compare with one of them
many_step /aggregate/1/1 | erp.Opportunity.quotes is a many end, so the path does not name one value: use a via over 'quotes' (and read the attribute of its members)
mixed_units /aggregate/1 | unit not checked: erp.Quote.amount is in 'currency:company', and 'company' is not a path of erp.Quote, so the catalog does not say which unit each value is in: check that the values share one, or filter to one
wrong_direction /select/0/1 | erp.Opportunity has no 'opportunity'; erp.Quote.opportunity points at erp.Opportunity, which reaches erp.Quote through its own role 'quotes' (the inverse): follow 'quotes' instead
```

The second tree has two findings. Besides the `many` step, the sum reads `erp.Quote.amount`, whose unit is
`currency:company`; `company` is not a path of a quote, so nothing stored says which currency each amount is in,
and the check cannot tell one currency from two. It does not pass the unit in silence: the warning says "unit not
checked", and an answer built on the sum carries that qualification (chapter 15 turns it into a sentence for the
reader). A unit whose source is a stored path, as `currency:currency` on a payment, is checked, and a sum that
mixes two is an error.

### When does a unit warning appear?

A warning that appears unpredictably teaches a reader to ignore it, so here is the whole rule. It depends on two
things only: how the attribute's unit is declared (chapter 1's notation), and whether the members the aggregate
adds up (in one group, or in the whole answer when the query is not grouped) share the unit's source:

| The aggregated attribute's unit | Example | When the members… | `check_query` says |
|---|---|---|---|
| no source: one unit for every value | `unit="day"` on a loan (1a) | always | nothing: there is nothing to mix |
| `<dimension>:<attribute>`, a stored field of the member | `currency:currency` on a payment (chapter 13) | hold one value of that field | nothing: checked by one probe |
| | | hold more than one | `mixed_units` **error**: group by the source, or filter to one |
| `<dimension>:<role>`, a related entity | `currency:order` on an invoice (chapter 13) | reach one such entity | nothing: they share its unit |
| | | reach more than one | **warning**, "unit not checked": the catalog states no unit for the entity itself |
| `<dimension>:<name>` that is not a path of the type | `currency:company` on a deal or a quote (this ERP) | always, grouped or not | **warning**, "unit not checked", on every aggregate of it |
| none of its own, on a computed attribute | `pipeline`, which sums `amount` | — | as the attributes its expression reads, found by the same walk as the caveats of chapter 10 |

The consequence for the tutorial's ERP is worth saying plainly: **every sum of a deal's `amount` warns**, because
`currency:company` names a currency the deal does not store. That is not noise, it is true: nothing in the database
says that all the amounts are in one currency, only the meaning's words do. It is also not permanent in the sense
of unavoidable. It is the modeller's choice, and it is changed in the model, never by filtering the warning out: a
deal that stores its currency (a field `currency`, the unit `currency:currency`) is checked by the probe, warns
nothing when the deals summed share a currency, and is refused when they do not. Chapter 15 turns the warning
into one sentence of the agent's answer.

Here is that model choice made, so that you see a sum come back with nothing to qualify. The unit of a stored field
is part of its shape (chapter 5), so a module cannot change `amount`'s; a module that prices each deal in its own
currency declares a field `currency` and an amount in it, `price`, in `currency:currency`. To leave this chapter's
database as it is, the block uses a database of its own, and writes the module into a temporary folder as chapter
1a does:

```python
import pathlib
import sys
import tempfile

from proto_db.agent import operations

PRICED = """
from decimal import Decimal

from proto_db.registry import module
from proto_db.semantic import Extension, Field

priced = module("erp_priced", depends=("erp_model",))


class PricedOpportunity(Extension):
    __extends__ = "erp.Opportunity"
    currency = Field(str, meaning="The ISO 4217 code of the currency the deal is priced in")
    price = Field(Decimal, unit="currency:currency", meaning="The price of the sale, in the deal's currency")
"""
priced_code = tempfile.TemporaryDirectory(prefix="erp-priced-")
pathlib.Path(priced_code.name, "erp_priced.py").write_text(PRICED, encoding="utf-8")
sys.path.insert(0, priced_code.name)

with ObjectSpace(MemoryStorage()) as priced_space:
    priced_db = priced_space.new_database("erp")
    priced_db.run(lambda tr: tr.install_module("erp_priced"))

    def priced_deals(tr):
        s = semantic(tr)
        ann = s.create("erp.User", login="ann", name="Ann Lee")
        pat = s.create("erp.Person", name="Pat Doe")
        for number, currency, price in ((1, "EUR", "12000"), (2, "EUR", "3000"), (3, "USD", "5000")):
            s.create("erp.Opportunity", number=number, title=f"deal {number}", amount=Decimal(price),
                     currency=currency, price=Decimal(price), owner=ann, contact=pat)
    priced_db.run(priced_deals)

    PRICES = {"from": ["extent", "erp.Opportunity"], "aggregate": ["sum", ["attr", "price"]]}
    for label, tree in (("in euros", {**PRICES, "where": ["==", ["attr", "currency"], ["const", "EUR"]]}),
                        ("per currency", {**PRICES, "group_by": [["attr", "currency"]],
                                          "order_by": [[["attr", "currency"], "asc"]]}),
                        ("everything", PRICES)):
        answer = operations.query(priced_db, tree, checked=True)
        if "rows" in answer:
            print(f"{label:12}", answer["rows"], "| diagnostics:", answer.get("diagnostics", []),
                  "| caveats:", answer.get("caveats", []))
        else:
            print(f"{label:12} refused |", answer["diagnostics"][0]["repair"])
    plain = semantic(priced_db.new_transaction()).query(PRICES)
    print(f"{'plain query':12}", plain["rows"], "| diagnostics:",
          [(d["code"], d["severity"]) for d in plain["diagnostics"]])
sys.path.remove(priced_code.name)
priced_code.cleanup()
```

Output:

```text
in euros     [{'sum': '15000'}] | diagnostics: [] | caveats: []
per currency [{'group': ['EUR'], 'sum': '15000'}, {'group': ['USD'], 'sum': '5000'}] | diagnostics: [] | caveats: []
everything   refused | erp.Opportunity.price is in 'currency:currency', and a group holds more than one currency: group by currency (or filter to one)
plain query  [{'sum': Decimal('20000')}] | diagnostics: [('mixed_units', 'error')]
```

The euros and the per-currency sums come back clean: the check read each deal's currency, found one per group, and
had nothing to add (and no operational rule governs `price`, so there is no caveat either). The sum of everything
adds euros to dollars, and the checked query refuses it with the repair. A warning that appears on every sum is
therefore not a property of `proto_db`: it is what this ERP's `currency:company` says, and the model is where it
changes. A program's plain `query` runs the same unit check, over the same data as its rows (inside a transaction,
its own writes included), and carries its finding in `diagnostics` beside the rows (the last line): it answers the mixed sum, since only a checked query stops on an error, and says the number
adds two currencies. A program that reads only `rows` still misses it, so a program that sums money reads
`diagnostics`, or asks `diagnose` first, as `checked_query` of chapter 1a does.

**Why errors and warnings differ.** An error means the answer cannot mean what the question meant: summing
two currencies has no value to be right about. The query is refused, and the diagnostics come back in place of
rows, so the agent repairs and asks again. A warning means the answer is *meaningful but qualified*: the amount
excludes taxes, as its `caveats` say, and the rows are returned with that sentence attached. Turning a warning
into a refusal would make every question over such an attribute unanswerable, which is worse than answering
with the qualification; turning an error into a warning would deliver the meaningless number that the check
exists to stop. The line is whether a correct reading of the answer *exists*.

**An enforced list, and an unenforced one.** `stage` is an enforced list (chapter 1): no stored deal can hold
`maybe`, so `stage == "maybe"` can never hold, and the finding above is an error. Over an unenforced list, such as a
membership's `role`, the same comparison is a warning: the model says the roles are those two, so a tree comparing
with a third almost always means a word the asker invented; but the list is not a guarantee, so the answer still
depends on what is stored, and the query runs (the [query reference](02a-query-reference.md) runs both cases). Where
the finding reaches the asker matters, so here it is for each one: a program's plain `query` checks names and kinds
before reading, refuses a comparison that can never match (over an enforced list), and otherwise answers with the
finding in its `diagnostics` (as it does a unit finding); `diagnose`, run before the query, reports it in a program;
`check_query`, and `query` with `checked=True`, report it to an agent. None of them answers a bare `0`, and a program
that reads only `rows` misses a warning, which is why chapter 1a's `checked_query` asks `diagnose` first. The
question an auditor really means, "which deals hold a stage outside the list?", is written as such, with `not in`
over the declared values, and the check passes it:

```python
OFF_LIST = {"from": DEALS, "where": ["not", ["in", ["attr", "stage"],
                                             ["const", ["lead", "qualified", "proposal", "won", "lost"]]]],
            "aggregate": ["count"]}
tr = db.new_transaction()
s = semantic(tr)
print(diagnose(s, OFF_LIST), s.query(OFF_LIST)["rows"])
tr.abort()
```

Output:

```text
[] [{'count': 0}]
```

None, and none can be: the list is enforced, so the answer is a guarantee, not a count of what happens to be stored.
Over an unenforced list the same tree is how an auditor finds the values outside it, before [chapter
13](13-richer-models.md)'s checked step makes such a list a rule.

**What the check does not claim.** It reads the tree and the catalog, and the data only where a unit says it must: a
unit `currency:currency` says that the amount's currency is the member's `currency`, and the only way to know whether
a group mixes two is one probing query on the same version. It never reads a value out loud: the diagnostic says that
a group mixes units, not which ones. It cannot know that the agent meant the other currency, only that the tree sums
two. A unit whose source is an entity (`currency:order`) names a dependency the catalog does not state, so a sum
whose members reach more than one order is "not checked" (the table above), and a sum over the lines of one order is
silent. Its job is to remove the questions that no one could have meant, and to say plainly which ones it could not
judge. Whether it helps an agent measurably is what the experiment's third mode (`checked`: the catalog plus this
tool) exists to measure; that measurement is not made yet.

## Ask the model: who leads, and can the answer be checked later?

A sales manager asks an agent "who leads the pipeline?". The agent has no Python: it has the [agent
interface](glossary.md#agent-interface), the operations a server offers it (chapter 15). It asks with the tree, and
`checked=True` makes the interface run `check_query` first and refuse to answer when an error is found. The answer
carries the version it read, as a `ref` that a later query passes back as `as_of`, so the manager can be told, a
month later, exactly what the answer was computed from:

```python
from proto_db.agent import operations

answer = operations.query(db, LEADER, checked=True)
print(answer["rows"], "at version", answer["version"]["number"])

db.run(lambda tr: semantic(tr).update(deals[2], amount=Decimal("15000")))     # Bob's won deal grows later
print("now:", operations.query(db, LEADER)["rows"])
print("as answered:", operations.query(db, {**LEADER, "as_of": answer["version"]["ref"]})["rows"])
print(operations.query(db, {"from": DEALS, "where": ["==", ["attr", "stage"], ["const", "closed"]]},
                       checked=True)["diagnostics"][0]["repair"])
```

Output:

```text
[{'group': ['ann'], 'sum': '23000'}] at version 3
now: [{'group': ['bob'], 'sum': '25500'}]
as answered: [{'group': ['ann'], 'sum': '23000'}]
erp.Opportunity.stage takes only 'lead', 'qualified', 'proposal', 'won', 'lost', and the values are enforced (no stored value lies outside them); 'closed' is not one of them, so this comparison can never hold, whatever is stored, and the filter requires it: compare with one of them
```

The agent added nothing and compared nothing: the leader, the sum and the version all came from the database. The
answer can be re-derived from the version it names, by anyone, at any later date. The last line is the same agent
asking a question with a word the model does not have ("closed"): the comparison can never hold, so the interface
refuses it and answers with the repair in place of rows, never with an empty list alone.

> **The copy that drifts.** The tempting way to answer a grouped question is to fetch the rows and finish the job
> in the caller: a loop that sums per owner, a spreadsheet, the agent's own addition. The caller's code is a copy
> of part of the question (which deals count, how to add them), and its result is a copy of the answer with the
> version cut off. A minute later the data has moved and the copy still says what it said, with nothing to tell
> it is stale:

```python
tr = db.new_transaction()
rows = semantic(tr).query({"from": DEALS, "select": ["owner.login", "amount"]})["rows"]
tr.abort()
by_hand = {}
for row in rows:
    by_hand[row["owner.login"]] = by_hand.get(row["owner.login"], 0) + float(row["amount"])
db.run(lambda tr: semantic(tr).update(deals[1], amount=Decimal("9000")))     # Ann's won deal is re-priced

tr = db.new_transaction()
answer = semantic(tr).query({**LEADER, "limit": 2})
tr.abort()
print("the copy: ", dict(sorted(by_hand.items())), "(no version)")
print("the model:", answer["rows"], "at version", answer["version"]["number"])
```

Output:

```text
the copy:  {'ann': 23000.0, 'bob': 25500.0} (no version)
the model: [{'group': ['ann'], 'sum': Decimal('29000')}, {'group': ['bob'], 'sum': Decimal('25500')}] at version 5
```

> The copy has floats where the model has decimals, a total that no longer holds, and no version to tell which
> moment it describes. The tree has none of those problems, because nothing was copied: the model's terms, the
> engine's arithmetic and the version travel together in one answer.

## What this does not do

- **One tree computes one aggregate, and nothing filters the groups.** `aggregate` is one `[op, term]`, so a sum and
  a count of the same groups are two queries. There is no condition over a group's result (SQL's `HAVING`), and no
  ratio of two aggregates: read both in one transaction, as exercise 2 does. By this chapter's rule, each is a word
  the language is missing ([what the language does not
  have](02a-query-reference.md#what-the-language-does-not-have)).
- **A `limit` neither skips nor narrows.** There is no offset, so a tree cannot ask for "the next ten" by position;
  it asks by value, with the same `order_by` and `limit` and a `where` past the last value read. And a `limit`
  shortens what is returned, never what is read: an ordered query collides with every write to its source. A query
  over a snapshot (`semantic(db.snapshot_at(ref))`, chapter 7) commits nothing, so it collides with no write.
- **A query over an extent reads every entity of the type.** Its `explain` shows `"plan": None`: no index serves a
  condition over a whole type. An index serves one only over the records one entity holds in a relation that declares
  `index_by`.
- **A zero divisor refuses the whole query.** Division never yields a per-row error the answer carries on with. A
  tree that may divide by zero keeps those members out in its `where` (`probability > 0`), so the answer says which
  members it covers. Each quotient is rounded to 28 significant digits, half to even.
- **The check judges the tree, not what the asker meant.** `check_query` cannot know that a well-formed tree asks a
  different question from the one in the asker's head. A unit the catalog cannot resolve for each value is reported
  as "unit not checked", not judged: one read from a related entity (`currency:price_list`), or one named by a word
  that is no attribute of the type (`currency:company` on an opportunity, which has no `company` field)
  ([D80](../../decisions.md), [D93](../../decisions.md)).
- **A version fixes the data a tree reads, not every date.** A role that follows the record in force at a date
  (chapter 13a) reads at the current date when the query gives none, so the same tree on the same version can answer
  differently on another day; a reproducible query gives `valid_at`.
- **Only a checked query stops on an error.** A program's plain `query` answers a sum of two currencies and carries
  the finding in `diagnostics`; a program that reads only `rows` misses it.

## Exercises

**1.** "Rank the owners by the *expected* value of their open deals (not won, not lost), highest first." Write it
as one tree, and predict the answer before running it.

<details>
<summary>Solution</summary>

`expected` is the model's `amount * probability` (chapter 3), so the tree names it instead of restating the
product. The open deals are deal 1 (Ann, 20000 at 0.4) and deal 5 (Bob, 8000 at 0.25): 8000 against 2000.

```python
tr = db.new_transaction()
print(semantic(tr).query({"from": DEALS,
                          "where": ["in", ["attr", "stage"], ["const", ["lead", "qualified", "proposal"]]],
                          "aggregate": ["sum", ["attr", "expected"]], "group_by": [["attr", "owner", "login"]],
                          "order_by": [["aggregate", "desc"]]})["rows"])
tr.abort()
```

Output:

```text
[{'group': ['ann'], 'sum': Decimal('8000.0')}, {'group': ['bob'], 'sum': Decimal('2000.00')}]
```

One part of this tree is still a copy: the list of open stages. The model of this chapter has no word "open", so
the tree spells out what the manager meant, and the next person who asks spells it again, perhaps differently.
The model's answer is to state the word once, as a defined concept (`open`, the stage in that list) with its
meaning, accepted by a person (chapters 9 and 14); a tree then reads `["attr", "open"]`, and an agent finds the
word with `check_answerable`. [Chapter 15](15-agent-over-the-model.md) starts from a database where Carla did that.

</details>

**2.** What share of all the deals' amount (lost deals included) is won? Answer with queries, and say what is, and
what is not, one tree.

<details>
<summary>Solution</summary>

A share is a sum divided by a sum, and a ratio of two aggregates is **not one word of the language yet** (the
chapter's rule says so: here the language is missing a word). The accepted pattern keeps everything that can be in
the engine there, and makes the one remaining step safe: both sums are read in **one transaction**, so they
describe one version, and the one division is exact decimal arithmetic on the two results, reported with that
version:

```python
tr = db.new_transaction()
s = semantic(tr)
[won] = s.query({"from": DEALS, "where": ["==", ["attr", "stage"], ["const", "won"]],
                 "aggregate": ["sum", ["attr", "amount"]]})["rows"]
total = s.query({"from": DEALS, "aggregate": ["sum", ["attr", "amount"]]})
print(won["sum"], "/", total["rows"][0]["sum"], "=", won["sum"] / total["rows"][0]["sum"],
      "at version", total["version"]["number"])
tr.abort()
```

Output:

```text
24000 / 54500 = 0.4403669724770642201834862385 at version 5
```

What not to do instead: sum each won amount divided by the total in one tree (each quotient is rounded to 28 digits
before the sum, so the last digit can drift), or fetch the rows and add floats in the caller (the copy of the box
above). If shares become a common question, the fix is the missing word, a ratio of aggregates in the language,
not a cleverer caller.

</details>

**3.** An agent asks for the total amount of the deals "in stage `closed`". What does `check_query` say, and what is
the repaired question?

<details>
<summary>Solution</summary>

`closed` is not a declared value of `stage`, so the check returns an `undeclared_value` finding naming the values the
model declares: an error, since the list is enforced and the comparison can never hold, so `ok` is false and the
query is refused. What "closed" means is a question for the model, not for whoever writes the tree: the
agent looks for the word in what `describe` states, and finds it in the meaning of the intent `move_to`:

```python
checked = operations.check_query(db, {"from": DEALS, "where": ["==", ["attr", "stage"], ["const", "closed"]],
                                      "aggregate": ["sum", ["attr", "amount"]]})
print(checked["ok"], [d["code"] for d in checked["diagnostics"]])
described = operations.describe(db, "erp.Opportunity")
print([f"{element['name']}: {element['meaning']}" for element in described["attributes"] + described["intents"]
       if "closed" in (element.get("meaning") or "")])
repaired = {"from": DEALS, "where": ["in", ["attr", "stage"], ["const", ["won", "lost"]]],
            "aggregate": ["sum", ["attr", "amount"]]}
print(operations.check_query(db, repaired)["ok"], operations.query(db, repaired)["rows"])
space.close()
```

Output:

```text
False ['undeclared_value', 'mixed_units']
['move_to: Move the opportunity to another stage; a won or lost opportunity is closed']
True [{'sum': '26500'}]
```

The first check holds the `undeclared_value` error and the "unit not checked" warning on `amount`. The model states
the meaning of "closed" in one sentence, "a won or lost opportunity is closed", and the repaired tree says exactly
that with `in`; it keeps only the unit warning. (Chapter 15 makes this search a function of the agent's host,
`settle`, and has the agent suggest "closed" as a defined concept so that the next one finds it as a term.) The agent
interface answers in JSON, so the decimal sum comes back as a string, exactly as stored.

</details>

Next: [9. Statements and attribution](09-statements-and-attribution.md)
