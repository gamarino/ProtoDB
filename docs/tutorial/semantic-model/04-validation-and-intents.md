# 4. Validation and intents

A rule such as "a probability is between 0 and 1" has an obvious home: the form where people type the
probability. The form checks it, the user sees a friendly message, and the rule seems enforced. Then a nightly
import writes probabilities from the CRM, a support engineer corrects one with a script, and an agent updates a
deal through an API. None of them goes through the form. The rule was never the database's; it was the form's
copy of it, and the other writers never saw the copy.

A rule that is part of the truth belongs in the model, where it is checked on **every** path that writes through
the semantic session: a form, an import, a script and an agent alike ("What is not checked" names the one way
around it). The
semantic session checks the model at two moments: an **operation** (`create`, `update`, `link`, `relate`,
`invoke`) is refused at once when its result would break a declaration, and a **commit** is refused when the
transaction's final state leaves an entity incomplete. Such a rule is
**[structural](glossary.md#structural-rule)**: what a semantic write stores satisfies it, whoever wrote the program.
An
**[intent](glossary.md#intent)** goes one step further: it names an operation of the domain, says what it means,
and states when it applies, so that "how is a deal moved forward?" is also answered by the model.

The setup is one user, one contact and one deal. `refused` runs an action in a new transaction and commits it, and
says whether the model accepted it or which refusal it raised:

```python
import re
from decimal import Decimal

from proto_db import MemoryStorage, ObjectSpace, ProtoConstraintError, ProtoValidationError
from proto_db.semantic import semantic

space = ObjectSpace(MemoryStorage())
db = space.new_database("erp")
db.run(lambda tr: tr.install_module("erp_model"))

def load(tr):
    s = semantic(tr)
    ann = s.create("erp.User", login="ann", name="Ann Lee")
    pat = s.create("erp.Person", name="Pat Doe", company="Globex")
    deal = s.create("erp.Opportunity", number=1, title="ERP licences", amount=Decimal("12000"), owner=ann, contact=pat)
    return ann, pat, deal

ann, pat, deal = db.run(load)

def refused(action):
    """Run ``action`` on a session of a new transaction; the refusal, with the random part of cell names hidden."""
    tr = db.new_transaction()
    try:
        action(semantic(tr))
        tr.commit()
        return "accepted"
    except (ProtoValidationError, ProtoConstraintError) as error:
        if tr.is_active:                                      # a refused operation; a refused commit ended it
            tr.abort()
        return f"{type(error).__name__}: " + re.sub(r"#[0-9a-f]{32}", "#...", str(error))
```

## Refused by the operation

```python
cases = {
    "a required field missing": lambda s: s.create("erp.Opportunity", number=2, amount=Decimal(1), owner=ann, contact=pat),
    "a name the type does not declare": lambda s: s.update(deal, colour="red"),
    "a computed attribute written": lambda s: s.update(deal, expected=Decimal(5)),
    "a probability of 2": lambda s: s.update(deal, probability=Decimal(2)),
    "a required field cleared": lambda s: s.update(deal, title=None),
}
for label, action in cases.items():
    print(f"{label:34}", refused(action))
```

Output:

```text
a required field missing           ProtoConstraintError: create('erp.Opportunity'): 'erp.Opportunity' has the required fields ['title'] with no value; required fields are given at creation
a name the type does not declare   ProtoValidationError: update('erp.Opportunity#...'): 'erp.Opportunity' has no attribute or role 'colour'
a computed attribute written       ProtoValidationError: update('erp.Opportunity#...'): 'expected' of 'erp.Opportunity' is computed; it is never written
a probability of 2                 ProtoConstraintError: The probability 2 is not between 0 and 1
a required field cleared           ProtoConstraintError: update('erp.Opportunity#...'): ['title'] of 'erp.Opportunity' are required; a write cannot leave them without a value
```

The fourth is the model's **invariant**, declared on the opportunity (the fifth, a required field cleared, comes
back below):

```text
__constraints__ = [
    Invariant("probability >= 0 and probability <= 1", name="probability_range",
              meaning="A probability is between 0 and 1",
              message="The probability {probability} is not between 0 and 1"),
]
```

An invariant is an expression of the same language as a computed attribute, checked on the version an
operation produces. Its `message` may name attributes, and its `meaning` is catalogued, so a program that is
refused can explain the rule to its user. A refused operation changes nothing: the transaction stays usable.
An invariant is **structural** by default (`enforced=True`): it refuses. `enforced=False` makes it an
**operational** rule, one that never refuses: on its own it is only catalogued and spoken in the verbalization
(the level `described`), and with a `level` of `warned` or `audited` it is checked and reported instead of refused.
Chapter 10 is about those levels; until then, every rule in these chapters refuses.

## Refused by the commit

A relation end of cardinality `one` must be linked when the transaction commits, not at every step: an entity
may be created first and linked afterwards, in the same transaction.

```python
def linked_later(s):
    second = s.create("erp.Opportunity", number=2, title="CRM", amount=Decimal("3000"))
    s.link(second, "owner", ann)
    s.link(second, "contact", pat)

print("linked in the same transaction:", refused(linked_later))
print("an owner removed:              ", refused(lambda s: s.unlink(deal, "owner", ann)))
```

Output:

```text
linked in the same transaction: accepted
an owner removed:               ProtoConstraintError: The opportunity erp.Opportunity#... has no owner (cardinality one)
```

A refused commit ends the transaction, as any failed commit does: nothing of it is published. `Database.run`
does not retry a `ProtoConstraintError`, because running the same function again would break the same rule.

### Which exception, and what to catch

Two exception types appear in this chapter, and the line between them is the model's:

| Refused because | Exception | Examples in this chapter | What it carries |
|---|---|---|---|
| **a rule the model states does not hold** | `ProtoConstraintError` | a required field missing or cleared, an invariant (`probability_range`), a field's value type, a relation end's cardinality, an intent's `requires` | `.constraint` (the rule's name), `.meaning`, `.entity`, `.values`, and `.describe()` with all of it as data |
| **the request does not fit the model**: a name it does not declare, a computed attribute written, a role changed with `update`, a change of the model itself refused (an install, or a later change that makes the model stricter) | `ProtoValidationError` | the second and third cases above; chapters 6, 11 and 13 | the message |

`ProtoConstraintError` is a subclass of `ProtoValidationError`, so `except ProtoValidationError` catches both, and
code that only needs "refused, do not retry" catches that one. Catch `ProtoConstraintError` when you want to know
*which rule* refused, to show its meaning to a user or to log its name. `Database.run` retries neither: it retries
only a `ProtoConflictError` (a concurrent commit got there first), because only that one can succeed the second
time.

A **required field missing** is a rule of the model like the others: `required` is a level the model holds and
changes only through a step that first checks the stored data (chapter 6), and it holds on every semantic write
(`create`, `update`, an intent), so the refusal is a `ProtoConstraintError` named `erp.Opportunity.title.required`
(the first missing field's rule when several are missing; `.describe()["missing"]` lists them all), and its message
names the fields:

```python
try:
    db.run(lambda tr: cases["a required field missing"](semantic(tr)))
except ProtoConstraintError as error:
    print(error.constraint, error.describe()["missing"])
```

Output:

```text
erp.Opportunity.title.required ['title']
```

## Intents

`move_to` is an **intent**: a method of the model with a meaning and a precondition, catalogued like the
fields. The words have their domain sense here: an intent's precondition is the condition under which the operation
applies. It is neither the complete tutorial's *intention* (a write a transaction records) nor the precondition a
read leaves for the commit to check (chapter 3), and nothing is locked, as an intent lock would.

```text
@intent(meaning="Move the opportunity to another stage; a won or lost opportunity is closed",
        requires="stage != 'won' and stage != 'lost'", parameters={"stage": "str"})
def move_to(self, stage):
    return self.with_(stage=stage)
```

It is invoked through the session, by name, or called on a version the session gave; an intent that returns a
new version of its receiver updates the entity:

```python
def advance(tr):
    s = semantic(tr)
    s.get(deal).move_to("proposal")                           # a call on a version
    return s.invoke(deal, "move_to", stage="won").stage       # the same, by name

print("now:", db.run(advance))
print("once won:", refused(lambda s: s.invoke(deal, "move_to", stage="lead")))
print("no such intent:", refused(lambda s: s.invoke(deal, "close")))
```

Output:

```text
now: won
once won: ProtoConstraintError: The intent 'move_to' does not apply to 'erp.Opportunity#...': erp.Opportunity.move_to.requires is false on its current version (Move the opportunity to another stage; a won or lost opportunity is closed)
no such intent: ProtoValidationError: The intent 'close' of 'erp.Opportunity#...': 'erp.Opportunity' has no intent named 'close'
```

`requires` is checked on the entity's current version before the method runs. Inside the method,
`proto_db.semantic.intent_context()` gives the session's operations (create, relate, link) for intents that do
more than return a new version; the [semantic-model kit](../../kit/semantic/README.md) has an order whose
`add_line` intent relates a product to it.

An intent is the model's declaration of how an entity should change, not a lock on its fields: `update` remains
available to code that holds the session.

```python
print("a direct update:", refused(lambda s: s.update(deal, stage="lead")))
```

Output:

```text
a direct update: accepted
```

Route the application's changes through intents, and keep `update` for corrections and bulk fixes of stored data: the
catalog then tells an agent or another program which operations exist and when each applies.
## Ask the model: which deals can move forward?

A salesperson's screen should offer "move to the next stage" only on the deals where it applies. The obvious
implementation copies the condition into the screen's code (`if deal.stage not in ("won", "lost")`), one more
copy to drift the day the rule changes. The model states the condition as the intent's `requires`, an expression
of the same language a query uses, so the screen can ask the database with the model's own words:

```python
def load_more(tr):
    s = semantic(tr)
    return [s.create("erp.Opportunity", number=n, title=f"deal {n}", amount=Decimal(amount), stage=stage,
                     owner=ann, contact=pat)
            for n, amount, stage in ((3, "4000", "proposal"), (4, "2500", "lost"))]

db.run(load_more)
tr = db.new_transaction()
s = semantic(tr)
move_to = next(i for i in s.describe("erp.Opportunity")["intents"] if i["name"] == "move_to")
print(move_to["meaning"])
print("requires:", move_to["requires"]["ast"])
movable = s.query({"from": ["via", ["cell", ann.name], "opportunities"], "where": move_to["requires"]["ast"],
                   "select": ["number", "stage"]})
print("movable:", sorted((row["number"], row["stage"]) for row in movable["rows"]))
tr.abort()
```

Output:

```text
Move the opportunity to another stage; a won or lost opportunity is closed
requires: ['and', ['!=', ['attr', 'stage'], ['const', 'won']], ['!=', ['attr', 'stage'], ['const', 'lost']]]
movable: [(1, 'lead'), (2, 'lead'), (3, 'proposal')]
```

Deal 1 is a lead again after the direct update above, deal 2 was created in the commit-refusal example, and deal 4
is lost. If the rule changes ("a deal on hold cannot move either"), the model changes, and the screen, which never
held the condition, follows.

> **The copy that drifts.** The tempting home for a rule is the code in front of the database: a form's
> validator, an API handler. The rule then holds for that path only. Below, the form's check is correct and is
> simply not on the path a script takes; the invariant in the model is on every path that writes through the
> semantic session:

```python
def form_save(s, deal, probability):                 # the form's copy of the rule
    if not 0 <= probability <= 1:
        return "the form refuses it"
    s.update(deal, probability=probability)
    return "saved"

def script(s, deal, probability):                    # a correction script: no form on its path
    s.update(deal, probability=probability)
    return "saved"

def attempt(writer):
    tr = db.new_transaction()
    try:
        said = writer(semantic(tr), deal, Decimal("1.5"))
        tr.commit()
        return said
    except ProtoConstraintError as error:
        if tr.is_active:
            tr.abort()
        return f"the model refuses it: {error}"

for writer in (form_save, script):
    print(f"{writer.__name__:10}", attempt(writer))
```

Output:

```text
form_save  the form refuses it
script     the model refuses it: The probability 1.5 is not between 0 and 1
```

Both writers meet a refusal, and only one of them needed to have been written carefully: the script's author
never thought of the rule, and the model applied it anyway. The form may keep its check for a friendlier message, as a convenience that reads the model's rule
(the invariant's `message` is catalogued for that), never as the rule itself.

## A rule added over stored data

A rule usually arrives after the data. When a later module adds a structural invariant to a type that already has
entities, "structural" would be a false sentence if one stored entity violated it: the model would state what the
data contradicts. So the install **evaluates the rule over the stored entities first** and is refused while any
violates it. `examples/tutorial/erp_positive.py` adds the structural rule `positive_amount`, "an opportunity has a
positive amount", and a free pilot was stored with an amount of zero:

```python
zero = db.run(lambda tr: semantic(tr).create("erp.Opportunity", number=5, title="free pilot",
                                              amount=Decimal("0"), owner=ann, contact=pat))
try:
    db.run(lambda tr: tr.install_module("erp_positive"))
except ProtoValidationError as error:
    print(re.sub(r"#[0-9a-f]{32}", "#...", str(error)).split(": nothing stricter")[0])
print("installed:", "erp_positive" in db.new_transaction().installed_modules())
```

Output:

```text
The install adds to the stored type 'erp.Opportunity' the structural invariant 'positive_amount' (An opportunity has a positive amount), which 1 stored entity does not satisfy (first: erp.Opportunity#...)
installed: False
```

The refusal counts the violators and names the first one; the rest of its message (not printed here) gives the way to
get there. That is all this chapter needs: **a structural rule never takes effect over stored data that breaks it.**
The way, in one sentence, is to install the rule as an *operational* rule first (one that reports instead of
refusing), fix the data, then make it structural through a step that first checks every stored entity again. Chapter
10 teaches each of those steps; the box below runs the three steps for readers who want to see them now.

<details>
<summary>The three steps, run (taught in chapters 10 and 11)</summary>

`examples/tutorial/erp_positive_warned.py` declares the same rule, with the same name, at the level `warned`; it
installs over any data, because it reports instead of refusing. `audit` lists the violators; `promote` is refused
while one remains, and records the change of level as an attributed record once none does. (`erp_rules` of chapter 10
states the same rule at the level `audited`: three modules, one rule, three strengths, of which a model installs
one.)

```python
db.run(lambda tr: tr.install_module("erp_positive_warned"))
report = db.run(lambda tr: semantic(tr).audit("erp.Opportunity.positive_amount"))
print("audit:", report["checked"], "checked,", len(report["violators"]), "violate")

def promote(s):
    s.promote("erp.Opportunity.positive_amount", reason="Every deal has a positive amount")

try:
    db.run(lambda tr: promote(semantic(tr)), attribution={"agent": "carla"})
except ProtoValidationError as error:
    print("promote before the fix:", str(error).split(";")[0])
db.run(lambda tr: semantic(tr).update(zero, amount=Decimal("1500")), attribution={"agent": "ann"})
db.run(lambda tr: promote(semantic(tr)), attribution={"agent": "carla"})

tr = db.new_transaction()
print([line for line in semantic(tr).verbalization("erp.Opportunity") if "positive_amount" in line])
tr.abort()
print("a new zero:", refused(lambda s: s.update(zero, amount=Decimal("0"))))
```

Output:

```text
audit: 5 checked, 1 violate
promote before the fix: The rule 'erp.Opportunity.positive_amount' cannot be promoted: at version 9, 1 violator(s) and 0 exception(s) in force
['Rule positive_amount (structural): An opportunity has a positive amount.']
a new zero: ProtoConstraintError: The amount 0 is not positive
```

</details>

The same holds for the other requirements a module can add to a type with data: a required field, a `one` end or a
bound is checked against the stored data at install the same way (chapter 6), and a stored type is made abstract, or
an enumeration enforced, only through the checked step that makes a rule structural (chapter 13).

## What is not checked

The model checks what it states as a structural rule, on the writes made through the semantic session, and nothing
else. These are **not** checked, and the tutorial says so rather than let a reader assume otherwise:

* **A raw write of a stored record.** The semantic session is what checks. Beneath it, any program that
  holds a transaction can rewrite an entity's stored record with the plain cell calls of the complete tutorial's
  chapter 3 (`tr.get_mutable` and `tr.set_mutable`), and that commit checks no rule of the model: not an invariant,
  not a value type, not a required field. The database cannot tell afterwards that it happened, and `audit` (chapter
  6) refuses a structural rule, because a semantic write cannot break one. What is left is found by a query that asks
  for the opposite of the rule, and repaired by an ordinary `update`. Keep raw writes out by convention: the plain
  calls stay open to every program that opens the database.
* **A rule that reads another entity.** An invariant reads only its own entity's attributes. A rule through a
  relation into another entity (`customer.active`) is refused when its module is installed, as chapter 3 refuses
  such an aggregate: a change of that other entity would not check it again. It can be stated only as a description
  for readers (chapter 10), which nothing checks.
* **A rule declared to report, not to refuse.** An operational rule (chapter 10) lets the write in and records the
  violation.

* **An unnamed `Enum`'s values** are catalogued, not enforced (chapter 1). A named, enforced enumeration is a rule
  (chapter 13). A field's value type, in contrast, is a structural rule (shown below), unless the catalog was stored
  before value types were enforced and no later checked step has made it strict yet (chapter 1).
* **An intent is not a lock.** `update` remains available, as the "direct update" above showed: a won deal was set
  back to `lead`. A rule about *which changes* are allowed is a list of allowed transitions (chapter 13), checked on
  every semantic write.

The value type is checked on every semantic write, like an invariant. A probability given as a word never reaches the
`probability_range` invariant, because the field's kind is checked first:

```python
print("a word:", refused(lambda s: s.update(zero, probability="high")))
print("a decimal:", refused(lambda s: s.update(zero, probability=Decimal("0.5"))))
```

Output:

```text
a word: ProtoConstraintError: update('erp.Opportunity#...'): a value of the kind 'str' is not a value of the kind 'decimal' that erp.Opportunity.probability declares; its value type is enforced (the structural rule erp.Opportunity.probability.value_type)
a decimal: accepted
```

Everything else in this chapter is checked on every operation and commit, under concurrency too: an invariant over
a maintained aggregate (a credit limit over the total of a customer's orders) is checked on the state the
transaction would commit, and two concurrent orders that each fit but not together end with one refused; step 4
of the [semantic-model kit](../../kit/semantic/README.md) (the same ideas on a sales domain) runs it on seven
threads.

The raw write, run. It sets deal 1's probability to 2, which `probability_range` refuses through the session; the
commit stores it. A query with the opposite of the rule's condition finds it, and an `update` repairs it:

```python
def raw_write(tr):                       # beneath the semantic session: the stored record
    record = tr.get_mutable(deal.name)
    tr.set_mutable(deal.name, record.with_(probability=Decimal("2")))

OUT_OF_RANGE = ["not", ["and", [">=", ["attr", "probability"], ["const", 0]],
                        ["<=", ["attr", "probability"], ["const", 1]]]]

tr = db.new_transaction()
before = semantic(tr).get(deal).probability
tr.abort()
db.run(raw_write)
tr = db.new_transaction()
s = semantic(tr)
print("stored:", s.get(deal).probability)
print("found:", [row["number"] for row in s.query({"from": ["extent", "erp.Opportunity"], "where": OUT_OF_RANGE,
                                                    "select": ["number"]})["rows"]])
tr.abort()
print("audit:", refused(lambda s: s.audit("erp.Opportunity.probability_range")))
print("repair:", refused(lambda s: s.update(deal, probability=before)))
```

Output:

```text
stored: 2
found: [1]
audit: ProtoValidationError: 'erp.Opportunity.probability_range' is a structural rule: the commit refuses what violates it, so there is nothing to audit
repair: accepted
```

## Exercises

**1.** A script wants to set a probability to 1.5 "for a moment", inside one transaction, and set it back to 0.5
before committing. Does the model allow it?

<details>
<summary>Solution</summary>

No. An invariant is checked on the version each *operation* produces, not only at commit, so the first update is
refused and nothing of it is applied:

```python
def detour(s):
    s.update(deal, probability=Decimal("1.5"))
    s.update(deal, probability=Decimal("0.5"))

print(refused(detour))
```

Output:

```text
ProtoConstraintError: The probability 1.5 is not between 0 and 1
```

Cardinalities are the opposite case: a `one` end is checked at commit, so an entity may be created first and linked
later in the same transaction (the "linked in the same transaction" example above).

</details>

**2.** Before offering "move to won" on deal 4, ask the model whether it applies, without invoking it.

<details>
<summary>Solution</summary>

The precondition is an expression of the model; a query that filters deal 4 by it answers the question, and an
empty answer means it does not apply:

```python
tr = db.new_transaction()
s = semantic(tr)
fourth = {"from": ["via", ["cell", ann.name], "opportunities"],
          "where": ["and", ["==", ["attr", "number"], ["const", 4]], move_to["requires"]["ast"]], "select": ["number"]}
print("move_to applies to deal 4:", bool(s.query(fourth)["rows"]))
tr.abort()
```

Output:

```text
move_to applies to deal 4: False
```

Deal 4 is lost, and the model says a lost opportunity is closed.

</details>

<!-- glossary-ok: conflict -->
**3.** An edge case: `Database.run` retries a conflict. Does it retry a broken rule?

<details>
<summary>Solution</summary>

<!-- glossary-ok: conflict -->
No. A conflict means the world changed and the function may succeed on the new version; a broken rule means the
function asks for something the model forbids, and running it again would ask for it again:

```python
attempts = []
def overconfident(tr):
    attempts.append(1)
    semantic(tr).update(deal, probability=Decimal("2"))

try:
    db.run(overconfident)
except ProtoConstraintError as error:
    print("refused after", len(attempts), "attempt:", error)
space.close()
```

Output:

```text
refused after 1 attempt: The probability 2 is not between 0 and 1
```

</details>

Next: [5. Modules and composition](05-modules-and-composition.md)
