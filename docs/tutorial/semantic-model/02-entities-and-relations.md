# 2. Entities and relations

A business is mostly about things and how they connect: an opportunity has an owner and a contact, a user
belongs to groups, a quote was sent to someone. The obvious way to store a connection is to store it twice, once
on each side: the opportunity holds its owner's login, the user holds a list of the deals they own. Each side is
then a copy of the other, and the first program that updates one side and forgets the other leaves two answers
to "who owns deal 1?". A connection that is part of the truth must be stated **once**, with both of its ends.

In the semantic model an [entity](glossary.md#entity) is a **[cell](glossary.md#cell)**: a `MutableObject` whose
value is the entity's current record. The [semantic session](glossary.md#semantic-session) creates it, reads its
current **[version](glossary.md#version)**, changes its fields, and links it to other entities. A
**[relation](glossary.md#relation)** is declared once in the model, with its inverse and its
[cardinality](glossary.md#cardinality), and the session keeps both ends consistent in the same transaction: there
is no second copy to forget.

This chapter works through the simple case (create, read, link), the realistic one (a relation that carries
data, and one that must remember the past) and an edge case of the query language, then asks the model the
question a new developer has on day one: "what can this entity be connected to?".

## Creating and reading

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
    licences = s.create("erp.Opportunity", number=1, title="ERP licences", amount=Decimal("12000"),
                        owner=ann, contact=pat)
    return ann, bob, pat, licences

ann, bob, pat, licences = db.run(load)
print(type(licences).__name__, licences.name.split("#")[0])

tr = db.new_transaction()
s = semantic(tr)
deal = s.get(licences)
print(type(deal).__name__, deal.number, deal.title, deal.stage, deal.probability)
print("owner:", deal.owner.login, "| contact:", deal.contact.name, deal.contact.company)
tr.abort()
```

Output:

```text
MutableObject erp.Opportunity
Version 1 ERP licences lead 0.1
owner: ann | contact: Pat Doe Globex
```

`create` returns the entity's handle, a cell named after its type and a random identity (`erp.Opportunity#`
followed by a UUID, so the tutorial never prints it whole). `get` returns a **`Version`**: the record the
cell holds now, read through the catalog. Its fields read as attributes, a field it does not store reads as
its declared default (`stage`, `probability`), and a relation reads as the version of the entity at the other
end.

### Handles, versions and records

Three objects appear in every chapter, and it pays to name them once, with the public parts of each:

| Object | What it is | Its public parts |
|---|---|---|
| **handle** (`MutableObject`) | the entity's identity, which never changes: what `create` returns and what `update`, `link` and a query's `["cell", ...]` take | `.name`, the name of the entity's cell (`erp.User#` and a UUID) |
| **version** (`Version`) | the entity as it is in the version a session reads: what `get` returns | its attributes (`version.title`, or `version["title"]` for a name such as `entity`); `.entity`, its handle; `.record`, the stored record, whose class's `__type_name__` is the entity's type |
| **record** | the stored value itself, immutable | read through the version; chapters use it only to show what is stored |

The one trap: a handle's `.name` is the cell's name, not a field called `name`. Ann's user has both:

```python
tr = db.new_transaction()
s = semantic(tr)
print(ann.name.split("#")[0], "| the field:", s.get(ann).name, "| the same entity:", s.get(ann).entity == ann)
tr.abort()
```

Output:

```text
erp.User | the field: Ann Lee | the same entity: True
```

A few lower-level calls of the core database appear in later chapters only to *prove* a point about storage, never
to work with a model: `record.has_defined_attr(name)` (does the stored record hold this name, rather than its
default reading through?), `tr.get_mutable(cell name)` (the stored record of a cell, read without the model, to show
what is physically stored), `tr.is_active` (whether a refused commit already ended a transaction) and
`ObjectSpace.reload_registry` (chapter 6). A program that works with the model needs none of them.

### A read of a name the model does not have

A query refuses a name the model does not declare (below, "An edge case"), and so do `create` and `update`: they
state something, and a claim about a name the model lacks is a mistake. A **read** of a version answers `None` for
such a name, exactly as for a declared field that was never written. That is how objects evolve: a record written
before a module added a field has no value for it, a program written against a newer model reads an older version,
and `None` is the answer "there is no previous value" (chapter 10 calls it the evolution signal). A read cannot
refuse a name without breaking that, so the name a program reads is its own to check, and the habit is to ask the
model which names it declares. The checked read is the helper of chapter 1a ([a checked
read](01a-your-first-model.md#a-checked-read-a-name-the-model-does-not-declare)), repeated here word for word so that
this chapter runs on its own:

```python
def read(session, version, name):
    """The value of name on version, or a refusal when the model declares no such attribute."""
    type_name = type(version.record).__type_name__
    if name not in {attribute["name"] for attribute in session.describe(type_name)["attributes"]}:
        raise ProtoValidationError(f"{type_name} declares no attribute {name!r}")
    return version[name]

tr = db.new_transaction()
s = semantic(tr)
deal = s.get(licences)
print("amount:", deal.amount, "| amout (a typo):", deal.amout)
try:
    read(s, deal, "amout")
except ProtoValidationError as error:
    print("refused:", error)
tr.abort()
```

Output:

```text
amount: 12000 | amout (a typo): None
refused: erp.Opportunity declares no attribute 'amout'
```

`amout` reads `None` like any absent value, and `describe` is where the difference lives: it lists what the model
declares, so a program or an agent that reads names it did not take from the model checks them there first, as
`read` does, or asks with a query, which refuses them. Taking names from `describe` in the first place is better
still: a name the model gave you cannot be misspelt.

Fields change with `update`; relations do not:

```python
def change(tr):
    s = semantic(tr)
    s.update(licences, title="ERP licences, 40 seats", probability=Decimal("0.4"))
    try:
        s.update(licences, owner=bob)
    except ProtoValidationError as error:
        print("update(owner=...):", str(error).split(": ", 1)[1])

db.run(change)
```

Output:

```text
update(owner=...): 'owner' is a role of 'erp.Opportunity'; change it with link and unlink
```

## Both ends of a relation

`owner` on the opportunity and `opportunities` on the user are the two ends of one relation, declared as
`Relation("erp.User", cardinality="many-to-one", inverse="opportunities")` and its mirror. An end is one of four
values: **`one`** (exactly one), **`optional`** (zero or one), **`many`** (any number) and **`some`** (at least one).
A relation's `cardinality` names both ends. Read it the same way on every relation of this tutorial:

> On `A.r`, a relation of the type `A` to the type `B`, the cardinality `X-to-Y` says: **X of A for each B, and Y
> of B for each A.**

| End | Points at | Cardinality | X of A for each B | Y of B for each A |
|---|---|---|---|---|
| `Opportunity.owner` | `erp.User` | `many-to-one` | a user has **many** opportunities | an opportunity has **one** owner |
| `User.opportunities` | `erp.Opportunity` | `one-to-many` | an opportunity has **one** user | a user has **many** opportunities |

The two ends of one relation state the same fact from each side, so one is the other read backwards, and installing
the module checks that they agree. (Chapter 13 adds bounds such as `1..20` in place of a word.) `link` and `unlink`
change a relation, and both ends move together:

```python
def reassign(tr):
    s = semantic(tr)
    s.unlink(licences, "owner", ann)
    s.link(licences, "owner", bob)

db.run(reassign)

tr = db.new_transaction()
s = semantic(tr)
print("owner:", s.get(licences).owner.login)
print("ann's:", [o.number for o in s.get(ann).opportunities], "| bob's:", [o.number for o in s.get(bob).opportunities])
print("navigate:", s.navigate(licences, "owner").login, type(s.navigate(bob, "opportunities")).__name__)
tr.abort()
```

Output:

```text
owner: bob
ann's: [] | bob's: [1]
navigate: bob Members
```

`navigate(entity, role)` is the same read by name: a version for a `one` end, `None` when nothing is linked,
and the members of a `many` end. The checks run at once:

```python
import re

def wrong(tr, action):
    try:
        action(semantic(tr))
    except ProtoValidationError as error:                     # hide the random part of cell names
        return re.sub(r"#[0-9a-f]{32}", "#...", str(error).split(": ", 1)[-1])

for label, action in (("a second owner", lambda s: s.link(licences, "owner", ann)),
                      ("a person as owner", lambda s: s.create("erp.Opportunity", number=2, title="x",
                                                               amount=Decimal(1), owner=pat, contact=pat))):
    tr = db.new_transaction()
    print(f"{label:18}", wrong(tr, action))
    tr.abort()
```

Output:

```text
a second owner     the end 'owner' of 'erp.Opportunity' is linked to 'erp.User#...'; unlink it first
a person as owner  the target 'erp.Person#...' is a 'erp.Person', not a 'erp.User' (or one of its subtypes)
```

## Relations that carry data

A user belongs to a group *in a role*. That relation has data of its own, so it is a **`Relationship`**: a
type whose `Role`s are its ends. Each end entity sees it through `RelationTo`:

```text
class Membership(Relationship):
    __type_name__ = "erp.Membership"
    user = Role("erp.User", inverse="memberships")
    group = Role("erp.Group", inverse="memberships")
    role = Field(Enum("member", "manager"), default="member")

class Group(DBObject):          # and User likewise
    memberships = RelationTo("erp.Membership", role="group")
```

`relate` creates one, linked at every end:

```python
def groups(tr):
    s = semantic(tr)
    sales = s.create("erp.Group", name="sales")
    s.relate("erp.Membership", user=ann, group=sales, role="manager")
    s.relate("erp.Membership", user=bob, group=sales)
    return sales

sales = db.run(groups)
tr = db.new_transaction()
s = semantic(tr)
print("sales:", sorted((m.user.login, m.role) for m in s.get(sales).memberships))   # a many end is a set
print("ann:", [(m.group.name, m.role) for m in s.get(ann).memberships])
tr.abort()
```

Output:

```text
sales: [('ann', 'manager'), ('bob', 'member')]
ann: [('sales', 'manager')]
```

A membership is one stored record, referenced from both ends; it is not an entity with a cell of its own. An
unordered `many` end is a set, so its iteration order is not defined; declare `ordered=True` on the role (as
the quotes below do) when the order is part of the meaning.

## Binding to a version

A quote is sent to a contact with the terms of that moment. If the contact's company changes later, an old
quote must still show the company it was sent to. The `recipient` role of `erp.Quote` is declared with
`binding="version"`: it stores the entity **and** the version it had when the quote was made. A role bound by
identity (the default) always reads the current version.

```python
db.run(lambda tr: semantic(tr).relate("erp.Quote", opportunity=licences, recipient=pat, amount=Decimal("12000")))
db.run(lambda tr: semantic(tr).update(pat, company="Initech"))       # the contact moves
db.run(lambda tr: semantic(tr).relate("erp.Quote", opportunity=licences, recipient=pat, amount=Decimal("11500")))

tr = db.new_transaction()
s = semantic(tr)
for quote in s.get(licences).quotes:                                  # ordered: the role says ordered=True
    print(quote.amount, "sent to", quote.recipient.name, "at", quote.recipient.company)
print("the contact now:", s.get(licences).contact.company)
tr.abort()
```

Output:

```text
12000 sent to Pat Doe at Globex
11500 sent to Pat Doe at Initech
the contact now: Initech
```

## Querying the model

`query` takes a query tree in the JSON form an agent or another language uses too: where to start (`from`, a
path of relations from a cell), a condition, a projection or an aggregate. Every answer carries the version it
read and the plan it ran:

```python
tr = db.new_transaction()
s = semantic(tr)
answer = s.query({"from": ["via", ["cell", sales.name], "memberships"],
                  "where": ["==", ["attr", "role"], ["const", "member"]],
                  "select": ["user.login", "role"]})
print(answer["rows"], "| version", answer["version"]["number"], "| plan", answer["explain"]["plan"]["plan"])
quotes = s.query({"from": ["via", ["cell", licences.name], "quotes"], "select": ["amount", "recipient.company"]})
print(quotes["rows"])
total = s.query({"from": ["via", ["cell", sales.name], "memberships", "user", "opportunities"],
                 "aggregate": ["sum", ["attr", "amount"]]})
print(total["rows"], [term["name"] for term in total["terms"]])
tr.abort()
```

Output:

```text
[{'user.login': 'bob', 'role': 'member'}] | version 8 | plan CollectionScan
[{'amount': Decimal('12000'), 'recipient.company': 'Globex'}, {'amount': Decimal('11500'), 'recipient.company': 'Initech'}]
[{'sum': Decimal('12000')}] ['memberships', 'user', 'opportunities', 'amount']
```

Values come back as Python values (the agent interface serialises them to JSON), and `terms` lists the catalog
elements the query used, so an answer can be checked against the catalog. These three start from a cell: a query
walks relations from an entity, and the collection at a `many` end is where it filters (its plan above is a scan of
the group's two memberships). A question about *every* entity of a type starts from the type instead,
`["extent", "erp.Opportunity"]`:

```python
tr = db.new_transaction()
print(semantic(tr).query({"from": ["extent", "erp.Opportunity"], "aggregate": ["count"]})["rows"])
tr.abort()
```

Output:

```text
[{'count': 1}]
```

Every part of a tree (the origins, the operators, grouping and ordering, versions, what a missing value does) is in
the [query reference](02a-query-reference.md), each with an example; read it after this chapter. Inside Python code,
the LINQ front end of the [queries tutorial](../queries/README.md) works on the same records.

### An edge case: a step the model does not have

A query is checked against the model before anything is read: every step of its `from` path must be a relation
(or attribute) the type declares, and so must every attribute a condition, a projection or an aggregate reads.
The edge case is a name that *sounds* right. `deals` is a synonym of the type `erp.Opportunity`, an easy word
for a person or an agent to reach for, but the user's relation is `opportunities`:

```python
from proto_db.agent import operations

tr = db.new_transaction()
s = semantic(tr)
for tree in ({"from": ["via", ["cell", ann.name], "opportunities"], "aggregate": ["sum", ["attr", "revenue"]]},
             {"from": ["via", ["cell", ann.name], "deals"], "aggregate": ["count"]}):
    try:
        s.query(tree)
    except ProtoValidationError as error:
        print("query refused:      ", error)
tr.abort()
try:
    operations.check_query(db, {"from": ["via", ["cell", ann.name], "deals"], "aggregate": ["count"]})
except ProtoValidationError as error:
    print("check_query refused:", error)
```

Output:

```text
query refused:       the query's aggregate: the type 'erp.Opportunity' declares no attribute or role 'revenue'
query refused:       the query's 'from': the type 'erp.User' declares no attribute or role 'deals'
check_query refused: the query's 'from': the type 'erp.User' declares no attribute or role 'deals'
```

<!-- glossary-ok: hint -->
Why refuse instead of answering 0? Because a relation that does not exist has no members to count, and
`[{'count': 0}]` would be a wrong answer delivered with confidence: "Ann owns no deals". The model is the source of
truth for what *can* be asked as much as for what is stored, so a question it cannot answer is refused, naming
the type and the name it does not declare, the same way for a program (`query`), for an agent (the agent
interface's `query`) and for a check made before asking (`check_query` of chapter 8). The refusal is the repair
hint: ask `describe` (or the verbalization, below) which relations `erp.User` has, and the answer is
`opportunities`.

## Ask the model: what can this entity be connected to?

A developer new to the ERP must write a screen that shows a quote. What is a quote connected to, how many of
each, and does it show the contact as they are now or as they were? The answers are declarations, and the model
gives them in sentences and in data:

```python
tr = db.new_transaction()
s = semantic(tr)
for sentence in s.verbalization("erp.Quote"):
    print(sentence)
for role in s.describe("erp.Quote")["roles"]:
    print(f"  {role['name']:11} -> {role['target']:15} {role['cardinality']:4} binding: {role.get('binding', 'identity')}")
tr.abort()
```

Output:

```text
Each Quote has exactly one opportunity: an Opportunity.
Each Quote has exactly one recipient: a Person.
Rule amount.required (structural): Every erp.Quote has a value for amount.
  opportunity -> erp.Opportunity one  binding: identity
  recipient   -> erp.Person      one  binding: version
```

Everything the screen needs is there: a quote has one opportunity and one recipient, and the recipient is bound
to the version it had when the quote was made, so the screen shows the company the quote was sent to, not the
contact's company today. No one had to read `erp_model.py`.

> **The copy that drifts.** The tempting shortcut is a second copy of a relation where it is convenient to
> read: a list of deal numbers on the user's record, kept by the code that assigns deals. Every reassignment must
> then update two places, and the one a script forgets is the one a report reads. The model refuses the copy at
> the door, because a user has no such field; the relation's inverse is the list, and `link` and `unlink`
> already move both ends in one transaction:

```python
def keep_a_copy(tr):
    semantic(tr).update(ann, deal_numbers=[1])

try:
    db.run(keep_a_copy)
except ProtoValidationError as error:
    print("refused:", str(error).split(": ", 1)[1])
```

Output:

```text
refused: 'erp.User' has no attribute or role 'deal_numbers'
```

Declaring `deal_numbers` would be possible, and it would be declaring a second relation with nothing to keep it
consistent with the first. The model already holds the answer as the user's `opportunities`, maintained with the
owner on every link and unlink.

## What this does not do

- **No entity is deleted.** The session creates, updates, links and unlinks; it has no call that removes an entity.
  A role's `on_delete` is catalogued and nothing acts on it: entity deletion is out of scope of the
  [semantic model design](../../superpowers/specs/2026-11-15-semantic-model-mvp-design.md), section 14. What ends
  is a link (`unlink`) or a state the model declares (a deal that is `lost`). `describe` lists `on_delete` with no
  flag that says nothing acts on it. Nothing is erased from the past either: every version keeps what it held, so
  data that must be erased on request needs another mechanism (chapter 1a says which).
- **Two relations that state the same fact are not kept in step.** The two ends of one relation always agree. A
  quote's `recipient` and its opportunity's `contact` are two relations: nothing checks that a quote goes to the
  deal's contact, and nothing would. A rule that reads through a relation into another entity is refused at install
  (chapter 4), so the model cannot state this one as a check. Where the two are one fact, declare one relation and
  read the other end through it.
- **A relation that carries data has no identity here.** A membership is one stored record referenced from both
  ends, not an entity with a cell, so nothing can point at it. Chapter 13a declares a relationship that has an
  identity of its own.
- **A role bound to a version keeps that version, mistakes included.** The quote shows the company as it was
  stored when the quote was made. If that company was typed wrong and corrected later, the old quote still shows
  the wrong one: the binding keeps what was stored, not what was true. A role bound by identity reads the
  corrected record instead, and chapter 13a adds a role that follows the record in force at a date.
- **An unordered `many` end has no order.** Sort what you read from it before you compare it, or declare
  `ordered=True` when the order is part of the meaning.

## Exercises

**1.** With one query tree, list the company of the contact of every opportunity owned by a member of the sales
group.

<details>
<summary>Solution</summary>

The path walks the relations the model declares, from the group to its memberships, their users, and the users'
opportunities; the projection follows the contact relation to its company:

```python
tr = db.new_transaction()
answer = semantic(tr).query({"from": ["via", ["cell", sales.name], "memberships", "user", "opportunities"],
                             "select": ["number", "contact.company"]})
print(answer["rows"])
tr.abort()
```

Output:

```text
[{'number': 1, 'contact.company': 'Initech'}]
```

Pat moved to Initech, and the opportunity's `contact` is bound by identity, so the answer is today's company.

</details>

**2.** Give deal 1 back to Ann, and show that both ends moved.

<details>
<summary>Solution</summary>

`owner` is a role, so it changes with `unlink` and `link`, in one transaction:

```python
def give_back(tr):
    s = semantic(tr)
    s.unlink(licences, "owner", bob)
    s.link(licences, "owner", ann)

db.run(give_back)
tr = db.new_transaction()
s = semantic(tr)
print("owner:", s.get(licences).owner.login, "| ann's:", [o.number for o in s.get(ann).opportunities],
      "| bob's:", [o.number for o in s.get(bob).opportunities])
tr.abort()
```

Output:

```text
owner: ann | ann's: [1] | bob's: []
```

</details>

**3.** Pat moves again, to Umbrella. What does each quote show now, and what does the opportunity's contact show?
Predict it from the model before running it.

<details>
<summary>Solution</summary>

The model says the quote's `recipient` is bound by version and the opportunity's `contact` by identity, so the
quotes keep the companies they were sent to and the contact shows the new one:

```python
db.run(lambda tr: semantic(tr).update(pat, company="Umbrella"))
tr = db.new_transaction()
s = semantic(tr)
print([quote.recipient.company for quote in s.get(licences).quotes], "| contact now:", s.get(licences).contact.company)
tr.abort()
space.close()
```

Output:

```text
['Globex', 'Initech'] | contact now: Umbrella
```

</details>

Next: [2a. Query reference](02a-query-reference.md), then [3. Computed attributes and
aggregates](03-computed-and-aggregates.md)
