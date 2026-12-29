# 3. Modelling

[Tutorial](README.md) · [Glossary](glossary.md) · previous: [2. Objects and immutable collections](02-values-and-collections.md) · next: [chapter 4](04-indexes-and-queries.md)

Chapters 1 and 2 stored records and collections. The ERP now needs a shape: users who own opportunities,
groups of users, contacts at customers. This chapter answers the first question of any model: **when a thing
changes, what should the records that mention it see?** It builds the ERP twice: first with plain records and
collections, the model the rest of the complete tutorial uses; then with a model the database itself describes,
which the [semantic model tutorial](semantic-model/README.md) takes much further.

## The problem

The import that created the ERP's opportunities wrote, in each one, the name of its owner: `owner="Ann Lee"`.
A week later Ann's name is corrected to "Ann Lee-Smith". The users' list now says one thing, and the 334
opportunities she owns say another. Every program that shows an owner's name must now know which of the two
copies to believe, and someone has to find and rewrite every opportunity that copied the old name. The truth
is in two places, and they disagree.

The opposite mistake is as easy. Ann moves opportunity 1 from "lead" to "qualified", and Bob later lowers its
amount. Each change replaced the opportunity in the collection. The database's history keeps the old versions
(chapter 1), but the opportunity itself cannot say what its stage was before, or who changed it: to answer,
a program has to read whole earlier versions of the database, one by one, and compare them.

**The idea, in plain words.** For each kind of thing in the domain, decide what the records that mention it
should see when it changes. Some things have an identity that outlives their facts: a user is still the same
user after a correction of her name, and every opportunity she owns should show the corrected name. Such a
thing lives in one named place whose content a commit replaces; other records hold a small reference to that
place, and the reference always reads what the place holds now. Other things are facts at a moment: an
opportunity's stage on Tuesday, a quote as it was sent. A change of such a thing writes a new record that
points at the one it replaced, and the old one stays as it was, so the chain of records is the thing's own
history.

**Its name.** A thing with an identity that outlives its facts is an [**entity**](glossary.md). The one place
that holds its current state is a [**mutable cell**](glossary.md) (or just a **cell**), and what other records
hold is the cell's [**handle**](glossary.md). The records of a fact at a moment, each pointing at the one it
replaced, form a [**version chain**](glossary.md).

**If you know SQL or an ORM.** A handle plays the part of a foreign key: a deal holds a small reference to its
owner, not a copy of her, and reading the owner's name is the join. The likeness stops in two places. The plain
model checks nothing about a handle: it may name a cell that does not exist, and no constraint refuses it (the
semantic model, later in this chapter, checks some of this: it refuses an opportunity created without its
contact). And there is no join to write: the handle is
read in the program, `deal.owner.get(tr)`. A version chain plays the part of a history table, except that the
old rows are the records themselves, not copies written by a trigger.

## Examples

### 1. Simple: a user who is an entity, a deal that is a value

For each thing in the domain, decide what other records should see when it changes:

* An **opportunity** is a **value**. Each change (a new stage, a new amount) makes a new version that points
  at the one it replaced (`previous`) and says who made it (`changed_by`). Old versions stay as they were, so
  the chain is the opportunity's history.
* A **user** is an **entity**. When a name is corrected, every opportunity the user owns should show the
  corrected name. A `MutableObject` is a named cell whose value changes by commit; records hold a small
  handle to it, and the handle always reads the current value.
* A **person** (a contact) is a plain record in a `Dictionary`, and a **group** is a `Set` of logins in a
  `Dictionary` keyed by group name.

The calls are few. `tr.new_mutable(name, value)` creates the cell `name` holding `value` and returns its
handle; `tr.get_mutable(name)` reads what the cell holds in this transaction, and `tr.set_mutable(name, value)`
replaces it. A handle read from a record answers the same with `handle.get(tr)`.

A cell is close to a root of chapter 1: both are named places in a database whose value a commit replaces. They
differ in four ways. A record holds a handle to a cell, never a reference to a root: a root's value stored in a
record is that version of the value, and does not follow later commits of the root. Cells and roots are listed
apart (`tr.mutable_names()` and `tr.root_names()`): a cell and a root of the same name are unrelated. A root is
read with `tr.get_root_object(name)`; a cell with `tr.get_mutable(name)`, or through any handle to it. And when
two transactions change the same collection at once, a root's collection may take both changes if they touch
different keys (chapter 5 shows the rule), while a cell's value is never combined: the second commit that
changed it is refused, whatever it changed inside.

A cell's name is unique in its database (each database has its own cells). `new_mutable` refuses a name that
already exists, and two transactions that create the same name at the same time [conflict](glossary.md): the
first commit wins and the second is refused. Creating the cell `user:dee` is therefore a check and an add in
one step, and two programs cannot both create the same user:

```python
from proto_db import MemoryStorage, ObjectSpace, ProtoConflictError

trial = ObjectSpace(MemoryStorage()).new_database("trial")
first, second = trial.new_transaction(), trial.new_transaction()
first.new_mutable("user:dee", first.new_object(login="dee", name="Dee One"))
second.new_mutable("user:dee", second.new_object(login="dee", name="Dee Two"))
first.commit()
try:
    second.commit()
except ProtoConflictError as error:
    print("second creation refused:", error)
print(trial.new_transaction().get_mutable("user:dee").name)
```

Output:

```text
second creation refused: Mutable 'user:dee' of database 'trial' was changed by a concurrent commit (unit CELL)
Dee One
```

```python
from proto_db import MemoryStorage, MutableObject, ObjectSpace

space = ObjectSpace(MemoryStorage())
db = space.new_database("erp")

with db.new_transaction() as tr:
    ann = tr.new_mutable("user:ann", tr.new_object(login="ann", name="Ann Lee"))
    bob = tr.new_mutable("user:bob", tr.new_object(login="bob", name="Bob Ruiz"))
    tr.set_root_object("groups", tr.new_dictionary().set_at("sales", tr.new_set().add("ann").add("bob")))
    tr.set_root_object("persons", tr.new_dictionary().set_at(7, tr.new_object(name="Pat Doe", company="Globex")))
    deal = tr.new_object(number=1, title="ERP licences", stage="lead", amount=12_000,
                         owner=ann,                      # an entity: the handle of the cell
                         contact=7,                      # a person, by key
                         changed_by="import", previous=None)
    tr.set_root_object("opportunities", tr.new_dictionary().set_at(1, deal))

def move(number, stage, who, **changes):
    """The next version of an opportunity: a new record that remembers the one it replaces."""
    def work(tr):
        deals = tr.get_root_object("opportunities")
        current = deals.get_at(number)
        revised = current.with_(previous=current, stage=stage, changed_by=who, **changes)
        tr.set_root_object("opportunities", deals.set_at(number, revised))
    db.run(work)

move(1, "qualified", "ann")
move(1, "proposal", "bob", amount=11_500)
with db.new_transaction() as tr:                         # a correction of the user, committed once
    tr.set_mutable("user:ann", tr.get_mutable("user:ann").with_(name="Ann Lee-Smith"))

tr = db.new_transaction()
deal = tr.get_root_object("opportunities").get_at(1)
print("owner now:", deal.owner.get(tr).name)
history = []
while deal is not None:
    history.append((deal.stage, deal.amount, deal.changed_by))
    deal = deal.previous
print("history:", list(reversed(history)))
tr.abort()
```

Output:

```text
owner now: Ann Lee-Smith
history: [('lead', 12000, 'import'), ('qualified', 12000, 'ann'), ('proposal', 11500, 'bob')]
```

The opportunity reads the owner's current name through the handle, and its own past through `previous`. The
collection holds only the current version of each opportunity, so a query for "proposals" never meets a
superseded version, and needs no "is current" condition. The relational equivalent, a table of versions with
a validity column, is contrasted in [modelling data](../source/tutorials/modelling-data.rst).

The choice is per kind of thing, not per database. A value is right for a fact at a moment (a quote, an
invoice line); an entity is right when others must see the current state.

### 2. Realistic: the model the other chapters use

`examples/tutorial/erp_app.py` packages this model at the size the later chapters need: three users, three
groups, 200 persons and 1,000 opportunities, with the data of the [ERP topic tutorial](../source/tutorials/erp.rst).
The other chapters start from its `seed(db)`, which builds the whole model in the empty database `db`, in one
commit. Its data follows simple rules, so every figure can be worked out by hand. `erp_app.STAGES` lists the five
stages; opportunity `n` is imported at stage `STAGES[n % 3]`, so the seed holds only leads, qualified
opportunities and proposals, none won or lost. Its owner is `erp_app.LOGINS[n % 3]` (Ann, Bob and Cy in turn), its
amount is `1000 + (n * 37) % 9000`, and its contact is person `n % 200`. By default the seed also builds four ways
of finding records without reading them all, the subject of chapter 4: opportunities by stage, by amount and by
owner, and persons by company. `seed(db, indexes=False)` leaves them out. `erp_app.pipeline` counts the
opportunities and adds up their amounts per stage:

```python
import erp_app

shop = space.new_database("shop")
erp_app.seed(shop)
tr = shop.new_transaction()
print(erp_app.STAGES)
deals = tr.get_root_object("opportunities")
print([(n, deals.get_at(n).stage, deals.get_at(n).owner.get(tr).login, deals.get_at(n).amount) for n in range(4)])
print(erp_app.pipeline(tr.get_root_object("opportunities")))
print(sorted(tr.get_root_object("groups").get_at("sales")), tr.get_mutable("user:bob").name)
tr.abort()
```

Output:

```text
('lead', 'qualified', 'proposal', 'won', 'lost')
[(0, 'lead', 'ann', 1000), (1, 'qualified', 'bob', 1037), (2, 'proposal', 'cy', 1074), (3, 'lead', 'ann', 1111)]
[('lead', 334, 1808821), ('proposal', 333, 1795500), ('qualified', 333, 1783179)]
['ann', 'bob'] Bob Ruiz
```

Every user owns a third of the opportunities. One correction of Bob's cell is one write, and all 333 of his
opportunities see it, because each holds the handle, not the name. `erp_app.user(login)` builds the handle of
a user's cell from the cell's name, without reading it:

```python
with shop.new_transaction() as tr:
    tr.set_mutable("user:bob", tr.get_mutable("user:bob").with_(name="Robert Ruiz"))

tr = shop.new_transaction()
deals = tr.get_root_object("opportunities")
bobs = [deal for deal in deals.values() if deal.owner == erp_app.user("bob")]
print(len(bobs), "opportunities of Bob; their owner's name:", {deal.owner.get(tr).name for deal in bobs})
tr.abort()
```

Output:

```text
333 opportunities of Bob; their owner's name: {'Robert Ruiz'}
```

Two handles are equal when they name the same cell, so `deal.owner == erp_app.user("bob")` asks "is Bob the
owner?" whatever Bob's record holds today.

### 3. At an edge: the history remembers the deal, not its owner

A version chain keeps each version of the opportunity as it was. A handle inside an old version is still a
handle: it reads the cell **now**. So the history of opportunity 1 says that it was a lead imported by
"import", and that its owner is Ann Lee-Smith, even in the version written before the correction:

```python
tr = db.new_transaction()
first = tr.get_root_object("opportunities").get_at(1).previous.previous
print(first.stage, first.changed_by, "| owner read through the old version:", first.owner.get(tr).name)
tr.abort()
```

Output:

```text
lead import | owner read through the old version: Ann Lee-Smith
```

That is the right answer for "who owns it", and the wrong one for "to whom was the quote addressed". When a
fact of a moment must keep the facts of another thing as they were then, store them in the fact, deliberately:
a quote that records `recipient_name="Pat Doe"` is a value, and is meant never to follow later corrections.
The rule underneath: a record stored inside a record stores the value of that version, fixed, as `previous`
stores the version it replaced; only a handle follows later changes, because it holds a name, not a value.
The semantic model below has a declared form of the same choice: its `Quote` binds its recipient to the
person's version of that moment (`binding="version"` in `erp_model.py`). In plain words, the quote records the
person's record as it was when the quote was created, and reading the quote's recipient later returns that
record, not the person's current one. Without it a role holds the person's handle and reads the current record
(the default, `binding="identity"`). What the database cannot decide for
you is which of the two a copy is meant to be. The section "The copy that drifts" shows the copy that was
meant to follow, and did not.

## The semantic model: a database that describes itself

In the plain model, what an opportunity *is* lives in your code: the database stores records with an
attribute `owner`, and nothing in it says that `owner` is a user, that a user has opportunities, or that the
stage is one of five words. A second program, a report tool or an assistant that reads the database has only
the attribute names to guess from.

**The idea, in plain words.** Write the description down once, in the database: what each kind of thing
means, which facts it has, which links it has to other kinds and how to read each link from the other side,
which figures are worked out from other facts, and which totals the database keeps up to date. A program that
reads the database then reads the description too, and a link stated once cannot disagree with itself.

**Its name.** That description is the [**semantic model**](glossary.md). It is declared in a
[**registry module**](glossary.md), a Python module installed into the database, and installing the module
writes the description, the [**catalog**](glossary.md), into the database. The module
`examples/tutorial/erp_model.py` declares the same ERP. An excerpt:

```text
class Opportunity(DBObject):
    __type_name__ = "erp.Opportunity"
    __meaning__ = "A possible sale to a customer, owned by a user, moving through stages"
    number = Field(int, required=True, label="Number")
    title = Field(str, required=True, label="Title")
    stage = Field(Enum("lead", "qualified", "proposal", "won", "lost", name="erp.Stage", enforced=True, ...),
                  default="lead", label="Stage")
    amount = Field(Decimal, required=True, unit="currency:company", meaning="The amount of the sale if it is won")
    probability = Field(Decimal, default=Decimal("0.1"), meaning="The chance of winning, from 0 to 1")
    expected = Computed("amount * probability", unit="currency:company", ...)
    owner = Relation("erp.User", cardinality="many-to-one", inverse="opportunities")
    contact = Relation("erp.Person", cardinality="many-to-one", inverse="opportunities")
    quotes = RelationTo("erp.Quote", role="opportunity", ordered=True)
    __constraints__ = [Invariant("probability >= 0 and probability <= 1", name="probability_range", ...)]

class User(DBObject):
    __type_name__ = "erp.User"
    login = Field(str, required=True, label="Login")
    name = Field(str, required=True, label="Name", sensitivity="personal")
    memberships = RelationTo("erp.Membership", role="user")
    opportunities = Relation("erp.Opportunity", cardinality="one-to-many", inverse="owner")
    pipeline = Aggregate(over="opportunities", where="stage != 'lost'", sum="amount", maintained=True)

class Membership(Relationship):                   # a relation that carries data: a user in a group, in a role
    __type_name__ = "erp.Membership"
    user = Role("erp.User", inverse="memberships")
    group = Role("erp.Group", inverse="memberships")
    role = Field(Enum("member", "manager"), default="member")

class Quote(Relationship):                        # an offer sent to a contact, for an opportunity
    __type_name__ = "erp.Quote"
    opportunity = Role("erp.Opportunity", inverse="quotes", ordered=True)
    recipient = Role("erp.Person", inverse="quotes", binding="version")
    amount = Field(Decimal, required=True, unit="currency:company")
```

Four kinds of declaration carry the model:

* a **`Field`** is stored data, with its type, whether it is required, a default and its meaning;
* a **`Relation`** links two entities and names its **inverse**, so it is navigable from both sides: an
  opportunity has an `owner`, and the user has `opportunities`. This is a [**relation**](glossary.md), and
  the other end is its [**inverse**](glossary.md);
* a **`Relationship`** is a relation that carries data. Each `Role` is one of its ends, and `RelationTo` is the
  end seen from the other entity: a `Membership` relates a user and a group, *in a role*, and an opportunity's
  `quotes` is the end, seen from the opportunity, of the `Quote` relationship. This is a
  [**relationship**](glossary.md);
* a **`Computed`** attribute is an expression over the entity's own data (`amount * probability`), and an
  **`Aggregate`** sums or counts over a relation; a *maintained* aggregate is stored and updated by every
  change of the relation, in the same transaction. These are a [**computed attribute**](glossary.md) and a
  [**maintained aggregate**](glossary.md).

In the semantic model every entity, an opportunity included, lives in a cell of its own, and a relation
holds handles: the model itself takes the entity side of the choice above. The model names the cells it
creates: the type name, `#` and a random identifier (`erp.User#` followed by 32 hexadecimal digits), so two
creations never pick the same name.

The semantic session, `semantic(tr)`, creates and reads entities through the catalog. `tr.install_module`
installs a registry module by its import name. `s.create(type, **fields)` creates an entity and returns the
handle of its cell; `s.relate(type, **roles)` creates one link of a relationship (one membership), a record of
its own that names the entities it relates and needs no cell, because a link is never changed in place;
`s.get(handle)` reads an entity, whose attributes, relations and figures read as Python attributes. What
`s.get` returns, like what a relation such as `user.opportunities` yields, is a version: the entity's record as
this transaction reads it. A version's `.entity` is the handle of the cell it belongs to, the value to give
where the session expects an entity (`owner=ann`, `contact=pat`):

```python
from decimal import Decimal

from proto_db.semantic import semantic

model = space.new_database("model")
model.run(lambda tr: tr.install_module("erp_model"))

def load(tr):
    s = semantic(tr)
    sales = s.create("erp.Group", name="sales")
    ann = s.create("erp.User", login="ann", name="Ann Lee")
    s.relate("erp.Membership", user=ann, group=sales, role="manager")
    pat = s.create("erp.Person", name="Pat Doe", company="Globex")
    for number, amount, stage in ((1, "12000", "proposal"), (2, "3000", "lead"), (3, "8000", "lost")):
        s.create("erp.Opportunity", number=number, title=f"deal {number}", amount=Decimal(amount),
                 stage=stage, probability=Decimal("0.5"), owner=ann, contact=pat)
    return ann

ann = model.run(load)                                 # the handle of Ann's cell

tr = model.new_transaction()
s = semantic(tr)
user = s.get(ann)
print(user.name, "| groups:", [(m.group.name, m.role) for m in user.memberships])
print("pipeline:", user.pipeline, "| expected:", sorted(o.expected for o in user.opportunities))
print("owner of each:", sorted((o.number, o.owner.login) for o in user.opportunities))
print(s.describe("erp.Opportunity")["meaning"])
tr.abort()
```

Output:

```text
Ann Lee | groups: [('sales', 'manager')]
pipeline: 15000 | expected: [Decimal('1500.0'), Decimal('4000.0'), Decimal('6000.0')]
owner of each: [(1, 'ann'), (2, 'ann'), (3, 'ann')]
A possible sale to a customer, owned by a user, moving through stages
```

`pipeline` is 12,000 + 3,000: the lost opportunity is excluded by the aggregate's `where`. Each `expected` is
the amount times 0.5: 6,000, 1,500 and 4,000. Nobody created Ann's list of opportunities: each opportunity
was created with `owner=ann`, and `user.opportunities` reads the same links from Ann's end. The catalog is
data in the database: another process, a tool or an assistant can ask what an opportunity is, what `expected`
means and which module defined it, without the Python code.

### What the semantic model checks, and what it only describes

The model refuses some writes and only describes other facts. `erp_model.py` declares that a probability is
between 0 and 1, that `amount` is required, and that the stage is one of five words. The first is an `Invariant`:
a rule, written as an expression over the entity's attributes, that every stored version must satisfy. All three
are checked at the write: the stage's list is declared `enforced=True`. A list declared without it would only be
described, and a misspelt stage would be stored. The block takes Pat's handle from the `contact` of one of Ann's
opportunities (`.entity`, above):

```python
from proto_db import ProtoValidationError

tr = model.new_transaction()
pat = next(iter(semantic(tr).get(ann).opportunities)).contact.entity   # the handle of Pat's cell
tr.abort()

def attempt(**fields):
    def work(tr):
        semantic(tr).create("erp.Opportunity", number=9, title="deal 9", owner=ann, contact=pat, **fields)
    try:
        model.run(work)
        return "accepted"
    except ProtoValidationError as error:
        return f"refused: {error}"

print("probability 1.5:", attempt(amount=Decimal("100"), probability=Decimal("1.5")))
print("no amount:      ", attempt())
print("stage 'lsot':   ", attempt(amount=Decimal("100"), stage="lsot"))
print("stage 'qualified':", attempt(amount=Decimal("100"), stage="qualified"))
```

Output:

```text
probability 1.5: refused: The probability 1.5 is not between 0 and 1
no amount:       refused: create('erp.Opportunity'): 'erp.Opportunity' has the required fields ['amount'] with no value; required fields are given at creation
stage 'lsot':    refused: create('erp.Opportunity'): 'lsot' is not a value of the enforced enumeration 'erp.Stage' of erp.Opportunity.stage: ['lead', 'qualified', 'proposal', 'won', 'lost']
stage 'qualified': accepted
```

The misspelt stage was refused, and the rule that refused it is named: had it been stored, Ann's pipeline would
count it, because `'lsot'` is not `'lost'`. The same deal with a stage from the list is stored, and the pipeline
counts it. The catalog says which of its rules are enforced: the next section asks it.

## Ask the database

The catalog answers, from the database alone, what a kind of thing is. `s.describe(type)` returns the composed
description of one type as plain data: its meaning, its attributes (fields, computed attributes, relations), its
rules and which module declared each; `s.catalog()` returns the whole description, with the modules installed.
Each rule states its level. A **structural** rule is enforced: a write through the semantic session that would
break it is refused. A raw write of the stored record (`tr.set_mutable`) is not checked ([semantic chapter
4](semantic-model/04-validation-and-intents.md#what-is-not-checked)). The invariant on the probability and each
`required` field are structural. The other levels (`described`, the default, then `warned` and `audited`) never
refuse a write: they describe the rule, or report its violations. The semantic model tutorial covers them:

```python
tr = model.new_transaction()
s = semantic(tr)
described = s.describe("erp.Opportunity")
print(described["kind"], "|", described["meaning"])
for attribute in described["attributes"]:
    if attribute.get("kind") == "computed":
        print(f"  {attribute['name']:12} computed: {attribute['expression']['ast']}")
    elif "target" in attribute:
        print(f"  {attribute['name']:12} relation to {attribute['target']}, {attribute['cardinality']}, "
              f"read back as {attribute['inverse']!r}")
    else:
        print(f"  {attribute['name']:12} {attribute['value_type']}"
              + (f", values {attribute['values']}, enforced: {attribute['values_enforced']}"
                 if "values" in attribute else ""))
print("rules:", [(rule["name"], rule["level"]) for rule in described["constraints"]])
catalog = s.catalog()
print("modules:", catalog["module_set"], "| types:", sorted(catalog["entities"]))
print("Ann's pipeline counts deal 9:", s.get(ann).pipeline)
tr.abort()
```

Output:

```text
entity | A possible sale to a customer, owned by a user, moving through stages
  number       int
  title        str
  stage        str, values ['lead', 'qualified', 'proposal', 'won', 'lost'], enforced: True
  amount       decimal
  probability  decimal
  expected     computed: ['*', ['attr', 'amount'], ['attr', 'probability']]
  owner        relation to erp.User, one, read back as 'opportunities'
  contact      relation to erp.Person, one, read back as 'opportunities'
  quotes       relation to erp.Quote, many, read back as 'opportunity'
rules: [('probability_range', 'structural'), ('number.required', 'structural'), ('title.required', 'structural'), ('amount.required', 'structural')]
modules: ['base', 'erp_model'] | types: ['erp.Group', 'erp.Membership', 'erp.Opportunity', 'erp.Person', 'erp.Quote', 'erp.User']
Ann's pipeline counts deal 9: 15100
```

The description states what the model enforces: `enforced: True` on the stage's values (the list is its own
rule, kept with the field rather than among the type's rules), and the level of each rule. The expression of `expected` is stored as data, a small tree, so a program that never imported
`erp_model` can still say what `expected` is. The modules are `base`, which `install_module` adds first to
every database that installs a module, and `erp_model`.

## Which to use

The plain model is the whole database: records, collections and cells, queried by chaining calls,
`from_collection(deals).where(...)` (chapter 4). The semantic model is built on it, and adds a
self-description, relations maintained on both sides, computed attributes, aggregates and checked rules. Use
the semantic model when the meaning of the data matters to more than one program; use plain records when the
code is the only reader. Both commit through the same transactions and the same rules for concurrent writers
(chapter 5).

## The copy that drifts

The tempting shortcut is to copy the owner's name into each opportunity, so that a list of opportunities can
show the name without reading a cell per row. It works on the day it is written. Then Bob's name is corrected:

```python
copies = space.new_database("copies")
erp_app.seed(copies)

with copies.new_transaction() as tr:                     # the shortcut: each deal gets a copy of its owner's name
    deals = tr.get_root_object("opportunities")
    for number, deal in list(deals.items()):
        deals = deals.set_at(number, deal.with_(owner_name=deal.owner.get(tr).name))
    tr.set_root_object("opportunities", deals)

with copies.new_transaction() as tr:                     # the correction, written where it belongs
    tr.set_mutable("user:bob", tr.get_mutable("user:bob").with_(name="Robert Ruiz"))

tr = copies.new_transaction()
bobs = [deal for deal in tr.get_root_object("opportunities").values() if deal.owner == erp_app.user("bob")]
print("the copies say:", sorted({deal.owner_name for deal in bobs}), "in", len(bobs), "deals")
print("the cell says: ", sorted({deal.owner.get(tr).name for deal in bobs}))
tr.abort()
```

Output:

```text
the copies say: ['Bob Ruiz'] in 333 deals
the cell says:  ['Robert Ruiz']
```

The commit that corrected Bob's cell was right, and it was accepted: nothing in the database knows that
`owner_name` is a copy of the cell's `name`, so nothing could refuse the correction or carry it to the copies.
The 333 stale names are found later, by someone else, as a wrong report. Keeping the copy right needs every
writer of a user, in every program, forever, to rewrite every opportunity of that user.

What `proto_db` offers instead is the handle: the name is kept once, in the cell, and every opportunity reads
it through `deal.owner`. The semantic model does the same for both ends of a link: handing opportunity 1
from Ann to Bob changes one link, and Ann's opportunities, Bob's opportunities and both pipelines follow
(the second exercise below runs it). A copy is right only when it is meant to stay as it was, as the quote of
"At an edge" is.

## Exercises

**1.** In `shop`, move opportunity 4 to "proposal" (by Ann), then to "won" (by Cy), with
`erp_app.advance(db, number, stage, who)`. Print its version chain, oldest first, as `(stage, changed_by)`.

Solution.

```python
erp_app.advance(shop, 4, "proposal", "ann")
erp_app.advance(shop, 4, "won", "cy")

def chain(deal):
    """The versions of one opportunity, oldest first."""
    versions = []
    while deal is not None:
        versions.append((deal.stage, deal.changed_by))
        deal = deal.previous
    return list(reversed(versions))

tr = shop.new_transaction()
print(chain(tr.get_root_object("opportunities").get_at(4)))
tr.abort()
```

Output:

```text
[('qualified', 'import'), ('proposal', 'ann'), ('won', 'cy')]
```

Opportunity 4 was imported at stage `STAGES[4 % 3]`, "qualified". `advance` is the `move` of the first example,
packaged in `erp_app.py`.

**2.** In `model`, create Bob, then hand opportunity 1 from Ann to Bob. A relation's end that holds one entity
is changed with `s.unlink(source, role, old)` and `s.link(source, role, new)`. Before you run it, say what
each user's opportunities and pipeline will be.

Solution.

```python
def hand_over(tr):
    s = semantic(tr)
    bob = s.create("erp.User", login="bob", name="Bob Ruiz")
    deal = next(o for o in s.get(ann).opportunities if o.number == 1).entity
    s.unlink(deal, "owner", ann)
    s.link(deal, "owner", bob)
    return bob

bob = model.run(hand_over)
tr = model.new_transaction()
s = semantic(tr)
for handle in (ann, bob):
    user = s.get(handle)
    print(user.login, sorted(o.number for o in user.opportunities), "pipeline", user.pipeline)
tr.abort()
```

Output:

```text
ann [2, 3, 9] pipeline 3100
bob [1] pipeline 12000
```

One link changed, and both ends read it: Ann keeps opportunities 2, 3 (lost) and 9 (qualified), and her
pipeline drops by 12,000 to 3,000 + 100; Bob's is the 12,000 of opportunity 1. Both maintained aggregates moved
in the same transaction as the link. `.entity` turns the version of opportunity 1 back into its handle, which
`unlink` and `link` expect.

**3.** Ask the catalog, not the module: for each type of the ERP, print its meaning.

Solution.

```python
tr = model.new_transaction()
s = semantic(tr)
for type_name in sorted(s.catalog()["entities"]):
    print(f"{type_name:16} {s.describe(type_name)['meaning']}")
tr.abort()
space.close()
```

Output:

```text
erp.Group        A group of users that share permissions
erp.Membership   A user belongs to a group, in a role
erp.Opportunity  A possible sale to a customer, owned by a user, moving through stages
erp.Person       A contact at a customer company
erp.Quote        An offer sent to a contact for an opportunity, with the terms of that moment
erp.User         A person who signs in to the ERP and owns opportunities
```

## What this does not do

* **A record is one unit.** A new version of an opportunity replaces the whole record. Two people who change
  different attributes of the same opportunity at the same time write two versions of one record, and one of
  them is refused and redone; nothing merges a stage from one with an amount from the other. Chapter 5 shows
  exactly what a commit checks.
* **The plain model checks nothing about meaning.** A handle may name a cell that does not exist
  (`MutableObject("user:zed")` is accepted, and reads as `None`), `owner` may hold a string in one record and a
  handle in the next, and a stage may be misspelt. The plain model's rules are the ones of chapter 2: what a
  record may hold, not what it means.
* **A version chain is kept by your code.** The database does not know that `previous` is a chain: a writer
  that forgets `previous=current` cuts the history of that opportunity, and nothing refuses it. Every version a
  chain reaches stays stored as long as the current one points at it.
* **The semantic model checks only what it says it checks.** Its rules state their level, and some are only
  described (a list of values declared without `enforced=True`, as a membership's `role` is). The [semantic model
  tutorial](semantic-model/README.md) explains every declaration, the levels of a rule, and how a model changes over
  time; to write a module of your own, start with [your first model](semantic-model/01a-your-first-model.md).
* The relational way of keeping versions, and when to prefer it, is in
  [modelling data](../source/tutorials/modelling-data.rst); the decisions behind the semantic model are in the
  [decision log](../decisions.md).

## What to take away

* For each kind of thing, decide whether others must see its current state (an entity, in a cell, read through
  a handle) or whether it is a fact at a moment (a value, whose changes form a version chain).
* A handle in an old version still reads the cell now; a fact that must keep another thing's facts of that
  moment stores them deliberately.
* A copy of an entity's facts in other records drifts, because nothing in the database knows it is a copy.
* The semantic model writes the meaning of the data into the database: a catalog any program can read, links
  readable from both ends, computed attributes and maintained aggregates.
* Ask the catalog what is checked: `describe` states which rules refuse a write and which only describe.

Depth: [modelling data](../source/tutorials/modelling-data.rst), [the ERP example](../source/tutorials/erp.rst),
and the [semantic model tutorial](semantic-model/README.md).

Next: [chapter 4, on finding data without reading it all](04-indexes-and-queries.md)
