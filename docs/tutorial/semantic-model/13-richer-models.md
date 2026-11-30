# 13. Richer models

> **Draft.** The prose is complete. The samples of the bounds, the enumerations, the generalization and the audited
> tightening run: they are generated into the chapter's script, `examples/tutorial/semantic/13_richer_models.py`,
> with their outputs. The lifecycle sample is marked `python-pending`: it shows the API as designed and is not run
> yet, and its `Output (pending):` is what the design says it prints; it names the task of the
> [implementation plan](../../superpowers/plans/2026-11-30-semantic-model-evolution.md) that makes it run
> (`# pending: Task 21`).

The models of chapters 1 to 7 say what an entity has and how entities relate, in four cardinalities. Anyone
who has drawn an entity-relationship or UML diagram will miss things the diagram says and the catalog does not.
This chapter adds the ones the ERP uses, and, as important, names the ones it does not add and why.

The rule for what is in scope is a discipline, not a taste: **an addition is made only if the example uses
it.** A modelling feature nobody uses is a declaration nothing reads, and principle S2 (meaning is operational)
says the catalog must not carry those as if they were a contract. The design is the
[evolving semantic model](../../superpowers/specs/2026-11-30-semantic-model-evolution-design.md), section 11.

Every addition of this chapter follows from one idea, the idea of the whole tutorial: **the model is the source of
truth.** A rule that lives in a validator, a form or a comment is known to the program that holds it and to nobody
else: not to the planner, not to `describe`, not to an agent, not to the second program that writes the same data
tomorrow. A rule in the model is known to all of them, and enforced on every path that writes. Each section below
starts from a rule the ERP needs, shows where the obvious place for it fails, and puts it in the model.

The examples use the sales side of the ERP, the module `erp_sales` beside `erp_model`. The setup creates what an
order needs, a customer, a contact, an opportunity, a business unit and a product, and a warehouse to ship from:

```python
from decimal import Decimal

from proto_db import MemoryStorage, ObjectSpace, ProtoConstraintError, ProtoValidationError
from proto_db.semantic import semantic

space = ObjectSpace(MemoryStorage())
db = space.new_database("erp")
db.run(lambda tr: tr.install_module("erp_model"))
db.run(lambda tr: tr.install_module("erp_sales"))

def setup(tr):
    s = semantic(tr)
    ann = s.create("erp.User", login="ann", name="Ann Lee")
    pat = s.create("erp.Person", name="Pat Doe", company="Globex")
    argentina = s.create("erp.Country", code="AR", name="Argentina")
    return {"unit": s.create("erp.BusinessUnit", name="Retail", sales_basis="invoices"),
            "globex": s.create("erp.Company", name="Globex"), "pat": pat,
            "deal": s.create("erp.Opportunity", number=1, title="Globex supply", amount=Decimal(5000),
                             owner=ann, contact=pat),
            "widget": s.create("erp.Product", name="Widget"),
            "rosario": s.create("erp.Warehouse", name="Rosario", country=argentina)}

erp = db.run(setup)
```

## Multiplicity bounds

The four cardinalities of chapter 2 (`one`, `optional`, `many`, `some`) are the four cases of two bounds, a
minimum of 0 or 1 and a maximum of 1 or many. Real models have others: an order has at least one line, a
delivery leaves in 1 to 20 packages, because that is what a truck takes. The obvious extension is a validator on
the collection, `len(packages) <= 20`, and it fails for the reason every undeclared rule fails: it is invisible to
the planner, to `describe` and to an agent, and a second program can write a twenty-first package.

So `cardinality` gains the bounds `n..m` (`1..20`) and `n..*` (`3..*`), and the four existing values stay valid and
mean what they meant. A relation states its two ends as `<inverse end>-to-<this end>`: the delivery's
`packages = Relation("erp.Package", cardinality="one-to-1..20", inverse="delivery")` says that a package belongs to
one delivery and a delivery holds from 1 to 20 packages; the package's end, `cardinality="1..20-to-one"`, says the
same from the other side, and composition checks that the two agree. An order states its lines as
`RelationTo("erp.OrderLine", role="order", cardinality="1..*")`. A bound is checked at commit, for every entity the
commit touched, as the four values are: the members are counted once the whole transaction is written, so an order
and its lines are created together, in one commit, in any order.

The first order is refused without lines and accepted with two:

```python
def order(tr, number, lines):
    s = semantic(tr)
    new = s.create("erp.SalesOrder", number=number, customer=erp["globex"], contact=erp["pat"],
                   opportunity=erp["deal"], business_unit=erp["unit"])
    for _ in range(lines):
        s.relate("erp.OrderLine", order=new, product=erp["widget"], quantity=Decimal(1),
                 agreed_price=Decimal("9.50"))
    return new

try:
    db.run(lambda tr: order(tr, 1, 0))
except ProtoConstraintError as error:
    print("refused:", error.constraint)
first = db.run(lambda tr: order(tr, 1, 2))
print("order 1 has", len(list(semantic(db.new_transaction()).get(first).lines)), "lines")
```

Output:

```text
refused: erp.SalesOrder.lines.cardinality
order 1 has 2 lines
```

A delivery of 21 packages is refused, naming the end and the bound; one of 3 commits:

```python
def delivery(tr, packages):
    s = semantic(tr)
    new = s.create("erp.Delivery", order=first, warehouse=erp["rosario"])
    for number in range(1, packages + 1):
        s.create("erp.Package", number=number, weight=Decimal("2.5"), delivery=new)
    return new

try:
    db.run(lambda tr: delivery(tr, 21))
except ProtoConstraintError as error:
    print("refused:", error.constraint, error.values)
shipped = db.run(lambda tr: delivery(tr, 3))
print("shipped in", len(list(semantic(db.new_transaction()).get(shipped).packages)), "packages")
```

Output:

```text
refused: erp.Delivery.packages.cardinality {'packages': 21}
shipped in 3 packages
```

Because the bound is in the model, every reader finds it there. The sentences `describe` derives for an agent
(chapter 8) state it, and the catalog stores it as the end's `cardinality`:

```python
s = semantic(db.new_transaction())
print([line for line in s.verbalization("erp.Delivery") if "packages" in line])
print([line for line in s.verbalization("erp.SalesOrder") if "lines" in line])
print([(r["name"], r["cardinality"]) for r in s.describe("erp.Delivery")["attributes"] if r["name"] == "packages"])
```

Output:

```text
['Each Delivery has from 1 to 20 packages: a Package.']
['Each Sales order has one or more lines: an OrderLine.']
[('packages', '1..20')]
```

## Named enumerations

An order's `state` is one of four codes: `A` active, `H` on hold for credit, `X` cancelled, `C` closed. The MVP
catalogued the set of values of an `Enum` field and did not enforce it, and said so (S2). The obvious improvement
is to make every field enforce its own list, which spreads one fact over every field that uses it, and lets two
fields drift to different spellings of one state.

An **`Enumeration`** is a named record: its values, whether they are enforced, and what it means. A field names it,
`Field(Enum("A", "H", "X", "C", name="erp.OrderState", enforced=True), default="A")`, and every field that names
`erp.OrderState` shares it: a module that declares it again must state the same values (a different list is a
structural disagreement, refused at install), so the two fields cannot drift. Validation is a *structural* rule
(chapter 10) when the enumeration is declared `enforced`, and an operational rule of level `described` otherwise;
the choice is made once, in one place. What each code means is a `value_meaning` statement (chapter 9) about the
field's value, `erp.SalesOrder.state=H`: data, not a comment in the code.

```python
s = semantic(db.new_transaction())
print(s.describe_enumeration("erp.OrderState"))
```

Output:

```text
{'name': 'erp.OrderState', 'values': ['A', 'H', 'X', 'C'], 'enforced': True, 'level': 'structural', 'fields': ['erp.SalesOrder.state']}
```

A write of another code is refused on every path, here an `update` that a script could make as well as a form:

```python
try:
    db.run(lambda tr: semantic(tr).update(first, state="Z"))
except ProtoConstraintError as error:
    print("refused:", error.constraint, error.values)
db.run(lambda tr: semantic(tr).update(first, state="H"))
print("state:", semantic(db.new_transaction()).get(first).state)
```

Output:

```text
refused: erp.SalesOrder.state.enumeration {'state': 'Z'}
state: H
```

Not every list is ready to be a rule on the day it is written down. A delivery's `carrier` is one of `truck`, `rail`
and `air`, as far as anyone knows, but deliveries were entered by hand for years. The ERP declares it as a
*described* enumeration, `Enum("truck", "rail", "air", name="erp.Carrier", meaning="How a delivery travels")`: it is
in the model, with its values and its meaning, so `describe`, the planner and an agent all know the list, and it is
not enforced, so a value outside it is still written. The model says honestly which kind of rule it is (`level`):

```python
db.run(lambda tr: semantic(tr).update(shipped, carrier="ship"))
s = semantic(db.new_transaction())
print(s.describe_enumeration("erp.Carrier"))
print("carrier:", s.get(shipped).carrier)
```

Output:

```text
{'name': 'erp.Carrier', 'values': ['truck', 'rail', 'air'], 'enforced': False, 'meaning': 'How a delivery travels', 'level': 'described', 'fields': ['erp.Delivery.carrier']}
carrier: ship
```

A described enumeration becomes structural later, through an audited `tighten` (below), once the stored data is
known to keep it. An unnamed `Enum`, like the business unit's `sales_basis`, stays what it was: its values are
catalogued with the field and not enforced. An enumeration is named like a type (`erp.OrderState`) because it lives among the types'
names: no enumeration is named like a type, and a name, once in the model, is never reused (chapter 11).

## Abstract types and generalization

A `Party` is a company or an individual and is never created by itself. The model of chapter 5 let a base type
be instantiated, because nothing said otherwise. Entity fields now say it: `__abstract__ = True` forbids
instances of the type itself, `__disjoint_with__` names types no entity may belong to at once, and
`__complete__ = True` says that the subtypes are all there are: every entity of the type is one of them.

The two generalization properties are the standard ones of the UML: *disjoint* (an entity is at most one of the
subtypes) and *complete* (it is at least one). The design does not invent a new vocabulary for them. In the ERP,
`Party` is abstract and complete, a `Company` is never an `Individual`, and a `KeyAccount` is never a
`Distributor`. Disjointness is declared on one side and holds on both:

```python
s = semantic(db.new_transaction())
party = s.describe("erp.Party")
print("Party:", "abstract" if party.get("abstract") else "concrete", "complete" if party.get("complete") else "")
print("Individual is disjoint with", s.describe("erp.Individual")["disjoint_with"])
print("Distributor is disjoint with", s.describe("erp.Distributor")["disjoint_with"])

try:
    db.run(lambda tr: semantic(tr).create("erp.Party", name="Acme"))
except ProtoValidationError as error:
    print("refused:", str(error).split(": ", 1)[-1])
```

Output:

```text
Party: abstract complete
Individual is disjoint with ['erp.Company']
Distributor is disjoint with ['erp.KeyAccount']
refused: 'erp.Party' is abstract: no entity is of the type itself; an entity is of one of its subtypes ['erp.Company', 'erp.Distributor', 'erp.Individual', 'erp.KeyAccount'] (D84)
```

This is also where chapter 11's reclassification earns its keep: an entity whose type changes keeps its identity,
so a company that becomes a key account keeps the orders that point at it, and the generalization rules are checked
on the entity in its new type. A key account never becomes a distributor, as the model says:

```python
db.run(lambda tr: semantic(tr).reclassify(erp["globex"], "erp.KeyAccount"))
try:
    db.run(lambda tr: semantic(tr).reclassify(erp["globex"], "erp.Distributor"))
except ProtoValidationError as error:
    print("refused:", str(error).split(": ", 1)[-1])
print("Globex is now", type(semantic(db.new_transaction()).get(erp["globex"]).record).__type_name__)
```

Output:

```text
refused: 'erp.KeyAccount' and 'erp.Distributor' are disjoint: no entity of one becomes one of the other (D84)
Globex is now erp.KeyAccount
```

## Stricter rules over stored data

Each rule of this chapter can make the model *stricter*: a bound, an enforced enumeration, an abstract or complete
type. Declared with a new type, it holds from the first entity. Declared over a type that already has entities, it
may be false of them: an abstract type whose entities were created as that type, a bound that some delivery already
exceeds. The obvious way, install the stricter module and let the next write find out, leaves a database whose
model says something its data contradicts, and a reader who trusts the model is wrong about the data.

So an install never makes a type the stored catalog already holds stricter, whether or not it has entities yet
(the install composes the catalog and reads no data, so it cannot tell): it is refused, and the change is a
`tighten` promotion (chapter 10), which audits the stored data over the version the transaction read and is refused while any entity violates
it. The audit runs outside every lock, and a write that lands meanwhile conflicts the promotion, so the stricter rule
never holds over data nobody checked. A promotion and a migration declared and accepted later (chapter 11) run the
same audit: there is no way around it. Narrowing the delivery's bound to 1..2 packages finds the delivery of 3; 1..10
finds none:

```python
def narrow(bound):
    def promote(tr):
        semantic(tr).promote("erp.Delivery.packages", to={"cardinality": bound}, reason="Smaller trucks")
    return promote

try:
    db.run(narrow("1..2"), attribution={"agent": "carla"})
except ProtoValidationError as error:
    print("refused:", str(error).split(": ", 1)[-1].split(";")[0])
db.run(narrow("1..10"), attribution={"agent": "carla"})
s = semantic(db.new_transaction())
print([line for line in s.verbalization("erp.Delivery") if "packages" in line])
```

Output:

```text
refused: at version 8, 1 violator(s) and 0 exception(s) in force
['Each Delivery has from 1 to 10 packages: a Package.']
```

The described carrier list is promoted the same way. The audit reads every stored delivery's `carrier` and finds the
one that left by ship; nil, and a value recorded as unknown, never count against an enumeration. The data is fixed
first, by whoever knows the truth (the shipment went by air), and then the promotion finds no violator and the list
becomes a structural rule that every later write meets:

```python
def enforce_carrier(tr):
    semantic(tr).promote("erp.Delivery.carrier", to={"enforced": True}, reason="Carriers are audited")

try:
    db.run(enforce_carrier, attribution={"agent": "carla"})
except ProtoValidationError as error:
    print("refused:", str(error).split(": ", 1)[-1].split(";")[0])
db.run(lambda tr: semantic(tr).update(shipped, carrier="air"))
db.run(enforce_carrier, attribution={"agent": "carla"})
print(semantic(db.new_transaction()).describe_enumeration("erp.Carrier")["level"])
try:
    db.run(lambda tr: semantic(tr).update(shipped, carrier="ship"))
except ProtoConstraintError as error:
    print("refused:", error.constraint, error.values)
space.close()
```

Output:

```text
refused: at version 9, 1 violator(s) and 0 exception(s) in force
structural
refused: erp.Delivery.carrier.enumeration {'carrier': 'ship'}
```

## Relationship keys

Relationships that carry data (chapter 2) are atoms with no identity of their own: they are found by their
ends. Two quote lines for the same product on the same quote are two atoms, and the model, as it was, could not
call that wrong. The obvious fix, give every relationship an identity and a key, would be a format change of its
own and a new kind of object.

The design is smaller. A relationship **may declare a key**: a set of its fields that must be unique among the
relationships of one entity. The relationship atom stays identity-less, and the key is *enforced at commit*,
as a structural rule, by the check that already reads the relationships it is about to write.

## Lifecycles

A quote moves from `draft` to `sent` to `accepted` or `rejected`, and never from `accepted` back to `draft`.
The obvious place for that is an intent (chapter 4): `send` checks that the quote is a draft. It protects the
way in that the programmer remembered and not the way in that someone else took, an `update` that sets the
stage directly.

A **lifecycle** declares the states and the transitions of one field, and enforces them as a structural rule
on writes: whichever path makes the write, the transition is checked against the declared ones.

```python-pending
# pending: Task 21
def reopen(tr):
    s = semantic(tr)
    quote = s.create("erp.Quote", number=1, stage="accepted")
    s.update(quote, stage="draft")

try:
    db.run(reopen)
except ProtoValidationError as error:
    print("refused:", str(error).split(": ", 1)[-1])
```

Output (pending):

```text
refused: erp.Quote.stage cannot move from 'accepted' to 'draft'
```

## What is deferred, and why

Two things the diagrams draw are recorded as **deferred**, not forgotten.

* **Relationships that play roles in other relationships.** A relationship that is itself related to things
  needs an identity, so that something can point at it. That is a format change (a new kind of stored object)
  and a design of its own, and the ERP has no case that needs it.
* **Weak entities**, whose identity depends on another entity's. In this model entities already have identities
  of their own, and the dependent case is a relationship with a key (above) and a cardinality, which the ERP
  uses.

OCL beyond the expression language, behaviour diagrams and code generation are out of scope, and the choice
between attributes-and-relations and an underlying fact model is kept as it is: attributes and relations, with
`attribute_to_role` as the declared migration (chapter 11) between them.
