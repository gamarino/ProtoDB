# 13. Richer models

The models of chapters 1 to 7 say what an entity has and how entities relate, in four cardinalities. Anyone
who has drawn an entity-relationship or UML diagram will miss things the diagram says and the catalog does not.
This chapter adds the ones the ERP uses: [multiplicity bounds](glossary.md#cardinality), named
[enumerations](glossary.md#enum-enumeration), [abstract](glossary.md#abstract-type) and
[disjoint](glossary.md#disjoint) types, relationship [keys](glossary.md#key) and
[lifecycles](glossary.md#lifecycle); and, as important, it names the ones it does not add and why.

The rule for what is in scope is a discipline, not a taste: **an addition is made only if the example uses
it.** A modelling feature nobody uses is a declaration nothing reads, and a meaning nothing checks or computes
must not sit in the catalog as if it were a contract.

Every addition of this chapter follows from one idea, the idea of the whole tutorial: **the model is the source of
truth.** A rule that lives in a validator, a form or a comment is known to the program that holds it and to nobody
else: not to the planner, not to `describe`, not to an agent, not to the second program that writes the same data
tomorrow. A rule in the model is known to all of them, and enforced on every path that writes through the semantic
session (a raw write of a stored record is not checked, chapter 4). Each section below
starts from a rule the ERP needs, shows where the obvious place for it fails, and puts it in the model.

The examples use the sales side of the ERP, the module `erp_sales` beside `erp_model`. The setup creates what an
order needs, a customer, a contact, an opportunity, a business unit and two products, and a warehouse to ship from:

```python
from decimal import Decimal

from proto_db import MemoryStorage, ObjectSpace, ProtoConflictError, ProtoConstraintError, ProtoValidationError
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
            "widget": s.create("erp.Product", name="Widget"), "gadget": s.create("erp.Product", name="Gadget"),
            "rosario": s.create("erp.Warehouse", name="Rosario", country=argentina)}

erp = db.run(setup)
```

`Pat`'s `company` is a plain text field of `erp_model`'s `Person`, written before the sales module existed; the
sales module adds companies as entities, `erp.Company`, and the two are not linked: "Globex" the string and Globex
the company agree only by the reader's eye. A model that grew in modules carries such seams, and the honest thing is
to see them. Closing this one is a migration (chapter 11): a field that relates the person to the company,
filled from the text, after which the text is retired.

The module is large, and the model says what it declares, so ask it before reading any code. Every type of the
sales side, with its meaning:

```python
tr = db.new_transaction()
s = semantic(tr)
for name, entity in sorted(s.catalog()["entities"].items()):
    if "erp_sales" in entity["provenance"]:
        print(f"{name:20} {s.describe(name)['meaning'] or ''}")
tr.abort()
```

Output:

```text
erp.Address          A postal address of a party
erp.BusinessUnit     A division of the company that sells on its own account
erp.Company          A company that buys from us
erp.Country          A country where the company has customers or warehouses
erp.Currency         A currency in which prices are listed
erp.Delivery         A shipment of an order, in packages
erp.Distributor      A company that resells our products
erp.Individual       A private person who buys from us
erp.Invoice          A bill sent to a customer for an order
erp.KeyAccount       A customer company managed by a dedicated account manager
erp.OrderLine        A product on an order, with the terms agreed at the sale
erp.Package          One parcel of a delivery
erp.Party            Someone the company does business with
erp.Payment          Money received from a company
erp.PriceList        The current prices of the products, in one currency
erp.PriceListItem    The price of a product in a price list
erp.Product          A product the company sells
erp.SalesOrder       An order of a customer company, for one business unit
erp.StockMove        A movement of a product into or out of a warehouse
erp.Warehouse        A place where products are stored and shipped from
```

## Multiplicity bounds

The four cardinalities of chapter 2 (`one`, `optional`, `many`, `some`) are the four cases of two bounds, a
minimum of 0 or 1 and a maximum of 1 or many. Real models have others: an order has at least one line, a
delivery leaves in 1 to 20 packages, because that is what a truck takes. The obvious extension is a validator on
the collection, `len(packages) <= 20`, and it fails for the reason every undeclared rule fails: it is invisible to
the planner, to `describe` and to an agent, and a second program can write a twenty-first package.

So `cardinality` gains the bounds `n..m` (`1..20`) and `n..*` (`3..*`), and the four existing values stay valid and
mean what they meant. A cardinality reads as in chapter 2: on `A.r`,
pointing at `B`, `X-to-Y` says "X of A for each B, and Y of B for each A". The delivery's
`packages = Relation("erp.Package", cardinality="one-to-1..20", inverse="delivery")` says that a package belongs to
**one** delivery and a delivery holds **from 1 to 20** packages; the package's end, `cardinality="1..20-to-one"`, says
the same from the other side (1 to 20 packages for each delivery, one delivery for each package), and composition
checks that the two agree. An order states its lines as
`RelationTo("erp.OrderLine", role="order", cardinality="1..*")`. A bound is checked at commit, for every entity the
commit touched, as the four values are: the members are counted once the whole transaction is written, so an order
and its lines are created together, in one commit, in any order.

The first order is refused without lines and accepted with two:

```python
def order(tr, number, lines):
    s = semantic(tr)
    new = s.create("erp.SalesOrder", number=number, customer=erp["globex"], contact=erp["pat"],
                   opportunity=erp["deal"], business_unit=erp["unit"])
    for product in [erp["widget"], erp["gadget"]][:lines]:
        s.relate("erp.OrderLine", order=new, product=product, quantity=Decimal(1),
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

An order's `state` is one of four codes: `A` active, `H` on hold for credit, `X` cancelled, `C` closed. An unnamed
`Enum` field, such as a membership's `role` (chapter 1), catalogues its set of values and does not enforce it;
chapter 1's `stage` already names its list, `erp.Stage`, and enforces it. The obvious improvement is to make every
field enforce its own list, which spreads one fact over every field that uses it, and lets two fields drift to
different spellings of one state.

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

A write of another code is refused on every semantic write path, here an `update` that a script could make as well
as a form:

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
refused: 'erp.Party' is abstract: no entity is of the type itself; an entity is of one of its subtypes ['erp.Company', 'erp.Distributor', 'erp.Individual', 'erp.KeyAccount']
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
refused: 'erp.KeyAccount' and 'erp.Distributor' are disjoint: no entity of one becomes one of the other
Globex is now erp.KeyAccount
```

## Stricter rules over stored data

Each rule of this chapter can make the model *stricter*: a bound, an enforced enumeration, an abstract or complete
type. Declared with a new type, it holds from the first entity. Declared over a type that already has entities, it
may be false of them: an abstract type whose entities were created as that type, a bound that some delivery already
exceeds. The obvious way, install the stricter module and let the next write find out, leaves a database whose model
says something its data contradicts, and a reader who relies on the model is wrong about the data.

So nothing stricter takes effect over stored data without an audit, and which audit depends on the addition:

* **A new requirement an install adds** (a required field, a `one` or `1..*` end, a bound, a relationship key, a
  structural invariant) is audited by the install itself: it reads the stored entities of the type over the version
  the transaction read, and the install is refused while one would violate it (chapters 4 and 6 show the refusal).
* **Making a stored type abstract or complete, or a stored field's enumeration enforced**, is never an install: the
  install composes the catalog and reads no data, so it is refused, and the change is a `tighten` promotion (chapter
  11), audited the same way.
* **Narrowing what is already declared** (a bound from 1..20 to 1..10) is a change of an element's structure, which
  a module may not make (chapter 6): it is a promotion with `to=`, audited over the stored data.

Every one of these audits runs outside every lock, and a write that lands meanwhile conflicts the install or the
promotion, so the stricter rule never holds over data nobody checked. A promotion and a migration declared and
accepted later (chapter 11) run the same audit: there is no way around it. Narrowing the delivery's bound to 1..2 packages finds the delivery of 3; 1..10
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
```

Output:

```text
refused: at version 9, 1 violator(s) and 0 exception(s) in force
structural
refused: erp.Delivery.carrier.enumeration {'carrier': 'ship'}
```

`erp_sales.py` still declares `1..20` packages and a described carrier list, and nothing about it needs to change:
as in chapter 6 ("After the promotion: the module file and a restart"), the promoted bound and the enforced list
are stored state of the model, kept across restarts. The rule is the one sentence of chapters 6 and 11: *a module
file states each level exactly as its install stored it, or exactly as the model holds it now; any other level is
refused when a process opens the database, and the refusal names the path that gives that level in the database:
`promote` for a stricter one, a `relax` migration for a looser one (between two operational levels of a rule, a
`rule_level` statement).* So the file may keep `1..20` (its install's record) or say `1..10` (the model now), and
a described or an enforced carrier list; a bound of its own, `1..15` or `1..5`, is refused.

## Relationship keys

Relationships that carry data (chapter 2) are atoms with no identity of their own: they are found by their
ends. Two lines for the same product on the same order are two atoms, and the model, as it was, could not call that
wrong. The obvious fixes both fail. A check in the form that adds lines protects that form only; a script, an
import or an intent written next year adds the second line anyway. Giving every relationship an identity and a
unique index on it would be a format change of its own and a new kind of stored object, for a rule that is about
the order, not about the line. (A relationship that needs an identity of its own, because it changes, is annotated
or is pointed at, declares one: [page 13a](13a-identity-and-valid-time.md). It is opt-in, so the lines here stay
atoms.)

The design is smaller. A relationship **may declare a key**, `__key__ = ("order", "product")`: its first name is
a role, and the key is unique among the relationships that one entity of that role holds, here among the lines of
one order. The atom stays identity-less, and the key is *enforced at commit*, as a structural rule, by reading the
order whose lines the commit changed. The order is the unit: the key needs no index of its own, and it never
compares the lines of two orders, so a widget on order 1 and a widget on order 2 are both fine.

Order 1 already has a widget line; a second one is refused, naming the key and the order, and the model says what
the key is:

```python
def second_widget(tr):
    semantic(tr).relate("erp.OrderLine", order=first, product=erp["widget"], quantity=Decimal(3),
                        agreed_price=Decimal("9.00"))

try:
    db.run(second_widget)
except ProtoConstraintError as error:
    print("refused:", error.constraint)
    print(str(error))
line_type = semantic(db.new_transaction()).describe("erp.OrderLine")
print("key:", line_type["key"], line_type["key_level"])
```

Output:

```text
refused: erp.OrderLine.key
The sales order 1 holds 2 erp.OrderLine with one value of the key (order, product); the key of erp.OrderLine is unique among the atoms one order holds
key: ['order', 'product'] structural
```

The message names the key and the order's own key (its number), never the values of the line: a key is a rule
about structure, and its refusal is not a way to read data.

The check is safe under any schedule, without a lock or an index. The commit that adds a line writes the order (its
`lines`), so two transactions that each add a gadget line to order 2 both write that order: the second to commit
conflicts, and its retry reads the first one's line and is refused by the key. No timing decides it:

```python
second = db.run(lambda tr: order(tr, 2, 1))                 # a widget line

def gadget_line(tr):
    semantic(tr).relate("erp.OrderLine", order=second, product=erp["gadget"], quantity=Decimal(1),
                        agreed_price=Decimal("8.00"))

late = db.new_transaction()
gadget_line(late)
db.run(gadget_line)                                         # another writer commits first
try:
    late.commit()
except ProtoConflictError:
    print("the late writer conflicts")
try:
    db.run(gadget_line)                                     # its retry
except ProtoConstraintError as error:
    print("its retry is refused:", error.constraint)
```

Output:

```text
the late writer conflicts
its retry is refused: erp.OrderLine.key
```

A line that should not be there is removed with `unrelate`, the inverse of `relate`: it takes the atom's version (or
the relationship's type with its roles, and fields when the roles are not enough), removes the atom from every end
that holds it, and is an ordinary semantic write, checked like any other. That is how a duplicate an earlier release
stored is cleaned up before the key is promoted, and how a line that breaks a rule is replaced: never by writing the
order's record directly. An order's `lines` are `1..*`, so its last line cannot go:

```python
db.run(lambda tr: semantic(tr).unrelate("erp.OrderLine", order=second, product=erp["gadget"]))
tr = db.new_transaction()
print("order 2 lines:", [line.product.name for line in semantic(tr).get(second).lines])
tr.abort()
try:
    db.run(lambda tr: semantic(tr).unrelate("erp.OrderLine", order=second, product=erp["widget"]))
except ProtoConstraintError as error:
    print("the last line:", error.constraint)
```

Output:

```text
order 2 lines: ['Widget']
the last line: erp.SalesOrder.lines.cardinality
```

A key given later, by a module installed over a relationship that has atoms, is stricter on stored data, so the
install audits it as it audits a bound (above): it reads every order that holds lines and is refused while one holds
two lines of one key value. A migration may not break a key either: a rename of a key field keeps the key (it reads
the field by its new name and its old one alike), and a change of type of a key field is refused, since a conversion
could give two lines one value.

The same rule holds across versions of `proto_db` itself. Earlier releases accepted a key on a relationship and did
not enforce it, so a database they wrote may hold an order with two widget lines under that key. Enforcing it the day
the program is upgraded would make the stored data wrong without anyone having looked at it, so an upgrade never
does: the install of this release marks the modules it writes, and a key no marked module states is described only.
`describe` gives its `key_level` as `not_enforced` (above, `structural`), `audit("erp.OrderLine.key")` lists the
orders that hold duplicates, `unrelate` removes the extra lines (above), and
`promote("erp.OrderLine", to={"key_enforced": True}, reason=...)` enforces it once the audit finds none, as a rule is
promoted (chapter 11). A structural invariant of a relationship, such as a positive quantity on a line, follows the
same path: earlier releases did not check it on the atoms, so after the upgrade `describe` marks it `not_enforced`
until `promote("erp.OrderLine.<rule>", reason=...)` audits the stored lines and enforces it.

## Lifecycles

An order is active (`A`), on hold for credit (`H`), cancelled (`X`) or closed (`C`), and the codes are not free
to change in any direction: an active order may be put on hold, cancelled or closed, an order on hold reactivated
or cancelled, and a cancelled or a closed order stays as it is. The obvious place for that rule is an intent
(chapter 4): `cancel` checks that the order is not closed. It protects the way in that the programmer remembered
and not the way in that someone else took, an `update` that sets the state directly, from a script or a form.

A **lifecycle** declares the transitions of one field, beside its values, and enforces them as a structural rule on
every semantic write that changes it, whichever path makes the write (an `update`, an intent, a script). The ERP's order
declares it with its state, in `examples/tutorial/erp_sales.py`; the sample below builds the same declaration on its
own, outside any type, only to show what the catalog stores with the field (the states in the order of the values),
and declares nothing:

```python
from proto_db.semantic import Enum, Field

state = Field(Enum("A", "H", "X", "C", name="erp.OrderState", enforced=True), default="A",
              transitions={"A": ["H", "X", "C"], "H": ["A", "X"]})        # X and C are final
print(state.element("state")["transitions"])
```

Output:

```text
{'A': ['H', 'X', 'C'], 'H': ['A', 'X']}
```

A state that is not a key of `transitions` is final. A creation may set any declared value (an order imported
closed is closed), and writing the value a field already holds changes nothing, so it is no transition. Like every
rule of this chapter, the lifecycle is in the model, so `describe` and an agent read it as a sentence. Order 1 is on
hold since the enumeration's example; it is cancelled, and a cancelled order is never reactivated:

```python
s = semantic(db.new_transaction())
print([line for line in s.verbalization("erp.SalesOrder") if "state" in line])
db.run(lambda tr: semantic(tr).update(first, state="X"))
try:
    db.run(lambda tr: semantic(tr).update(first, state="A"))
except ProtoConstraintError as error:
    print("refused:", error.constraint)
    print(str(error).split(": ", 1)[-1])
print("state:", semantic(db.new_transaction()).get(first).state)
```

Output:

```text
["Each Sales order's state changes from A to H, X or C, and from H to A or X; X and C are final."]
refused: erp.SalesOrder.state.transitions
X -> A is not a transition of the lifecycle of erp.SalesOrder.state (from X: none, X is a final state)
state: X
```

A lifecycle is a rule about changes, not about stored states: every state an entity holds is a valid starting point,
so a lifecycle given later to a field that has data needs no audit, only the writes after it meet it.

## What is deferred, and why

One thing the diagrams draw is recorded as **deferred**, not forgotten. (A second, relationships that play roles
in other relationships, was deferred here and is now built: a relationship declared `__identified__` has an
identity, and another relationship's role may target it; [page 13a](13a-identity-and-valid-time.md).)

* **Weak entities**, whose identity depends on another entity's. In this model entities already have identities
  of their own, and the dependent case is a relationship with a key (above) and a cardinality, which the ERP
  uses.

OCL beyond the expression language, behaviour diagrams and code generation are out of scope, and the choice
between attributes-and-relations and an underlying fact model (one where every fact, an attribute included, is a
relation between things, as in ORM-style fact-based modelling) is kept as it is: attributes and relations, with
`attribute_to_role` as the declared migration (chapter 11) between them.

Other things a modeller expects are not built either; each is stated where it bites, collected here:

* **Uniqueness of an entity's field.** A relationship key is unique among the records one entity holds; nothing
  makes a field unique across all the entities of a type ([1a](01a-your-first-model.md), "What this does not do").
* **A rule that reads another entity.** Refused at install, except as a description nothing checks
  ([chapter 4](04-validation-and-intents.md), "What is not checked").
* **Deletion and cascades.** No entity is deleted, and `on_delete` is catalogued with nothing acting on it
  ([chapter 2](02-entities-and-relations.md)).
* **Quantifiers.** `exists` and `all` are reserved ([chapter 3](03-computed-and-aggregates.md)).
* **Constraints across the periods in which records hold in the world** ([13a](13a-identity-and-valid-time.md)).

A relationship may have more than two roles, so an n-ary relationship is a relationship. Of what this chapter
adds: a bound and a key are checked at the commit that writes their owner, so two concurrent writes to one
owner conflict and the retry is checked again; a lifecycle constrains changes only, so a lifecycle given to stored
entities judges their next update, not the state they are in.

## Ask the model: what must an order have, and how strongly is it held?

A developer writing an order import asks what the database will refuse, so that the import can fix the data
first rather than fail on it. The obvious source is the code of the forms, which knows the rules one door applies.
The model knows all of them, with their strength: its sentences say what an order and a delivery must have and how
an order's state may change, and `describe` gives the level of each rule (enforced, or only described):

```python
s = semantic(db.new_transaction())
for type_name in ("erp.SalesOrder", "erp.Delivery"):
    for line in s.verbalization(type_name):
        if any(word in line for word in ("lines", "packages", "state")):
            print(line)
print("order states:", s.describe_enumeration("erp.OrderState")["level"],
      "| carriers:", s.describe_enumeration("erp.Carrier")["level"])
line_type = s.describe("erp.OrderLine")
print("one line per product:", line_type["key_level"])
print("a party is abstract:", s.describe("erp.Party").get("abstract"))
```

Output:

```text
Each Sales order has one or more lines: an OrderLine.
Each Sales order's state changes from A to H, X or C, and from H to A or X; X and C are final.
Each Delivery has from 1 to 10 packages: a Package.
order states: structural | carriers: structural
one line per product: structural
a party is abstract: True
```

Every rule the import will meet is there, with the level at which the database holds it. Here all of them are
structural: the carrier list was promoted earlier in the chapter, and the key was declared by an install of this
release. Asked of a database written by an earlier release, the same lines would say `not_enforced` for the key,
and the import would know that duplicates may already be stored. Nothing had to be read from a form, and nothing
the import learns from this can be out of date: it is the catalog the commit checks.

> **The copy that drifts.** The tempting copy of a list of values is the drop-down of a form, or the constant of an
> import script: `CARRIERS = ["truck", "rail", "air", "ship"]`, written when the list was still being argued
> about. The form offers "ship"; the database refuses it, because the model's list was promoted to an enforced
> enumeration without "ship". The copy can be checked against the model, never the other way round:

```python
CARRIERS = ["truck", "rail", "air", "ship"]              # the form's copy

s = semantic(db.new_transaction())
model = s.describe_enumeration("erp.Carrier")
print("the form offers what the model refuses:", sorted(set(CARRIERS) - set(model["values"])), model["level"])
try:
    db.run(lambda tr: semantic(tr).update(shipped, carrier=CARRIERS[-1]))
except ProtoConstraintError as error:
    print("refused:", error.constraint)
```

Output:

```text
the form offers what the model refuses: ['ship'] structural
refused: erp.Delivery.carrier.enumeration
```

> A form that reads `describe_enumeration` instead of keeping its own list offers exactly what the database
> accepts, today and after the next promotion.

## Exercises

**1.** Before promoting a relationship key on a database written by an earlier release, one audits it. A colleague
asks for the same audit here, "to be sure". What does the model answer, and why?

<details>
<summary>Solution</summary>

```python
try:
    db.run(lambda tr: semantic(tr).audit("erp.OrderLine.key"), attribution={"agent": "carla"})
except ProtoValidationError as error:
    print("refused:", error)
```

Output:

```text
refused: 'erp.OrderLine.key' is an enforced key: the commit refuses what violates it, so there is nothing to audit
```

The key's level here is `structural` (the Ask section above), so every stored order already satisfies it: the
commit refused each duplicate this chapter tried. An audit is the tool for what is *not* enforced: on a database
where the key reads `not_enforced`, the same call lists the orders with duplicates, to clean with `unrelate`
before the promotion. The model's answer to "be sure" is the level, not a scan.

</details>

**2.** Order 2 is active. Put it on hold, reactivate it, close it, and then try to put it on hold again. Predict
which write is refused before running it.

<details>
<summary>Solution</summary>

A to H, H to A and A to C are transitions of the lifecycle; C is final, so the last write is refused, whatever
path makes it:

```python
for state in ("H", "A", "C", "H"):
    try:
        db.run(lambda tr: semantic(tr).update(second, state=state))
        print("now", state)
    except ProtoConstraintError as error:
        print("refused:", str(error).split(": ", 1)[-1])
```

Output:

```text
now H
now A
now C
refused: C -> H is not a transition of the lifecycle of erp.SalesOrder.state (from C: none, C is a final state)
```

</details>

**3.** Globex became a key account. Can it become a plain company again? And a party?

<details>
<summary>Solution</summary>

Its cell is named for `erp.Company`, so it may move anywhere between `erp.Company` and its subtypes, and never
above it. No link requires a key account (its orders' `customer` end holds any company), so moving back up is
allowed; `erp.Party` is above the cell's type and is refused:

```python
db.run(lambda tr: semantic(tr).reclassify(erp["globex"], "erp.Company"), attribution={"agent": "carla"})
print("Globex is", type(semantic(db.new_transaction()).get(erp["globex"]).record).__type_name__)
try:
    db.run(lambda tr: semantic(tr).reclassify(erp["globex"], "erp.Party"))
except ProtoValidationError as error:
    print("refused:", str(error).split("): ", 1)[-1])
space.close()
```

Output:

```text
Globex is erp.Company
refused: the cell is named for 'erp.Company', and holds an entity of that type or one of its subtypes; 'erp.Party' is not one
```

</details>
