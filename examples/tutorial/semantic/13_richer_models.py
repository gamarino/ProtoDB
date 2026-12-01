#!/usr/bin/env python3
"""13. Richer models

Generated from docs/tutorial/semantic-model/13-richer-models.md by ``python tests/docs/test_markdown_tutorials.py --write-scripts``:
the code below is the chapter's code blocks, verbatim and in order. After the blocks of each output the chapter
shows, ``_expect`` compares what they printed with it, so the script checks every figure the chapter shows,
exits with status 1 on the first difference, and prints "13_richer_models: OK" at the end. Edit the chapter, not this file.

Run it from anywhere: python examples/tutorial/semantic/13_richer_models.py
"""
import os as _os
import sys as _sys

_HERE = _os.path.dirname(_os.path.abspath(__file__))
_REPO = _os.path.normpath(_os.path.join(_HERE, *[_os.pardir] * 3))
_sys.path[:0] = [_REPO, _os.path.join(_REPO, "examples", "tutorial")]


class _Tee:
    """Standard output that also keeps what was printed since the last check."""

    def __init__(self, stream):
        self.stream, self.kept = stream, []

    def write(self, text):
        self.kept.append(text)
        return self.stream.write(text)

    def flush(self):
        self.stream.flush()


_sys.stdout = _Tee(_sys.stdout)


def _expect(shown):
    """Exit with status 1 unless the code since the last check printed ``shown`` (the chapter's Output)."""
    printed = "".join(_sys.stdout.kept)
    _sys.stdout.kept.clear()
    def normal(text):
        return "\n".join(line.rstrip() for line in text.strip().splitlines())
    if normal(printed) != normal(shown):
        _sys.stderr.write(f"--- the chapter shows ---\n{normal(shown)}\n--- the code printed ---\n{normal(printed)}\n")
        _sys.exit(1)


def _sample():
    """The chapter shows what the code since the last check printed as a sample of one run: not compared."""
    _sys.stdout.kept.clear()


# -- 13-richer-models.md, line 23 ----------------------------------------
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

# -- 13-richer-models.md, line 58 ----------------------------------------
tr = db.new_transaction()
s = semantic(tr)
for name, entity in sorted(s.catalog()["entities"].items()):
    if "erp_sales" in entity["provenance"]:
        print(f"{name:20} {s.describe(name)['meaning'] or ''}")
tr.abort()
_expect("""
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
""")

# -- 13-richer-models.md, line 111 ----------------------------------------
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
_expect("""
refused: erp.SalesOrder.lines.cardinality
order 1 has 2 lines
""")

# -- 13-richer-models.md, line 138 ----------------------------------------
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
_expect("""
refused: erp.Delivery.packages.cardinality {'packages': 21}
shipped in 3 packages
""")

# -- 13-richer-models.md, line 164 ----------------------------------------
s = semantic(db.new_transaction())
print([line for line in s.verbalization("erp.Delivery") if "packages" in line])
print([line for line in s.verbalization("erp.SalesOrder") if "lines" in line])
print([(r["name"], r["cardinality"]) for r in s.describe("erp.Delivery")["attributes"] if r["name"] == "packages"])
_expect("""
['Each Delivery has from 1 to 20 packages: a Package.']
['Each Sales order has one or more lines: an OrderLine.']
[('packages', '1..20')]
""")

# -- 13-richer-models.md, line 194 ----------------------------------------
s = semantic(db.new_transaction())
print(s.describe_enumeration("erp.OrderState"))
_expect("""
{'name': 'erp.OrderState', 'values': ['A', 'H', 'X', 'C'], 'enforced': True, 'level': 'structural', 'fields': ['erp.SalesOrder.state']}
""")

# -- 13-richer-models.md, line 207 ----------------------------------------
try:
    db.run(lambda tr: semantic(tr).update(first, state="Z"))
except ProtoConstraintError as error:
    print("refused:", error.constraint, error.values)
db.run(lambda tr: semantic(tr).update(first, state="H"))
print("state:", semantic(db.new_transaction()).get(first).state)
_expect("""
refused: erp.SalesOrder.state.enumeration {'state': 'Z'}
state: H
""")

# -- 13-richer-models.md, line 229 ----------------------------------------
db.run(lambda tr: semantic(tr).update(shipped, carrier="ship"))
s = semantic(db.new_transaction())
print(s.describe_enumeration("erp.Carrier"))
print("carrier:", s.get(shipped).carrier)
_expect("""
{'name': 'erp.Carrier', 'values': ['truck', 'rail', 'air'], 'enforced': False, 'meaning': 'How a delivery travels', 'level': 'described', 'fields': ['erp.Delivery.carrier']}
carrier: ship
""")

# -- 13-richer-models.md, line 260 ----------------------------------------
s = semantic(db.new_transaction())
party = s.describe("erp.Party")
print("Party:", "abstract" if party.get("abstract") else "concrete", "complete" if party.get("complete") else "")
print("Individual is disjoint with", s.describe("erp.Individual")["disjoint_with"])
print("Distributor is disjoint with", s.describe("erp.Distributor")["disjoint_with"])

try:
    db.run(lambda tr: semantic(tr).create("erp.Party", name="Acme"))
except ProtoValidationError as error:
    print("refused:", str(error).split(": ", 1)[-1])
_expect("""
Party: abstract complete
Individual is disjoint with ['erp.Company']
Distributor is disjoint with ['erp.KeyAccount']
refused: 'erp.Party' is abstract: no entity is of the type itself; an entity is of one of its subtypes ['erp.Company', 'erp.Distributor', 'erp.Individual', 'erp.KeyAccount'] (D84)
""")

# -- 13-richer-models.md, line 286 ----------------------------------------
db.run(lambda tr: semantic(tr).reclassify(erp["globex"], "erp.KeyAccount"))
try:
    db.run(lambda tr: semantic(tr).reclassify(erp["globex"], "erp.Distributor"))
except ProtoValidationError as error:
    print("refused:", str(error).split(": ", 1)[-1])
print("Globex is now", type(semantic(db.new_transaction()).get(erp["globex"]).record).__type_name__)
_expect("""
refused: 'erp.KeyAccount' and 'erp.Distributor' are disjoint: no entity of one becomes one of the other (D84)
Globex is now erp.KeyAccount
""")

# -- 13-richer-models.md, line 326 ----------------------------------------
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
_expect("""
refused: at version 8, 1 violator(s) and 0 exception(s) in force
['Each Delivery has from 1 to 10 packages: a Package.']
""")

# -- 13-richer-models.md, line 353 ----------------------------------------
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
_expect("""
refused: at version 9, 1 violator(s) and 0 exception(s) in force
structural
refused: erp.Delivery.carrier.enumeration {'carrier': 'ship'}
""")

# -- 13-richer-models.md, line 396 ----------------------------------------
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
_expect("""
refused: erp.OrderLine.key
The sales order 1 holds 2 erp.OrderLine with one value of the key (order, product); the key of erp.OrderLine is unique among the atoms one order holds
key: ['order', 'product'] structural
""")

# -- 13-richer-models.md, line 425 ----------------------------------------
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
_expect("""
the late writer conflicts
its retry is refused: erp.OrderLine.key
""")

# -- 13-richer-models.md, line 458 ----------------------------------------
db.run(lambda tr: semantic(tr).unrelate("erp.OrderLine", order=second, product=erp["gadget"]))
tr = db.new_transaction()
print("order 2 lines:", [line.product.name for line in semantic(tr).get(second).lines])
tr.abort()
try:
    db.run(lambda tr: semantic(tr).unrelate("erp.OrderLine", order=second, product=erp["widget"]))
except ProtoConstraintError as error:
    print("the last line:", error.constraint)
_expect("""
order 2 lines: ['Widget']
the last line: erp.SalesOrder.lines.cardinality
""")

# -- 13-richer-models.md, line 507 ----------------------------------------
from proto_db.semantic import Enum, Field

state = Field(Enum("A", "H", "X", "C", name="erp.OrderState", enforced=True), default="A",
              transitions={"A": ["H", "X", "C"], "H": ["A", "X"]})        # X and C are final
print(state.element("state")["transitions"])
_expect("""
{'A': ['H', 'X', 'C'], 'H': ['A', 'X']}
""")

# -- 13-richer-models.md, line 526 ----------------------------------------
s = semantic(db.new_transaction())
print([line for line in s.verbalization("erp.SalesOrder") if "state" in line])
db.run(lambda tr: semantic(tr).update(first, state="X"))
try:
    db.run(lambda tr: semantic(tr).update(first, state="A"))
except ProtoConstraintError as error:
    print("refused:", error.constraint)
    print(str(error).split(": ", 1)[-1])
print("state:", semantic(db.new_transaction()).get(first).state)
_expect("""
["Each Sales order's state changes from A to H, X or C, and from H to A or X; X and C are final."]
refused: erp.SalesOrder.state.transitions
X -> A is not a transition of the lifecycle of erp.SalesOrder.state (from X: none, X is a final state)
state: X
""")

# -- 13-richer-models.md, line 572 ----------------------------------------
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
_expect("""
Each Sales order has one or more lines: an OrderLine.
Each Sales order's state changes from A to H, X or C, and from H to A or X; X and C are final.
Each Delivery has from 1 to 10 packages: a Package.
order states: structural | carriers: structural
one line per product: structural
a party is abstract: True
""")

# -- 13-richer-models.md, line 607 ----------------------------------------
CARRIERS = ["truck", "rail", "air", "ship"]              # the form's copy

s = semantic(db.new_transaction())
model = s.describe_enumeration("erp.Carrier")
print("the form offers what the model refuses:", sorted(set(CARRIERS) - set(model["values"])), model["level"])
try:
    db.run(lambda tr: semantic(tr).update(shipped, carrier=CARRIERS[-1]))
except ProtoConstraintError as error:
    print("refused:", error.constraint)
_expect("""
the form offers what the model refuses: ['ship'] structural
refused: erp.Delivery.carrier.enumeration
""")

# -- 13-richer-models.md, line 637 ----------------------------------------
try:
    db.run(lambda tr: semantic(tr).audit("erp.OrderLine.key"), attribution={"agent": "carla"})
except ProtoValidationError as error:
    print("refused:", error)
_expect("""
refused: 'erp.OrderLine.key' is an enforced key: the commit refuses what violates it, so there is nothing to audit
""")

# -- 13-richer-models.md, line 666 ----------------------------------------
for state in ("H", "A", "C", "H"):
    try:
        db.run(lambda tr: semantic(tr).update(second, state=state))
        print("now", state)
    except ProtoConstraintError as error:
        print("refused:", str(error).split(": ", 1)[-1])
_expect("""
now H
now A
now C
refused: C -> H is not a transition of the lifecycle of erp.SalesOrder.state (from C: none, C is a final state)
""")

# -- 13-richer-models.md, line 695 ----------------------------------------
db.run(lambda tr: semantic(tr).reclassify(erp["globex"], "erp.Company"), attribution={"agent": "carla"})
print("Globex is", type(semantic(db.new_transaction()).get(erp["globex"]).record).__type_name__)
try:
    db.run(lambda tr: semantic(tr).reclassify(erp["globex"], "erp.Party"))
except ProtoValidationError as error:
    print("refused:", str(error).split("): ", 1)[-1])
space.close()
_expect("""
Globex is erp.Company
refused: the cell is named for 'erp.Company', and holds an entity of that type or one of its subtypes (R260); 'erp.Party' is not one
""")

print("13_richer_models: OK")
