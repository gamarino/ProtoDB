#!/usr/bin/env python3
"""1. Declaring a model

Generated from docs/tutorial/semantic-model/01-declaring-a-model.md by ``python tests/docs/test_markdown_tutorials.py --write-scripts``:
the code below is the chapter's code blocks, verbatim and in order. After the blocks of each output the chapter
shows, ``_expect`` compares what they printed with it, so the script checks every figure the chapter shows,
exits with status 1 on the first difference, and prints "01_declaring_a_model: OK" at the end. Edit the chapter, not this file.

Run it from anywhere: python examples/tutorial/semantic/01_declaring_a_model.py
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


# -- 01-declaring-a-model.md, line 73 ----------------------------------------
from proto_db import MemoryStorage, ObjectSpace
from proto_db.semantic import semantic

space = ObjectSpace(MemoryStorage())
db = space.new_database("erp")
db.run(lambda tr: tr.install_module("erp_model"))

tr = db.new_transaction()
print(tr.installed_modules())
s = semantic(tr)
for entity in s.list_entities():
    print(f"{entity['type_name']:16} {entity['meaning']}")
_expect("""
('base', 'erp_model')
erp.Group        A group of users that share permissions
erp.Membership   A user belongs to a group, in a role
erp.Opportunity  A possible sale to a customer, owned by a user, moving through stages
erp.Person       A contact at a customer company
erp.Quote        An offer sent to a contact for an opportunity, with the terms of that moment
erp.User         A person who signs in to the ERP and owns opportunities
""")

# -- 01-declaring-a-model.md, line 103 ----------------------------------------
print([entity["type_name"] for entity in s.list_entities("deal")], [entity["type_name"] for entity in s.list_entities("sale")])
_expect("""
['erp.Opportunity'] ['erp.Opportunity']
""")

# -- 01-declaring-a-model.md, line 120 ----------------------------------------
described = s.describe("erp.Opportunity")
print(described["meaning"], "| also called:", described["synonyms"])
for attribute in described["attributes"]:
    kind = attribute.get("kind") or f"relation to {attribute['target']} ({attribute['cardinality']})"
    details = {k: attribute[k] for k in ("value_type", "required", "default", "values", "unit") if k in attribute}
    print(f"  {attribute['name']:12} {kind:36} {details}")
print("intents:", [i["name"] for i in described["intents"]], "| constraints:", [c["name"] for c in described["constraints"]])
_expect("""
A possible sale to a customer, owned by a user, moving through stages | also called: ['deal']
  number       field                                {'value_type': 'int', 'required': True}
  title        field                                {'value_type': 'str', 'required': True}
  stage        field                                {'value_type': 'str', 'default': 'lead', 'values': ['lead', 'qualified', 'proposal', 'won', 'lost']}
  amount       field                                {'value_type': 'decimal', 'required': True, 'unit': 'currency:company'}
  probability  field                                {'value_type': 'decimal', 'default': Decimal('0.1')}
  expected     computed                             {'unit': 'currency:company'}
  owner        relation to erp.User (one)           {}
  contact      relation to erp.Person (one)         {}
  quotes       relation to erp.Quote (many)         {}
intents: ['move_to'] | constraints: ['probability_range', 'number.required', 'title.required', 'amount.required']
""")

# -- 01-declaring-a-model.md, line 167 ----------------------------------------
for entity in s.list_entities():
    described = s.describe(entity["type_name"])
    personal = [a["name"] for a in described["attributes"] if a.get("sensitivity") == "personal"]
    if personal:
        print(f"{entity['type_name']:12} personal: {personal}")
_expect("""
erp.Person   personal: ['name']
erp.User     personal: ['name']
""")

# -- 01-declaring-a-model.md, line 186 ----------------------------------------
from proto_db.agent import operations

def load_group(tr):
    s = semantic(tr)
    ann = s.create("erp.User", login="ann", name="Ann Lee")
    sales = s.create("erp.Group", name="sales")
    s.relate("erp.Membership", user=ann, group=sales)
    return ann, sales

ann, sales = db.run(load_group)
members = {"from": ["via", ["cell", sales.name], "memberships"], "select": ["user.login", "user.name"]}   # a query tree
print("agent:  ", [row["values"] for row in operations.query(db, members)["rows"]])
tr.abort()
tr = db.new_transaction()
s = semantic(tr)
print("program:", s.query(members)["rows"])
_expect("""
agent:   [{'user.login': 'ann'}]
program: [{'user.login': 'ann', 'user.name': 'Ann Lee'}]
""")

# -- 01-declaring-a-model.md, line 223 ----------------------------------------
from decimal import Decimal
from proto_db.errors import ProtoConstraintError

def load(number, stage):
    def write(tr):
        s = semantic(tr)
        pat = s.create("erp.Person", name="Pat Doe", company="Globex")
        return s.create("erp.Opportunity", number=number, title="ERP licences", stage=stage,
                        amount=Decimal("12000"), owner=ann, contact=pat)
    return write

try:
    db.run(load("seven", "lead"))
except ProtoConstraintError as refused:
    print(refused.constraint)
    print(str(refused).split(": ", 1)[1])
_expect("""
erp.Opportunity.number.value_type
a value of the kind 'str' is not a value of the kind 'int' that erp.Opportunity.number declares; its value type is enforced (the structural rule erp.Opportunity.number.value_type)
""")

# -- 01-declaring-a-model.md, line 255 ----------------------------------------
try:
    db.run(load(7, "maybe"))
except ProtoConstraintError as refused:
    print("refused:", refused.constraint)
odd = db.run(load(7, "lead"))
db.run(lambda tr: semantic(tr).relate("erp.Membership", user=semantic(tr).create("erp.User", login="bob", name="Bob"),
                                      group=sales, role="owner"))
tr.abort()
tr = db.new_transaction()
s = semantic(tr)
print(sorted((row["user.login"], row["role"]) for row in
             s.query({"from": ["via", ["cell", sales.name], "memberships"], "select": ["user.login", "role"]})["rows"]))
for type_name, name in (("erp.Opportunity", "stage"), ("erp.Membership", "role")):
    field = next(a for a in s.describe(type_name)["attributes"] if a["name"] == name)
    print(f"{type_name}.{name}: values enforced {field['values_enforced']}")
print(next(a["value_type_enforced"] for a in s.describe("erp.Opportunity")["attributes"] if a["name"] == "number"))
_expect("""
refused: erp.Opportunity.stage.enumeration
[('ann', 'member'), ('bob', 'owner')]
erp.Opportunity.stage: values enforced True
erp.Membership.role: values enforced False
True
""")

# -- 01-declaring-a-model.md, line 295 ----------------------------------------
db.run(lambda tr: semantic(tr).update(odd, amount=15000))
tr.abort()
tr = db.new_transaction()
amount = semantic(tr).get(odd).amount
print(type(amount).__name__, amount)
try:
    db.run(lambda tr: semantic(tr).update(odd, amount=15000.5))
except ProtoConstraintError as refused:
    print("refused:", refused.constraint)
_expect("""
Decimal 15000
refused: erp.Opportunity.amount.value_type
""")

# -- 01-declaring-a-model.md, line 326 ----------------------------------------
DATA_DICTIONARY = {"erp.Opportunity": ["number", "title", "stage", "amount", "probability", "expected",
                                       "owner", "contact", "quotes"]}           # written by hand, once

tr.abort()
db.run(lambda tr: tr.install_module("erp_forecast"))                           # another team's module
tr = db.new_transaction()
s = semantic(tr)
catalog = [a["name"] for a in s.describe("erp.Opportunity")["attributes"]]
print("the dictionary misses:", sorted(set(catalog) - set(DATA_DICTIONARY["erp.Opportunity"])))
print("the catalog's label of title:", next(a["label"] for a in s.describe("erp.Opportunity")["attributes"]
                                            if a["name"] == "title"))
_expect("""
the dictionary misses: ['close_date']
the catalog's label of title: {'und': 'Subject'}
""")

# -- 01-declaring-a-model.md, line 362 ----------------------------------------
for entity in s.list_entities("contact"):
    print(f"{entity['type_name']:14} {entity['meaning']}")
contact = next(a for a in s.describe("erp.Opportunity")["attributes"] if a["name"] == "contact")
print("an opportunity's contact:", contact["target"])
_expect("""
erp.KeyContact A contact at a customer with whom the company agreed a service level
erp.Person     A contact at a customer company
erp.Quote      An offer sent to a contact for an opportunity, with the terms of that moment
an opportunity's contact: erp.Person
""")

# -- 01-declaring-a-model.md, line 393 ----------------------------------------
amount = next(a for a in s.describe("erp.Opportunity")["attributes"] if a["name"] == "amount")
print(amount["unit"], "|", amount["meaning"])
_expect("""
currency:company | The amount of the sale if it is won
""")

# -- 01-declaring-a-model.md, line 417 ----------------------------------------
expected = next(a for a in s.describe("erp.Opportunity")["attributes"] if a["name"] == "expected")
print(expected["kind"], expected["expression"]["ast"])
tr.abort()
space.close()
_expect("""
computed ['*', ['attr', 'amount'], ['attr', 'probability']]
""")

print("01_declaring_a_model: OK")
