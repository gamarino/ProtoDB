#!/usr/bin/env python3
"""16. Who may see what, and who answers for it

Generated from docs/tutorial/semantic-model/16-who-may-see-what.md by ``python tests/docs/test_markdown_tutorials.py --write-scripts``:
the code below is the chapter's code blocks, verbatim and in order. After the blocks of each output the chapter
shows, ``_expect`` compares what they printed with it, so the script checks every figure the chapter shows,
exits with status 1 on the first difference, and prints "16_who_may_see_what: OK" at the end. Edit the chapter, not this file.

Run it from anywhere: python examples/tutorial/semantic/16_who_may_see_what.py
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


# -- 16-who-may-see-what.md, line 29 ----------------------------------------
from decimal import Decimal

from proto_db import MemoryStorage, ObjectSpace
from proto_db.semantic import semantic

space = ObjectSpace(MemoryStorage())
db = space.new_database("erp")
for name in ("erp_model", "erp_sales", "erp_scopes"):
    db.run(lambda tr, name=name: tr.install_module(name))

def load(tr):
    s = semantic(tr)
    north = s.create("erp.BusinessUnit", name="North", sales_basis="orders")
    south = s.create("erp.BusinessUnit", name="South", sales_basis="orders")
    ann = s.create("erp.User", login="ann", name="Ann Lee")
    bob = s.create("erp.User", login="bob", name="Bob Ruiz")
    pat = s.create("erp.Person", name="Pat Doe", company="Globex")
    deals = {}
    for number, owner, amount, stage in ((1, ann, "12000", "proposal"), (2, ann, "3000", "won"),
                                         (3, bob, "8000", "won"), (4, bob, "500", "lead")):
        deals[number] = s.create("erp.Opportunity", number=number, title=f"deal {number}", amount=Decimal(amount),
                                 stage=stage, owner=owner, contact=pat)
    globex = s.create("erp.Company", name="Globex")
    pump = s.create("erp.Product", name="Pump")
    orders = {}
    for number, unit, deal, price in ((101, north, deals[2], "250"), (201, south, deals[3], "900")):
        order = s.create("erp.SalesOrder", number=number, customer=globex, contact=pat, opportunity=deal,
                         business_unit=unit)
        s.relate("erp.OrderLine", order=order, product=pump, quantity=Decimal(1), agreed_price=Decimal(price))
        orders[number] = order
    return {"north": north, "south": south, "ann": ann, "bob": bob, "deals": deals, "orders": orders}

erp = db.run(load, attribution={"agent": "loader"})

tr = db.new_transaction()
s = semantic(tr)
print(len(s.query({"from": ["extent", "erp.Opportunity"]})["rows"]), "deals,",
      len(s.query({"from": ["extent", "erp.SalesOrder"]})["rows"]), "orders")
tr.abort()
_expect("""
4 deals, 2 orders
""")

# -- 16-who-may-see-what.md, line 128 ----------------------------------------
from proto_db.semantic import scopes

def people(tr):
    s = semantic(tr)
    sales = scopes.create_role(s, "sales", ["erp.Opportunity", "erp.Quote", "erp.SalesOrder", "erp.OrderLine",
                                            "erp.User", "erp.Person", "erp.Company"])
    ann_person = scopes.create_principal(s, "ann", kind="person", roles=[sales], bindings={"owner": [erp["ann"]]})
    assistant = scopes.create_principal(s, "ann-assistant", kind="agent", roles=[sales],
                                        bindings={"owner": [erp["ann"]]}, answerable=ann_person)
    south = scopes.create_principal(s, "south-assistant", kind="agent", roles=[sales],
                                    bindings={"company": [erp["south"]]})
    return {"ann": ann_person, "assistant": assistant, "south": south, "sales": sales}

who = db.run(people, attribution={"agent": "dana"})

tr = db.new_transaction()
s = semantic(tr, principal=who["assistant"])
answer = s.query({"from": ["extent", "erp.Opportunity"], "select": ["number", "stage", "amount"],
                  "order_by": [[["attr", "number"], "asc"]]})
for row in answer["rows"]:
    print(row)
print(answer["explain"]["scope"])
tr.abort()
_expect("""
{'number': 1, 'stage': 'proposal', 'amount': Decimal('12000')}
{'number': 2, 'stage': 'won', 'amount': Decimal('3000')}
[{'served_by': 'inverse', 'dimension': 'owner', 'key': 'owner', 'index': 'erp.User.opportunities'}]
""")

# -- 16-who-may-see-what.md, line 168 ----------------------------------------
tr = db.new_transaction()
s = semantic(tr, principal=who["assistant"])
try:
    s.get(erp["deals"][3])                       # Bob's deal
except Exception as error:
    print(str(error).replace(erp["deals"][3].name, "<Bob's deal>"))
bob = s.get(erp["bob"])                          # users are shared ...
print(bob.login, len(s.navigate(bob, "opportunities")), bob.pipeline)   # ... his deals are not Ann's to see
tr.abort()
_expect("""
get: the cell '<Bob's deal>' does not exist
bob 0 0
""")

# -- 16-who-may-see-what.md, line 196 ----------------------------------------
import datetime

expires = datetime.datetime(2030, 1, 1, tzinfo=datetime.timezone.utc)
identifier, secret = db.run(lambda tr: scopes.issue_credential(semantic(tr), who["south"], expires=expires),
                            attribution={"agent": "dana"})
caller = scopes.authenticate(db, identifier, secret)
print(caller.principal == who["south"], caller.credential == identifier)
try:
    scopes.authenticate(db, identifier, "a guess")
except Exception as error:
    print(error)
_expect("""
True True
The key presented does not authenticate a principal
""")

# -- 16-who-may-see-what.md, line 222 ----------------------------------------
from proto_db.agent import operations

me = operations.whoami(db, principal=caller)
print(me["name"], me["kind"], me["unbound"], me["withheld"])
print(len(me["readable"]), [name for name in sorted(me["readable"]) if name in ("erp.KeyAccount", "erp.Distributor")])

rows = operations.query(db, {"from": ["extent", "erp.SalesOrder"], "select": ["number", "total", "lines"]},
                        principal=caller)["rows"]
print([row["values"] for row in rows])
listed = operations.list_entities(db, "order", principal=caller)
print({entity["type_name"]: len(entity["cells"]) for entity in listed["entities"]})
_expect("""
south-assistant agent ['owner'] ['personal', 'secret']
9 ['erp.Distributor', 'erp.KeyAccount']
[{'number': 201, 'total': '900', 'lines': {'collection': 'list', 'count': 1}}]
{'erp.Delivery': 0, 'erp.Invoice': 0, 'erp.OrderLine': 0, 'erp.SalesOrder': 1}
""")

# -- 16-who-may-see-what.md, line 252 ----------------------------------------
try:
    operations.query(db, {"from": ["root", "anything"]}, raw=True, principal=caller)
except Exception as error:
    print(operations.refusal(error)["code"])
_expect("""
scope.raw_refused
""")

# -- 16-who-may-see-what.md, line 269 ----------------------------------------
statement = operations.propose(db, {"kind": "example", "subject": "erp.SalesOrder", "value": {"en": "order 201"}},
                               attribution={"agent": "sales-assistant", "on_behalf_of": "dana"},
                               principal=caller)["id"]
[entry] = operations.history(db, statement)["statements"]
print(entry["attribution"])
print({key: entry["authenticated"][key] for key in ("name", "agent_mismatch")},
      entry["authenticated"]["credential"] == identifier)
print(db.history()[0].authenticated["principal"] == who["south"].name)
_expect("""
{'agent': 'sales-assistant', 'on_behalf_of': 'dana'}
{'name': 'south-assistant', 'agent_mismatch': True} True
True
""")

# -- 16-who-may-see-what.md, line 291 ----------------------------------------
try:
    db.run(lambda tr: None, attribution={"agent": "ann", "principal": who["ann"].name})
except Exception as error:
    print(operations.refusal(error)["code"])
_expect("""
attribution.authenticated_field
""")

# -- 16-who-may-see-what.md, line 311 ----------------------------------------
tr = db.new_transaction()
s = semantic(tr, principal=who["ann"])
try:
    s.update(erp["deals"][1], stage="won")
except Exception as error:
    print(operations.refusal(error)["code"])
tr.abort()
_expect("""
scope.read_only
""")

# -- 16-who-may-see-what.md, line 330 ----------------------------------------
db.run(lambda tr: semantic(tr).update(erp["deals"][1], stage="won"), principal=who["ann"])
authenticated = db.history()[0].authenticated
print(authenticated["principal"] == who["ann"].name, authenticated["answerable"], authenticated["credential"])
_expect("""
True None None
""")

# -- 16-who-may-see-what.md, line 346 ----------------------------------------
tr = db.new_transaction()
print(semantic(tr).describe("erp.SalesOrder")["known_disclosures"])
tr.abort()
_expect("""
[{'kind': 'unique_across_slices', 'key': ['number']}]
""")

# -- 16-who-may-see-what.md, line 365 ----------------------------------------
from proto_db.errors import ProtoConstraintError

def refusal_over(deal):
    try:
        db.run(lambda tr: semantic(tr).update(deal, probability=Decimal(2)))
    except ProtoConstraintError as error:
        return operations.refusal(error, db=db, principal=who["assistant"])

for number in (1, 3):
    shown = refusal_over(erp["deals"][number])
    print(number, shown["code"], shown["entity"] == erp["deals"][number].name, shown["values"])
    print("  ", shown["message"])
_expect("""
1 rule.invariant True {'probability': '2'}
   The probability 2 is not between 0 and 1
3 rule.invariant False None
   A rule refused the call over a record this caller does not read
""")

# -- 16-who-may-see-what.md, line 401 ----------------------------------------
tree = {"from": ["via", ["cell", erp["bob"].name], "opportunities"], "aggregate": ["count"]}
tr = db.new_transaction()
unscoped = semantic(tr).query(tree)
scoped = semantic(tr, principal=who["assistant"]).query(tree)
print(unscoped["rows"], unscoped["explain"]["plan"]["rows"])
print(scoped["rows"], scoped["explain"]["plan"])
tr.abort()
_expect("""
[{'count': 2}] 2
[{'count': 0}] {'plan': 'CollectionScan', 'collection': 'Set', 'indexes': [], 'children': []}
""")

# -- 16-who-may-see-what.md, line 424 ----------------------------------------
pipeline = {"from": ["extent", "erp.User"], "where": ["==", ["attr", "login"], ["const", "bob"]],
            "select": ["pipeline"]}
mine = {"from": ["extent", "erp.User"], "where": ["==", ["attr", "login"], ["const", "ann"]],
        "select": ["pipeline"]}
for tree in (pipeline, mine):
    answer = operations.query(db, tree, principal=who["assistant"])
    print([row["values"] for row in answer["rows"]], [(c["kind"], c["types"]) for c in answer["caveats"]])
print("caveats" in operations.query(db, pipeline))
print(operations.SLICE_NOTE)
_expect("""
[{'pipeline': '0'}] [('computed_in_slice', ['erp.Opportunity'])]
[{'pipeline': '15000'}] [('computed_in_slice', ['erp.Opportunity'])]
False
A figure over the records you may read, not over the whole database: a 0 or a low figure says nothing about records outside your slice, and is not a fact about everyone's.
""")

# -- 16-who-may-see-what.md, line 454 ----------------------------------------
db.run(lambda tr: tr.install_module("erp_rules"))

def exempt(deal, reason):
    proposal = db.run(lambda tr: semantic(tr).propose("rule_exception", "erp.Opportunity.amount_cap",
                                                       (deal.name, reason)), attribution={"agent": "dana"})
    db.run(lambda tr: semantic(tr).accept(proposal), attribution={"agent": "dana"})

exempt(erp["deals"][1], "Ann's framework agreement")
exempt(erp["deals"][3], "Bob's framework agreement")
for reader in (None, who["assistant"]):
    entries = operations.history(db, "erp.Opportunity.amount_cap", principal=reader)["statements"]
    print([(entry["status"], entry["value"][1]) for entry in entries])
_expect("""
[('proposed', "Ann's framework agreement"), ('accepted', "Ann's framework agreement"), ('proposed', "Bob's framework agreement"), ('accepted', "Bob's framework agreement")]
[('proposed', "Ann's framework agreement"), ('accepted', "Ann's framework agreement")]
""")

# -- 16-who-may-see-what.md, line 486 ----------------------------------------
for reader in (None, caller):
    found = operations.check_answerable(db, ["order", "invoice"], principal=reader)
    print(found["answerable"], found["unmatched"])
_expect("""
True []
False ['invoice']
""")

# -- 16-who-may-see-what.md, line 503 ----------------------------------------
numbers = {deal.name: number for number, deal in erp["deals"].items()}
token, pages = None, []
while True:
    page = operations.list_entities(db, "opportunity", limit=1, after=token, principal=who["assistant"])
    pages.append([numbers[name] for entity in page["entities"] for name in entity["cells"]])
    token = page["next"]
    if token is None:
        break
print(len(pages), sorted(number for page in pages for number in page))  # pages come in cell-name order
_expect("""
2 [1, 2]
""")

# -- 16-who-may-see-what.md, line 536 ----------------------------------------
import logging

db.run(lambda tr: tr.install_module("erp_collectors"))

def bill(tr):
    s = semantic(tr)
    unit = {101: erp["north"], 201: erp["south"]}
    return {number: s.create("erp.Invoice", number=number, amount=Decimal(amount), order=erp["orders"][order],
                             business_unit=unit[order], **({"collector": collector} if collector else {}))
            for number, amount, order, collector in ((1, "250", 101, "ann"), (2, "900", 201, "bob"),
                                                     (3, "100", 101, None))}

invoices = db.run(bill, attribution={"agent": "loader"})

# -- 16-who-may-see-what.md, line 556 ----------------------------------------
class Shown(logging.Handler):
    def emit(self, record):
        print(record.getMessage().replace(invoices[3].name, "<invoice 3>"))

logging.getLogger("proto_db.semantic.scopes").addHandler(Shown())
db.run(lambda tr: tr.install_module("erp_collector_scope"))
logging.getLogger("proto_db.semantic.scopes").handlers.clear()
_expect("""
The scope key 'collector' of erp.Invoice (dimension 'owner'): 1 of 3 stored records have no value, so a caller bound on 'owner' does not read them (first: <invoice 3>); give them a value, or declare absent='shared'
""")

# -- 16-who-may-see-what.md, line 576 ----------------------------------------
def collections(tr):
    s = semantic(tr)
    role = scopes.create_role(s, "collections", ["erp.Invoice"])
    return scopes.create_principal(s, "ann-collections", kind="agent", roles=[role], bindings={"owner": ["ann"]})

collector = db.run(collections, attribution={"agent": "dana"})

def collected():
    tr = db.new_transaction()
    try:
        answer = semantic(tr, principal=collector).query({"from": ["extent", "erp.Invoice"], "select": ["number"]})
        return sorted(row["number"] for row in answer["rows"]), answer["explain"]["scope"][0]["served_by"]
    finally:
        tr.abort()

print(collected())
_expect("""
([1], 'scope_index')
""")

# -- 16-who-may-see-what.md, line 604 ----------------------------------------
def import_tool(tr):
    record = tr.get_mutable(invoices[3].name)
    tr.set_mutable(invoices[3].name, record.with_(collector="ann"))

db.run(import_tool)
print(collected())
print(db.run(lambda tr: scopes.rebuild_scope_index(tr, semantic(tr).catalog())))
_expect("""
([1, 3], 'scope_index')
0
""")

# -- 16-who-may-see-what.md, line 661 ----------------------------------------
def bob_assistant(tr):
    s = semantic(tr)
    return scopes.create_principal(s, "bob-assistant", kind="agent", roles=[who["sales"]],
                                   bindings={"owner": [erp["bob"]]})

bobs = db.run(bob_assistant, attribution={"agent": "dana"})
tr = db.new_transaction()
print(sorted(row["number"] for row in semantic(tr, principal=bobs).query(
    {"from": ["extent", "erp.Opportunity"], "select": ["number"]})["rows"]))
tr.abort()

total = {"from": ["extent", "erp.Opportunity"], "aggregate": ["sum", ["attr", "amount"]]}
tr = db.new_transaction()
print(semantic(tr, principal=who["assistant"]).query(total)["rows"], semantic(tr).query(total)["rows"])
tr.abort()

north_order = erp["orders"][101].name
tr = db.new_transaction()
print(semantic(tr, principal=who["south"]).query({"from": ["via", ["cell", north_order], "lines"]})["rows"])
tr.abort()
try:
    operations.query(db, {"from": ["via", ["cell", north_order], "lines"]}, principal=caller)
except Exception as error:
    print(operations.refusal(error)["code"])

entries = operations.history(db, "erp.Opportunity.amount_cap", principal=bobs)["statements"]
print(sorted({entry["value"][1] for entry in entries}))

db.run(lambda tr: tr.remove_mutable(invoices[1].name))
tr = db.new_transaction()
print(collected(), [name for name in tr.mutable_names()
                    if name.startswith(scopes.MARKER_PREFIX) and name.endswith(invoices[1].name)])
tr.abort()
_expect("""
[3, 4]
[{'sum': Decimal('15000')}] [{'sum': Decimal('23500')}]
[]
query.unknown_origin
["Bob's framework agreement"]
([3], 'scope_index') []
""")

print("16_who_may_see_what: OK")
