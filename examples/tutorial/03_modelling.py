#!/usr/bin/env python3
"""3. Modelling

Generated from docs/tutorial/03-modelling.md by ``python tests/docs/test_markdown_tutorials.py --write-scripts``:
the code below is the chapter's code blocks, verbatim and in order. After the blocks of each output the chapter
shows, ``_expect`` compares what they printed with it, so the script checks every figure the chapter shows,
exits with status 1 on the first difference, and prints "03_modelling: OK" at the end. Edit the chapter, not this file.

Run it from anywhere: python examples/tutorial/03_modelling.py
"""
import os as _os
import sys as _sys

_HERE = _os.path.dirname(_os.path.abspath(__file__))
_REPO = _os.path.normpath(_os.path.join(_HERE, *[_os.pardir] * 2))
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


# -- 03-modelling.md, line 79 ----------------------------------------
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
_expect("""
second creation refused: Mutable 'user:dee' of database 'trial' was changed by a concurrent commit (unit CELL)
Dee One
""")

# -- 03-modelling.md, line 101 ----------------------------------------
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
_expect("""
owner now: Ann Lee-Smith
history: [('lead', 12000, 'import'), ('qualified', 12000, 'ann'), ('proposal', 11500, 'bob')]
""")

# -- 03-modelling.md, line 171 ----------------------------------------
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
_expect("""
('lead', 'qualified', 'proposal', 'won', 'lost')
[(0, 'lead', 'ann', 1000), (1, 'qualified', 'bob', 1037), (2, 'proposal', 'cy', 1074), (3, 'lead', 'ann', 1111)]
[('lead', 334, 1808821), ('proposal', 333, 1795500), ('qualified', 333, 1783179)]
['ann', 'bob'] Bob Ruiz
""")

# -- 03-modelling.md, line 198 ----------------------------------------
with shop.new_transaction() as tr:
    tr.set_mutable("user:bob", tr.get_mutable("user:bob").with_(name="Robert Ruiz"))

tr = shop.new_transaction()
deals = tr.get_root_object("opportunities")
bobs = [deal for deal in deals.values() if deal.owner == erp_app.user("bob")]
print(len(bobs), "opportunities of Bob; their owner's name:", {deal.owner.get(tr).name for deal in bobs})
tr.abort()
_expect("""
333 opportunities of Bob; their owner's name: {'Robert Ruiz'}
""")

# -- 03-modelling.md, line 224 ----------------------------------------
tr = db.new_transaction()
first = tr.get_root_object("opportunities").get_at(1).previous.previous
print(first.stage, first.changed_by, "| owner read through the old version:", first.owner.get(tr).name)
tr.abort()
_expect("""
lead import | owner read through the old version: Ann Lee-Smith
""")

# -- 03-modelling.md, line 333 ----------------------------------------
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
_expect("""
Ann Lee | groups: [('sales', 'manager')]
pipeline: 15000 | expected: [Decimal('1500.0'), Decimal('4000.0'), Decimal('6000.0')]
owner of each: [(1, 'ann'), (2, 'ann'), (3, 'ann')]
A possible sale to a customer, owned by a user, moving through stages
""")

# -- 03-modelling.md, line 388 ----------------------------------------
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
_expect("""
probability 1.5: refused: The probability 1.5 is not between 0 and 1
no amount:       refused: create('erp.Opportunity'): 'erp.Opportunity' has the required fields ['amount'] with no value; required fields are given at creation
stage 'lsot':    refused: create('erp.Opportunity'): 'lsot' is not a value of the enforced enumeration 'erp.Stage' of erp.Opportunity.stage: ['lead', 'qualified', 'proposal', 'won', 'lost']
stage 'qualified': accepted
""")

# -- 03-modelling.md, line 434 ----------------------------------------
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
_expect("""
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
""")

# -- 03-modelling.md, line 493 ----------------------------------------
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
_expect("""
the copies say: ['Bob Ruiz'] in 333 deals
the cell says:  ['Robert Ruiz']
""")

# -- 03-modelling.md, line 538 ----------------------------------------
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
_expect("""
[('qualified', 'import'), ('proposal', 'ann'), ('won', 'cy')]
""")

# -- 03-modelling.md, line 570 ----------------------------------------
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
_expect("""
ann [2, 3, 9] pipeline 3100
bob [1] pipeline 12000
""")

# -- 03-modelling.md, line 604 ----------------------------------------
tr = model.new_transaction()
s = semantic(tr)
for type_name in sorted(s.catalog()["entities"]):
    print(f"{type_name:16} {s.describe(type_name)['meaning']}")
tr.abort()
space.close()
_expect("""
erp.Group        A group of users that share permissions
erp.Membership   A user belongs to a group, in a role
erp.Opportunity  A possible sale to a customer, owned by a user, moving through stages
erp.Person       A contact at a customer company
erp.Quote        An offer sent to a contact for an opportunity, with the terms of that moment
erp.User         A person who signs in to the ERP and owns opportunities
""")

print("03_modelling: OK")
