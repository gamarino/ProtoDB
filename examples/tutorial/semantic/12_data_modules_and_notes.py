#!/usr/bin/env python3
"""12. Data modules and notes

Generated from docs/tutorial/semantic-model/12-data-modules-and-notes.md by ``python tests/docs/test_markdown_tutorials.py --write-scripts``:
the code below is the chapter's code blocks, verbatim and in order. After the blocks of each output the chapter
shows, ``_expect`` compares what they printed with it, so the script checks every figure the chapter shows,
exits with status 1 on the first difference, and prints "12_data_modules_and_notes: OK" at the end. Edit the chapter, not this file.

Run it from anywhere: python examples/tutorial/semantic/12_data_modules_and_notes.py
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


# -- 12-data-modules-and-notes.md, line 15 ----------------------------------------
from decimal import Decimal

from proto_db import MemoryStorage, ObjectSpace, ProtoValidationError
from proto_db.semantic import semantic

space = ObjectSpace(MemoryStorage())
db = space.new_database("erp")
db.run(lambda tr: tr.install_module("erp_model"))

def load(tr):
    s = semantic(tr)
    ann = s.create("erp.User", login="ann", name="Ann Lee")
    pat = s.create("erp.Person", name="Pat Doe", company="Globex")
    return s.create("erp.Opportunity", number=1, title="ERP licences", amount=Decimal("12000"),
                    owner=ann, contact=pat)

licences = db.run(load)

# -- 12-data-modules-and-notes.md, line 58 ----------------------------------------
def propose_competitor(tr):
    return semantic(tr).extend("erp.Opportunity", module="sales_q3", elements=[
        {"name": "competitor", "kind": "field", "value_type": "str",
         "meaning": "The vendor we are competing against"},
        {"name": "large", "kind": "computed", "value_type": "bool", "expression": "amount >= 10000"}])

proposal = db.run(propose_competitor, attribution={"agent": "claude", "on_behalf_of": "carla"})
db.run(lambda tr: semantic(tr).accept(proposal), attribution={"agent": "carla"})

def record(tr):
    s = semantic(tr)
    s.update(licences, competitor="Initech")
    deal = s.get(licences)
    return deal.competitor, deal.large

print(db.run(record))
tr = db.new_transaction()
competitor = next(a for a in semantic(tr).describe("erp.Opportunity")["attributes"] if a["name"] == "competitor")
print(competitor["provenance"][0], competitor["meaning"])
tr.abort()
_expect("""
('Initech', True)
data:sales_q3 The vendor we are competing against
""")

# -- 12-data-modules-and-notes.md, line 100 ----------------------------------------
def ship(tr):
    return semantic(tr).extend("erp.Opportunity", elements=[{"name": "ship", "meaning": "Ship the order"}])

try:
    db.run(ship, attribution={"agent": "carla"})
except ProtoValidationError as error:
    print("refused:", str(error).split(": ", 2)[-1])
_expect("""
refused: 'ship' is an intent: a data module declares no behaviour (an intent's implementation is code)
""")

# -- 12-data-modules-and-notes.md, line 139 ----------------------------------------
def retype(tr):
    return semantic(tr).extend("erp.Opportunity", elements=[{"name": "amount", "kind": "field", "value_type": "int"}])

try:
    db.run(retype, attribution={"agent": "carla"})
except ProtoValidationError as error:
    print("refused:", str(error).split(": ", 3)[-1].split(", and")[0])
_expect("""
refused: its field 'value_type' is 'decimal'
""")

# -- 12-data-modules-and-notes.md, line 172 ----------------------------------------
def annotate(tr):
    s = semantic(tr)
    s.get(licences).note("region", "EMEA")

db.run(annotate, attribution={"agent": "claude", "on_behalf_of": "ann"})
tr = db.new_transaction()
deal = semantic(tr).get(licences)
print(deal.notes())
print(deal.region)
tr.abort()
_expect("""
{'region': 'EMEA'}
None
""")

# -- 12-data-modules-and-notes.md, line 204 ----------------------------------------
def typo(tr):
    semantic(tr).update(licences, amout=Decimal("1"))

try:
    db.run(typo)
except ProtoValidationError as error:
    print("refused:", str(error).split(": ", 1)[-1])
_expect("""
refused: 'erp.Opportunity' has no attribute or role 'amout'
""")

# -- 12-data-modules-and-notes.md, line 230 ----------------------------------------
print(db.run(lambda tr: semantic(tr).notes_usage("erp.Opportunity")))

carla = {"agent": "carla"}
def declare_region(tr):
    return semantic(tr).extend("erp.Opportunity", module="regions", elements=[
        {"name": "region", "kind": "field", "value_type": "str", "meaning": "The sales region"}])

declared = db.run(declare_region, attribution=carla)
db.run(lambda tr: semantic(tr).accept(declared), attribution=carla)
promotion = db.run(lambda tr: semantic(tr).declare_migration("promote_note", "erp.Opportunity.region"),
                   attribution=carla)
db.run(lambda tr: semantic(tr).accept(promotion), attribution=carla)
tr = db.new_transaction()
deal = semantic(tr).get(licences)
print(deal.region, deal.notes())
tr.abort()
space.close()
_expect("""
{'erp.Opportunity': {'region': 1}}
EMEA {'region': 'EMEA'}
""")

print("12_data_modules_and_notes: OK")
