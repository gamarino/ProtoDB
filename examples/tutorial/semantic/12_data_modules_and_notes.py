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


# -- 12-data-modules-and-notes.md, line 20 ----------------------------------------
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

# -- 12-data-modules-and-notes.md, line 63 ----------------------------------------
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

# -- 12-data-modules-and-notes.md, line 105 ----------------------------------------
def ship(tr):
    return semantic(tr).extend("erp.Opportunity", elements=[{"name": "ship", "meaning": "Ship the order"}])

try:
    db.run(ship, attribution={"agent": "carla"})
except ProtoValidationError as error:
    print("refused:", str(error).split(": ", 2)[-1])
_expect("""
refused: 'ship' is an intent: a data module declares no behaviour (an intent's implementation is code)
""")

# -- 12-data-modules-and-notes.md, line 161 ----------------------------------------
def retype(tr):
    return semantic(tr).extend("erp.Opportunity", elements=[{"name": "amount", "kind": "field", "value_type": "int"}])

try:
    db.run(retype, attribution={"agent": "carla"})
except ProtoValidationError as error:
    print("refused:", str(error).split(": ", 3)[-1].split(", and")[0])
_expect("""
refused: its field 'value_type' is 'decimal'
""")

# -- 12-data-modules-and-notes.md, line 193 ----------------------------------------
from datetime import date

def propose_visits(tr):
    return semantic(tr).declare_type("erp.SiteVisit", module="field_ops", entity={"meaning": "A visit to a client's site"},
                                     elements=[
        {"name": "day", "kind": "field", "value_type": "date", "required": True},
        {"name": "minutes", "kind": "field", "value_type": "int"},
        {"name": "opportunity", "target": "erp.Opportunity", "cardinality": "0..1", "inverse": "visits",
         "inverse_cardinality": "many"},
        {"name": "positive_minutes", "scope": "entity",
         "expression": {"ast": [">", ["attr", "minutes"], ["const", 0]]}}])

proposal = db.run(propose_visits, attribution={"agent": "claude", "on_behalf_of": "carla"})
db.run(lambda tr: semantic(tr).accept(proposal), attribution={"agent": "carla"})
db.run(lambda tr: semantic(tr).create("erp.SiteVisit", day=date(2026, 9, 14), minutes=90, opportunity=licences))

tr = db.new_transaction()
s = semantic(tr)
print(s.query({"from": ["via", ["cell", licences.name], "visits"], "select": ["day", "minutes"]})["rows"])
print(s.describe("erp.SiteVisit")["provenance"][0])
tr.abort()
_expect("""
[{'day': datetime.date(2026, 9, 14), 'minutes': 90}]
data:field_ops
""")

# -- 12-data-modules-and-notes.md, line 230 ----------------------------------------
def too_short(tr):
    semantic(tr).create("erp.SiteVisit", day=date(2026, 9, 15), minutes=0)

try:
    db.run(too_short)
except ProtoValidationError as error:
    print("refused:", type(error).__name__)
_expect("""
refused: ProtoConstraintError
""")

# -- 12-data-modules-and-notes.md, line 265 ----------------------------------------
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

# -- 12-data-modules-and-notes.md, line 297 ----------------------------------------
def typo(tr):
    semantic(tr).update(licences, amout=Decimal("1"))

try:
    db.run(typo)
except ProtoValidationError as error:
    print("refused:", str(error).split(": ", 1)[-1])
_expect("""
refused: 'erp.Opportunity' has no attribute or role 'amout'
""")

# -- 12-data-modules-and-notes.md, line 323 ----------------------------------------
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
_expect("""
{'erp.Opportunity': {'region': 1}}
EMEA {'region': 'EMEA'}
""")

# -- 12-data-modules-and-notes.md, line 363 ----------------------------------------
tr = db.new_transaction()
s = semantic(tr)
for name in ("competitor", "large", "region"):
    element = next(a for a in s.describe("erp.Opportunity")["attributes"] if a["name"] == name)
    module, statement = element["provenance"][0], element["provenance"][1]
    accepted = next(st for st in s.statements(kind="data_extension") if st["id"] == statement)
    print(f"{name:10} {element['kind']:8} from {module:15} accepted by {accepted['attribution']['agent']}")
print("still notes:", s.notes_usage("erp.Opportunity"))
tr.abort()
_expect("""
competitor field    from data:sales_q3   accepted by carla
large      computed from data:sales_q3   accepted by carla
region     field    from data:regions    accepted by carla
still notes: {'erp.Opportunity': {'region': 1}}
""")

# -- 12-data-modules-and-notes.md, line 392 ----------------------------------------
SPREADSHEET = {1: "EMEA"}                         # deal number -> region, kept by hand

db.run(lambda tr: semantic(tr).update(licences, region="APAC"), attribution={"agent": "ann"})
tr = db.new_transaction()
s = semantic(tr)
print("spreadsheet:", SPREADSHEET[s.get(licences).number])
answer = s.query({"from": ["extent", "erp.Opportunity"],
                  "aggregate": ["sum", ["attr", "amount"]], "group_by": [["attr", "region"]]})
print("the model:  ", answer["rows"], "at version", answer["version"]["number"])
tr.abort()
_expect("""
spreadsheet: EMEA
the model:   [{'group': ['APAC'], 'sum': Decimal('12000')}] at version 14
""")

# -- 12-data-modules-and-notes.md, line 423 ----------------------------------------
RULE = {"name": "large_names_competitor", "scope": "entity", "enforced": False, "level": "warned",
        "meaning": "A large deal names its competitor",
        "expression": {"ast": ["or", ["not", ["attr", "large"]], ["not", ["is_missing", ["attr", "competitor"]]]]}}
reminder = db.run(lambda tr: semantic(tr).extend("erp.Opportunity", module="sales_q3_rules", elements=[RULE]),
                  attribution={"agent": "ann"})
db.run(lambda tr: semantic(tr).accept(reminder), attribution={"agent": "carla"})

def big_deal(tr):
    s = semantic(tr)
    owner = s.get(licences).owner
    s.create("erp.Opportunity", number=2, title="Data centre", amount=Decimal("40000"), owner=owner.entity,
             contact=s.get(licences).contact.entity)

db.run(big_deal, attribution={"agent": "ann"})
tr = db.new_transaction()
s = semantic(tr)
print([line for line in s.verbalization("erp.Opportunity") if "large_names_competitor" in line])
print([(report["rule"], len(report["violators"])) for report in s.commit_report()])
tr.abort()
_expect("""
['Rule large_names_competitor (warned): A large deal names its competitor.']
[('erp.Opportunity.large_names_competitor', 1)]
""")

# -- 12-data-modules-and-notes.md, line 459 ----------------------------------------
def required(tr):
    return semantic(tr).extend("erp.Opportunity", elements=[
        {"name": "competitor", "kind": "field", "value_type": "str", "required": True}])

try:
    db.run(required, attribution={"agent": "carla"})
except ProtoValidationError as error:
    print("refused:", str(error).split(": ", 3)[-1])
_expect("""
refused: its field 'required' is False, and the extension states True
""")

# -- 12-data-modules-and-notes.md, line 495 ----------------------------------------
def misspelt(tr):
    s = semantic(tr)
    deal = s.query({"from": ["extent", "erp.Opportunity"],
                    "where": ["==", ["attr", "number"], ["const", 2]]}, members=True)["members"][0]
    s.get(deal.entity).note("regoin", "LATAM")

db.run(misspelt, attribution={"agent": "claude", "on_behalf_of": "ann"})
print(db.run(lambda tr: semantic(tr).notes_usage("erp.Opportunity")))
space.close()
_expect("""
{'erp.Opportunity': {'region': 1, 'regoin': 1}}
""")

print("12_data_modules_and_notes: OK")
