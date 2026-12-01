#!/usr/bin/env python3
"""6. Schema evolution

Generated from docs/tutorial/semantic-model/06-schema-evolution.md by ``python tests/docs/test_markdown_tutorials.py --write-scripts``:
the code below is the chapter's code blocks, verbatim and in order. After the blocks of each output the chapter
shows, ``_expect`` compares what they printed with it, so the script checks every figure the chapter shows,
exits with status 1 on the first difference, and prints "06_schema_evolution: OK" at the end. Edit the chapter, not this file.

Run it from anywhere: python examples/tutorial/semantic/06_schema_evolution.py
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


# -- 06-schema-evolution.md, line 36 ----------------------------------------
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
    deals = [s.create("erp.Opportunity", number=n, title=f"deal {n}", amount=Decimal(amount), stage=stage,
                      owner=ann, contact=pat)
             for n, amount, stage in ((1, "12000", "proposal"), (2, "3000", "won"), (3, "5000", "won"))]
    return ann, pat, deals

ann, pat, deals = db.run(load)
try:
    db.run(lambda tr: tr.install_module("erp_regions_required"))
except ProtoValidationError as error:
    print("refused:", str(error).split(" (first: ")[0])
db.run(lambda tr: tr.install_module("erp_regions"))

tr = db.new_transaction()
s = semantic(tr)
print(tr.installed_modules())
print("ann won:", s.get(ann).won, "| stored:", s.get(ann).record.has_defined_attr("won"))
print("regions:", [s.get(deal).region for deal in deals])
tr.abort()
_expect("""
refused: The install adds to the stored type 'erp.Opportunity' the required field 'region', which 3 stored entities do not satisfy
('base', 'erp_model', 'erp_regions')
ann won: 8000 | stored: False
regions: [None, None, None]
""")

# -- 06-schema-evolution.md, line 85 ----------------------------------------
db.run(lambda tr: semantic(tr).update(deals[2], amount=Decimal("5500")))
tr = db.new_transaction()
s = semantic(tr)
print("ann won:", s.get(ann).won, "| stored:", s.get(ann).record.has_defined_attr("won"))
tr.abort()
_expect("""
ann won: 8500 | stored: True
""")

# -- 06-schema-evolution.md, line 122 ----------------------------------------
def regions(label):
    tr = db.new_transaction()
    region = semantic(tr).coverage("erp.Opportunity")["attributes"]["region"]
    print(f"{label:16} {region['with_value']} of 3 have a region, from {region['sources']}")
    tr.abort()

regions("before the fill:")
_expect("""
before the fill: 0 of 3 have a region, from {}
""")

# -- 06-schema-evolution.md, line 147 ----------------------------------------
def backfill(tr):
    s = semantic(tr)
    changed = 0
    for opportunity in s.get(ann).opportunities:
        if opportunity.region is None:
            # .entity: the handle of the version's cell
            s.update(opportunity.entity, region="south" if opportunity.number % 2 else "north")
            changed += 1
    return changed

print("backfilled:", db.run(backfill, attribution={"agent": "carla", "activity": "backfill-regions"}))
tr = db.new_transaction()
s = semantic(tr)
print([(s.get(deal).number, s.get(deal).region) for deal in deals])
tr.abort()
regions("after the fill:")
_expect("""
backfilled: 3
[(1, 'south'), (2, 'north'), (3, 'south')]
after the fill:  3 of 3 have a region, from {'carla': 3}
""")

# -- 06-schema-evolution.md, line 188 ----------------------------------------
db.run(lambda tr: semantic(tr).promote("erp.Opportunity.region", reason="Every deal has a region"),
       attribution={"agent": "carla"})

def create_without(tr):
    semantic(tr).create("erp.Opportunity", number=4, title="deal 4", amount=Decimal(1), owner=ann, contact=pat)

try:
    db.run(create_without)
except ProtoValidationError as error:
    print("a new one without a region:", str(error).split(": ", 1)[1])
_expect("""
a new one without a region: 'erp.Opportunity' has the required fields ['region'] with no value; required fields are given at creation
""")

# -- 06-schema-evolution.md, line 222 ----------------------------------------
import tempfile

from proto_db import FileStorage

folder = tempfile.mkdtemp()
with ObjectSpace(FileStorage(folder)) as before:
    files = before.new_database("erp")
    files.run(lambda tr: tr.install_module("erp_model"))
    files.run(lambda tr: tr.install_module("erp_regions"))

    def one_deal(tr):
        s = semantic(tr)
        lee = s.create("erp.User", login="lee", name="Lee Park")
        sam = s.create("erp.Person", name="Sam Roe")
        s.create("erp.Opportunity", number=1, title="deal 1", amount=Decimal(1), region="north", owner=lee,
                 contact=sam)
    files.run(one_deal)
    files.run(lambda tr: semantic(tr).promote("erp.Opportunity.region", reason="Every deal has a region"),
              attribution={"agent": "carla"})

with ObjectSpace(FileStorage(folder)) as after:            # the restart: same files, same erp_regions.py
    files = after.open_database("erp")
    tr = files.new_transaction()
    [region] = [a for a in semantic(tr).describe("erp.Opportunity")["attributes"] if a["name"] == "region"]
    print("after the restart, region required:", region["required"])
    tr.abort()
_expect("""
after the restart, region required: True
""")

# -- 06-schema-evolution.md, line 307 ----------------------------------------
tr = db.new_transaction()
s = semantic(tr)
[tighten] = [st for st in s.statements(kind="migration", status="accepted") if st["value"]["op"] == "tighten"]
by = next(entry.attribution for entry in db.history() if entry.version == tighten["transaction"])
print(tighten["subject"], "| by", by["agent"], "at version", tighten["transaction"], "|", tighten["reason"])
tr.abort()
_expect("""
erp.Opportunity.region | by carla at version 6 | Every deal has a region
""")

# -- 06-schema-evolution.md, line 331 ----------------------------------------
def deal_4(tr):
    s = semantic(tr)
    return s.create("erp.Opportunity", number=4, title="deal 4", amount=Decimal("4000"), region="north",
                    owner=ann, contact=pat)

fourth = db.run(deal_4)
db.run(lambda tr: semantic(tr).update(fourth, stage="won"))
tr = db.new_transaction()
print("ann won:", semantic(tr).get(ann).won)
tr.abort()
_expect("""
ann won: 12500
""")

# -- 06-schema-evolution.md, line 360 ----------------------------------------
db.run(lambda tr: semantic(tr).create("erp.Person", name="Lou Kim"))
try:
    db.run(lambda tr: semantic(tr).promote("erp.Person.company", reason="Every contact has a company"),
           attribution={"agent": "carla"})
except ProtoValidationError as error:
    print("refused:", str(error).split(": ", 1)[-1].split(";")[0])
space.close()
_expect("""
refused: at version 9, 1 violator(s) and 0 exception(s) in force
""")

print("06_schema_evolution: OK")
