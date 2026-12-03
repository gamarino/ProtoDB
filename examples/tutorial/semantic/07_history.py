#!/usr/bin/env python3
"""7. History

Generated from docs/tutorial/semantic-model/07-history.md by ``python tests/docs/test_markdown_tutorials.py --write-scripts``:
the code below is the chapter's code blocks, verbatim and in order. After the blocks of each output the chapter
shows, ``_expect`` compares what they printed with it, so the script checks every figure the chapter shows,
exits with status 1 on the first difference, and prints "07_history: OK" at the end. Edit the chapter, not this file.

Run it from anywhere: python examples/tutorial/semantic/07_history.py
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


# -- 07-history.md, line 17 ----------------------------------------
from decimal import Decimal

from proto_db import MemoryStorage, ObjectSpace, ProtoUserError
from proto_db.semantic import semantic

space = ObjectSpace(MemoryStorage())
db = space.new_database("erp")
db.run(lambda tr: tr.install_module("erp_model"))

def load(tr):
    s = semantic(tr)
    ann = s.create("erp.User", login="ann", name="Ann Lee")
    pat = s.create("erp.Person", name="Pat Doe", company="Globex")
    deal = s.create("erp.Opportunity", number=1, title="ERP licences", amount=Decimal("12000"), owner=ann, contact=pat)
    return ann, deal

ann, deal = db.run(load)
db.run(lambda tr: semantic(tr).invoke(deal, "move_to", stage="qualified"))
db.run(lambda tr: tr.install_module("erp_labels"))                  # behaviour arrives
db.run(lambda tr: semantic(tr).invoke(deal, "move_to", stage="proposal"))
db.run(lambda tr: tr.install_module("erp_crm"))                     # and is refined
db.run(lambda tr: semantic(tr).update(deal, probability=Decimal("0.5")))

for entry in reversed(db.history()):                                # oldest first
    if entry.version < 2:                                           # the empty database, the bare install
        continue
    s = semantic(db.snapshot_at(entry))
    print(entry.version, s.get(deal).stage, s.catalog()["module_set"])
_expect("""
2 lead ['base', 'erp_model']
3 qualified ['base', 'erp_model']
4 qualified ['base', 'erp_labels', 'erp_model']
5 proposal ['base', 'erp_labels', 'erp_model']
6 proposal ['base', 'erp_crm', 'erp_labels', 'erp_model']
7 proposal ['base', 'erp_crm', 'erp_labels', 'erp_model']
""")

# -- 07-history.md, line 64 ----------------------------------------
def as_of(version):
    return db.snapshot_at(next(entry for entry in db.history() if entry.version == version))

for version in (5, 7):
    s = semantic(as_of(version))
    print(version, s.get(deal).stage, "|", s.get(deal).label())
tr = db.new_transaction()
print("now", semantic(tr).get(deal).label())
tr.abort()
_expect("""
5 proposal | #1 ERP licences (proposal)
7 proposal | #1 ERP licences (proposal), expected 6000.0 USD
now #1 ERP licences (proposal), expected 6000.0 USD
""")

# -- 07-history.md, line 92 ----------------------------------------
old = as_of(5)
record = old.get_mutable(deal.name)
print("today's modules: ", record.label())
with old:
    print("the modules of then:", old.get_mutable(deal.name).label())
_expect("""
today's modules:  #1 ERP licences (proposal), expected 1200.0 USD
the modules of then: #1 ERP licences (proposal)
""")

# -- 07-history.md, line 112 ----------------------------------------
db.run(lambda tr: tr.install_module("erp_forecast"))              # version 8: a new field
for version in (7, 8):
    attributes = [a["name"] for a in semantic(as_of(version)).describe("erp.Opportunity")["attributes"]]
    print(version, attributes[-3:])
print("close_date at version 7:", semantic(as_of(7)).get(deal).close_date)
_expect("""
7 ['owner', 'contact', 'quotes']
8 ['contact', 'quotes', 'close_date']
close_date at version 7: None
""")

# -- 07-history.md, line 138 ----------------------------------------
def declares(entry, name):
    if entry.version == 0:                                    # the empty database has no model at all
        return False
    return any(a["name"] == name for a in semantic(db.snapshot_at(entry)).describe("erp.Opportunity")["attributes"])

first = next(entry for entry in reversed(db.history()) if declares(entry, "close_date"))
print("close_date is in the model since version", first.version, "| installed:",
      semantic(db.snapshot_at(first)).catalog()["module_set"])
_expect("""
close_date is in the model since version 8 | installed: ['base', 'erp_crm', 'erp_forecast', 'erp_labels', 'erp_model']
""")

# -- 07-history.md, line 164 ----------------------------------------
tr = db.new_transaction()
read = semantic(tr).version()
tr.abort()
db.run(lambda tr: semantic(tr).update(deal, probability=Decimal("0.9")))

again = semantic(db.snapshot_at(read["ref"]))
print("version", read["number"], "probability then:", again.get(deal).probability)
try:
    again.update(deal, probability=Decimal("0.1"))
except ProtoUserError:
    print("writing through a snapshot: ProtoUserError")
_expect("""
version 8 probability then: 0.5
writing through a snapshot: ProtoUserError
""")

# -- 07-history.md, line 205 ----------------------------------------
exported = {"probability": "0.5"}                                      # the export: a number, no version
kept = {"probability": "0.5", "version": read["ref"]}                  # the report with the version it read
tr = db.new_transaction()
print("now:", semantic(tr).get(deal).probability, "| the export says:", exported["probability"])
tr.abort()
then = semantic(db.snapshot_at(kept["version"]))
print("the kept report checks:", str(then.get(deal).probability) == kept["probability"])
_expect("""
now: 0.9 | the export says: 0.5
the kept report checks: True
""")

# -- 07-history.md, line 244 ----------------------------------------
from proto_db.semantic.statements import in_force

FORECAST = {"from": ["extent", "erp.User"], "aggregate": ["sum", ["attr", "forecast"]]}
OPEN = ["in", ["attr", "stage"], ["const", ["lead", "qualified", "proposal"]]]

def define_forecast(tr):
    s = semantic(tr)
    s.accept(s.propose("defined_concept", "erp.User.forecast", ["sum", "opportunities", ["attr", "amount"], OPEN]),
             reason="the sales team's forecast: the open deals")

def close_a_deal(tr):
    s = semantic(tr)
    lin = s.create("erp.Person", name="Lin Wu", company="Initech")
    s.create("erp.Opportunity", number=2, title="Support", amount=Decimal("8000"), stage="won", owner=ann, contact=lin)

def won_stays_in(tr):
    s = semantic(tr)
    [current] = in_force(s.statements(subject="erp.User.forecast", kind="defined_concept"))
    s.replace(current["id"], ["sum", "opportunities", ["attr", "amount"], ["!=", ["attr", "stage"], ["const", "lost"]]],
              reason="the sales director: a won deal stays in the forecast, so it does not drop when a deal closes")

def new_lead(tr):
    s = semantic(tr)
    s.create("erp.Opportunity", number=3, title="Training", amount=Decimal("2000"), owner=ann,
             contact=s.get(deal).contact)

months = {}
for month, change in (("January", define_forecast), ("February", close_a_deal), ("March", won_stays_in),
                      ("April", new_lead)):
    db.run(change, attribution={"agent": "carla"})
    months[month] = db.history()[0].version                    # the version of the month's report

first = months["January"]
for month, number in months.items():
    answer = semantic(as_of(number)).query({**FORECAST, "since": first})
    changed = [c for c in answer.get("caveats", ()) if c["kind"] == "definition_changed"]
    print(f"{month:9} {answer['rows'][0]['sum']:>6}", *(f"| {c['element']} changed: {c['changed']}" for c in changed))
_expect("""
January    12000
February   12000
March      20000 | erp.User.forecast changed: ['expression']
April      22000 | erp.User.forecast changed: ['expression']
""")

# -- 07-history.md, line 297 ----------------------------------------
march = semantic(as_of(months["March"])).query({**FORECAST, "since": first})
[caveat] = [c for c in march["caveats"] if c["kind"] == "definition_changed"]
print("since version", caveat["since"]["number"], "read at version", caveat["version"]["number"],
      "| paths", caveat["paths"])
for statement in caveat["statements"]:
    print(f"  v{statement['version']['number']} {statement['status']} by {statement['attribution']['agent']}:",
          statement["reason"])
_expect("""
since version 10 read at version 12 | paths ['/aggregate/1']
  v12 replaced by carla: the sales director: a won deal stays in the forecast, so it does not drop when a deal closes
""")

# -- 07-history.md, line 331 ----------------------------------------
seen = set()
for entry in reversed(db.history()):
    modules = set(semantic(db.snapshot_at(entry)).catalog()["module_set"]) if entry.version else set()
    for name in sorted(modules - seen):
        print(f"{name:12} version {entry.version}")
    seen |= modules
_expect("""
base         version 1
erp_model    version 1
erp_labels   version 4
erp_crm      version 6
erp_forecast version 8
""")

# -- 07-history.md, line 359 ----------------------------------------
previous = None
for entry in reversed(db.history()):
    if entry.version < 2:                           # before the deal existed
        continue
    stage = semantic(db.snapshot_at(entry)).get(deal).stage
    if stage != previous:
        print(entry.version, stage)
        previous = stage
_expect("""
2 lead
3 qualified
5 proposal
""")

# -- 07-history.md, line 391 ----------------------------------------
from proto_db import ProtoValidationError

def read(session, version, name):
    """The value of name on version, or a refusal when the model declares no such attribute."""
    type_name = type(version.record).__type_name__
    if name not in {attribute["name"] for attribute in session.describe(type_name)["attributes"]}:
        raise ProtoValidationError(f"{type_name} declares no attribute {name!r}")
    return version[name]

def as_of_value(version, entity, name):
    s = semantic(as_of(version))
    try:
        return read(s, s.get(entity), name)
    except ProtoValidationError:
        return f"not in the model at version {version}"

print(as_of_value(7, deal, "close_date"), "|", as_of_value(8, deal, "close_date"), "|", as_of_value(7, deal, "stage"))
_expect("""
not in the model at version 7 | None | proposal
""")

# -- 07-history.md, line 432 ----------------------------------------
start = months["February"]
for month in ("February", "March", "April"):
    answer = semantic(as_of(months[month])).query({**FORECAST, "since": start})
    print(month, [c["element"] for c in answer.get("caveats", ()) if c["kind"] == "definition_changed"])
forecast = next(a for a in semantic(as_of(start)).describe("erp.User")["attributes"] if a["name"] == "forecast")
print("at February the forecast counted a deal when:", forecast["expression"]["ast"][3])
try:
    semantic(as_of(months["February"])).query({**FORECAST, "since": months["April"]})
except ProtoValidationError as error:
    print("refused:", str(error).split(":")[0])
space.close()
_expect("""
February []
March ['erp.User.forecast']
April ['erp.User.forecast']
at February the forecast counted a deal when: ['in', ['attr', 'stage'], ['const', ['lead', 'qualified', 'proposal']]]
refused: A query's 'since' names version 13, later than the version the query reads (11)
""")

print("07_history: OK")
