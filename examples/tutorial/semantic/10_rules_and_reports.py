#!/usr/bin/env python3
"""10. Rules and reports

Generated from docs/tutorial/semantic-model/10-rules-and-reports.md by ``python tests/docs/test_markdown_tutorials.py --write-scripts``:
the code below is the chapter's code blocks, verbatim and in order. After the blocks of each output the chapter
shows, ``_expect`` compares what they printed with it, so the script checks every figure the chapter shows,
exits with status 1 on the first difference, and prints "10_rules_and_reports: OK" at the end. Edit the chapter, not this file.

Run it from anywhere: python examples/tutorial/semantic/10_rules_and_reports.py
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


# -- 10-rules-and-reports.md, line 36 ----------------------------------------
from decimal import Decimal

from proto_db import MemoryStorage, ObjectSpace, ProtoValidationError
from proto_db.semantic import semantic

space = ObjectSpace(MemoryStorage())
db = space.new_database("erp")
db.run(lambda tr: tr.install_module("erp_model"))
db.run(lambda tr: tr.install_module("erp_rules"))

def load(tr):
    s = semantic(tr)
    ann = s.create("erp.User", login="ann", name="Ann Lee")
    pat = s.create("erp.Person", name="Pat Doe", company="Globex")
    return [s.create("erp.Opportunity", number=n, title=f"deal {n}", amount=Decimal(amount), owner=ann, contact=pat)
            for n, amount in ((1, "12000"), (2, "0"), (3, "0"), (4, "30000"))]

deals = db.run(load, attribution={"agent": "loader", "activity": "crm-import"})

# -- 10-rules-and-reports.md, line 119 ----------------------------------------
db.run(lambda tr: semantic(tr).update(deals[3], amount=Decimal("60000")), attribution={"agent": "ann"})

tr = db.new_transaction()
s = semantic(tr)
print(s.get(deals[3]).amount)                     # committed: a warned rule never refuses
for report in s.commit_report():
    print(report["rule"], report["kind"], report["checked"], report["conforming"], len(report["violators"]))
tr.abort()
_expect("""
60000
erp.Opportunity.amount_cap commit 1 0 1
""")

# -- 10-rules-and-reports.md, line 142 ----------------------------------------
mine = db.new_transaction(attribution={"agent": "ann"})
semantic(mine).update(deals[3], title="deal 4, the large one")
mine.commit()
db.run(lambda tr: semantic(tr).update(deals[0], title="deal 1, renamed"), attribution={"agent": "bob"})  # next

entry = next(entry for entry in db.history() if entry.version == mine.committed_version)
print("my commit, version", entry.version, [r["rule"] for r in semantic(db.snapshot_at(entry)).commit_report()])
tr = db.new_transaction()
print("the last commit:   ", [r["rule"] for r in semantic(tr).commit_report()])
tr.abort()
_expect("""
my commit, version 5 ['erp.Opportunity.amount_cap']
the last commit:    []
""")

# -- 10-rules-and-reports.md, line 170 ----------------------------------------
level = db.run(lambda tr: semantic(tr).propose("rule_level", "erp.Opportunity.amount_cap", "audited",
                                               reason="finance reviews large deals monthly"),
               attribution={"agent": "ann"})
db.run(lambda tr: semantic(tr).accept(level), attribution={"agent": "carla"})
tr = db.new_transaction()
print([line for line in semantic(tr).verbalization("erp.Opportunity") if line.startswith("Rule")])
tr.abort()
_expect("""
['Rule probability_range (structural): A probability is between 0 and 1.', 'Rule amount_cap (audited): A deal above 50000 needs a second approval.', 'Rule positive_amount (audited): An opportunity has a positive amount.', 'Rule number.required (structural): Every erp.Opportunity has a value for number.', 'Rule title.required (structural): Every erp.Opportunity has a value for title.', 'Rule amount.required (structural): Every erp.Opportunity has a value for amount.']
""")

# -- 10-rules-and-reports.md, line 205 ----------------------------------------
def accepted(kind, subject, value):
    proposal = db.run(lambda tr: semantic(tr).propose(kind, subject, value), attribution={"agent": "ann"})
    return db.run(lambda tr: semantic(tr).accept(proposal), attribution={"agent": "carla"})

accepted("rule_exception", "erp.Opportunity.amount_cap", (deals[3].name, "approved by the board, 2026-11-20"))
db.run(lambda tr: semantic(tr).update(deals[3], title="deal 4, board approved"), attribution={"agent": "ann"})

tr = db.new_transaction()
s = semantic(tr)
print(s.get(deals[3]).amount, s.commit_report())
exceptions = s.describe("erp.Opportunity")["notes"]["erp.Opportunity.amount_cap"]["rule_exception"]
print([(cell == deals[3].name, reason) for cell, reason in exceptions])
tr.abort()
_expect("""
60000 []
[(True, 'approved by the board, 2026-11-20')]
""")

# -- 10-rules-and-reports.md, line 244 ----------------------------------------
def audit(tr):
    return semantic(tr).audit("erp.Opportunity.positive_amount")

report = db.run(audit, attribution={"agent": "ann", "activity": "audit"})
print(report["rule"], "at version", report["version"], "|", report["checked"], "checked,",
      report["conforming"], "conform,", len(report["violators"]), "violate")
_expect("""
erp.Opportunity.positive_amount at version 11 | 4 checked, 2 conform, 2 violate
""")

# -- 10-rules-and-reports.md, line 270 ----------------------------------------
tr = db.new_transaction()
s = semantic(tr)
latest = s.describe("erp.Opportunity")["reports"]["positive_amount"]
print("describe shows the report of version", latest["version"], "| the same one:", latest["version"] == report["version"])
tr.abort()
_expect("""
describe shows the report of version 11 | the same one: True
""")

# -- 10-rules-and-reports.md, line 296 ----------------------------------------
tr = db.new_transaction()
answer = semantic(tr).query({"from": ["extent", "erp.Opportunity"], "aggregate": ["sum", ["attr", "amount"]]})
print(answer["rows"])
for caveat in answer["caveats"]:
    report = caveat["report"]
    print(caveat["rule"], caveat["level"], caveat["paths"], "violators:", len(report["violators"]) if report else "no audit yet")
    if "write_report" in caveat:
        found = caveat["write_report"]
        print("   a write found it violated since: version", found["version"], "violators:", len(found["violators"]))
tr.abort()
_expect("""
[{'sum': Decimal('72000')}]
erp.Opportunity.amount_cap audited ['/aggregate/1'] violators: no audit yet
   a write found it violated since: version 5 violators: 1
erp.Opportunity.positive_amount audited ['/aggregate/1'] violators: 2
""")

# -- 10-rules-and-reports.md, line 331 ----------------------------------------
tr = db.new_transaction()
answer = semantic(tr).query({"from": ["extent", "erp.User"], "aggregate": ["sum", ["attr", "pipeline"]]})
print([(caveat["rule"], caveat["paths"]) for caveat in answer["caveats"]])
tr.abort()
_expect("""
[('erp.Opportunity.amount_cap', ['/aggregate/1']), ('erp.Opportunity.positive_amount', ['/aggregate/1'])]
""")

# -- 10-rules-and-reports.md, line 380 ----------------------------------------
from proto_db import NO_VALUE, UNKNOWN

db.run(lambda tr: tr.install_module("erp_unknown"))     # adds expected_close = Field(str, unknown_allowed=True)
db.run(lambda tr: semantic(tr).update(deals[0], expected_close=UNKNOWN))
db.run(lambda tr: semantic(tr).update(deals[1], expected_close=NO_VALUE))

tr = db.new_transaction()
s = semantic(tr)
print([s.get(deal).expected_close for deal in deals[:3]])
answer = s.query({"from": ["extent", "erp.Opportunity"],
                  "aggregate": ["count"], "where": ["is_unknown", ["attr", "expected_close"]]})
print(answer["rows"])
tr.abort()
_expect("""
[UNKNOWN, NO_VALUE, None]
[{'count': 1}]
""")

# -- 10-rules-and-reports.md, line 415 ----------------------------------------
tr = db.new_transaction()
s = semantic(tr)
for line in s.verbalization("erp.Opportunity"):
    if line.startswith("Rule"):
        print(line)
for name, report in sorted(s.describe("erp.Opportunity")["reports"].items()):
    print(f"latest report of {name}: version {report['version']}, {len(report['violators'])} violator(s)")
print("the last commit broke:", [report["rule"] for report in s.commit_report()])
tr.abort()
_expect("""
Rule probability_range (structural): A probability is between 0 and 1.
Rule amount_cap (audited): A deal above 50000 needs a second approval.
Rule positive_amount (audited): An opportunity has a positive amount.
Rule number.required (structural): Every erp.Opportunity has a value for number.
Rule title.required (structural): Every erp.Opportunity has a value for title.
Rule amount.required (structural): Every erp.Opportunity has a value for amount.
latest report of positive_amount: version 11, 2 violator(s)
the last commit broke: ['erp.Opportunity.positive_amount']
""")

# -- 10-rules-and-reports.md, line 452 ----------------------------------------
def form_validator(amount):                 # the copy: it guards one door
    if amount > 50000:
        raise ValueError("needs a second approval")

try:
    form_validator(Decimal("75000"))                                           # a person, through the form
except ValueError as error:
    print("the form:", error)
db.run(lambda tr: semantic(tr).update(deals[2], amount=Decimal("75000")),     # a script: no form involved
       attribution={"agent": "nightly-import"})
tr = db.new_transaction()
s = semantic(tr)
print("stored:", s.get(deals[2]).amount)
print("reported:", [(report["rule"], len(report["violators"])) for report in s.commit_report()])
tr.abort()
_expect("""
the form: needs a second approval
stored: 75000
reported: [('erp.Opportunity.amount_cap', 1)]
""")

# -- 10-rules-and-reports.md, line 492 ----------------------------------------
report = db.run(lambda tr: semantic(tr).audit("erp.Opportunity.amount_cap"), attribution={"agent": "ann"})
print(report["checked"], "checked,", report["conforming"], "conform,", report["exempted"], "exempted,",
      len(report["violators"]), "violate")
_expect("""
3 checked, 2 conform, 1 exempted, 1 violate
""")

# -- 10-rules-and-reports.md, line 514 ----------------------------------------
from proto_db import ProtoConstraintError

def promote(tr):
    semantic(tr).promote("erp.Opportunity.positive_amount", reason="every deal carries its value")

try:
    db.run(promote, attribution={"agent": "carla"})
except ProtoValidationError as error:
    print("refused:", str(error).split("promoted: ", 1)[1].split(";")[0])
db.run(lambda tr: semantic(tr).update(deals[1], amount=Decimal("800")), attribution={"agent": "ann"})
db.run(promote, attribution={"agent": "carla"})
tr = db.new_transaction()
print([line for line in semantic(tr).verbalization("erp.Opportunity") if "positive_amount" in line])
tr.abort()
try:
    db.run(lambda tr: semantic(tr).update(deals[1], amount=Decimal("0")))
except ProtoConstraintError as error:
    print("refused:", error.constraint)
_expect("""
refused: at version 17, 1 violator(s) and 0 exception(s) in force
['Rule positive_amount (structural): An opportunity has a positive amount.']
refused: positive_amount
""")

# -- 10-rules-and-reports.md, line 555 ----------------------------------------
OWNED = ["extent", "erp.Opportunity"]
tr = db.new_transaction()
s = semantic(tr)
for where in (["!=", ["attr", "expected_close"], ["const", "2026-12-01"]],
              ["is_unknown", ["attr", "expected_close"]],
              ["has_no_value", ["attr", "expected_close"]]):
    print(where[0], s.query({"from": OWNED, "where": where, "aggregate": ["count"]})["rows"])
tr.abort()
space.close()
_expect("""
!= [{'count': 0}]
is_unknown [{'count': 1}]
has_no_value [{'count': 1}]
""")

print("10_rules_and_reports: OK")
