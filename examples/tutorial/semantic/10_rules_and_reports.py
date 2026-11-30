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


# -- 10-rules-and-reports.md, line 29 ----------------------------------------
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

# -- 10-rules-and-reports.md, line 89 ----------------------------------------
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

# -- 10-rules-and-reports.md, line 123 ----------------------------------------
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

# -- 10-rules-and-reports.md, line 162 ----------------------------------------
def audit(tr):
    return semantic(tr).audit("erp.Opportunity.positive_amount")

report = db.run(audit, attribution={"agent": "ann", "activity": "audit"})
print(report["rule"], "at version", report["version"], "|", report["checked"], "checked,",
      report["conforming"], "conform,", len(report["violators"]), "violate")
_expect("""
erp.Opportunity.positive_amount at version 7 | 4 checked, 2 conform, 2 violate
""")

# -- 10-rules-and-reports.md, line 188 ----------------------------------------
tr = db.new_transaction()
s = semantic(tr)
latest = s.describe("erp.Opportunity")["reports"]["positive_amount"]
print("describe shows the report of version", latest["version"], "| the same one:", latest["version"] == report["version"])
tr.abort()
_expect("""
describe shows the report of version 7 | the same one: True
""")

# -- 10-rules-and-reports.md, line 214 ----------------------------------------
tr = db.new_transaction()
answer = semantic(tr).query({"from": ["via", ["cell", deals[0].name], "owner", "opportunities"],
                             "aggregate": ["sum", ["attr", "amount"]]})
print(answer["rows"])
for caveat in answer["caveats"]:
    report = caveat["report"]
    print(caveat["rule"], caveat["level"], caveat["paths"], "violators:", len(report["violators"]) if report else "no audit yet")
tr.abort()
_expect("""
[{'sum': Decimal('72000')}]
erp.Opportunity.amount_cap warned ['/aggregate/1'] violators: no audit yet
erp.Opportunity.positive_amount audited ['/aggregate/1'] violators: 2
""")

# -- 10-rules-and-reports.md, line 264 ----------------------------------------
from proto_db import NO_VALUE, UNKNOWN

db.run(lambda tr: tr.install_module("erp_unknown"))     # adds expected_close = Field(str, unknown_allowed=True)
db.run(lambda tr: semantic(tr).update(deals[0], expected_close=UNKNOWN))
db.run(lambda tr: semantic(tr).update(deals[1], expected_close=NO_VALUE))

tr = db.new_transaction()
s = semantic(tr)
print([s.get(deal).expected_close for deal in deals[:3]])
answer = s.query({"from": ["via", ["cell", deals[0].name], "owner", "opportunities"],
                  "aggregate": ["count"], "where": ["is_unknown", ["attr", "expected_close"]]})
print(answer["rows"])
tr.abort()
space.close()
_expect("""
[UNKNOWN, NO_VALUE, None]
[{'count': 1}]
""")

print("10_rules_and_reports: OK")
