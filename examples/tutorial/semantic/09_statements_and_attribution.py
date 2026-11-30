#!/usr/bin/env python3
"""9. Statements and attribution

Generated from docs/tutorial/semantic-model/09-statements-and-attribution.md by ``python tests/docs/test_markdown_tutorials.py --write-scripts``:
the code below is the chapter's code blocks, verbatim and in order. After the blocks of each output the chapter
shows, ``_expect`` compares what they printed with it, so the script checks every figure the chapter shows,
exits with status 1 on the first difference, and prints "09_statements_and_attribution: OK" at the end. Edit the chapter, not this file.

Run it from anywhere: python examples/tutorial/semantic/09_statements_and_attribution.py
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


# -- 09-statements-and-attribution.md, line 15 ----------------------------------------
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

licences = db.run(load, attribution={"agent": "loader", "activity": "crm-import", "source": "crm:lead/4411"})

# -- 09-statements-and-attribution.md, line 54 ----------------------------------------
db.run(lambda tr: semantic(tr).update(licences, stage="proposal"),
       attribution={"agent": "ann", "activity": "intent:move_to"})
db.run(lambda tr: semantic(tr).update(licences, amount=Decimal("12500")))        # no attribution given

for entry in db.history()[:3]:
    print(entry.version, entry.attribution)
_expect("""
4 None
3 {'agent': 'ann', 'activity': 'intent:move_to'}
2 {'agent': 'loader', 'activity': 'crm-import', 'source': 'crm:lead/4411'}
""")

# -- 09-statements-and-attribution.md, line 128 ----------------------------------------
MEANING = "A possible sale: from the first qualified contact until it is won or lost"

def propose(tr):
    return semantic(tr).propose("definition", "erp.Opportunity", {"en": MEANING},
                                evidence=("crm:glossary/opportunity",))

proposal = db.run(propose, attribution={"agent": "ann"})
tr = db.new_transaction()
print(semantic(tr).describe("erp.Opportunity")["meaning"])
tr.abort()
db.run(lambda tr: semantic(tr).accept(proposal, reason="agreed with sales"), attribution={"agent": "carla"})
tr = db.new_transaction()
s = semantic(tr)
print(s.describe("erp.Opportunity")["meaning"])
print([(item["status"], item["supersedes"] == proposal) for item in s.statements(subject="erp.Opportunity")])
tr.abort()
_expect("""
A possible sale to a customer, owned by a user, moving through stages
A possible sale: from the first qualified contact until it is won or lost
[('proposed', False), ('accepted', True)]
""")

# -- 09-statements-and-attribution.md, line 181 ----------------------------------------
from proto_db.semantic.statements import in_force

def define_then_replace(tr):
    s = semantic(tr)
    draft = s.propose("definition", "erp.Person", {"en": "A contact"})
    accepted_draft = s.accept(draft)
    return s.replace(accepted_draft, {"en": "A contact at a customer company"}, reason="name the company")

db.run(define_then_replace, attribution={"agent": "carla"})
tr = db.new_transaction()
s = semantic(tr)
print(s.describe("erp.Person")["meaning"])
print([(item["status"], item["sequence"]) for item in in_force(s.statements(subject="erp.Person"))])
tr.abort()
_expect("""
A contact at a customer company
[('accepted', 2)]
""")

# -- 09-statements-and-attribution.md, line 222 ----------------------------------------
def accepted(kind, subject, value, **qualifiers):
    proposal = db.run(lambda tr: semantic(tr).propose(kind, subject, value, qualifiers=qualifiers or None),
                      attribution={"agent": "ann"})
    return db.run(lambda tr: semantic(tr).accept(proposal), attribution={"agent": "carla"})

retail = {"en": "The invoiced amount of the sale, taxes excluded"}
projects = {"en": "The contract value of the sale, over its whole term"}
accepted("definition", "erp.Opportunity.amount", retail, business_unit="retail")
accepted("definition", "erp.Opportunity.amount", projects, business_unit="projects")

tr = db.new_transaction()
s = semantic(tr)
def amount_meaning(**qualifiers):
    described = s.describe("erp.Opportunity", qualifiers=qualifiers or None)
    return next(a["meaning"] for a in described["attributes"] if a["name"] == "amount"), described.get("conflicts")

print(amount_meaning())
print(amount_meaning(business_unit="retail"))
print(amount_meaning(business_unit="projects"))
tr.abort()
_expect("""
('The amount of the sale if it is won', None)
('The invoiced amount of the sale, taxes excluded', None)
('The contract value of the sale, over its whole term', None)
""")

# -- 09-statements-and-attribution.md, line 263 ----------------------------------------
accepted("definition", "erp.Opportunity.amount", {"en": "The amount booked in Argentina"}, country="AR")
tr = db.new_transaction()
described = semantic(tr).describe("erp.Opportunity", qualifiers={"business_unit": "retail", "country": "AR"})
print([(conflict["kind"], len(conflict["statements"])) for conflict in described["conflicts"]])
print(next(a["meaning"] for a in described["attributes"] if a["name"] == "amount"))
tr.abort()
_expect("""
[('definition', 2)]
The amount of the sale if it is won
""")

# -- 09-statements-and-attribution.md, line 297 ----------------------------------------
from proto_db.agent import operations

operations.propose(db, {"kind": "alt_label", "subject": "erp.Opportunity", "value": {"en": "deal"},
                        "reason": "the sales team says 'deal'; found in 14 titles"},
                   attribution={"agent": "claude", "on_behalf_of": "ann", "activity": "propose"})
tr = db.new_transaction(attribution={"agent": "claude", "on_behalf_of": "ann"})
s = semantic(tr)
[proposed] = s.statements(kind="alt_label", status="proposed")
print(proposed["status"], proposed["subject"])
try:
    s.accept(proposed["id"])
except ProtoValidationError as error:
    print("refused:", str(error).split(": ", 1)[-1])
tr.abort()
space.close()
_expect("""
proposed erp.Opportunity
refused: the acceptance policy refuses this statement
""")

print("09_statements_and_attribution: OK")
