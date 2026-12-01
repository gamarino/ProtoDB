#!/usr/bin/env python3
"""0. Why a model: one truth, many readers

Generated from docs/tutorial/semantic-model/00-why-a-model.md by ``python tests/docs/test_markdown_tutorials.py --write-scripts``:
the code below is the chapter's code blocks, verbatim and in order. After the blocks of each output the chapter
shows, ``_expect`` compares what they printed with it, so the script checks every figure the chapter shows,
exits with status 1 on the first difference, and prints "00_why_a_model: OK" at the end. Edit the chapter, not this file.

Run it from anywhere: python examples/tutorial/semantic/00_why_a_model.py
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


# -- 00-why-a-model.md, line 35 ----------------------------------------
from decimal import Decimal

from proto_db import MemoryStorage, ObjectSpace
from proto_db.semantic import semantic

space = ObjectSpace(MemoryStorage())
db = space.new_database("erp")
db.run(lambda tr: tr.install_module("erp_model"), attribution={"agent": "carla"})

def load(tr):
    s = semantic(tr)
    ann = s.create("erp.User", login="ann", name="Ann Lee")
    pat = s.create("erp.Person", name="Pat Doe", company="Globex")
    deals = [s.create("erp.Opportunity", number=n, title=f"deal {n}", amount=Decimal(amount), stage=stage,
                      probability=Decimal(p), owner=ann, contact=pat)
             for n, amount, stage, p in ((1, "12000", "proposal", "0.5"), (2, "3000", "won", "1"),
                                         (3, "8000", "lost", "0"), (4, "5000", "lead", "0.1"))]
    return ann, deals

ann, deals = db.run(load, attribution={"agent": "loader", "source": "crm-import"})

# -- 00-why-a-model.md, line 64 ----------------------------------------
OPEN = ("lead", "qualified", "proposal")

def finance_report(s, user):            # the report's SQL, transcribed from the wiki
    return sum(o.amount for o in s.get(user).opportunities if o.stage in OPEN)

def assistant(s, user):                 # what the prompt told the assistant to compute
    return sum(o.expected for o in s.get(user).opportunities if o.stage in OPEN)

tr = db.new_transaction()
s = semantic(tr)
print("finance report:", finance_report(s, ann))
print("assistant:     ", assistant(s, ann))
print("the model:     ", s.get(ann).pipeline)
tr.abort()
_expect("""
finance report: 17000
assistant:      6500.0
the model:      20000
""")

# -- 00-why-a-model.md, line 126 ----------------------------------------
tr = db.new_transaction()
s = semantic(tr)
pipeline = next(a for a in s.describe("erp.User")["attributes"] if a["name"] == "pipeline")
print(pipeline["meaning"])
print(pipeline["expression"]["ast"])
for sentence in s.verbalization("erp.Opportunity"):
    print(sentence)
tr.abort()
_expect("""
The total amount of the user's opportunities that are not lost
['sum', 'opportunities', ['attr', 'amount'], ['!=', ['attr', 'stage'], ['const', 'lost']]]
Each Opportunity has exactly one owner: a User.
Each Opportunity has exactly one contact: a Person.
Each Opportunity has any number of quotes: a Quote.
Rule probability_range (structural): A probability is between 0 and 1.
Rule number.required (structural): Every erp.Opportunity has a value for number.
Rule title.required (structural): Every erp.Opportunity has a value for title.
Rule amount.required (structural): Every erp.Opportunity has a value for amount.
""")

# -- 00-why-a-model.md, line 172 ----------------------------------------
from proto_db import ProtoConstraintError

try:
    db.run(lambda tr: semantic(tr).update(deals[0], probability=Decimal("2")))
except ProtoConstraintError as error:
    print("refused:", error)
_expect("""
refused: The probability 2 is not between 0 and 1
""")

# -- 00-why-a-model.md, line 206 ----------------------------------------
db.run(lambda tr: tr.install_module("erp_rules"))
db.run(lambda tr: semantic(tr).update(deals[3], stage="maybe"))
db.run(lambda tr: semantic(tr).update(deals[0], amount=Decimal("60000")), attribution={"agent": "the-ceo"})

tr = db.new_transaction()
s = semantic(tr)
print("stored:", s.get(deals[0]).amount, s.get(deals[3]).stage)
print("reported:", [(report["rule"], len(report["violators"])) for report in s.commit_report()])
print("recorded author:", db.history()[0].attribution)
tr.abort()
_expect("""
stored: 60000 maybe
reported: [('erp.Opportunity.amount_cap', 1)]
recorded author: {'agent': 'the-ceo'}
""")

# -- 00-why-a-model.md, line 239 ----------------------------------------
tr = db.new_transaction()
s = semantic(tr)
model = s.get(ann).pipeline
for name, copy in (("finance report", finance_report), ("assistant", assistant)):
    print(f"{name:14} agrees with the model: {copy(s, ann) == model} ({copy(s, ann)} against {model})")
tr.abort()
_expect("""
finance report agrees with the model: False (60000 against 68000)
assistant      agrees with the model: False (30000.0 against 68000)
""")

# -- 00-why-a-model.md, line 276 ----------------------------------------
from proto_db.agent import operations

answer = operations.check_answerable(db, ["deal", "pipeline", "revenue"])
print("answerable:", answer["answerable"], "| unknown:", answer["unmatched"])
for term, found in answer["matches"].items():
    print(f"  {term:9}", [(match["type_name"], match["name"], match["via"]) for match in found])
_expect("""
answerable: False | unknown: ['revenue']
  deal      [('erp.Opportunity', None, 'synonym')]
  pipeline  [('erp.User', 'pipeline', 'name')]
  revenue   []
""")

# -- 00-why-a-model.md, line 306 ----------------------------------------
tr = db.new_transaction()
covered = semantic(tr).coverage("erp.Opportunity")
print(covered["entities"], "opportunities")
for name in ("amount", "stage", "probability"):
    sources = sorted(covered["attributes"][name]["sources"].items(), key=str)
    print(f"  {name:12}", covered["attributes"][name]["with_value"], "with a value, from", sources)
tr.abort()
_expect("""
4 opportunities
  amount       4 with a value, from [('crm-import', 2), ('the-ceo', 1), (None, 1)]
  stage        4 with a value, from [('crm-import', 2), ('the-ceo', 1), (None, 1)]
  probability  4 with a value, from [('crm-import', 2), ('the-ceo', 1), (None, 1)]
""")

# -- 00-why-a-model.md, line 334 ----------------------------------------
SHARPER = "The total amount of the user's opportunities that are not lost: open deals and won deals alike"
proposal = db.run(lambda tr: semantic(tr).propose("definition", "erp.User.pipeline", {"en": SHARPER}),
                  attribution={"agent": "ann"})
before = db.history()[0]
db.run(lambda tr: semantic(tr).accept(proposal, reason="sales review, March"), attribution={"agent": "carla"})

def meaning(session):
    return next(a["meaning"] for a in session.describe("erp.User")["attributes"] if a["name"] == "pipeline")

tr = db.new_transaction()
s = semantic(tr)
print("now:   ", meaning(s))
print("before:", meaning(semantic(db.snapshot_at(before))))
accepted = s.statements(subject="erp.User.pipeline", status="accepted")[-1]
by = next(entry.attribution for entry in db.history() if entry.version == accepted["transaction"])
print("changed by", by["agent"], "at version", accepted["transaction"], "because", repr(accepted["reason"]))
tr.abort()
_expect("""
now:    The total amount of the user's opportunities that are not lost: open deals and won deals alike
before: The total amount of the user's opportunities that are not lost
changed by carla at version 7 because 'sales review, March'
""")

# -- 00-why-a-model.md, line 437 ----------------------------------------
tr = db.new_transaction()
s = semantic(tr)
pipeline = next(a for a in s.describe("erp.User")["attributes"] if a["name"] == "pipeline")
expected = next(a for a in s.describe("erp.Opportunity")["attributes"] if a["name"] == "expected")
print("the pipeline counts a deal when:", pipeline["expression"]["ast"][3])
print("expected:", expected["meaning"], "=", expected["expression"]["ast"])
tr.abort()
_expect("""
the pipeline counts a deal when: ['!=', ['attr', 'stage'], ['const', 'lost']]
expected: The amount weighted by the chance of winning = ['*', ['attr', 'amount'], ['attr', 'probability']]
""")

# -- 00-why-a-model.md, line 469 ----------------------------------------
tr = db.new_transaction()
s = semantic(tr)
stage = next(a for a in s.describe("erp.Opportunity")["attributes"] if a["name"] == "stage")
print("declared values:", stage["values"])
print("rules:", [line for line in s.verbalization("erp.Opportunity") if line.startswith("Rule")])
print("stored stages:", sorted({s.get(deal).stage for deal in deals}))
tr.abort()
_expect("""
declared values: ['lead', 'qualified', 'proposal', 'won', 'lost']
rules: ['Rule probability_range (structural): A probability is between 0 and 1.', 'Rule amount_cap (warned): A deal above 50000 needs a second approval.', 'Rule positive_amount (audited): An opportunity has a positive amount.', 'Rule number.required (structural): Every erp.Opportunity has a value for number.', 'Rule title.required (structural): Every erp.Opportunity has a value for title.', 'Rule amount.required (structural): Every erp.Opportunity has a value for amount.']
stored stages: ['lost', 'maybe', 'proposal', 'won']
""")

# -- 00-why-a-model.md, line 504 ----------------------------------------
tr = db.new_transaction()
s = semantic(tr)
print("(a)", all(s.get(deal).probability <= 1 for deal in deals))
print("(b)", all(s.get(deal).amount <= 50000 for deal in deals))
print("(c)", next(entry.attribution for entry in db.history() if entry.version == 2))
tr.abort()
space.close()
_expect("""
(a) True
(b) False
(c) {'agent': 'loader', 'source': 'crm-import'}
""")

print("00_why_a_model: OK")
