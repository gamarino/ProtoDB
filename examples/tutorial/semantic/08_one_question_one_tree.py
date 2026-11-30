#!/usr/bin/env python3
"""8. One question, one tree

Generated from docs/tutorial/semantic-model/08-one-question-one-tree.md by ``python tests/docs/test_markdown_tutorials.py --write-scripts``:
the code below is the chapter's code blocks, verbatim and in order. After the blocks of each output the chapter
shows, ``_expect`` compares what they printed with it, so the script checks every figure the chapter shows,
exits with status 1 on the first difference, and prints "08_one_question_one_tree: OK" at the end. Edit the chapter, not this file.

Run it from anywhere: python examples/tutorial/semantic/08_one_question_one_tree.py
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


# -- 08-one-question-one-tree.md, line 14 ----------------------------------------
from decimal import Decimal

from proto_db import MemoryStorage, ObjectSpace, ProtoValidationError
from proto_db.semantic import semantic

space = ObjectSpace(MemoryStorage())
db = space.new_database("erp")
db.run(lambda tr: tr.install_module("erp_model"))

def load(tr):
    s = semantic(tr)
    ann = s.create("erp.User", login="ann", name="Ann Lee")
    bob = s.create("erp.User", login="bob", name="Bob Ruiz")
    pat = s.create("erp.Person", name="Pat Doe", company="Globex")
    sales = s.create("erp.Group", name="sales")
    for user in (ann, bob):
        s.relate("erp.Membership", user=user, group=sales)
    for number, owner, amount, stage, probability in (
            (1, ann, "12000", "proposal", "0.4"), (2, ann, "3000", "won", "1"),
            (3, bob, "5000", "won", "1"), (4, bob, "2500", "lost", "0"), (5, bob, "8000", "proposal", "0.25")):
        s.create("erp.Opportunity", number=number, title=f"deal {number}", amount=Decimal(amount), stage=stage,
                 probability=Decimal(probability), owner=owner, contact=pat)
    return sales

sales = db.run(load)
PIPELINE = ["via", ["cell", sales.name], "memberships", "user", "opportunities"]

# -- 08-one-question-one-tree.md, line 80 ----------------------------------------
tr = db.new_transaction()
s = semantic(tr)

by_stage = s.query({"from": PIPELINE, "aggregate": ["sum", ["attr", "amount"]],
                    "group_by": [["attr", "stage"]], "order_by": [["aggregate", "desc"]]})
print(by_stage["rows"])

leader = s.query({"from": PIPELINE, "aggregate": ["sum", ["attr", "amount"]],
                  "group_by": [["attr", "owner", "login"]], "order_by": [["aggregate", "desc"]], "limit": 1})
print(leader["rows"])

for op in ("min", "max", "avg"):
    print(op, s.query({"from": PIPELINE, "aggregate": [op, ["attr", "amount"]]})["rows"])
tr.abort()
_expect("""
[{'group': ['proposal'], 'sum': Decimal('20000')}, {'group': ['won'], 'sum': Decimal('8000')}, {'group': ['lost'], 'sum': Decimal('2500')}]
[{'group': ['bob'], 'sum': Decimal('15500')}]
min [{'min': Decimal('2500')}]
max [{'max': Decimal('12000')}]
avg [{'avg': Decimal('6100')}]
""")

# -- 08-one-question-one-tree.md, line 144 ----------------------------------------
tr = db.new_transaction()
s = semantic(tr)
share = s.query({"from": PIPELINE, "where": ["==", ["attr", "number"], ["const", 2]],
                 "aggregate": ["max", ["/", ["attr", "amount"], ["const", Decimal("30500")]]]})
print(share["rows"])
try:
    s.query({"from": PIPELINE, "aggregate": ["sum", ["/", ["attr", "amount"], ["attr", "probability"]]]})
except ProtoValidationError as error:
    print("refused:", str(error).split(": ", 1)[-1])
tr.abort()
_expect("""
[{'max': Decimal('0.09836065573770491803278688525')}]
refused: division by zero in '/'
""")

# -- 08-one-question-one-tree.md, line 210 ----------------------------------------
from proto_db.semantic.diagnostics import diagnose

tr = db.new_transaction()
s = semantic(tr)
for tree in ({"from": PIPELINE, "where": ["==", ["attr", "stage"], ["const", "maybe"]]},
             {"from": PIPELINE, "aggregate": ["sum", ["attr", "quotes", "amount"]]},
             {"from": PIPELINE, "select": ["opportunity"]}):
    for diagnostic in diagnose(s, tree):
        print(diagnostic["code"], diagnostic["path"], "|", diagnostic["repair"])
tr.abort()
space.close()
_expect("""
undeclared_value /where | erp.Opportunity.stage takes only 'lead', 'qualified', 'proposal', 'won', 'lost'; 'maybe' is not one of them
many_step /aggregate/1/1 | erp.Opportunity.quotes is a many end, so the path does not name one value: use a via over 'quotes' (and read the attribute of its members)
wrong_direction /select/0/1 | erp.Opportunity has no 'opportunity'; erp.Quote.opportunity points at erp.Opportunity, which reaches erp.Quote through its own role 'quotes' (the inverse): follow 'quotes' instead
""")

print("08_one_question_one_tree: OK")
