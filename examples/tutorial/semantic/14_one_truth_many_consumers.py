#!/usr/bin/env python3
"""14. One truth, many consumers

Generated from docs/tutorial/semantic-model/14-one-truth-many-consumers.md by ``python tests/docs/test_markdown_tutorials.py --write-scripts``:
the code below is the chapter's code blocks, verbatim and in order. After the blocks of each output the chapter
shows, ``_expect`` compares what they printed with it, so the script checks every figure the chapter shows,
exits with status 1 on the first difference, and prints "14_one_truth_many_consumers: OK" at the end. Edit the chapter, not this file.

Run it from anywhere: python examples/tutorial/semantic/14_one_truth_many_consumers.py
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


# -- 14-one-truth-many-consumers.md, line 22 ----------------------------------------
from datetime import date
from decimal import Decimal

from proto_db import MemoryStorage, ObjectSpace, ProtoValidationError
from proto_db.agent import operations
from proto_db.semantic import semantic

space = ObjectSpace(MemoryStorage())
db = space.new_database("erp")
db.run(lambda tr: tr.install_module("erp_model"), attribution={"agent": "carla"})
db.run(lambda tr: tr.install_module("erp_forecast"), attribution={"agent": "carla"})

def load(tr):
    s = semantic(tr)
    ann = s.create("erp.User", login="ann", name="Ann Lee")
    bob = s.create("erp.User", login="bob", name="Bob Ruiz")
    pat = s.create("erp.Person", name="Pat Doe", company="Globex")
    sales = s.create("erp.Group", name="sales")
    for user in (ann, bob):
        s.relate("erp.Membership", user=user, group=sales)
    deals = []
    for number, owner, amount, stage, closed in ((1, ann, "12000", "proposal", None),
                                                 (2, ann, "3000", "won", date(2026, 10, 2)),
                                                 (3, bob, "8000", "won", None), (4, bob, "5000", "lead", None),
                                                 (5, bob, "4000", "lost", None)):
        dated = {"close_date": closed} if closed else {}
        deals.append(s.create("erp.Opportunity", number=number, title=f"deal {number}", amount=Decimal(amount),
                              stage=stage, owner=owner, contact=pat, **dated))
    return ann, bob, sales, deals

ann, bob, sales, deals = db.run(load, attribution={"agent": "loader", "source": "crm-import"})
print(operations.check_answerable(db, ["deal", "revenue"])["unmatched"])
_expect("""
['revenue']
""")

# -- 14-one-truth-many-consumers.md, line 70 ----------------------------------------
SALES_SAYS = ["!=", ["attr", "stage"], ["const", "lost"]]

def define_revenue(tr):
    s = semantic(tr)
    def agree(kind, subject, value):
        return s.accept(s.propose(kind, subject, value), reason="the sales team's definition")
    concept = agree("defined_concept", "erp.Opportunity.booked", SALES_SAYS)
    agree("defined_concept", "erp.User.revenue", ["sum", "opportunities", ["attr", "amount"], ["attr", "booked"]])
    agree("definition", "erp.User.revenue", {"en": "The total amount of the user's booked deals"})
    return concept

booked_definition = db.run(define_revenue, attribution={"agent": "carla"})

DATED = {"name": "booked_dated", "scope": "entity", "enforced": False, "level": "audited",
         "meaning": "A booked deal has a close date",
         "expression": {"ast": ["or", ["not", ["attr", "booked"]], ["not", ["is_missing", ["attr", "close_date"]]]]}}
finance = db.run(lambda tr: semantic(tr).extend("erp.Opportunity", module="finance", elements=[DATED]),
                 attribution={"agent": "dana"})
db.run(lambda tr: semantic(tr).accept(finance), attribution={"agent": "carla"})

WEEKLY = {"question": "What is the revenue of each member of the sales group?",
          "tree": {"from": ["via", ["cell", sales.name], "memberships", "user"], "select": ["login", "revenue"],
                   "order_by": [[["attr", "login"], "asc"]]}}
db.run(lambda tr: semantic(tr).accept(semantic(tr).propose("verified_query", "erp.User", WEEKLY)),
       attribution={"agent": "carla"})
print(operations.check_answerable(db, ["deal", "revenue"])["unmatched"])
_expect("""
[]
""")

# -- 14-one-truth-many-consumers.md, line 114 ----------------------------------------
DEALS = ["via", ["cell", sales.name], "memberships", "user", "opportunities"]
BY_OWNER = {"from": DEALS, "where": ["attr", "booked"], "aggregate": ["sum", ["attr", "amount"]],
            "group_by": [["attr", "owner", "login"]], "order_by": [["aggregate", "desc"]]}

def consumers():
    lines = {}
    tr = db.new_transaction()
    s = semantic(tr)
    lines["program query"] = [tuple(row["group"]) + (row["sum"],) for row in s.query(BY_OWNER)["rows"]]
    lines["user attribute"] = {"ann": s.get(ann).revenue, "bob": s.get(bob).revenue}
    lines["verbalization"] = [line for line in s.verbalization("erp.Opportunity") if "booked" in line]
    tr.abort()
    answer = operations.query(db, {"from": DEALS, "where": ["attr", "booked"],
                                   "aggregate": ["sum", ["attr", "amount"]]}, checked=True)
    lines["agent query"] = (answer["rows"], [caveat["rule"] for caveat in answer.get("caveats", ())])
    [weekly] = operations.verified_queries(db, "erp.User")
    weekly_rows = operations.query(db, {"verified": weekly["id"]})["rows"]
    lines["verified query"] = [tuple(row["values"].values()) for row in weekly_rows]
    described = operations.describe(db, "erp.Opportunity")
    lines["agent describe"] = next(a["expression"]["ast"] for a in described["attributes"] if a["name"] == "booked")
    report = db.run(lambda tr: semantic(tr).audit("erp.Opportunity.booked_dated"), attribution={"agent": "dana"})
    lines["finance audit"] = f"{report['checked']} checked, {len(report['violators'])} violate"
    db.run(lambda tr: semantic(tr).update(deals[0], title="deal 1, follow-up"), attribution={"agent": "ann"})
    tr = db.new_transaction()
    lines["commit report"] = [(r["rule"], len(r["violators"])) for r in semantic(tr).commit_report()]
    tr.abort()
    return lines

before = consumers()
for consumer, line in before.items():
    print(f"{consumer:15} {line}")
_expect("""
program query   [('ann', Decimal('15000')), ('bob', Decimal('13000'))]
user attribute  {'ann': Decimal('15000'), 'bob': Decimal('13000')}
verbalization   ['Rule booked_dated (audited): A booked deal has a close date.']
agent query     ([{'sum': '28000'}], ['erp.Opportunity.booked_dated'])
verified query  [('ann', '15000'), ('bob', '13000')]
agent describe  ['!=', ['attr', 'stage'], ['const', 'lost']]
finance audit   5 checked, 3 violate
commit report   [('erp.Opportunity.booked_dated', 1)]
""")

# -- 14-one-truth-many-consumers.md, line 173 ----------------------------------------
FINANCE_SAYS = ["==", ["attr", "stage"], ["const", "won"]]
proposal = operations.propose(db, {"kind": "defined_concept", "subject": "erp.Opportunity.booked",
                                   "value": FINANCE_SAYS,
                                   "reason": "finance: revenue is recognised when a deal is won"},
                              attribution={"agent": "claude", "on_behalf_of": "dana"})
after_proposal = consumers()
print("every consumer unchanged:", all(after_proposal[name] == before[name] for name in before))
_expect("""
every consumer unchanged: True
""")

# -- 14-one-truth-many-consumers.md, line 199 ----------------------------------------
def change(tr):
    s = semantic(tr)
    new = s.replace(booked_definition, FINANCE_SAYS,
                    reason="finance: revenue is recognised when a deal is won, not while it is open")
    s.withdraw(proposal["id"], reason="applied by the replacement of the definition of booked")
    return new

changed_at = db.history()[0]
db.run(change, attribution={"agent": "carla"})
after = consumers()
for consumer, line in after.items():
    print(f"{consumer:15} {'(same)' if line == before[consumer] else line}")
_expect("""
program query   [('bob', Decimal('8000')), ('ann', Decimal('3000'))]
user attribute  {'ann': Decimal('3000'), 'bob': Decimal('8000')}
verbalization   (same)
agent query     ([{'sum': '11000'}], ['erp.Opportunity.booked_dated'])
verified query  [('ann', '3000'), ('bob', '8000')]
agent describe  ['==', ['attr', 'stage'], ['const', 'won']]
finance audit   5 checked, 1 violate
commit report   []
""")

# -- 14-one-truth-many-consumers.md, line 246 ----------------------------------------
today = operations.query(db, BY_OWNER)
old = db.snapshot_at(changed_at)                # the version the last report read, before the change
as_reported = operations.query(db, {**BY_OWNER, "as_of": semantic(old).version()["ref"]})
print("today:       ", today["rows"])
print("as reported: ", as_reported["rows"], "at version", as_reported["version"]["number"])
_expect("""
today:        [{'group': ['bob'], 'sum': '8000'}, {'group': ['ann'], 'sum': '3000'}]
as reported:  [{'group': ['ann'], 'sum': '15000'}, {'group': ['bob'], 'sum': '13000'}] at version 12
""")

# -- 14-one-truth-many-consumers.md, line 271 ----------------------------------------
def booked_at(session):
    return next(a["expression"]["ast"] for a in session.describe("erp.Opportunity")["attributes"]
                if a["name"] == "booked")

tr = db.new_transaction()
s = semantic(tr)
print("before:", booked_at(semantic(old)))
print("now:   ", booked_at(s))
authors = {entry.version: entry.attribution for entry in db.history()}
for item in s.statements(subject="erp.Opportunity.booked"):
    who = authors[item["transaction"]]
    print(f"  v{item['transaction']} {item['status']:10} by {who['agent']:6} for {who.get('on_behalf_of') or '-':5}",
          "|", item["reason"])
tr.abort()
_expect("""
before: ['!=', ['attr', 'stage'], ['const', 'lost']]
now:    ['==', ['attr', 'stage'], ['const', 'won']]
  v4 proposed   by carla  for -     | None
  v4 accepted   by carla  for -     | the sales team's definition
  v10 proposed   by claude for dana  | finance: revenue is recognised when a deal is won
  v13 accepted   by carla  for -     | finance: revenue is recognised when a deal is won, not while it is open
  v13 superseded by carla  for -     | applied by the replacement of the definition of booked
""")

# -- 14-one-truth-many-consumers.md, line 311 ----------------------------------------
def board_deck(session):                       # the deck's formula, copied from the sales team in March
    return sum(o.amount for user in (ann, bob) for o in session.get(user).opportunities if o.stage != "lost")

tr = db.new_transaction()
s = semantic(tr)
model = s.get(ann).revenue + s.get(bob).revenue
print("the deck:", board_deck(s), "| the model:", model, "| the deck is stale:", board_deck(s) != model)
tr.abort()
_expect("""
the deck: 28000 | the model: 11000 | the deck is stale: True
""")

# -- 14-one-truth-many-consumers.md, line 341 ----------------------------------------
import re

def describe_then_replace(tr):
    s = semantic(tr)
    concept = s.accept(s.propose("defined_concept", "erp.Opportunity.large",
                                 [">=", ["attr", "amount"], ["const", 10000]]))
    s.accept(s.propose("definition", "erp.Opportunity.large", {"en": "A deal worth at least 10000"}))
    return concept

large = db.run(describe_then_replace, attribution={"agent": "carla"})
try:
    db.run(lambda tr: semantic(tr).replace(large, [">=", ["attr", "amount"], ["const", 20000]], reason="raised"),
           attribution={"agent": "carla"})
except ProtoValidationError as error:
    print("refused:", re.sub(r"#[0-9a-f]{32}", "#...", str(error)))
_expect("""
refused: The statement stmt#... is about 'erp.Opportunity.large', which is not an element of the model
""")

# -- 14-one-truth-many-consumers.md, line 416 ----------------------------------------
from proto_db.semantic.statements import in_force

tr = db.new_transaction()
[current] = in_force(semantic(tr).statements(subject="erp.Opportunity.booked"))
tr.abort()
WON_AND_DATED = ["and", FINANCE_SAYS, ["not", ["is_missing", ["attr", "close_date"]]]]
db.run(lambda tr: semantic(tr).replace(current["id"], WON_AND_DATED, reason="finance: dated wins only"),
       attribution={"agent": "carla"})
now = consumers()
print(now["user attribute"], "|", now["finance audit"])
_expect("""
{'ann': Decimal('3000'), 'bob': 0} | 5 checked, 0 violate
""")

# -- 14-one-truth-many-consumers.md, line 446 ----------------------------------------
[match] = operations.check_answerable(db, ["revenue"])["matches"]["revenue"]
user = operations.describe(db, match["type_name"])
revenue = next(a for a in user["attributes"] if a["name"] == "revenue")
print(match["type_name"], "|", revenue["meaning"], "|", revenue["expression"]["ast"])
deal = operations.describe(db, "erp.Opportunity")
print("booked:", next(a["expression"]["ast"] for a in deal["attributes"] if a["name"] == "booked"))
_expect("""
erp.User | The total amount of the user's booked deals | ['sum', 'opportunities', ['attr', 'amount'], ['attr', 'booked']]
booked: ['and', ['==', ['attr', 'stage'], ['const', 'won']], ['not', ['is_missing', ['attr', 'close_date']]]]
""")

# -- 14-one-truth-many-consumers.md, line 473 ----------------------------------------
statements_before = len(semantic(db.new_transaction()).statements())
db.run(lambda tr: semantic(tr).update(deals[2], close_date=date(2026, 11, 28)), attribution={"agent": "bob"})
now = consumers()
print(now["user attribute"], "|", now["finance audit"])
print("new statements:", len(semantic(db.new_transaction()).statements()) - statements_before)
space.close()
_expect("""
{'ann': Decimal('3000'), 'bob': Decimal('8000')} | 5 checked, 0 violate
new statements: 0
""")

print("14_one_truth_many_consumers: OK")
