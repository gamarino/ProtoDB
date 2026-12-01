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

# -- 14-one-truth-many-consumers.md, line 72 ----------------------------------------
SALES_SAYS = ["!=", ["attr", "stage"], ["const", "lost"]]

def define_revenue(tr):
    s = semantic(tr)
    def agree(kind, subject, value):
        return s.accept(s.propose(kind, subject, value), reason="the sales team's definition")
    concept = agree("defined_concept", "erp.Opportunity.booked", SALES_SAYS)
    agree("definition", "erp.Opportunity.booked", {"en": "A deal that counts as revenue"})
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

# -- 14-one-truth-many-consumers.md, line 120 ----------------------------------------
DEALS = ["extent", "erp.Opportunity"]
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
    booked = next(a for a in described["attributes"] if a["name"] == "booked")
    lines["agent describe"] = (booked["meaning"], booked["expression"]["ast"])
    rule = next(c for c in described["constraints"] if c["name"] == "booked_dated")
    if rule["level"] == "structural":           # nothing to audit: the commit refuses a violation
        lines["finance rule"] = "structural"
    else:
        report = db.run(lambda tr: semantic(tr).audit("erp.Opportunity.booked_dated"), attribution={"agent": "dana"})
        lines["finance rule"] = f"{rule['level']}: {report['checked']} checked, {len(report['violators'])} violate"
    return lines

def routine_write():
    """Ann's everyday edit of deal 1 (a new title), in her own commit; the report of that commit."""
    tr = db.new_transaction(attribution={"agent": "ann"})
    semantic(tr).update(deals[0], title=f"deal 1, follow-up {len(db.history())}")
    tr.commit()
    mine = next(entry for entry in db.history() if entry.version == tr.committed_version)
    return [(report["rule"], len(report["violators"])) for report in semantic(db.snapshot_at(mine)).commit_report()]

before = consumers()
for consumer, line in before.items():
    print(f"{consumer:15} {line}")
print("a routine write, its commit report:", routine_write())
_expect("""
program query   [('ann', Decimal('15000')), ('bob', Decimal('13000'))]
user attribute  {'ann': Decimal('15000'), 'bob': Decimal('13000')}
verbalization   ['Rule booked_dated (audited): A booked deal has a close date.']
agent query     ([{'sum': '28000'}], ['erp.Opportunity.booked_dated'])
verified query  [('ann', '15000'), ('bob', '13000')]
agent describe  ('A deal that counts as revenue', ['!=', ['attr', 'stage'], ['const', 'lost']])
finance rule    audited: 5 checked, 3 violate
a routine write, its commit report: [('erp.Opportunity.booked_dated', 1)]
""")

# -- 14-one-truth-many-consumers.md, line 189 ----------------------------------------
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

# -- 14-one-truth-many-consumers.md, line 215 ----------------------------------------
def change(tr):
    s = semantic(tr)
    new = s.replace(booked_definition, FINANCE_SAYS,
                    reason="finance: revenue is recognised when a deal is won, not while it is open")
    s.withdraw(proposal["id"], reason="applied by the replacement of the definition of booked")
    return new

changed_at = db.history()[0]
finance_definition = db.run(change, attribution={"agent": "carla"})
after = consumers()
for consumer, line in after.items():
    print(f"{consumer:15} {'(same)' if line == before[consumer] else line}")
print("the same routine write, its commit report:", routine_write())
_expect("""
program query   [('bob', Decimal('8000')), ('ann', Decimal('3000'))]
user attribute  {'ann': Decimal('3000'), 'bob': Decimal('8000')}
verbalization   (same)
agent query     ([{'sum': '11000'}], ['erp.Opportunity.booked_dated'])
verified query  [('ann', '3000'), ('bob', '8000')]
agent describe  ('A deal that counts as revenue', ['==', ['attr', 'stage'], ['const', 'won']])
finance rule    audited: 5 checked, 1 violate
the same routine write, its commit report: []
""")

# -- 14-one-truth-many-consumers.md, line 264 ----------------------------------------
today = operations.query(db, BY_OWNER)
old = db.snapshot_at(changed_at)                # the version the last report read, before the change
as_reported = operations.query(db, {**BY_OWNER, "as_of": semantic(old).version()["ref"]})
print("today:       ", today["rows"])
print("as reported: ", as_reported["rows"], "at version", as_reported["version"]["number"])
_expect("""
today:        [{'group': ['bob'], 'sum': '8000'}, {'group': ['ann'], 'sum': '3000'}]
as reported:  [{'group': ['ann'], 'sum': '15000'}, {'group': ['bob'], 'sum': '13000'}] at version 11
""")

# -- 14-one-truth-many-consumers.md, line 289 ----------------------------------------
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
    print(f"  v{item['transaction']} {item['kind']:15} {item['status']:10} by {who['agent']:6}",
          f"for {who.get('on_behalf_of') or '-':5} | {item['reason']}")
tr.abort()
_expect("""
before: ['!=', ['attr', 'stage'], ['const', 'lost']]
now:    ['==', ['attr', 'stage'], ['const', 'won']]
  v4 defined_concept proposed   by carla  for -     | None
  v4 defined_concept accepted   by carla  for -     | the sales team's definition
  v4 definition      proposed   by carla  for -     | None
  v4 definition      accepted   by carla  for -     | the sales team's definition
  v10 defined_concept proposed   by claude for dana  | finance: revenue is recognised when a deal is won
  v12 defined_concept accepted   by carla  for -     | finance: revenue is recognised when a deal is won, not while it is open
  v12 defined_concept superseded by carla  for -     | applied by the replacement of the definition of booked
""")

# -- 14-one-truth-many-consumers.md, line 331 ----------------------------------------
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

# -- 14-one-truth-many-consumers.md, line 357 ----------------------------------------
import re

from proto_db import ProtoConstraintError

RULE = "erp.Opportunity.booked_dated"
NUMBERS = {deal.name: f"deal {number}" for number, deal in enumerate(deals, 1)}

def named(error):                               # cell names are random: name the deals instead
    return re.sub(r"erp\.Opportunity#[0-9a-f]{32}", lambda found: NUMBERS[found.group(0)], str(error))

def promote(tr):
    return semantic(tr).promote(RULE, reason="finance: a booked deal is always dated")

try:
    db.run(promote, attribution={"agent": "carla"})
except ProtoValidationError as error:
    print("promotion refused:", str(error).split(";")[0])
db.run(lambda tr: semantic(tr).update(deals[2], close_date=date(2026, 11, 28)), attribution={"agent": "bob"})
db.run(promote, attribution={"agent": "carla"})
print("finance rule:", consumers()["finance rule"])
_expect("""
promotion refused: The rule 'erp.Opportunity.booked_dated' cannot be promoted: at version 14, 1 violator(s) and 0 exception(s) in force
finance rule: structural
""")

# -- 14-one-truth-many-consumers.md, line 395 ----------------------------------------
SIGNED_TOO = ["or", FINANCE_SAYS, ["==", ["attr", "stage"], ["const", "proposal"]]]

def count_proposals(tr):
    return semantic(tr).replace(finance_definition, SIGNED_TOO,
                                reason="sales: a proposal out for signature counts as booked")

try:
    db.run(count_proposals, attribution={"agent": "carla"})
except ProtoValidationError as error:
    print("replacement refused:", named(error).split(": nothing")[0])
_expect("""
replacement refused: The statements this transaction changes alter what the structural rule 'erp.Opportunity.booked_dated' (A booked deal has a close date) evaluates, which 1 stored entity does not satisfy under the new composition (deal 1)
""")

# -- 14-one-truth-many-consumers.md, line 418 ----------------------------------------
db.run(lambda tr: semantic(tr).update(deals[0], close_date=date(2026, 12, 15)), attribution={"agent": "ann"})
db.run(count_proposals, attribution={"agent": "carla"})
signed = consumers()
for consumer, line in signed.items():
    print(f"{consumer:15} {'(same)' if line == after[consumer] else line}")
try:
    db.run(lambda tr: semantic(tr).update(deals[3], stage="proposal"), attribution={"agent": "bob"})
except ProtoConstraintError as error:
    print("write refused:", error.constraint)
_expect("""
program query   [('ann', Decimal('15000')), ('bob', Decimal('8000'))]
user attribute  {'ann': Decimal('15000'), 'bob': Decimal('8000')}
verbalization   ['Rule booked_dated (structural): A booked deal has a close date.']
agent query     ([{'sum': '23000'}], [])
verified query  [('ann', '15000'), ('bob', '8000')]
agent describe  ('A deal that counts as revenue', ['or', ['==', ['attr', 'stage'], ['const', 'won']], ['==', ['attr', 'stage'], ['const', 'proposal']]])
finance rule    structural
write refused: booked_dated
""")

# -- 14-one-truth-many-consumers.md, line 521 ----------------------------------------
from proto_db.semantic.statements import in_force

tr = db.new_transaction()
[current] = in_force(semantic(tr).statements(subject="erp.Opportunity.booked", kind="defined_concept"))
tr.abort()
WON_AND_DATED = ["and", FINANCE_SAYS, ["not", ["is_missing", ["attr", "close_date"]]]]
db.run(lambda tr: semantic(tr).replace(current["id"], WON_AND_DATED, reason="finance: dated wins only"),
       attribution={"agent": "carla"})
now = consumers()
print(now["user attribute"], "|", now["finance rule"])
_expect("""
{'ann': Decimal('3000'), 'bob': Decimal('8000')} | structural
""")

# -- 14-one-truth-many-consumers.md, line 551 ----------------------------------------
[match] = operations.check_answerable(db, ["revenue"])["matches"]["revenue"]
user = operations.describe(db, match["type_name"])
revenue = next(a for a in user["attributes"] if a["name"] == "revenue")
print(match["type_name"], "|", revenue["meaning"], "|", revenue["expression"]["ast"])
deal = operations.describe(db, "erp.Opportunity")
booked = next(a for a in deal["attributes"] if a["name"] == "booked")
print("booked |", booked["meaning"], "|", booked["expression"]["ast"])
_expect("""
erp.User | The total amount of the user's booked deals | ['sum', 'opportunities', ['attr', 'amount'], ['attr', 'booked']]
booked | A deal that counts as revenue | ['and', ['==', ['attr', 'stage'], ['const', 'won']], ['not', ['is_missing', ['attr', 'close_date']]]]
""")

# -- 14-one-truth-many-consumers.md, line 579 ----------------------------------------
statements_before = len(semantic(db.new_transaction()).statements())
db.run(lambda tr: semantic(tr).update(deals[3], stage="won", close_date=date(2026, 11, 30)),
       attribution={"agent": "bob"})
now = consumers()
print(now["user attribute"], "|", now["finance rule"])
print("new statements:", len(semantic(db.new_transaction()).statements()) - statements_before)
space.close()
_expect("""
{'ann': Decimal('3000'), 'bob': Decimal('13000')} | structural
new statements: 0
""")

print("14_one_truth_many_consumers: OK")
