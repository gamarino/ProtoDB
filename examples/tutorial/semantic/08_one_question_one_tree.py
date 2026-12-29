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


# -- 08-one-question-one-tree.md, line 19 ----------------------------------------
from decimal import Decimal

from proto_db import MemoryStorage, ObjectSpace, ProtoConflictError, ProtoValidationError
from proto_db.semantic import semantic

space = ObjectSpace(MemoryStorage())
db = space.new_database("erp")
db.run(lambda tr: tr.install_module("erp_model"))

def load(tr):
    s = semantic(tr)
    ann = s.create("erp.User", login="ann", name="Ann Lee")
    bob = s.create("erp.User", login="bob", name="Bob Ruiz")
    pat = s.create("erp.Person", name="Pat Doe", company="Globex")
    deals = [s.create("erp.Opportunity", number=number, title=f"deal {number}", amount=Decimal(amount),
                      stage=stage, probability=Decimal(probability), owner=owner, contact=pat)
             for number, owner, amount, stage, probability in (
                 (1, ann, "12000", "proposal", "0.4"), (2, ann, "3000", "won", "1"),
                 (3, bob, "5000", "won", "1"), (4, bob, "2500", "lost", "0"), (5, bob, "8000", "proposal", "0.25"))]
    return deals

deals = db.run(load)
DEALS = ["extent", "erp.Opportunity"]

# -- 08-one-question-one-tree.md, line 112 ----------------------------------------
tr = db.new_transaction()
s = semantic(tr)

by_stage = s.query({"from": DEALS, "aggregate": ["sum", ["attr", "amount"]],
                    "group_by": [["attr", "stage"]], "order_by": [["aggregate", "desc"]]})
print(by_stage["rows"])

leader = s.query({"from": DEALS, "aggregate": ["sum", ["attr", "amount"]],
                  "group_by": [["attr", "owner", "login"]], "order_by": [["aggregate", "desc"]], "limit": 1})
print(leader["rows"])

for op in ("min", "max", "avg"):
    print(op, s.query({"from": DEALS, "aggregate": [op, ["attr", "amount"]]})["rows"])
tr.abort()
_expect("""
[{'group': ['proposal'], 'sum': Decimal('20000')}, {'group': ['won'], 'sum': Decimal('8000')}, {'group': ['lost'], 'sum': Decimal('2500')}]
[{'group': ['bob'], 'sum': Decimal('15500')}]
min [{'min': Decimal('2500')}]
max [{'max': Decimal('12000')}]
avg [{'avg': Decimal('6100')}]
""")

# -- 08-one-question-one-tree.md, line 161 ----------------------------------------
tr = db.new_transaction()
s = semantic(tr)
print(s.query({"from": DEALS, "select": ["number", "amount"], "order_by": [[["attr", "amount"], "desc"]],
               "limit": 1})["rows"])
for tree in ({"from": DEALS, "aggregate": ["sum", ["attr", "amount"]], "group_by": [["attr", "stage"]],
              "order_by": [[["attr", "number"], "asc"]]},
             {"from": DEALS, "aggregate": ["count"], "limit": 0}):
    try:
        s.query(tree)
    except ProtoValidationError as error:
        print("refused:", error)
tr.abort()
_expect("""
[{'number': 1, 'amount': Decimal('12000')}]
refused: A grouped query's 'order_by' terms are its group terms or 'aggregate', not ['attr', 'number']
refused: A query's 'limit' is an int of at least 1, not 0
""")

# -- 08-one-question-one-tree.md, line 202 ----------------------------------------
tr = db.new_transaction()
s = semantic(tr)
in_thousands = s.query({"from": DEALS, "aggregate": ["avg", ["/", ["attr", "amount"], ["const", 1000]]]})
print(in_thousands["rows"])
try:
    s.query({"from": DEALS, "aggregate": ["sum", ["/", ["attr", "amount"], ["attr", "probability"]]]})
except ProtoValidationError as error:
    print("refused:", str(error).split(": ", 1)[-1])
tr.abort()
_expect("""
[{'avg': Decimal('6.1')}]
refused: division by zero in '/'
""")

# -- 08-one-question-one-tree.md, line 248 ----------------------------------------
LEADER = {"from": DEALS, "aggregate": ["sum", ["attr", "amount"]],
          "group_by": [["attr", "owner", "login"]], "order_by": [["aggregate", "desc"]], "limit": 1}

marking = db.new_transaction()
s = semantic(marking)
print("leader read:", s.query(LEADER)["rows"])
db.run(lambda tr: semantic(tr).update(deals[0], amount=Decimal("20000")))    # another writer, Ann's deal
s.update(deals[4], title="deal 5, leader's largest")
try:
    marking.commit()
except ProtoConflictError:
    print("the marking conflicts: a deal it read changed")
tr = db.new_transaction()
print("leader now:", semantic(tr).query(LEADER)["rows"])
tr.abort()
_expect("""
leader read: [{'group': ['bob'], 'sum': Decimal('15500')}]
the marking conflicts: a deal it read changed
leader now: [{'group': ['ann'], 'sum': Decimal('23000')}]
""")

# -- 08-one-question-one-tree.md, line 311 ----------------------------------------
from proto_db.semantic.diagnostics import diagnose

tr = db.new_transaction()
s = semantic(tr)
for tree in ({"from": DEALS, "where": ["==", ["attr", "stage"], ["const", "maybe"]]},
             {"from": DEALS, "aggregate": ["sum", ["attr", "quotes", "amount"]]},
             {"from": DEALS, "select": ["opportunity"]}):
    for diagnostic in diagnose(s, tree):
        print(diagnostic["code"], diagnostic["path"], "|", diagnostic["repair"])
tr.abort()
_expect("""
undeclared_value /where | erp.Opportunity.stage takes only 'lead', 'qualified', 'proposal', 'won', 'lost', and the values are enforced (no stored value lies outside them); 'maybe' is not one of them, so this comparison can never hold, whatever is stored, and the filter requires it: compare with one of them
many_step /aggregate/1/1 | erp.Opportunity.quotes is a many end, so the path does not name one value: use a via over 'quotes' (and read the attribute of its members)
mixed_units /aggregate/1 | unit not checked: erp.Quote.amount is in 'currency:company', and 'company' is not a path of erp.Quote, so the catalog does not say which unit each value is in: check that the values share one, or filter to one
wrong_direction /select/0/1 | erp.Opportunity has no 'opportunity'; erp.Quote.opportunity points at erp.Opportunity, which reaches erp.Quote through its own role 'quotes' (the inverse): follow 'quotes' instead
""")

# -- 08-one-question-one-tree.md, line 370 ----------------------------------------
import pathlib
import sys
import tempfile

from proto_db.agent import operations

PRICED = """
from decimal import Decimal

from proto_db.registry import module
from proto_db.semantic import Extension, Field

priced = module("erp_priced", depends=("erp_model",))


class PricedOpportunity(Extension):
    __extends__ = "erp.Opportunity"
    currency = Field(str, meaning="The ISO 4217 code of the currency the deal is priced in")
    price = Field(Decimal, unit="currency:currency", meaning="The price of the sale, in the deal's currency")
"""
priced_code = tempfile.TemporaryDirectory(prefix="erp-priced-")
pathlib.Path(priced_code.name, "erp_priced.py").write_text(PRICED, encoding="utf-8")
sys.path.insert(0, priced_code.name)

with ObjectSpace(MemoryStorage()) as priced_space:
    priced_db = priced_space.new_database("erp")
    priced_db.run(lambda tr: tr.install_module("erp_priced"))

    def priced_deals(tr):
        s = semantic(tr)
        ann = s.create("erp.User", login="ann", name="Ann Lee")
        pat = s.create("erp.Person", name="Pat Doe")
        for number, currency, price in ((1, "EUR", "12000"), (2, "EUR", "3000"), (3, "USD", "5000")):
            s.create("erp.Opportunity", number=number, title=f"deal {number}", amount=Decimal(price),
                     currency=currency, price=Decimal(price), owner=ann, contact=pat)
    priced_db.run(priced_deals)

    PRICES = {"from": ["extent", "erp.Opportunity"], "aggregate": ["sum", ["attr", "price"]]}
    for label, tree in (("in euros", {**PRICES, "where": ["==", ["attr", "currency"], ["const", "EUR"]]}),
                        ("per currency", {**PRICES, "group_by": [["attr", "currency"]],
                                          "order_by": [[["attr", "currency"], "asc"]]}),
                        ("everything", PRICES)):
        answer = operations.query(priced_db, tree, checked=True)
        if "rows" in answer:
            print(f"{label:12}", answer["rows"], "| diagnostics:", answer.get("diagnostics", []),
                  "| caveats:", answer.get("caveats", []))
        else:
            print(f"{label:12} refused |", answer["diagnostics"][0]["repair"])
    plain = semantic(priced_db.new_transaction()).query(PRICES)
    print(f"{'plain query':12}", plain["rows"], "| diagnostics:",
          [(d["code"], d["severity"]) for d in plain["diagnostics"]])
sys.path.remove(priced_code.name)
priced_code.cleanup()
_expect("""
in euros     [{'sum': '15000'}] | diagnostics: [] | caveats: []
per currency [{'group': ['EUR'], 'sum': '15000'}, {'group': ['USD'], 'sum': '5000'}] | diagnostics: [] | caveats: []
everything   refused | erp.Opportunity.price is in 'currency:currency', and a group holds more than one currency: group by currency (or filter to one)
plain query  [{'sum': Decimal('20000')}] | diagnostics: [('mixed_units', 'error')]
""")

# -- 08-one-question-one-tree.md, line 465 ----------------------------------------
OFF_LIST = {"from": DEALS, "where": ["not", ["in", ["attr", "stage"],
                                             ["const", ["lead", "qualified", "proposal", "won", "lost"]]]],
            "aggregate": ["count"]}
tr = db.new_transaction()
s = semantic(tr)
print(diagnose(s, OFF_LIST), s.query(OFF_LIST)["rows"])
tr.abort()
_expect("""
[] [{'count': 0}]
""")

# -- 08-one-question-one-tree.md, line 503 ----------------------------------------
from proto_db.agent import operations

answer = operations.query(db, LEADER, checked=True)
print(answer["rows"], "at version", answer["version"]["number"])

db.run(lambda tr: semantic(tr).update(deals[2], amount=Decimal("15000")))     # Bob's won deal grows later
print("now:", operations.query(db, LEADER)["rows"])
print("as answered:", operations.query(db, {**LEADER, "as_of": answer["version"]["ref"]})["rows"])
print(operations.query(db, {"from": DEALS, "where": ["==", ["attr", "stage"], ["const", "closed"]]},
                       checked=True)["diagnostics"][0]["repair"])
_expect("""
[{'group': ['ann'], 'sum': '23000'}] at version 3
now: [{'group': ['bob'], 'sum': '25500'}]
as answered: [{'group': ['ann'], 'sum': '23000'}]
erp.Opportunity.stage takes only 'lead', 'qualified', 'proposal', 'won', 'lost', and the values are enforced (no stored value lies outside them); 'closed' is not one of them, so this comparison can never hold, whatever is stored, and the filter requires it: compare with one of them
""")

# -- 08-one-question-one-tree.md, line 536 ----------------------------------------
tr = db.new_transaction()
rows = semantic(tr).query({"from": DEALS, "select": ["owner.login", "amount"]})["rows"]
tr.abort()
by_hand = {}
for row in rows:
    by_hand[row["owner.login"]] = by_hand.get(row["owner.login"], 0) + float(row["amount"])
db.run(lambda tr: semantic(tr).update(deals[1], amount=Decimal("9000")))     # Ann's won deal is re-priced

tr = db.new_transaction()
answer = semantic(tr).query({**LEADER, "limit": 2})
tr.abort()
print("the copy: ", dict(sorted(by_hand.items())), "(no version)")
print("the model:", answer["rows"], "at version", answer["version"]["number"])
_expect("""
the copy:  {'ann': 23000.0, 'bob': 25500.0} (no version)
the model: [{'group': ['ann'], 'sum': Decimal('29000')}, {'group': ['bob'], 'sum': Decimal('25500')}] at version 5
""")

# -- 08-one-question-one-tree.md, line 591 ----------------------------------------
tr = db.new_transaction()
print(semantic(tr).query({"from": DEALS,
                          "where": ["in", ["attr", "stage"], ["const", ["lead", "qualified", "proposal"]]],
                          "aggregate": ["sum", ["attr", "expected"]], "group_by": [["attr", "owner", "login"]],
                          "order_by": [["aggregate", "desc"]]})["rows"])
tr.abort()
_expect("""
[{'group': ['ann'], 'sum': Decimal('8000.0')}, {'group': ['bob'], 'sum': Decimal('2000.00')}]
""")

# -- 08-one-question-one-tree.md, line 626 ----------------------------------------
tr = db.new_transaction()
s = semantic(tr)
[won] = s.query({"from": DEALS, "where": ["==", ["attr", "stage"], ["const", "won"]],
                 "aggregate": ["sum", ["attr", "amount"]]})["rows"]
total = s.query({"from": DEALS, "aggregate": ["sum", ["attr", "amount"]]})
print(won["sum"], "/", total["rows"][0]["sum"], "=", won["sum"] / total["rows"][0]["sum"],
      "at version", total["version"]["number"])
tr.abort()
_expect("""
24000 / 54500 = 0.4403669724770642201834862385 at version 5
""")

# -- 08-one-question-one-tree.md, line 661 ----------------------------------------
checked = operations.check_query(db, {"from": DEALS, "where": ["==", ["attr", "stage"], ["const", "closed"]],
                                      "aggregate": ["sum", ["attr", "amount"]]})
print(checked["ok"], [d["code"] for d in checked["diagnostics"]])
described = operations.describe(db, "erp.Opportunity")
print([f"{element['name']}: {element['meaning']}" for element in described["attributes"] + described["intents"]
       if "closed" in (element.get("meaning") or "")])
repaired = {"from": DEALS, "where": ["in", ["attr", "stage"], ["const", ["won", "lost"]]],
            "aggregate": ["sum", ["attr", "amount"]]}
print(operations.check_query(db, repaired)["ok"], operations.query(db, repaired)["rows"])
space.close()
_expect("""
False ['undeclared_value', 'mixed_units']
['move_to: Move the opportunity to another stage; a won or lost opportunity is closed']
True [{'sum': '26500'}]
""")

print("08_one_question_one_tree: OK")
