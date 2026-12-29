#!/usr/bin/env python3
"""2a. Query reference

Generated from docs/tutorial/semantic-model/02a-query-reference.md by ``python tests/docs/test_markdown_tutorials.py --write-scripts``:
the code below is the chapter's code blocks, verbatim and in order. After the blocks of each output the chapter
shows, ``_expect`` compares what they printed with it, so the script checks every figure the chapter shows,
exits with status 1 on the first difference, and prints "02a_query_reference: OK" at the end. Edit the chapter, not this file.

Run it from anywhere: python examples/tutorial/semantic/02a_query_reference.py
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


# -- 02a-query-reference.md, line 16 ----------------------------------------
from datetime import date
from decimal import Decimal

from proto_db import MemoryStorage, ObjectSpace, ProtoValidationError
from proto_db.semantic import semantic

space = ObjectSpace(MemoryStorage())
db = space.new_database("erp")
db.run(lambda tr: tr.install_module("erp_model"))
db.run(lambda tr: tr.install_module("erp_forecast"))      # adds close_date, an optional date

def load(tr):
    s = semantic(tr)
    ann = s.create("erp.User", login="ann", name="Ann Lee")
    bob = s.create("erp.User", login="bob", name="Bob Ruiz")
    pat = s.create("erp.Person", name="Pat Doe", company="Globex")
    sales = s.create("erp.Group", name="sales")
    s.relate("erp.Membership", user=ann, group=sales, role="manager")
    s.relate("erp.Membership", user=bob, group=sales)
    deals = []
    for number, owner, amount, stage, probability, closed in (
            (1, ann, "12000", "proposal", "0.5", date(2026, 12, 20)), (2, ann, "3000", "won", "1", date(2026, 10, 2)),
            (3, bob, "8000", "lost", "0", None), (4, bob, "5000", "lead", "0.1", None),
            (5, bob, "9000", "won", "1", None)):
        dated = {"close_date": closed} if closed else {}
        deals.append(s.create("erp.Opportunity", number=number, title=f"deal {number}", amount=Decimal(amount),
                              stage=stage, probability=Decimal(probability), owner=owner, contact=pat, **dated))
    tr.set_root_object("watchlist", tr.new_list().append_last(deals[0]).append_last(deals[3]))
    return ann, bob, sales, deals

ann, bob, sales, deals = db.run(load)
tr = db.new_transaction()
s = semantic(tr)

# -- 02a-query-reference.md, line 75 ----------------------------------------
answer = s.query({"from": ["extent", "erp.User"], "select": ["login"], "order_by": [[["attr", "login"], "asc"]]})
print(sorted(answer))
print(answer["rows"])
print(answer["version"]["number"], answer["explain"], [term["name"] for term in answer["terms"]])
_expect("""
['explain', 'query', 'rows', 'terms', 'version']
[{'login': 'ann'}, {'login': 'bob'}]
3 {'from': ['extent', 'erp.User'], 'plan': None, 'indexed': [], 'residual': []} ['login']
""")

# -- 02a-query-reference.md, line 101 ----------------------------------------
print(s.query({"from": ["extent", "erp.Opportunity"], "aggregate": ["count"]})["rows"])
_expect("""
[{'count': 5}]
""")

# -- 02a-query-reference.md, line 115 ----------------------------------------
print(s.query({"from": ["via", ["cell", ann.name], "opportunities"], "select": ["number"],
               "order_by": [[["attr", "number"], "asc"]]})["rows"])
print(s.query({"from": ["via", ["cell", sales.name], "memberships", "user"], "select": ["login"],
               "order_by": [[["attr", "login"], "asc"]]})["rows"])
_expect("""
[{'number': 1}, {'number': 2}]
[{'login': 'ann'}, {'login': 'bob'}]
""")

# -- 02a-query-reference.md, line 133 ----------------------------------------
print(s.query({"from": ["root", "watchlist"], "select": ["number"]})["rows"])
print(s.query({"from": ["via", ["root", "watchlist"], "owner"], "select": ["login"]})["rows"])
_expect("""
[{'number': 1}, {'number': 4}]
[{'login': 'ann'}, {'login': 'bob'}]
""")

# -- 02a-query-reference.md, line 155 ----------------------------------------
db.run(lambda tr: semantic(tr).reclassify(semantic(tr).create("erp.Person", name="Kim Ito"), "erp.KeyContact"))
tr.abort()
tr = db.new_transaction()
s = semantic(tr)
print(s.query({"from": ["extent", "erp.Person"], "aggregate": ["count"]})["rows"],
      s.query({"from": ["extent", "erp.Person"], "of_type": "erp.KeyContact", "aggregate": ["count"]})["rows"])
_expect("""
[{'count': 2}] [{'count': 1}]
""")

# -- 02a-query-reference.md, line 188 ----------------------------------------
from proto_db.agent import operations
from proto_db.semantic.diagnostics import diagnose

DEALS = ["extent", "erp.Opportunity"]

def numbers(where):
    return [row["number"] for row in s.query({"from": DEALS, "where": where, "select": ["number"],
                                              "order_by": [[["attr", "number"], "asc"]]})["rows"]]

print("amount > 5000:      ", numbers([">", ["attr", "amount"], ["const", 5000]]))
print("won or lost:        ", numbers(["in", ["attr", "stage"], ["const", ["won", "lost"]]]))
print("open and Ann's:     ", numbers(["and", ["not", ["in", ["attr", "stage"], ["const", ["won", "lost"]]]],
                                       ["==", ["attr", "owner", "login"], ["const", "ann"]]]))
print("expected >= 5000:   ", numbers([">=", ["*", ["attr", "amount"], ["attr", "probability"]], ["const", 5000]]))
print("a model's term:     ", numbers([">=", ["attr", "expected"], ["const", 5000]]))
print("no close date:      ", numbers(["is_missing", ["attr", "close_date"]]))
_expect("""
amount > 5000:       [1, 3, 5]
won or lost:         [2, 3, 5]
open and Ann's:      [1]
expected >= 5000:    [1, 5]
a model's term:      [1, 5]
no close date:       [3, 4, 5]
""")

# -- 02a-query-reference.md, line 225 ----------------------------------------
for tree in ({"from": DEALS, "where": ["==", ["attr", "stagee"], ["const", "won"]]},
             {"from": ["extent", "erp.User"], "where": [">", ["attr", "opportunities", "amount"], ["const", 0]]}):
    try:
        s.query(tree)
    except ProtoValidationError as error:
        print("refused:", error)
print([finding["repair"] for finding in diagnose(s, tree)])
_expect("""
refused: the query's 'where': the type 'erp.Opportunity' declares no attribute or role 'stagee'
refused: the query's 'where': erp.User.opportunities is a many end, so the path does not name one value: use a via over 'opportunities' (and read the attribute of its members)
["erp.User.opportunities is a many end, so the path does not name one value: use a via over 'opportunities' (and read the attribute of its members)"]
""")

# -- 02a-query-reference.md, line 251 ----------------------------------------
deals_per_owner = {"from": DEALS, "where": [">", ["attr", "amount"], ["const", 0]], "aggregate": ["count"],
                   "group_by": [["attr", "owner", "login"]], "order_by": [[["attr", "owner", "login"], "asc"]]}
print(s.query(deals_per_owner)["rows"])
_expect("""
[{'group': ['ann'], 'count': 2}, {'group': ['bob'], 'count': 3}]
""")

# -- 02a-query-reference.md, line 277 ----------------------------------------
print("closes after Nov 1: ", numbers([">", ["attr", "close_date"], ["const", date(2026, 11, 1)]]))
print("not that:           ", numbers(["not", [">", ["attr", "close_date"], ["const", date(2026, 11, 1)]]]))
print("earliest close:     ", s.query({"from": DEALS, "aggregate": ["min", ["attr", "close_date"]]})["rows"])
print("by close date:      ", [row["number"] for row in s.query({"from": DEALS, "select": ["number"],
                               "order_by": [[["attr", "close_date"], "asc"], [["attr", "number"], "asc"]]})["rows"]])
print("grouped:            ", s.query({"from": DEALS, "aggregate": ["count"], "group_by": [["attr", "close_date"]],
                                       "order_by": [[["attr", "close_date"], "asc"]]})["rows"])
_expect("""
closes after Nov 1:  [1]
not that:            [2, 3, 4, 5]
earliest close:      [{'min': datetime.date(2026, 10, 2)}]
by close date:       [2, 1, 3, 4, 5]
grouped:             [{'group': [datetime.date(2026, 10, 2)], 'count': 1}, {'group': [datetime.date(2026, 12, 20)], 'count': 1}, {'group': [None], 'count': 3}]
""")

# -- 02a-query-reference.md, line 307 ----------------------------------------
print(s.query({"from": DEALS, "where": ["==", ["attr", "number"], ["const", 1]],
               "select": ["title", "owner.login", "contact.company", "expected"]})["rows"])
ANN = {"from": ["extent", "erp.User"], "where": ["==", ["attr", "login"], ["const", "ann"]]}
[row] = s.query(ANN)["rows"]
print(type(row).__name__, row.login, row.pipeline)
print(sorted(operations.query(db, ANN)["rows"][0]["values"]))
_expect("""
[{'title': 'deal 1', 'owner.login': 'ann', 'contact.company': 'Globex', 'expected': Decimal('6000.0')}]
Version ann 15000
['login', 'pipeline']
""")

# -- 02a-query-reference.md, line 328 ----------------------------------------
print(s.query({"from": DEALS, "aggregate": ["sum", ["attr", "amount"]]})["rows"])
for op in ("min", "max", "avg"):
    print(op, s.query({"from": DEALS, "aggregate": [op, ["attr", "amount"]]})["rows"])
print(s.query({"from": DEALS, "aggregate": ["sum", ["attr", "amount"]], "group_by": [["attr", "owner", "login"]],
               "order_by": [["aggregate", "desc"]]})["rows"])
print(s.query({"from": DEALS, "aggregate": ["count"], "group_by": [["attr", "owner", "login"], ["attr", "stage"]],
               "order_by": [[["attr", "owner", "login"], "asc"], [["attr", "stage"], "asc"]]})["rows"])
print(s.query({"from": DEALS, "select": ["number", "amount"], "order_by": [[["attr", "amount"], "desc"]],
               "limit": 2})["rows"])
_expect("""
[{'sum': Decimal('37000')}]
min [{'min': Decimal('3000')}]
max [{'max': Decimal('12000')}]
avg [{'avg': Decimal('7400')}]
[{'group': ['bob'], 'sum': Decimal('22000')}, {'group': ['ann'], 'sum': Decimal('15000')}]
[{'group': ['ann', 'proposal'], 'count': 1}, {'group': ['ann', 'won'], 'count': 1}, {'group': ['bob', 'lead'], 'count': 1}, {'group': ['bob', 'lost'], 'count': 1}, {'group': ['bob', 'won'], 'count': 1}]
[{'number': 1, 'amount': Decimal('12000')}, {'number': 5, 'amount': Decimal('9000')}]
""")

# -- 02a-query-reference.md, line 360 ----------------------------------------
[won] = s.query({"from": DEALS, "where": ["==", ["attr", "stage"], ["const", "won"]],
                 "aggregate": ["sum", ["attr", "amount"]]})["rows"]
total = s.query({"from": DEALS, "aggregate": ["sum", ["attr", "amount"]]})
print(won["sum"], "of", total["rows"][0]["sum"], "=", won["sum"] / total["rows"][0]["sum"],
      "at version", total["version"]["number"])
print(s.query({"from": DEALS, "where": ["==", ["attr", "stage"], ["const", "won"]],
               "aggregate": ["sum", ["/", ["attr", "amount"], ["const", total["rows"][0]["sum"]]]]})["rows"])
_expect("""
12000 of 37000 = 0.3243243243243243243243243243 at version 4
[{'sum': Decimal('0.32432432432432432432432432428')}]
""")

# -- 02a-query-reference.md, line 388 ----------------------------------------
first = s.query({"from": DEALS, "aggregate": ["sum", ["attr", "amount"]]})
tr.abort()
db.run(lambda tr: semantic(tr).update(deals[3], amount=Decimal("50000")))
tr = db.new_transaction()
s = semantic(tr)
print("now:       ", s.query({"from": DEALS, "aggregate": ["sum", ["attr", "amount"]]})["rows"])
then = semantic(db.snapshot_at(first["version"]["ref"]))       # a session over that version
print("as before: ", then.query({"from": DEALS, "aggregate": ["sum", ["attr", "amount"]]})["rows"],
      "at version", then.version()["number"])
print("as_of:     ", operations.query(db, {"from": DEALS, "aggregate": ["sum", ["attr", "amount"]],
                                           "as_of": first["version"]["ref"]})["rows"])
_expect("""
now:        [{'sum': Decimal('82000')}]
as before:  [{'sum': Decimal('37000')}] at version 4
as_of:      [{'sum': '37000'}]
""")

# -- 02a-query-reference.md, line 455 ----------------------------------------
answer = s.query({"from": DEALS, "where": ["==", ["attr", "stage"], ["const", "lead"]], "select": ["number"]},
                 members=True)
[lead] = answer["members"]
print(answer["rows"], lead.title, lead.entity == deals[3])
_expect("""
[{'number': 4}] deal 4 True
""")

# -- 02a-query-reference.md, line 487 ----------------------------------------
closed = {"from": DEALS, "where": ["==", ["attr", "stage"], ["const", "closed"]], "aggregate": ["count"]}
for finding in diagnose(s, closed):
    print(finding["code"], finding["severity"], finding["path"], "|", finding["repair"])
print(operations.check_query(db, closed)["ok"])
try:
    s.query(closed)
except ProtoValidationError:
    print("the query is refused before reading")
print(s.query({"from": DEALS, "where": ["==", ["attr", "stage"], ["const", "won"]]})["explain"])
_expect("""
undeclared_value error /where | erp.Opportunity.stage takes only 'lead', 'qualified', 'proposal', 'won', 'lost', and the values are enforced (no stored value lies outside them); 'closed' is not one of them, so this comparison can never hold, whatever is stored, and the filter requires it: compare with one of them
False
the query is refused before reading
{'from': ['extent', 'erp.Opportunity'], 'plan': None, 'indexed': [], 'residual': [['==', ['attr', 'stage'], ['const', 'won']]]}
""")

# -- 02a-query-reference.md, line 519 ----------------------------------------
tr.abort()
db.run(lambda tr: semantic(tr).relate("erp.Membership", user=ann, group=sales, role="owner"))   # not in the list
tr = db.new_transaction()
s = semantic(tr)
owners = {"from": ["via", ["cell", sales.name], "memberships"], "where": ["==", ["attr", "role"], ["const", "owner"]],
          "aggregate": ["count"]}
answer = s.query(owners)
print(answer["rows"], [(d["code"], d["severity"]) for d in answer["diagnostics"]])
off_list = {"from": ["via", ["cell", sales.name], "memberships"],
            "where": ["not", ["in", ["attr", "role"], ["const", ["member", "manager"]]]], "select": ["user.login", "role"]}
print(operations.check_query(db, off_list)["ok"], s.query(off_list)["rows"])
_expect("""
[{'count': 1}] [('undeclared_value', 'warning')]
True [{'user.login': 'ann', 'role': 'owner'}]
""")

# -- 02a-query-reference.md, line 557 ----------------------------------------
tree = operations.from_json({"from": ["extent", "erp.Opportunity"],
                             "where": [">", ["attr", "close_date"], ["const", {"date": "2026-11-01"}]],
                             "select": ["number", "amount", "close_date"]})
for row in operations.query(db, tree)["rows"]:
    print(row["type_name"], row["values"], row["entity"]["cell"].split("#")[0])
as_text = {"from": DEALS, "where": [">", ["attr", "close_date"], ["const", "2026-11-01"]]}
try:
    operations.query(db, as_text)
except ProtoValidationError as error:
    refused = error
    print("refused:", error)
try:
    s.query(as_text)
except ProtoValidationError as error:
    print("the program's query, refused too:", str(error) == str(refused))
print([finding["code"] for finding in operations.check_query(db, as_text)["diagnostics"]],
      [finding["code"] for finding in diagnose(s, as_text)])
print(operations.query(db, {"from": ["extent", "erp.User"], "select": ["login", "name"],
                            "order_by": [[["attr", "login"], "asc"]]})["rows"][0]["values"])
tr.abort()
space.close()
_expect("""
erp.Opportunity {'number': 1, 'amount': '12000', 'close_date': '2026-12-20'} erp.Opportunity
refused: the query's 'where' at /where: operator '>' compares 'close_date', a date, with a constant, a text: values of different kinds are never equal or ordered, so the comparison is false for every value; instead, write the constant as a date (in JSON, {"date": "YYYY-MM-DD"})
the program's query, refused too: True
['wrong_kind'] ['wrong_kind']
{'login': 'ann'}
""")

print("02a_query_reference: OK")
