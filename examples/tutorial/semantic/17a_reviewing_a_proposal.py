#!/usr/bin/env python3
"""17a. Reviewing a proposal

Generated from docs/tutorial/semantic-model/17a-reviewing-a-proposal.md by ``python tests/docs/test_markdown_tutorials.py --write-scripts``:
the code below is the chapter's code blocks, verbatim and in order. After the blocks of each output the chapter
shows, ``_expect`` compares what they printed with it, so the script checks every figure the chapter shows,
exits with status 1 on the first difference, and prints "17a_reviewing_a_proposal: OK" at the end. Edit the chapter, not this file.

Run it from anywhere: python examples/tutorial/semantic/17a_reviewing_a_proposal.py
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


# -- 17a-reviewing-a-proposal.md, line 69 ----------------------------------------
import importlib.util
import os
import tempfile

import proto_db
from proto_db import FileStorage, ObjectSpace
from proto_db.semantic import semantic
from proto_db.semantic.impact import impact_report
from proto_db.semantic.statements import in_force

REPO = os.path.dirname(os.path.dirname(proto_db.__file__))
spec = importlib.util.spec_from_file_location("build_demo", os.path.join(REPO, "examples", "demo", "build_demo.py"))
build_demo = importlib.util.module_from_spec(spec)
spec.loader.exec_module(build_demo)

home = tempfile.TemporaryDirectory(prefix="reviewing-a-proposal-")
facts = build_demo.build(os.path.join(home.name, "demo"))
space = ObjectSpace(FileStorage(os.path.join(home.name, "demo", "space")),
                    modules_mapping={**build_demo.MAPPING, "erp_actions": "erp_actions"})
db = space.open_database("erp")
dana = {"agent": "dana"}

def booked(unit):
    return {"question": f"What are {unit}'s booked sales?",
            "tree": {"from": ["extent", "erp.BusinessUnit"], "where": ["==", ["attr", "name"], ["const", unit]],
                     "aggregate": ["sum", ["attr", "booked_sales"]]}}

def settle(tr):
    s = semantic(tr)
    for subject, value in (("erp.BusinessUnit", booked("North")), ("erp.BusinessUnit", booked("South")),
                           ("erp.SalesOrder", {"question": "How many orders are there?",
                                               "tree": {"from": ["extent", "erp.SalesOrder"], "aggregate": ["count"]}})):
        s.accept(s.propose("verified_query", subject, value))

db.run(settle, attribution=dana)
print(db.history()[0].version)
_expect("""
14
""")

# -- 17a-reviewing-a-proposal.md, line 116 ----------------------------------------
cfo = {"agent": "cfo", "activity": "credit policy"}

def redefine(tr):
    s = semantic(tr)
    [current] = in_force(s.statements(subject="erp.BusinessUnit.booked_sales", kind="defined_concept"))
    s.replace(current["id"], ["sum", "orders", ["attr", "total"], build_demo.NOT_CANCELLED_NOR_ON_HOLD],
              reason="an order on hold for credit is not booked until credit releases it")

report = impact_report(db, redefine, attribution=cfo)
for entry in report["verified_queries"]:
    print(entry["question"], entry["before"]["rows"][0]["sum"], "->", entry["after"]["rows"][0]["sum"])
print("unchanged:", len(report["unchanged"]), "| complete:", report["complete"], "| read version",
      report["version"]["number"])
print("refused:", report["acceptance"]["refusal"], "| would commit:", report["acceptance"]["commits"])
print("newest version still", db.history()[0].version)
_expect("""
What are North's booked sales? 1219.10 -> 725.70
What are South's booked sales? 740.00 -> 668.00
unchanged: 1 | complete: True | read version 14
refused: None | would commit: True
newest version still 14
""")

# -- 17a-reviewing-a-proposal.md, line 148 ----------------------------------------
print([report[section] for section in ("rules", "scopes", "principals", "intents", "migrations")])
_expect("""
[[], [], [], [], []]
""")

# -- 17a-reviewing-a-proposal.md, line 163 ----------------------------------------
from proto_db.agent import operations
from proto_db.agent.mcp_server import find_principal

north = find_principal(db, "north-analyst")
on_hold = {"kind": "verified_query", "subject": "erp.SalesOrder", "value": {
    "question": "How many orders are on hold?",
    "tree": {"from": ["extent", "erp.SalesOrder"], "where": ["==", ["attr", "state"], ["const", "H"]],
             "aggregate": ["count"]}}}
answer = operations.propose(db, on_hold, attribution={"agent": "north-analyst", "on_behalf_of": "dana"},
                            impact=True, principal=north)
seen = answer["impact"]
print(seen["verified_queries"][0]["question"], seen["verified_queries"][0]["before"],
      seen["verified_queries"][0]["after"])
print("withheld from the agent:", seen["withheld"])
_expect("""
How many orders are on hold? None {'rows': [{'count': 1}]}
withheld from the agent: ['acceptance', 'rules', 'migrations']
""")

# -- 17a-reviewing-a-proposal.md, line 190 ----------------------------------------
proposal = answer["id"]
full = impact_report(db, proposal)
[entry] = full["verified_queries"]
print(entry["id"] == proposal, entry["after"], full["acceptance"]["refusal"])
_expect("""
True {'rows': [{'count': 2}]} None
""")

# -- 17a-reviewing-a-proposal.md, line 208 ----------------------------------------
db.run(lambda tr: semantic(tr).accept(proposal), attribution=dana)
print(len(semantic(db.snapshot_at(db.history()[0])).verified_queries("erp.SalesOrder")))
_expect("""
2
""")

# -- 17a-reviewing-a-proposal.md, line 224 ----------------------------------------
def open_deals(tr):
    tr.install_module("erp_actions")
    s = semantic(tr)
    [role] = s.query({"from": ["extent", "proto.Role"], "where": ["==", ["attr", "name"], ["const", "demo-reader"]]},
                     members=True)["members"]
    s.update(role.entity, readable=[*role.record.readable, "erp.Opportunity"])

access = {"agent": "operator", "activity": "access"}
report = impact_report(db, open_deals, attribution=access)
for entry in report["intents"]:
    print(entry["intent"], entry["before"], "->", entry["after"], "opens" if entry["opens"] else "")
for entry in report["principals"]:
    print(entry["name"], [(w["type_name"], w["reason"]) for w in entry["widened"]], entry["intents"])
_expect("""
erp.Opportunity.reassess None -> allowed opens
erp.Opportunity.win None -> propose opens
north-analyst [('erp.Opportunity', 'readable')] []
public-reader [('erp.Opportunity', 'readable')] []
south-analyst [('erp.Opportunity', 'readable')] []
""")

# -- 17a-reviewing-a-proposal.md, line 257 ----------------------------------------
starved = impact_report(db, open_deals, attribution=access, records=1)
print(len(starved["intents"]), len(starved["principals"]), "| complete:", starved["complete"])
print(sorted({(entry["section"], entry["reason"]) for entry in starved["not_run"]}))
_expect("""
2 3 | complete: False
[('verified_queries', 'budget')]
""")

# -- 17a-reviewing-a-proposal.md, line 277 ----------------------------------------
short = impact_report(db, redefine, attribution=cfo, records=3)
shown = [entry["question"] for entry in short["verified_queries"]]
print("shown:", shown, "| unchanged:", len(short["unchanged"]))
print([(entry["section"], entry["reason"], entry["field"]) for entry in short["not_run"]])
print("complete:", short["complete"])
_expect("""
shown: [] | unchanged: 0
[('verified_queries', 'budget', 'records'), ('verified_queries', 'budget', 'records'), ('verified_queries', 'budget', 'records'), ('verified_queries', 'budget', 'records')]
complete: False
""")

# -- 17a-reviewing-a-proposal.md, line 299 ----------------------------------------
def hold(tr):
    s = semantic(tr)
    [order] = s.query({"from": ["extent", "erp.SalesOrder"], "where": ["==", ["attr", "number"], ["const", 101]]},
                      members=True)["members"]
    s.update(order.entity, state="H")

db.run(hold, attribution={"agent": "order-desk", "activity": "credit hold"})
again = impact_report(db, redefine, attribution=cfo)
north_figures = next(e for e in again["verified_queries"] if e["question"] == "What are North's booked sales?")
print(again["version"]["number"], north_figures["before"]["rows"][0]["sum"], "->",
      north_figures["after"]["rows"][0]["sum"])
space.close()
_expect("""
17 1219.10 -> 279.00
""")

# -- 17a-reviewing-a-proposal.md, line 352 ----------------------------------------
space = ObjectSpace(FileStorage(os.path.join(home.name, "demo", "space")),
                    modules_mapping={**build_demo.MAPPING, "erp_actions": "erp_actions"})
db = space.open_database("erp")

def retract_count(tr):
    s = semantic(tr)
    [query] = [q for q in s.verified_queries("erp.SalesOrder") if q["question"] == "How many orders are there?"]
    s.retract(query["id"], reason="the order count is reported elsewhere")

[entry] = impact_report(db, retract_count, attribution=dana)["verified_queries"]
print(entry["before"], entry["after"])

south = find_principal(db, "south-analyst")

def bind_north(tr):
    s = semantic(tr)
    s.update(south, bindings={"company": [*s.get(south).bindings["company"], "NORTH"]})

[entry] = impact_report(db, bind_north, attribution=access)["principals"]
print(entry["name"], [w["type_name"] for w in entry["widened"]])

tiny = impact_report(db, redefine, attribution=cfo, records=1)
print(tiny["acceptance"]["evaluated"], tiny["complete"])

closed = db.run(lambda tr: semantic(tr).propose("verified_query", "erp.SalesOrder", {
    "question": "How many orders are closed?",
    "tree": {"from": ["extent", "erp.SalesOrder"], "where": ["==", ["attr", "state"], ["const", "C"]],
             "aggregate": ["count"]}}), attribution=dana)
seen = operations.impact(db, closed, principal=south)
print(seen["verified_queries"][0]["after"], seen["principals"])
space.close()
home.cleanup()
_expect("""
{'rows': [{'count': 8}]} None
south-analyst ['erp.BusinessUnit']
True False
{'rows': [{'count': 1}]} []
""")

print("17a_reviewing_a_proposal: OK")
