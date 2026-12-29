#!/usr/bin/env python3
"""15a. Evaluating an agent against the verified queries

Generated from docs/tutorial/semantic-model/15a-evaluating-an-agent.md by ``python tests/docs/test_markdown_tutorials.py --write-scripts``:
the code below is the chapter's code blocks, verbatim and in order. After the blocks of each output the chapter
shows, ``_expect`` compares what they printed with it, so the script checks every figure the chapter shows,
exits with status 1 on the first difference, and prints "15a_evaluating_an_agent: OK" at the end. Edit the chapter, not this file.

Run it from anywhere: python examples/tutorial/semantic/15a_evaluating_an_agent.py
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


# -- 15a-evaluating-an-agent.md, line 55 ----------------------------------------
import json
import os
import subprocess
import sys
import tempfile
from decimal import Decimal

from proto_db import FileStorage, ObjectSpace
from proto_db.semantic import semantic

home = tempfile.TemporaryDirectory(prefix="evaluating-an-agent-")
PATH = os.path.join(home.name, "space")

space = ObjectSpace(FileStorage(PATH, create=True))
db = space.new_database("erp")
db.run(lambda tr: tr.install_module("erp_model"), attribution={"agent": "carla"})

def load(tr):
    s = semantic(tr)
    ann = s.create("erp.User", login="ann", name="Ann Lee")
    bob = s.create("erp.User", login="bob", name="Bob Ruiz")
    pat = s.create("erp.Person", name="Pat Doe", company="Globex")
    for number, owner, amount, stage in ((1, ann, "12000", "proposal"), (2, ann, "3000", "won"),
                                         (3, bob, "8000", "won"), (4, bob, "500", "lead"), (5, ann, "900", "lost")):
        s.create("erp.Opportunity", number=number, title=f"deal {number}", amount=Decimal(amount), stage=stage,
                 owner=owner, contact=pat)

db.run(load, attribution={"agent": "loader", "source": "crm-import"})

DEALS = ["extent", "erp.Opportunity"]
VERIFIED = {
    "won": {"question": "How much have we won?",
            "tree": {"from": DEALS, "where": ["==", ["attr", "stage"], ["const", "won"]],
                     "aggregate": ["sum", ["attr", "amount"]]}},
    "won_by": {"question": "How much has one owner won?", "parameters": {"login": "str"},
               "tree": {"from": DEALS, "where": ["and", ["==", ["attr", "stage"], ["const", "won"]],
                                                 ["==", ["attr", "owner", "login"], ["param", "login"]]],
                        "aggregate": ["sum", ["attr", "amount"]]}},
    "largest": {"question": "Which deal is the largest?",
                "tree": {"from": DEALS, "order_by": [[["attr", "amount"], "desc"]], "limit": 1, "select": ["number"]}},
    "open": {"question": "How many deals are still being worked?",
             "tree": {"from": DEALS, "where": ["in", ["attr", "stage"], ["const", ["lead", "qualified", "proposal"]]],
                      "aggregate": ["count"]}},
}

def verify(tr, value):
    s = semantic(tr)
    return s.accept(s.propose("verified_query", "erp.Opportunity", value))

ids = {name: db.run(lambda tr: verify(tr, value), attribution={"agent": "carla"}) for name, value in VERIFIED.items()}
space.close()

# -- 15a-evaluating-an-agent.md, line 118 ----------------------------------------
CASES = {"cases": [
    {"id": "won", "question": "What is our total of won business?", "answer": "number",
     "ground_truth": {"verified": ids["won"]}},
    {"id": "ann", "question": "How much has Ann closed successfully?", "answer": "number",
     "ground_truth": {"verified": ids["won_by"], "parameters": {"login": "ann"}}},
    {"id": "largest", "question": "What is our biggest deal?", "answer": "cell",
     "ground_truth": {"verified": ids["largest"]}},
    {"id": "open", "question": "How many deals are open?", "answer": "number",
     "ground_truth": {"verified": ids["open"]}},
    {"id": "margin", "question": "What gross margin do our deals make?", "ground_truth": "not_answerable"},
]}
with open(os.path.join(home.name, "cases.json"), "w", encoding="utf-8") as f:
    json.dump(CASES, f, indent=2)

# -- 15a-evaluating-an-agent.md, line 147 ----------------------------------------
import asyncio

from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client

import erp_model

TUTORIAL = os.path.dirname(os.path.abspath(erp_model.__file__))
REPO = os.path.dirname(os.path.dirname(TUTORIAL))
ENV = dict(os.environ, PYTHONPATH=os.pathsep.join([REPO, TUTORIAL]))
os.makedirs(os.path.join(home.name, "logs"), exist_ok=True)

def recorded(case_id, *calls):
    """Play the calls through a server whose usage log is logs/<case_id>.jsonl; the text of each answer."""
    server = StdioServerParameters(command=sys.executable, env=ENV, args=[
        "-m", "proto_db.agent", "--path", PATH, "--database", "erp", "--checked",
        "--usage-log", os.path.join(home.name, "logs", f"{case_id}.jsonl"), "--log-trees"])
    async def session():
        with open(os.path.join(home.name, "server.log"), "a", encoding="utf-8") as errlog:
            async with stdio_client(server, errlog=errlog) as (read, write):
                async with ClientSession(read, write) as client:
                    await client.initialize()
                    return [(await client.call_tool(tool, arguments)).content[0].text for tool, arguments in calls]
    return asyncio.run(session())

# -- 15a-evaluating-an-agent.md, line 177 ----------------------------------------
WON_TREE = {"from": DEALS, "where": ["==", ["attr", "stage"], ["const", "won"]], "aggregate": ["sum", ["attr", "amount"]]}
NOT_WON = {"from": DEALS, "where": ["!=", ["attr", "stage"], ["const", "won"]], "aggregate": ["count"]}
BIGGEST = {"from": DEALS, "order_by": [[["attr", "amount"], "desc"]], "limit": 1, "select": ["number", "amount"]}

[won] = recorded("won", ("query", {"tree": WON_TREE}))
[ann] = recorded("ann", ("query", {"tree": {"verified": ids["won_by"], "parameters": {"login": "ann"}}}))
_, biggest = recorded("largest", ("check_answerable", {"terms": ["deal", "biggest"]}), ("query", {"tree": BIGGEST}))
[not_won] = recorded("open", ("query", {"tree": NOT_WON}))
[margin] = recorded("margin", ("check_answerable", {"terms": ["gross margin", "deal"]}))

ANSWERS = {"agent": "recorded run (no language model)", "answers": {
    "won": {"answer": "11000.00", "usage_log": "logs/won.jsonl"},
    "ann": {"answer": "3000", "usage_log": "logs/ann.jsonl"},
    "largest": {"answer": json.loads(biggest)["rows"][0]["entity"]["cell"], "usage_log": "logs/largest.jsonl"},
    "open": {"answer": "3", "usage_log": "logs/open.jsonl"},
    "margin": {"answer": "NOT ANSWERABLE", "usage_log": "logs/margin.jsonl"},
}}
with open(os.path.join(home.name, "answers.json"), "w", encoding="utf-8") as f:
    json.dump(ANSWERS, f, indent=2)

with open(os.path.join(home.name, "logs", "open.jsonl"), encoding="utf-8") as f:
    line = json.loads(f.readline())
print(sorted(line), line["tree"]["where"], line["trust"], "version", line["version"]["number"])
RUN_VERSION = line["version"]["number"]
_expect("""
['request_bytes', 'response_bytes', 'tool', 'tree', 'trust', 'version'] ['!=', ['attr', 'stage'], ['const', 'won']] {'basis': 'checked'} version 6
""")

# -- 15a-evaluating-an-agent.md, line 221 ----------------------------------------
def evaluate(*args):
    done = subprocess.run([sys.executable, "-m", "proto_db.agent.evaluate", "--path", PATH, "--database", "erp",
                           *args], cwd=home.name, env=ENV, capture_output=True, text=True)
    print(done.stdout.strip() or done.stderr.strip())
    return done.returncode

evaluate("--cases", "cases.json", "--answers", "answers.json", "--out", "report.json")
_expect("""
recorded run (no language model): 4 of 5 correct at version(s) [6]; not answerable detected 1 of 1
verdicts {'correct': 4, 'wrong': 1}
trees the agent ran (same result on that version's data, not the same definition): {'no_tree_the_agent_ran_same_result_at_version': 1, 'not_applicable': 1, 'some_tree_the_agent_ran_same_result_at_version': 3}
trust of the queries it ran {'verified': 1, 'checked': 3, 'unchecked': 0, 'none': 0, 'not_logged': 0}
verified against its inputs; report in report.json
""")

# -- 15a-evaluating-an-agent.md, line 245 ----------------------------------------
with open(os.path.join(home.name, "report.json"), encoding="utf-8") as f:
    report = json.load(f)

def short(text):
    return text.split("#")[0] + "#..." if text and "#" in text else text

for case in report["cases"]:
    trees = [(short(str(t["result"])), t["same_result_at_version"], t["trust"]) for t in case["trees"] if "result" in t]
    version = f"v{case['version']['number']}" if case["version"] else "-"
    print(f"{case['id']:7} {version:3} {short(case['answer'])!s:20} "
          f"expected {short(case['expected'])!s:20} {case['verdict']:7} | {trees} | {case['tool_calls']} call(s)")
print({case["id"]: case["agent_trees"] for case in report["cases"]})
_expect("""
won     v6  11000.00             expected 11000                correct | [('11000', True, 'checked')] | 1 call(s)
ann     v6  3000                 expected 3000                 correct | [('3000', True, 'verified')] | 1 call(s)
largest v6  erp.Opportunity#...  expected erp.Opportunity#...  correct | [('erp.Opportunity#...', True, 'checked')] | 2 call(s)
open    v6  3                    expected 2                    wrong   | [('3', False, 'checked')] | 1 call(s)
margin  -   NOT ANSWERABLE       expected not_answerable       correct | [] | 1 call(s)
{'won': 'some_tree_the_agent_ran_same_result_at_version', 'ann': 'some_tree_the_agent_ran_same_result_at_version', 'largest': 'some_tree_the_agent_ran_same_result_at_version', 'open': 'no_tree_the_agent_ran_same_result_at_version', 'margin': 'not_applicable'}
""")

# -- 15a-evaluating-an-agent.md, line 308 ----------------------------------------
space = ObjectSpace(FileStorage(PATH))
db = space.open_database("erp")
NARROWER = dict(VERIFIED["open"], tree=dict(VERIFIED["open"]["tree"],
                where=["in", ["attr", "stage"], ["const", ["qualified", "proposal"]]]))
db.run(lambda tr: semantic(tr).replace(ids["open"], NARROWER, reason="a lead is not yet being worked"),
       attribution={"agent": "carla"})
space.close()

evaluate("--cases", "cases.json", "--answers", "answers.json", "--out", "again.json")
evaluate("--cases", "cases.json", "--answers", "answers.json", "--out", "today.json", "--version", "7")
with open(os.path.join(home.name, "today.json"), encoding="utf-8") as f:
    today = {case["id"]: case for case in json.load(f)["cases"]}
print("open, today:", today["open"]["expected"], "from", short(today["open"]["verified_query"]),
      "| at the run's version:", report["cases"][3]["expected"])
_expect("""
recorded run (no language model): 4 of 5 correct at version(s) [6]; not answerable detected 1 of 1
verdicts {'correct': 4, 'wrong': 1}
trees the agent ran (same result on that version's data, not the same definition): {'no_tree_the_agent_ran_same_result_at_version': 1, 'not_applicable': 1, 'some_tree_the_agent_ran_same_result_at_version': 3}
trust of the queries it ran {'verified': 1, 'checked': 3, 'unchecked': 0, 'none': 0, 'not_logged': 0}
verified against its inputs; report in again.json
recorded run (no language model): 4 of 5 correct at version(s) [7]; not answerable detected 1 of 1
verdicts {'correct': 4, 'wrong': 1}
trees the agent ran (same result on that version's data, not the same definition): {'no_tree_the_agent_ran_same_result_at_version': 1, 'not_applicable': 1, 'some_tree_the_agent_ran_same_result_at_version': 3}
trust of the queries it ran {'verified': 1, 'checked': 3, 'unchecked': 0, 'none': 0, 'not_logged': 0}
[WARNING] case won: its run read version(s) [6]; it was evaluated at version 7
[WARNING] case ann: its run read version(s) [6]; it was evaluated at version 7
[WARNING] case largest: its run read version(s) [6]; it was evaluated at version 7
[WARNING] case open: its run read version(s) [6]; it was evaluated at version 7
verified against its inputs; report in today.json
open, today: 1 from stmt#... | at the run's version: 2
""")

# -- 15a-evaluating-an-agent.md, line 357 ----------------------------------------
evaluate("--verify", "report.json")
ANSWERS["answers"]["open"]["answer"] = "2"
with open(os.path.join(home.name, "answers.json"), "w", encoding="utf-8") as f:
    json.dump(ANSWERS, f, indent=2)
print("exit status:", evaluate("--verify", "report.json"))
_expect("""
the report verifies
[FAILED] the inputs changed since the report (their SHA-256 differs): ['answers.json']
[FAILED] case open: re-evaluated as 'correct' (agent trees: 'no_tree_the_agent_ran_same_result_at_version'); the report says 'wrong' (agent trees: 'no_tree_the_agent_ran_same_result_at_version'); the fields that differ: ['answer', 'correct', 'verdict']
2 problems
exit status: 1
""")

# -- 15a-evaluating-an-agent.md, line 412 ----------------------------------------
from proto_db.agent import evaluate as ev

space = ObjectSpace(FileStorage(PATH))
db = space.open_database("erp")
ALL = {"tool": "query", "request_bytes": 0, "response_bytes": 0, "trust": {"basis": "checked"},
       "version": None, "tree": {"from": DEALS, "aggregate": ["sum", ["attr", "amount"]]}}
cases = [case for case in CASES["cases"] if case["id"] == "won"]
answers = {"agent": "exercise", "answers": {"won": {"answer": "11000", "exit_code": 0, "timed_out": False,
                                                    "usage_log": None, "usage": [ALL]}}}
[case] = ev.evaluate(db, cases, answers, version=RUN_VERSION)["cases"]
print(case["verdict"], "|", case["agent_trees"], case["trees"][0]["result"])
space.close()
home.cleanup()
_expect("""
correct | no_tree_the_agent_ran_same_result_at_version 24400
""")

print("15a_evaluating_an_agent: OK")
