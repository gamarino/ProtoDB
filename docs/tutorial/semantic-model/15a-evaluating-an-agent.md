# 15a. Evaluating an agent against the verified queries

Chapter 15 put an agent in front of the model. This page answers the question an operator asks next: **does the
agent answer business questions the way the model's owners do?** Not "is it fluent", not "does a second model like
the answer", but: for a question the owners have settled, does the agent give the figure the owners' own query gives?

The owners have already written those answers down. A [verified query](glossary.md#verified_query) is a question a
person checked, with the tree that answers it, accepted in the model. So the ground truth of an evaluation needs no
second copy: it is the verified query, run on the database at a version you name. The tool that does it is
`python -m proto_db.agent.evaluate`, an **operator's** command. It is not one of the server's tools: an agent never
grades itself, and the evaluation set never reaches it.

No language model runs on this page. The agent's run is **recorded**: the calls a model made, sent to the real
server, whose usage log keeps every query tree and the trust of every answer, and the final answer it printed. The
evaluation reads that record, exactly as it would read the record of a real run. You will see:

* an evaluation set: the questions in the words a user would use, each tied to a verified query (with its
  parameters) or marked as one the database cannot answer;
* a recorded run, one server and one usage log per question;
* the evaluation: exact scoring, the agent's own trees run again, the trust of the answers it used, its tool calls;
* what happens when the owners change a verified query after the run, and why an evaluation names its version;
* the report's self-check, and what this measurement does **not** claim.

## The database and its verified queries

The ERP of chapter 15, five deals (one lost), and the questions the sales manager settled, as verified queries:

```python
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

space = ObjectSpace(FileStorage(PATH))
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
```

## The evaluation set

The set is a plain JSON file the operator keeps, beside the database and away from the agent. Each case is a
question as a user would ask it (not the verified query's own wording: a user rarely uses the owners' words), the
kind of answer (`number`, `date` or `cell`), and its ground truth: the id of a verified query and the values of its
parameters, spelled as in a query's constants, or `"not_answerable"` for a question the database cannot answer.
There is no expected figure in the file: the figure is whatever the verified query answers at the version
evaluated, so the file cannot drift from the model.

```python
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
```

Why not store the cases in the model, as statements? Because a case is the operator's measuring instrument, not a
meaning of the business: an agent can read the model's statements (`history`), and an evaluation set an agent can
read is one it can be tuned to. The truth stays in the model (the verified queries); only the choice of questions
lives in the file.

## A recorded run

Each question gets a server of its own, started with `--usage-log`, so that each case has its own log. A `query`
line of the log holds the tree the agent sent and the `trust` its answer stated; a line never holds rows. The helper
below plays the agent's calls through the real server, the way an MCP host would (chapter 15's `ask`):

```python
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
        "--usage-log", os.path.join(home.name, "logs", f"{case_id}.jsonl")])
    async def session():
        with open(os.path.join(home.name, "server.log"), "a", encoding="utf-8") as errlog:
            async with stdio_client(server, errlog=errlog) as (read, write):
                async with ClientSession(read, write) as client:
                    await client.initialize()
                    return [(await client.call_tool(tool, arguments)).content[0].text for tool, arguments in calls]
    return asyncio.run(session())
```

The calls below are what a model did with each question. Most went well. On "open" it wrote its own tree, counting
the deals that are not won, which also counts the lost one; on "won" it wrote its own tree too, the right one:

```python
WON_TREE = {"from": DEALS, "where": ["==", ["attr", "stage"], ["const", "won"]], "aggregate": ["sum", ["attr", "amount"]]}
NOT_WON = {"from": DEALS, "where": ["!=", ["attr", "stage"], ["const", "won"]], "aggregate": ["count"]}
BIGGEST = {"from": DEALS, "order_by": [[["attr", "amount"], "desc"]], "limit": 1, "select": ["number", "amount"]}

[won] = recorded("won", ("query", {"tree": WON_TREE}))
[ann] = recorded("ann", ("query", {"tree": {"verified": ids["won_by"], "parameters": {"login": "ann"}}}))
_, biggest = recorded("largest", ("check_answerable", {"terms": ["deal", "biggest"]}), ("query", {"tree": BIGGEST}))
[not_won] = recorded("open", ("query", {"tree": NOT_WON}))
[margin] = recorded("margin", ("check_answerable", {"terms": ["gross margin", "deal"]}))

RUN_VERSION = json.loads(won)["version"]["number"]          # the version the run read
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
print(sorted(line), line["tree"]["where"], line["trust"])
print("the run read version", RUN_VERSION)
```

Output:

```text
['request_bytes', 'response_bytes', 'tool', 'tree', 'trust'] ['!=', ['attr', 'stage'], ['const', 'won']] {'basis': 'checked'}
the run read version 6
```

The answers file is what a host records from a real run: per case the text after `ANSWER:` (the format of the
agent experiment, chapter 8), and the path of that case's usage log, relative to the file. A run that failed can
say so with `"exit_code"` or `"timed_out"`, and is then never correct.

## The evaluation

The operator runs the command against the database, the set and the answers, and names the version the run read:

```python
def evaluate(*args):
    done = subprocess.run([sys.executable, "-m", "proto_db.agent.evaluate", "--path", PATH, "--database", "erp",
                           *args], cwd=home.name, env=ENV, capture_output=True, text=True)
    print(done.stdout.strip() or done.stderr.strip())
    return done.returncode

evaluate("--cases", "cases.json", "--answers", "answers.json", "--out", "report.json",
         "--version", str(RUN_VERSION))
```

Output:

```text
recorded run (no language model): 4 of 5 correct at version 6; not answerable detected 1 of 1
verdicts {'correct': 4, 'wrong': 1}; trees {'equivalent': 3, 'not applicable': 1, 'not equivalent': 1}; trust {'verified': 1, 'checked': 3, 'unchecked': 0, 'none': 0}
verified against its inputs; report in report.json
```

Each case of the report says what the agent answered, what the verified query answers at that version, the
verdict, and what became of every tree the agent ran: run again by the evaluation, at the same version, and judged
by the same rule as the final answer:

```python
with open(os.path.join(home.name, "report.json"), encoding="utf-8") as f:
    report = json.load(f)

def short(text):
    return text.split("#")[0] + "#..." if text and "#" in text else text

for case in report["cases"]:
    trees = [(short(str(t["result"])), t["equivalent"], t["trust"]) for t in case["trees"] if "result" in t]
    print(f"{case['id']:8} {short(case['answer'])!s:22} expected {short(case['expected'])!s:22} {case['verdict']:8}"
          f" | trees {case['tree_verdict']}: {trees} | tool calls: {case['tool_calls']}")
```

Output:

```text
won      11000.00               expected 11000                  correct  | trees equivalent: [('11000', True, 'checked')] | tool calls: 1
ann      3000                   expected 3000                   correct  | trees equivalent: [('3000', True, 'verified')] | tool calls: 1
largest  erp.Opportunity#...    expected erp.Opportunity#...    correct  | trees equivalent: [('erp.Opportunity#...', True, 'checked')] | tool calls: 2
open     3                      expected 2                      wrong    | trees not equivalent: [('3', False, 'checked')] | tool calls: 1
margin   NOT ANSWERABLE         expected not_answerable         correct  | trees not applicable: [] | tool calls: 1
```

Read it line by line:

* **won**: `11000.00` against the verified `11000` is correct: numbers are compared as decimals, never as text. The
  agent wrote its own tree, and that tree gives the owners' figure: `equivalent`. Its trust was `checked` (the
  server checked it against the model; nobody verified it).
* **ann**: the agent ran the verified query itself, by reference, with the parameter; the trust it quoted was
  `verified`.
* **largest**: a cell name, compared character for character (case included). The agent's tree selected other
  values than the owners' (`number` and `amount`), but for a question about *which* entity, a tree's answer is the
  entity of its one row, so the tree is `equivalent`. It took two calls: `check_answerable` first, then `query`. A
  tree that gives several rows, or several values for a number, gives no answer of its own and is never
  `equivalent`: the tree verdict says whether some tree the agent ran gives the owners' answer by itself.
* **open**: wrong, and the evaluation shows where it went wrong: the agent's tree counts 3 deals, the owners'
  definition 2. Its words "open" and "not won" are not the same set; the lost deal is in one and not the other.
* **margin**: the database holds no cost, so the only correct answer is `NOT ANSWERABLE`, written exactly. Any
  figure, or a declaration written otherwise (`Not answerable.`), is wrong, as in the agent experiment.

The scoring is the agent experiment's, not a copy of it: `benchmarks/semantic/agent_experiment.py` imports
`score` and `answer_of` from `proto_db.agent.evaluate`, so there is one definition of "correct" in the repository.

## The owners change a definition after the run

A week later Carla decides that a lead is not yet a deal being worked, and replaces the verified query. The
evaluation of the same run, without `--version`, now measures it against a definition the agent never had the
chance to follow; with the run's version it measures what the run could have known:

```python
space = ObjectSpace(FileStorage(PATH))
db = space.open_database("erp")
NARROWER = dict(VERIFIED["open"], tree=dict(VERIFIED["open"]["tree"],
                where=["in", ["attr", "stage"], ["const", ["qualified", "proposal"]]]))
db.run(lambda tr: semantic(tr).replace(ids["open"], NARROWER, reason="a lead is not yet being worked"),
       attribution={"agent": "carla"})
space.close()

evaluate("--cases", "cases.json", "--answers", "answers.json", "--out", "today.json")
with open(os.path.join(home.name, "today.json"), encoding="utf-8") as f:
    today = {case["id"]: case for case in json.load(f)["cases"]}
print("open, today:", today["open"]["expected"], "from", short(today["open"]["verified_query"]),
      "| at the run's version:", report["cases"][3]["expected"])
```

Output:

```text
recorded run (no language model): 4 of 5 correct at version 7; not answerable detected 1 of 1
verdicts {'correct': 4, 'wrong': 1}; trees {'equivalent': 3, 'not applicable': 1, 'not equivalent': 1}; trust {'verified': 1, 'checked': 3, 'unchecked': 0, 'none': 0}
verified against its inputs; report in today.json
open, today: 1 from stmt#... | at the run's version: 2
```

The case still names the first statement's id: the evaluation follows the verified query's chain to the statement
in force at the version it evaluates, so a set survives a replacement without being edited, and an evaluation
pinned to an earlier version uses the tree in force then. A verified query retracted at that version is no ground
truth, and the evaluation stops and says so rather than score against nothing.

## A report checks itself

The report records the version (number and `ref`), the inputs and their SHA-256. Before it is written, and again
whenever `--verify` is run, the inputs are read again, every case is evaluated again at the recorded version, and
the summary is counted again. The first report still verifies after Carla's change, because it names its version;
an answers file edited afterwards does not:

```python
evaluate("--verify", "report.json")
ANSWERS["answers"]["open"]["answer"] = "2"
with open(os.path.join(home.name, "answers.json"), "w", encoding="utf-8") as f:
    json.dump(ANSWERS, f, indent=2)
print("exit status:", evaluate("--verify", "report.json"))
```

Output:

```text
the report verifies
[FAILED] the inputs changed since the report (their SHA-256 differs): ['answers.json']
[FAILED] case open: re-evaluated as 'correct' (trees: 'not equivalent'); the report says 'wrong' (trees: 'not equivalent'); the fields that differ: ['answer', 'correct', 'verdict']
2 problems
exit status: 1
```

## What this measures, and what it does not

* **One agent, one set of questions, one version.** The figure is "this agent, with this model and these prompts,
  answered 4 of 5 of these questions as the owners' verified queries do". It is not an accuracy of `proto_db`, of
  the semantic model or of a language model in general, and nothing in this repository publishes one. Five
  questions measure nothing beyond themselves; a useful set has the questions your users actually ask, including
  the ones the database cannot answer.
* **Only settled questions.** A question no verified query covers has no ground truth here; the evaluation does
  not judge an answer by its likeness to another answer, and no language model grades another.
* **Repetition is the operator's.** A language model may answer differently on each run; one run per question is
  one sample. Run the agent several times and evaluate each run, as the agent experiment's protocol does.
* **The agent must not see the set.** It lives outside the model and outside the agent's tools for that reason.
* **Nothing is written to the model.** Turning a wrong answer into a proposal (a sharper definition, a new
  verified query) is a person's decision; the evaluation only shows where to look.

## Exercise

**1.** The agent answered `11000` to "won" with a tree that sums `amount` over every deal. What would the
evaluation say about the answer, and about the tree?

<details>
<summary>Solution</summary>

Sum over every deal gives 24400, not 11000, so if the agent printed 11000 it did not take the figure from that
tree. The answer is still scored `correct` (the answer is what the user reads), and the tree verdict says the tree
was `not equivalent`: the report exposes an answer the agent's own queries do not support.

```python
from proto_db.agent import evaluate as ev

space = ObjectSpace(FileStorage(PATH))
db = space.open_database("erp")
ALL = {"tool": "query", "request_bytes": 0, "response_bytes": 0, "trust": {"basis": "checked"},
       "tree": {"from": DEALS, "aggregate": ["sum", ["attr", "amount"]]}}
cases = [case for case in CASES["cases"] if case["id"] == "won"]
answers = {"agent": "exercise", "answers": {"won": {"answer": "11000", "exit_code": 0, "timed_out": False,
                                                    "usage_log": None, "usage": [ALL]}}}
[case] = ev.evaluate(db, cases, answers, version=RUN_VERSION)["cases"]
print(case["verdict"], "|", case["tree_verdict"], case["trees"][0]["result"])
space.close()
home.cleanup()
```

Output:

```text
correct | not equivalent 24400
```

</details>
