# 17a. Reviewing a proposal

[Chapter 17](17-an-agent-that-acts.md) set three conditions for an agent that changes data. The third was that the
person who accepts a change of the model can see what that change would do before accepting it. A
[dry run of a write](glossary.md#dry-run-of-a-write) says whether the acceptance would be refused. It does not say
what would be different afterwards: which figures people rely on would move, which rules would start to fire, who
would read more.

This page answers that with an [impact report](glossary.md#impact-report): one call, on the current data, that
lists everything a proposed change would move. You will see:

* the figures the CFO's redefinition of `booked_sales` would move, before and after;
* an agent's proposal, reviewed by the person who answers for the agent, and the part of the same report the agent
  may read;
* a change of who may read and act, listed even when the report has no budget left;
* a report whose budget runs out, and a report read again after the data changed;
* what this does **not** do.

The page is self-contained: it builds the demonstration database of [chapter 16a](16a-serving-an-agent-over-http.md)
in a temporary directory.

## The problem

Dana answers for the two analysts of the demonstration, `north-analyst` and `south-analyst`. Three questions are
settled: each unit's booked sales, and how many orders there are. They are verified queries (chapter 9), and the
reports people read are built on them.

The CFO wants orders on hold for credit left out of booked sales. The change is one statement, a replacement of the
defined concept. It changes no stored record, and its dry run commits without a refusal. Accepting it still changes
two of the three settled figures. Nothing Dana has seen so far says which, or by how much.

The same holds for other changes Dana is asked to accept:

* an agent's proposal of a new verified query, whose figure Dana wants to check before it becomes settled;
* a module that opens two intents to agents (chapter 17);
* a role that lets every analyst read one more type.

Each looks small in isolation. Dana needs to see what each would do on the data as it stands now.

## The idea, in plain words

`impact_report(db, change)` (module `proto_db.semantic.impact`) takes the change as the id of an open proposal (the
report evaluates its acceptance) or as a function of a transaction, as `db.dry_run` does. It makes the change in one
dry run, unscoped, on the current version, and lists:

* **verified queries** that answer differently, with the figure before and after; `unchanged` names the others;
* **rules** that gain offenders, and how many;
* **scopes**: types that become shared or lose a scope key;
* **principals** whose visible slice widens: a type they may now read, or read more of;
* **intents** whose agent mode changes, and whether agents may now do more with them (`opens`), or that come to run
  with their definer's rights, reading every record (`runs_as`, chapter 17: `widens`);
* **migrations**: the stored records each converts, and those it fails on, counted by the audit of chapter 11;
* **acceptance**: what the commit would say, from the dry run.

Three properties make it safe to ask for:

1. **Computed when asked, never stored.** The report names the version it read. Asking again recomputes it, and
   nothing is written.
2. **Bounded.** It runs within the evaluation budget of chapter 16a. When the budget runs out, the report says
   which figures it did not compute and why. It never shows a figure it did not finish. What reads only the model
   and the principals is charged nothing and runs first, so a widening or an opened intent is always listed.
3. **A scoped caller reads its part only.** An agent's report is computed in its slice, under today's
   declarations. It leaves out what counts every slice: the acceptance, the rules and the migrations.

## A simple example: the figures a redefinition moves

The demonstration database, opened for writing, with the module of chapter 17 available, and Dana's three verified
queries:

```python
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
```

Output:

```text
14
```

The CFO's change, written as the function the CFO would commit:

```python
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
```

Output:

```text
What are North's booked sales? 1219.10 -> 725.70
What are South's booked sales? 740.00 -> 668.00
unchanged: 1 | complete: True | read version 14
refused: None | would commit: True
newest version still 14
```

North's order 102 (on hold, 493.40) and South's order 202 (on hold, 72.00) leave the figures. The order count does
not move, so it is listed under `unchanged` only. The other sections are empty: the redefinition widens nobody's
view and opens no intent.

```python
print([report[section] for section in ("rules", "scopes", "principals", "intents", "migrations")])
```

Output:

```text
[[], [], [], [], []]
```

## A realistic example: an agent's proposal, reviewed

`north-analyst` proposes a new settled question, how many orders are on hold, and asks for the impact report with
its proposal. Through the agent interface it reads its part only:

```python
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
```

Output:

```text
How many orders are on hold? None {'rows': [{'count': 1}]}
withheld from the agent: ['acceptance', 'rules', 'migrations']
```

`before` is `None`: the question is not settled yet. The agent counts the one order on hold that it reads, North's
102. Dana reviews the same proposal by its id, unscoped:

```python
proposal = answer["id"]
full = impact_report(db, proposal)
[entry] = full["verified_queries"]
print(entry["id"] == proposal, entry["after"], full["acceptance"]["refusal"])
```

Output:

```text
True {'rows': [{'count': 2}]} None
```

Dana sees both units' orders on hold. The agent's report did not include South's order, and it said that three
sections were withheld rather than showing them empty. Dana accepts the proposal under her own name, as chapter 9
showed. The report evaluated the acceptance without the space's acceptance policy, which decides who may accept, not
what accepting does. Dana's real acceptance runs it:

```python
db.run(lambda tr: semantic(tr).accept(proposal), attribution=dana)
print(len(semantic(db.snapshot_at(db.history()[0])).verified_queries("erp.SalesOrder")))
```

Output:

```text
2
```

## A realistic example: a change of who may read and act

Dana is asked for two changes together: install `erp_actions` (chapter 17), which opens `reassess` and `win` of
`erp.Opportunity` to agents, and let the role `demo-reader` read deals too.

```python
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
```

Output:

```text
erp.Opportunity.reassess None -> allowed opens
erp.Opportunity.win None -> propose opens
north-analyst [('erp.Opportunity', 'readable')] []
public-reader [('erp.Opportunity', 'readable')] []
south-analyst [('erp.Opportunity', 'readable')] []
```

The role now lists deals, and no analyst's binding is on the dimension `owner` that deals declare, so every analyst
would read every deal. None of them gains an intent: their role opens none. A role that also listed
`erp.Opportunity.reassess` would show it under `intents`.

These sections read only the model and the principals. They are charged nothing, so they are listed even when the
report has no budget at all:

```python
starved = impact_report(db, open_deals, attribution=access, records=1)
print(len(starved["intents"]), len(starved["principals"]), "| complete:", starved["complete"])
print(sorted({(entry["section"], entry["reason"]) for entry in starved["not_run"]}))
```

Output:

```text
2 3 | complete: False
[('verified_queries', 'budget')]
```

The figures could not be computed on one record, and the report says so. The widening and the opened intents are
there.

## An edge example: a budget that runs out, and a report as of its version

With a budget of 3 records, the CFO's redefinition gets as far as the budget allows:

```python
short = impact_report(db, redefine, attribution=cfo, records=3)
shown = [entry["question"] for entry in short["verified_queries"]]
print("shown:", shown, "| unchanged:", len(short["unchanged"]))
print([(entry["section"], entry["reason"], entry["field"]) for entry in short["not_run"]])
print("complete:", short["complete"])
```

Output:

```text
shown: [] | unchanged: 0
[('verified_queries', 'budget', 'records'), ('verified_queries', 'budget', 'records'), ('verified_queries', 'budget', 'records'), ('verified_queries', 'budget', 'records')]
complete: False
```

No figure is shown as if it were complete, and every query that did not run is named, with the limit it hit. A
query is either computed before and after, or listed in `not_run`.

A report is about the version it read. When the data changes, the same request gives another report. Order 101 goes
on hold:

```python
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
```

Output:

```text
17 1219.10 -> 279.00
```

Before the redefinition North's booked sales are unchanged, since an order on hold still counts. After it, order 101
leaves too. The earlier report is still right about version 14, the version it names.

## What this does not do

* **It is not stored.** A report is computed when asked for and names its version. The proposal it describes is
  never rewritten. To see what a proposal does now, ask again.
* **It is not a reservation.** As with a dry run, another commit may land before the acceptance. The real commit
  then answers for the version it reads.
* **It does not evaluate the acceptance policy** for a proposal given by its id. Whoever accepts meets it then. A
  change given as a function runs as written, its policy included.
* **It does not run a verified query that needs parameters.** The query is listed in `not_run` with the reason
  `parameters`.
* **It does not count the records a widening would show.** It compares declarations, roles and bindings, and
  names each type a principal would read, or read more of. A record that moves to another company is a write of
  data, not a change of who may read.
* **It does not give an agent what counts every slice.** For a scoped caller the acceptance, the rules and the
  migrations are withheld and named in `withheld`. A listing query's figure reaches an agent as a count only.
* **A read-only server offers no `impact`**, as it offers no `propose` (chapter 16a), and neither does a server in
  raw mode, which has no catalog to report on.

Decisions D143 to D148 in [the decision log](../../decisions.md) give the full rules.

## Exercises

1. Dana considers retracting the verified query "How many orders are there?". What does its entry show before and
   after?
2. What does the report say about giving `south-analyst` the binding `NORTH` as well?
3. Report the CFO's redefinition with a budget of one record. Is the acceptance evaluated?
4. `south-analyst` asks for the report of a proposal to count the closed orders. What does it see?

### Solutions

```python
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
```

Output:

```text
{'rows': [{'count': 8}]} None
south-analyst ['erp.BusinessUnit']
True False
{'rows': [{'count': 1}]} []
```

1. Before, the count of the eight orders; after, `None`: the question would no longer be settled, so no figure
   answers it.
2. `south-analyst` would read North's unit. Its other types are sliced by the unit's handle, which the binding of a
   code does not add, so only `erp.BusinessUnit` widens.
3. Yes. The acceptance of a redefinition reads no stored record, so it is evaluated on what is left of the budget.
   The figures are not, so the report is not complete.
4. One closed order, South's 203, and no principal: the proposal widens nobody's view, its own included.

## What to take away

* `impact_report(db, change)` lists what a proposed change would move, on the current data: the verified queries
  with their figures before and after, the rules that gain offenders, the types whose scope changes, the principals
  who would read more, the intents opened to agents, what a migration converts or fails on, and what the commit
  would say.
* It is one dry run: nothing is written, and the report names the version it read. Ask again to recompute it.
* It runs within a budget, says what it did not compute and why, and never shows a partial figure. A widening and
  an opened intent are always listed.
* An agent asks for it with `propose(impact=True)` or the `impact` tool, and reads its part only: figures in its
  slice, its own principal, and nothing that counts every slice.

Next: back to the [index](README.md), or to the [glossary](glossary.md).
