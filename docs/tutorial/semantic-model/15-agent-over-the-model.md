# 15. An agent over the model

Every earlier chapter called the [agent interface](glossary.md#agent-interface) as Python functions,
`operations.query(db, ...)`, in the same process as the database. A real AI agent does not work that way. It runs
in a host (a chat application, an IDE, an orchestration framework) that starts a **tool server**, lists its tools,
and passes them to a language model; the model decides which tool to call with which arguments, and reads back the
text each call answers. Everything the model knows about your business arrives through that text.

This chapter runs the real server, `python -m proto_db.agent`, the [MCP](https://modelcontextprotocol.io) server of
`proto_db`, and drives it exactly as an MCP host does, over standard input and output. No language model is needed
to follow it: the calls a model would make are written out, and every answer printed is the JSON the server
returned, captured, never written by hand. You will see:

* what the model is told before it asks anything (the server's instructions and its tool list);
* one full round trip, `check_answerable` → `describe` → `check_query` → `query` (with caveats) → `propose`;
* how every answer says how far it can be trusted (`verified`, `checked` or `unchecked`), decided by the server;
* where the boundary is, and why it holds: screening of personal data, no tool that accepts, and an attribution
  the agent cannot choose;
* how a verified query is reused, with the parameters a person declared for it;
* how `describe` fits in a context window, and how diagnostics and caveats feed a retry loop that never drops
  part of a question in silence;
* **one answer policy**: when an agent may answer, and what it must say, given unmatched words, errors,
  warnings and caveats;
* one definition changed by a person, followed by the agent in another process, and asked about afterwards: who
  changed it, when and why (`history`), and what the model said before (`describe` as of a version);
* the production shape: the server running beside a live application, the host's configuration, and a reviewer's
  queue where proposals wait for a person under a stricter acceptance policy.

**A quickstart for agent builders.** If you came for the agent, read four sections first and come back for the rest:
[Starting the server](#starting-the-server) (the command line, and why the server imports your modules), [One round
trip](#one-round-trip) (`check_answerable`, `describe`, `check_query` and `query`, and how to read an answer's
`trust` and `caveats`), [One answer policy](#one-answer-policy) (the six rules a host gives its agent) and [The
boundary](#the-boundary) (what an agent can never do, and why). Each names the earlier chapter that explains its
parts. The same server serves any model: for the library of [chapter 1a](01a-your-first-model.md), start it with
`--path` set to the library's directory, `--database library` and the folder of `library_model.py` on its
`PYTHONPATH`.

The source-of-truth idea is the same as everywhere else, seen from the outside: the agent holds **no copy** of the
model. Its system prompt does not define "pipeline", "won" or "amount"; it asks the server, which reads the
catalog, every time.

The chapter needs the optional extra `agent` (`pip install proto_db[agent]`, the MCP SDK).

## The database the agent will serve

A database in a directory (the server opens it from there), with the ERP, its operational rules
(`erp_rules`, chapter 10), four deals, an audit of one rule, two questions the sales manager verified, the
second with a parameter, and one word the business uses every day stated once in the model: an **open** deal is
one still being worked, a [defined concept](glossary.md#defined_concept) (chapters 9 and 14) that Carla records
with its meaning, so that no consumer types the list of open stages again:

```python
import os
import tempfile
from decimal import Decimal

from proto_db import FileStorage, ObjectSpace
from proto_db.semantic import semantic

home = tempfile.TemporaryDirectory(prefix="agent-over-the-model-")
PATH = os.path.join(home.name, "space")

space = ObjectSpace(FileStorage(PATH, create=True))
db = space.new_database("erp")
db.run(lambda tr: tr.install_module("erp_model"), attribution={"agent": "carla"})
db.run(lambda tr: tr.install_module("erp_rules"), attribution={"agent": "carla"})

def load(tr):
    s = semantic(tr)
    ann = s.create("erp.User", login="ann", name="Ann Lee")
    bob = s.create("erp.User", login="bob", name="Bob Ruiz")
    pat = s.create("erp.Person", name="Pat Doe", company="Globex")
    for number, owner, amount, stage in ((1, ann, "12000", "proposal"), (2, ann, "3000", "won"),
                                         (3, bob, "8000", "won"), (4, bob, "0", "lead")):
        s.create("erp.Opportunity", number=number, title=f"deal {number}", amount=Decimal(amount), stage=stage,
                 owner=owner, contact=pat)

db.run(load, attribution={"agent": "loader", "source": "crm-import"})
db.run(lambda tr: semantic(tr).audit("erp.Opportunity.positive_amount"), attribution={"agent": "dana"})

WON_BY_OWNER = {"question": "How much has each owner won?",
                "tree": {"from": ["extent", "erp.Opportunity"], "where": ["==", ["attr", "stage"], ["const", "won"]],
                         "aggregate": ["sum", ["attr", "amount"]], "group_by": [["attr", "owner", "login"]],
                         "order_by": [[["attr", "owner", "login"], "asc"]]}}
WON_BY_ONE_OWNER = {"question": "How much has one owner won?", "parameters": {"login": "str"},
                    "tree": {"from": ["extent", "erp.Opportunity"],
                             "where": ["and", ["==", ["attr", "stage"], ["const", "won"]],
                                       ["==", ["attr", "owner", "login"], ["param", "login"]]],
                             "aggregate": ["sum", ["attr", "amount"]]}}
for question in (WON_BY_OWNER, WON_BY_ONE_OWNER):
    db.run(lambda tr: semantic(tr).accept(semantic(tr).propose("verified_query", "erp.Opportunity", question)),
           attribution={"agent": "carla"})

def define_open(tr):
    s = semantic(tr)
    s.accept(s.propose("defined_concept", "erp.Opportunity.open",
                       ["in", ["attr", "stage"], ["const", ["lead", "qualified", "proposal"]]]),
             reason="the sales team's word for a deal still being worked")
    s.accept(s.propose("definition", "erp.Opportunity.open", {"en": "A deal still being worked: not won, not lost"}),
             reason="the sales team's word for a deal still being worked")

db.run(define_open, attribution={"agent": "carla"})
space.close()
```

The program closes the space here only so that every server this chapter starts finds the setup finished. A server
and a writing application can have the same space open at the same time; [Running it beside a live
application](#running-it-beside-a-live-application) shows it.

## Starting the server

An operator starts the server for one database, and decides, on the command line, three things the agent can never
change: which database it reads, where the modules' code is imported from, and **in whose name it writes**:

```text
python -m proto_db.agent --path /srv/erp/space --database erp \
    --mapping erp_model=erp_model --mapping erp_rules=erp_rules \
    --checked --agent-name sales-assistant --on-behalf-of dana
```

`--checked` adds the `check_query` tool and makes `query` check a tree before running it. `--agent-name` and
`--on-behalf-of` are the [attribution](glossary.md#attribution) of every proposal this server writes: "the
sales assistant, acting for Dana". (In attribution, *agent* is the W3C PROV word for whoever acts: a person, a
program or an AI. Earlier chapters used it for Carla and Ann; here it names an AI.)

**Why a server that answers from the catalog imports your modules.** Chapter 0 said the model is readable without
the code that declared it, and the server's answers do come from the catalog: no answer reads a class. But the
server is a Python *process* that opens the database, and every Python process that opens it follows the loading
rule of chapter 5: it imports the code of every module the database lists and verifies it against the stored
catalog, so that no Python process ever runs behaviour (an intent, a method) that disagrees with the data it
reads. The server is no exception: it must be able to import `erp_model` and `erp_rules`, from its working
directory or its `PYTHONPATH`. `--mapping NAME=IMPORT.PATH` is needed only when a module's import path differs
from its registry name; here they are the same, and the flags only make that visible. A server that cannot
import a listed module answers every call with a refusal that names the module, never a partial model. A reader
in **another language** needs none of this: it reads the catalog's records through the [format
spec](../../source/format-spec.rst), or sends JSON trees to a server like this one.

An MCP host starts that command as a child process and talks JSON-RPC over its standard input and output. The
helper below does the same with the MCP SDK's client: it starts the server, makes a list of calls, and returns, for
each, the text the server answered, which is exactly what a host puts in front of the model. `shown` shortens the
random parts (cell identities, version references) so that the chapter's output is the same on every run; nothing
else is changed:

```python
import asyncio
import json
import re
import sys

from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client

import erp_model

TUTORIAL = os.path.dirname(os.path.abspath(erp_model.__file__))     # where the modules' code is imported from
REPO = os.path.dirname(os.path.dirname(TUTORIAL))
SERVER = StdioServerParameters(
    command=sys.executable,
    args=["-m", "proto_db.agent", "--path", PATH, "--database", "erp",
          "--mapping", "erp_model=erp_model", "--mapping", "erp_rules=erp_rules",
          "--checked", "--agent-name", "sales-assistant", "--on-behalf-of", "dana"],
    env=dict(os.environ, PYTHONPATH=os.pathsep.join([REPO, TUTORIAL])))

def ask(*calls):
    """Start the server, initialize, list the tools, make each (tool, arguments) call; the server's text for each."""
    async def session():
        with open(os.path.join(home.name, "server.log"), "a", encoding="utf-8") as errlog:   # the server's stderr
            async with stdio_client(SERVER, errlog=errlog) as (read, write):
                async with ClientSession(read, write) as client:
                    started = await client.initialize()
                    tools = (await client.list_tools()).tools
                    answers = []
                    for tool, arguments in calls:
                        result = await client.call_tool(tool, arguments)
                        answers.append(("ERROR " if result.isError else "") + result.content[0].text)
                    return started, tools, answers
    return asyncio.run(session())

def shown(text):
    text = re.sub(r"#[0-9a-f]{32}", "#...", text)
    return re.sub(r'"ref": "[^"]+"', '"ref": "..."', text)
```

## What the model is told before it asks

On connection the server introduces itself, and lists its tools, each with a description and a JSON schema of its
arguments. This is all a model knows of the database before its first call:

```python
started, tools, _ = ask()
print(started.serverInfo.name)
print(started.instructions)
print()
for tool in tools:
    print(f"{tool.name:16} {list(tool.inputSchema['properties'])} | {tool.description[:90]}...")
```

Output:

```text
proto_db
A proto_db database that describes itself.  Start with list_entities and describe to learn its entities, their attributes and roles, what each means and which module defined it.  check_answerable says whether the catalog names every term of a question, and grounds a word that is a value an attribute declares; a word it neither matches nor grounds is not a term of the model: settle it from what describe states (a meaning), or do not answer that part and say so (suggestions are only suggestions, never matches).  query runs a query tree on one version and answers its rows, explain(), the version read, the catalog terms used and its trust (verified, checked or unchecked: say which); personal and secret attributes are never returned; it refuses, rather than answering as empty, a comparison between values of different kinds and a root or a cell that does not exist in the version read.  Agents write only proposals: propose states a statement for a person to accept (an agent never accepts); verified_queries lists the questions a person verified, which query runs by reference.  history says who proposed and who accepted each statement about an element, and why; describe takes as_of to read the model as an earlier version declared it.

list_entities    ['filter', 'limit', 'after'] | Where to start: the entity types of the database, with label and meaning, and per type the...
describe         ['type_name', 'as_of'] | The composed entity type_name: its attributes, roles, intents, constraints, the module tha...
history          ['subject'] | Who changed the model and why: the statements about subject over time, in commit order.  s...
verified_queries ['type_name'] | The questions a person verified about the entity type_name, each with its id, the question...
propose          ['statement', 'dry_run', 'impact'] | Propose a statement for a person to accept; you cannot accept one.  {"kind": definition | ...
impact           ['statement'] | What accepting an open proposal would do, computed now on the current data (statement: the...
check_answerable ['terms'] | Whether the catalog names every term of a question: per term its exact matches (case-folde...
query            ['tree'] | Run a query tree: {"from": ["via", ["cell", <cell name>], <role>, ...] or ["root", <name>]...
check_query      ['tree'] | Check a query tree against the catalog without running it: {"ok": bool, "diagnostics": [.....
```

Six things are worth noticing, because each is a decision:

* **There is no `accept`, no `update`, no `create`.** The only write is `propose`.
* **No tool takes an attribution.** `propose` takes a statement; the server adds its own attribution.
* **The instructions do not define a single business term.** They say how to *ask*: start with `list_entities`
  and `describe`, check the words with `check_answerable`. The meaning of "won" or "amount" is not in the prompt,
  so it cannot drift there.
* The `query` description carries the whole grammar of the [query reference](02a-query-reference.md), in about
  two thousand characters, so a model can write trees without having read this tutorial.
* `describe`, `check_answerable` and `history` take names, words and statement ids, never data.
* `check_query` is there because the server was started with `--checked`.

## One round trip

A manager types: *"How much did we win, and is the figure reliable?"* A model that follows the instructions makes
the calls below. The first three find out what the words mean; the fourth checks the tree; the fifth runs it.

```python
WON = {"from": ["extent", "erp.Opportunity"], "where": ["==", ["attr", "stage"], ["const", "won"]],
       "aggregate": ["sum", ["attr", "amount"]]}
_, _, answers = ask(("check_answerable", {"terms": ["deal", "won", "amount"]}),
                    ("describe", {"type_name": "erp.Opportunity"}),
                    ("check_query", {"tree": WON}),
                    ("query", {"tree": WON}))
checked_words, opportunity, check, won = answers
print(checked_words)
print(len(opportunity), "characters of describe; its stage and amount:")
for attribute in json.loads(opportunity)["attributes"]:
    if attribute["name"] in ("stage", "amount"):
        print(json.dumps(attribute))
print(shown(check))
print(shown(won))
```

Output:

```text
{"answerable": true, "matches": {"deal": [{"kind": "entity", "type_name": "erp.Opportunity", "name": null, "via": "synonym"}], "won": [], "amount": [{"kind": "attribute", "type_name": "erp.Opportunity", "name": "amount", "via": "name"}, {"kind": "attribute", "type_name": "erp.Quote", "name": "amount", "via": "name"}]}, "unmatched": [], "suggestions": {}, "grounded": {"won": [{"kind": "value", "type_name": "erp.Opportunity", "name": "stage", "value": "won", "values_enforced": true}]}}
5590 characters of describe; its stage and amount:
{"name": "stage", "kind": "field", "value_type": "str", "values": ["lead", "qualified", "proposal", "won", "lost"], "enumeration": "erp.Stage", "default": "lead", "label": {"und": "Stage"}, "provenance": ["erp_model"], "value_type_enforced": true, "values_enforced": true}
{"name": "amount", "kind": "field", "value_type": "decimal", "required": true, "unit": "currency:company", "meaning": "The amount of the sale if it is won", "provenance": ["erp_model"], "value_type_enforced": true}
{"ok": true, "diagnostics": [{"code": "mixed_units", "severity": "warning", "path": "/aggregate/1", "element": "erp.Opportunity.amount", "catalog": {"meaning": "The amount of the sale if it is won", "unit": "currency:company"}, "repair": "unit not checked: erp.Opportunity.amount is in 'currency:company', and 'company' is not a path of erp.Opportunity, so the catalog does not say which unit each value is in: check that the values share one, or filter to one"}], "version": {"number": 7, "ref": "..."}}
{"rows": [{"sum": "11000"}], "explain": {"from": ["extent", "erp.Opportunity"], "plan": null, "indexed": [], "residual": [["==", ["attr", "stage"], ["const", "won"]]]}, "version": {"number": 7, "ref": "..."}, "query": {"from": ["extent", "erp.Opportunity"], "where": ["==", ["attr", "stage"], ["const", "won"]], "aggregate": ["sum", ["attr", "amount"]]}, "terms": [{"type_name": "erp.Opportunity", "name": "stage", "kind": "field", "certification": null, "sensitivity": "internal"}, {"type_name": "erp.Opportunity", "name": "amount", "kind": "field", "certification": null, "sensitivity": "internal"}], "caveats": [{"kind": "rule", "rule": "erp.Opportunity.amount_cap", "level": "warned", "report": null, "paths": ["/aggregate/1"]}, {"kind": "rule", "rule": "erp.Opportunity.positive_amount", "level": "audited", "report": {"rule": "erp.Opportunity.positive_amount", "kind": "audit", "version": 3, "checked": 4, "conforming": 3, "exempted": 0, "violators": ["erp.Opportunity#..."]}, "paths": ["/aggregate/1"]}], "diagnostics": [{"code": "mixed_units", "severity": "warning", "path": "/aggregate/1", "element": "erp.Opportunity.amount", "catalog": {"meaning": "The amount of the sale if it is won", "unit": "currency:company"}, "repair": "unit not checked: erp.Opportunity.amount is in 'currency:company', and 'company' is not a path of erp.Opportunity, so the catalog does not say which unit each value is in: check that the values share one, or filter to one"}], "trust": {"basis": "checked"}}
```

Read it as the model does:

1. `check_answerable` matched "deal" (a synonym of `erp.Opportunity`) and "amount" (a field of the opportunity, and
   one of the quote: the question is about deals, so the opportunity's). "won" is not a term of the model; it is a
   *value*, and the answer says so under `grounded`: one of the values the model declares for `stage`, so the tree
   writes it as a constant, `["const", "won"]`. Only *declared* values are grounded: the server never searches
   the stored data for a word.
2. `describe` says what `amount` is (the amount of the sale *if it is won*, in the company's currency) and that
   `stage` takes five values, one of them `won`. Read that JSON with care, because a model will not:
   `values_enforced: true` is about the list (the named enumeration `erp.Stage`, enforced, chapters 1 and 13), so no
   write can put a sixth stage there, and the agent may read the list as a guarantee; `value_type_enforced: true` is
   about the *kind* (every stored stage is a `str`). A field whose list is only described says
   `values_enforced: false`, and the agent reads that list as what the business uses, not as a guarantee.
3. `check_query` found nothing wrong (`ok: true`) and states one thing it could **not** check: the unit. The model
   declares `amount` in `currency:company`, and `company` is not a path of an opportunity (chapter 1 explains the
   notation), so nothing in the catalog says which currency each amount is in, and a sum over two currencies would
   look the same as a sum over one. The warning says so instead of letting the figure pass as checked; `query`,
   with `--checked`, repeats it beside its rows.
4. `query` answered the sum, **as a string**, `"11000"` (a decimal is never sent as a float), with the version it
   read and the catalog terms it used, and two **caveats**: the amount is governed by two operational rules
   (chapter 10). The audit of `positive_amount` over version 3 found one deal that breaks it; `amount_cap` has never
   been audited. Its last field, `trust`, is the server's account of how the answer was produced: `checked`, because
   this server ran the checks of `check_query` on the tree in the same call and found no error. It does not say a
   person verified the tree (that is `verified`, below), and a server started without `--checked` answers
   `unchecked`. The agent cannot set it: a tree that carries a `trust` key is refused.

So the honest answer to the manager is not "11000". It is the number *and* what the model knows about it. A host can
turn the caveats and the warnings into that sentence without a language model at all. The function below is used
for every answer in this chapter; its last argument, the parts of a question the answer does not cover, is
explained two sections down:

```python
def answer_text(answer, label, unanswered=()):
    """What an agent says: the figure, the version it is true of, how far it is trusted, every caveat and warning in
    plain words, and every part of the question the figure does not cover."""
    payload = json.loads(answer) if isinstance(answer, str) else answer
    figure = next(iter(payload["rows"][0].values()))
    lines = [f"{label}: {figure} (as of version {payload['version']['number']})."]
    trust = payload["trust"]
    if trust["basis"] == "verified":
        by = (trust["verified_by"] or {}).get("agent", "someone the database does not name")
        lines.append(f"A question {by} verified, in version {trust['verified_in']['number']}.")
    else:
        lines.append({"checked": "Checked against the model, not verified by a person.",
                      "unchecked": "Not checked against the model."}[trust["basis"]])
    for caveat in payload.get("caveats", ()):
        report = caveat["report"]
        rule = caveat["rule"].rsplit(".", 1)[1]
        if report is None and caveat.get("write_report") is None:
            lines.append(f"The rule '{rule}' ({caveat['level']}) governs these figures; it has never been audited, "
                         f"and no write has reported a violation of it.")
        elif report is None:
            lines.append(f"The rule '{rule}' ({caveat['level']}) governs these figures and has never been audited.")
        else:
            lines.append(f"The rule '{rule}' ({caveat['level']}) had {len(report['violators'])} violation(s) "
                         f"at its last audit, version {report['version']}.")
        found = caveat.get("write_report")
        if found is not None:
            lines.append(f"A write at version {found['version']} found {len(found['violators'])} violation(s) of "
                         f"'{rule}'.")
    for diagnostic in payload.get("diagnostics", ()):
        if diagnostic["repair"].startswith("unit not checked: "):
            lines.append(f"The unit of {diagnostic['element']} ({diagnostic['catalog']['unit']}) is not checked.")
        elif diagnostic["severity"] == "warning":
            lines.append(f"Note: {diagnostic['repair']}.")
    for word, why in unanswered:
        lines.append(f"Not answered: '{word}' ({why}), so the figure does not take it into account.")
    return " ".join(lines)

print(answer_text(won, "Won"))
```

Output:

```text
Won: 11000 (as of version 7). Checked against the model, not verified by a person. The rule 'amount_cap' (warned) governs these figures; it has never been audited, and no write has reported a violation of it. The rule 'positive_amount' (audited) had 1 violation(s) at its last audit, version 3. The unit of erp.Opportunity.amount (currency:company) is not checked.
```

A caveat is attached whenever an operational rule reads an attribute the answer depends on, directly or through
a computed attribute's expression (a sum of the users' `pipeline` carries the caveats of `amount`, chapter 10),
including a rule nobody has audited yet. That can look like noise; it is the model stating what it does not know. The
way to quiet it is not to drop the caveat but to give it a report: an operator who audits the rules on a schedule
turns "never audited" into "no violations at version N". The unit warning is different, and it is permanent *for
this model*: `amount` is declared in `currency:company`, a source the catalog cannot look up, so **every** sum of
it warns, grouped or not (chapter 8 has the table of when the warning appears). That is a decision the modeller
made, and the way to remove it is to change the model, not to filter the sentence: give the deal its currency (a
field `currency`, and the unit `currency:currency`), and the check reads each deal's currency and stays silent
whenever a sum is over one. Chapter 8 makes that change on a database of its own and shows the sums that come back
with nothing to qualify.

Nor is every answer qualified. A qualification appears when the figure depends on something the model does not know
for certain, and only then. "How many deals did we win?" reads `stage` alone, which has no unit and which no
operational rule reads, so its answer says only what every answer says, its version and its trust:

```python
WON_COUNT = {**WON, "aggregate": ["count"]}
_, _, (counted,) = ask(("query", {"tree": WON_COUNT}))
print(answer_text(counted, "Won deals"))
```

Output:

```text
Won deals: 2 (as of version 7). Checked against the model, not verified by a person.
```

### A question with words the model does not have

The manager asks next: *"How many deals did we close last quarter?"* The habit starts with the words. Two of
them are neither terms nor declared values of the model, and before writing any tree the agent looks for each in
what `describe` said about the type the question is about:

```python
QUESTION = ["deal", "closed", "last quarter"]
_, _, (checked_words, opportunity) = ask(("check_answerable", {"terms": QUESTION}),
                                         ("describe", {"type_name": "erp.Opportunity"}))
print("unmatched:", json.loads(checked_words)["unmatched"])

def settle(word, described):
    """Where the model states a word check_answerable neither matched nor grounded: in the meaning of an attribute
    or an intent.  None: the model does not state it anywhere."""
    for element in described["attributes"] + described["intents"]:
        if re.search(rf"\b{re.escape(word)}\b", element.get("meaning") or ""):
            return f"the meaning of {element['name']}: {element['meaning']!r}"
    return None

settled = {word: settle(word, json.loads(opportunity)) for word in json.loads(checked_words)["unmatched"]}
for word, where in settled.items():
    print(f"{word!r}: {where or 'stated nowhere in the model'}")
```

Output:

```text
unmatched: ['closed', 'last quarter']
'closed': the meaning of move_to: 'Move the opportunity to another stage; a won or lost opportunity is closed'
'last quarter': stated nowhere in the model
```

"Closed" is grounded: the model's own sentence, the meaning of the `move_to` intent, says that a won or lost deal is
closed. "Last quarter" is not: it needs the date a deal closed, and this database has none (the forecast module
that adds `close_date`, chapter 5, is not installed, and `describe` lists no date at all). Whatever the agent
answers, it cannot restrict the figure to last quarter, and it must not pretend that it did.

`settle` is a **demonstration**, not a method: a whole-word search over every meaning. On a small model it finds the
one sentence that matters; on a real one, common words appear in many meanings, and a match proves only that the
word occurs. Asked about "sale" (as in "the deals in the sale stage", a stage this model does not have), it
"grounds" the word in a sentence about something else:

```python
print(settle("sale", json.loads(opportunity)))
```

Output:

```text
the meaning of amount: 'The amount of the sale if it is won'
```

The meaning of `amount` mentions a sale; it says nothing about a stage called "sale". A real host does not decide
from a substring. It gives the language model the meanings `settle` found, and lets it judge whether one of them
states the word (here: no, so that part of the question is not answered); when one does, the agent proposes the
word as a defined concept, with that sentence as its evidence (below, for "closed"), so that once a person accepts
it the next agent finds the word with `check_answerable` and no search is needed.

A model that guesses instead of reading writes `stage == "closed"`:

```python
CLOSED = {"from": ["extent", "erp.Opportunity"], "where": ["==", ["attr", "stage"], ["const", "closed"]],
          "aggregate": ["count"]}
_, _, (diagnosed, answered) = ask(("check_query", {"tree": CLOSED}), ("query", {"tree": CLOSED}))
print(shown(diagnosed))
print(json.loads(answered).get("rows"), json.loads(answered)["diagnostics"] == json.loads(diagnosed)["diagnostics"])
```

Output:

```text
{"ok": false, "diagnostics": [{"code": "undeclared_value", "severity": "error", "path": "/where", "element": "erp.Opportunity.stage", "catalog": {"values": ["lead", "qualified", "proposal", "won", "lost"]}, "repair": "erp.Opportunity.stage takes only 'lead', 'qualified', 'proposal', 'won', 'lost', and the values are enforced (no stored value lies outside them); 'closed' is not one of them, so this comparison can never hold, whatever is stored, and the filter requires it: compare with one of them"}], "version": {"number": 7, "ref": "..."}}
None True
```

The tree is well-formed, and no stored deal has that stage. The check answers with a diagnostic and a **repair**
naming the values the model declares. It is an `error`, because the stages are an enforced list: no stored deal can
hold "closed", so the comparison can never hold, and every query refuses it before reading (`query` answers the same
diagnostics and no rows), whether or not it was asked with `--checked`, and a program's too: never a silent `0`. Over
a described list (one not enforced) the same comparison would be a `warning`, since a stored value could lie outside
the list: the query would run, and its `0` would come with the warning beside it. The repair is text written for the
model to read: put back in its context, it is what the next attempt is written from.

### A retry loop that answers the whole question, or says what it dropped

That is the loop an agent needs, and a host can enforce it rather than hope for it: check, repair from the
diagnostics, check again, run, and answer with the caveats **and with every part of the question the tree does not
cover**. Below, the model's part, rewriting the tree from the repair, is scripted (a real host would send the
diagnostic to the model and receive a new tree); everything else is the server's or the host's:

```python
def scripted_model(tree, diagnostics):
    """Stands in for the language model: it reads the repair and the meaning settle() found, 'a won or lost
    opportunity is closed', and writes that."""
    assert diagnostics[0]["code"] == "undeclared_value"
    return {**tree, "where": ["in", ["attr", "stage"], ["const", ["won", "lost"]]]}

def answer_with_retries(tree, attempts=3):
    for attempt in range(1, attempts + 1):
        _, _, (checked,) = ask(("check_query", {"tree": tree}))
        diagnostics = json.loads(checked)["diagnostics"]
        # An error stops the tree; so does a value the model does not list, a probable mistake even where the list
        # is only described (a warning): this host repairs it rather than answer 0.
        errors = [d for d in diagnostics if d["severity"] == "error" or d["code"] == "undeclared_value"]
        print(f"attempt {attempt}: {[d['code'] for d in errors] or 'ok'}")
        if not errors:
            _, _, (answer,) = ask(("query", {"tree": tree}))
            return json.loads(answer)
        tree = scripted_model(tree, errors)
    raise RuntimeError("no answerable tree after the attempts allowed: say so to the user, do not guess")

unanswered = [(word, "the model states nothing it means") for word, where in settled.items() if where is None]
closed = answer_with_retries(CLOSED)
print(closed["query"]["where"])
print(answer_text(closed, "Closed deals", unanswered))
```

Output:

```text
attempt 1: ['undeclared_value']
attempt 2: ok
['in', ['attr', 'stage'], ['const', ['won', 'lost']]]
Closed deals: 2 (as of version 7). Checked against the model, not verified by a person. Not answered: 'last quarter' (the model states nothing it means), so the figure does not take it into account.
```

Three rules make the loop safe. It is **bounded**: when it runs out, the agent says that it could not answer, never a
number it could not check. It **stops for an error and goes on with a warning**: a warning such as "unit not checked"
leaves the answer meaningful, and the qualification travels with it. This host adds one rule of its own: it also
repairs a value the model does not list (`undeclared_value`) when the list is only described and the finding is a
warning, because such a value is far more often a mistake than a real stored value. And a **word the model does not
state is never dropped in silence**: the figure is "2 closed deals, at any date", and the sentence says that the date
was not applied. A host that cannot say that should not answer at all; one that can lets the manager decide whether
"closed, ever" is useful.

The agent can do one more thing, so that the next agent does not have to repeat the search: propose "closed" as a
defined concept of the model, with the sentence it was grounded on as its reason. A proposal changes nothing until a
person accepts it; [the reviewer's queue](#a-reviewers-queue-and-a-stricter-acceptance-policy) below is where it
waits:

```python
CLOSED_CONCEPT = {"kind": "defined_concept", "subject": "erp.Opportunity.closed",
                  "value": ["in", ["attr", "stage"], ["const", ["won", "lost"]]],
                  "reason": "the meaning of move_to: a won or lost opportunity is closed",
                  "evidence": ["erp.Opportunity.move_to"]}
_, _, (proposed_closed,) = ask(("propose", {"statement": CLOSED_CONCEPT}))
print(shown(proposed_closed))
```

Output:

```text
{"id": "stmt#..."}
```

### One answer policy

Everything above, stated once, as the rules a host gives its agent (in its instructions, and better, in its code,
as `settle`, `answer_with_retries` and `answer_text` do). They are the rules of chapters 0, 8 and 10 seen from the
agent's side, and they do not contradict one another:

1. **Every word is grounded, or its part of the question is declared unanswered.** A word `check_answerable`
   matches is a term of the model; one it grounds is a value the model declares (`won`). A word it neither matches
   nor grounds is settled when `describe` of the matched types states it in a meaning (`closed`). A word the model
   states nowhere is never guessed. If what remains is still a meaningful question ("closed deals" without "last
   quarter"), the agent answers it and names the part it did not answer; if nothing meaningful remains ("what is
   Ann's revenue?" in chapter 0, where the model has no revenue), the answer is that the model does not define the
   word, and the agent may propose a definition.
2. **An error is never answered.** A diagnostic of severity `error` means that no reading of the figure is correct
   (chapter 8). The agent repairs from it and checks again, a bounded number of times, and then says it could not
   answer.
3. **A warning is answered and stated.** "Unit not checked" means the figure is meaningful under an assumption the
   model cannot verify; the answer states the assumption. Which queries warn is predictable from the model
   (chapter 8's table); a warning that appears on every sum is the model's design, changed in the model.
4. **A caveat is answered and stated**, with the rule's level, its last audit and the last write that found it
   violated since (chapter 10). "Never audited" means that nobody checked every entity, not that no violation is
   known, so a rule that governs a figure agents give out deserves a scheduled audit. A caveat follows what the
   figure depends on, so asking the question another way does not remove it.
5. **Every answer names the version it is true of and how far it is trusted**, and prefers a [verified
   query](#verified-queries-and-their-parameters) when one asks the same question. The server says which in the
   answer's `trust`: `verified` (a person accepted this tree for this question), `checked` (the model's checks
   found no error) or `unchecked`. A tree the agent wrote is at best checked, and the agent says so.
6. **A zero is checked before it is said** when the question names something (an owner, a product): a sum over
   nothing is `"0"`, the same answer as for an owner who won nothing ([verified
   queries](#verified-queries-and-their-parameters) below shows how to tell them apart).

The server's own instructions, printed at the start of this chapter, state rules 1 and 5 the same way: a word
`check_answerable` neither matches nor grounds is not a term of the model, and is settled from what `describe`
states (a meaning), or that part is not answered and the answer says so; and the agent says which trust an answer
has.

The three outcomes of rule 1, from the server, in one call: "open" is a term since Carla defined it, "won" is a
declared value, "revenue" is nothing the model states:

```python
_, _, (words,) = ask(("check_answerable", {"terms": ["open", "won", "revenue"]}))
words = json.loads(words)
print("matched:", [word for word, found in words["matches"].items() if found])
print("grounded:", {word: [f"{g['name']} = {g['value']}" for g in found] for word, found in words["grounded"].items()})
for word in words["unmatched"]:
    print(f"{word!r}: {settle(word, json.loads(opportunity)) or 'stated nowhere: not answered, perhaps proposed'}")
```

Output:

```text
matched: ['open']
grounded: {'won': ['stage = won']}
'revenue': stated nowhere: not answered, perhaps proposed
```

## The boundary

What keeps an agent from doing harm is not its prompt. It is three properties of the server, each shown here
against the real process.

**Screening.** The model says that a user's `name` is personal. The server never returns its value, and it refuses
a tree that would *use* it, so that not even a yes-or-no answer about it leaks:

```python
_, _, (users, by_name) = ask(
    ("query", {"tree": {"from": ["extent", "erp.User"], "select": ["login", "name"],
                        "order_by": [[["attr", "login"], "asc"]]}}),
    ("query", {"tree": {"from": ["extent", "erp.User"], "where": ["==", ["attr", "name"], ["const", "Ann Lee"]],
                        "aggregate": ["count"]}}))
print([row["values"] for row in json.loads(users)["rows"]])
print([term for term in json.loads(users)["terms"] if term["name"] == "name"])
print(by_name)
```

Output:

```text
[{'login': 'ann'}, {'login': 'bob'}]
[{'type_name': 'erp.User', 'name': 'name', 'kind': 'field', 'certification': None, 'sensitivity': 'personal', 'withheld': True, 'withheld_because': {'reads': {'type_name': 'erp.User', 'name': 'name', 'sensitivity': 'personal'}}}]
ERROR Error executing tool query: The query's 'where' reads the attribute 'name' of erp.User, which is personal: personal and secret attributes are kept from agents
```

**Propose only.** The agent suggests a sharper definition of `amount`. It can only propose; asking for `accept` is
answered as what it is, a tool that does not exist:

```python
SHARPER = {"kind": "definition", "subject": "erp.Opportunity.amount",
           "value": {"en": "The amount of the sale if it is won, taxes excluded, in the company's currency"},
           "reason": "the finance glossary says amounts exclude taxes", "evidence": ["finance:glossary/amount"]}
_, _, (proposed, accepted) = ask(("propose", {"statement": SHARPER}), ("accept", {"id": "any"}))
print(shown(proposed))
print(accepted)
```

Output:

```text
{"id": "stmt#..."}
ERROR Unknown tool: accept
```

**An attribution the agent cannot choose.** The proposal is in the database, attributed as the operator decided
when starting the server, and the agent had no argument through which to say otherwise. A statement that tries to
carry its own author or status is refused before anything is written:

```python
_, _, (forged,) = ask(("propose", {"statement": {**SHARPER, "status": "accepted"}}))
print(forged)

space = ObjectSpace(FileStorage(PATH))
db = space.open_database("erp")
tr = db.new_transaction()
[statement] = semantic(tr).statements(subject="erp.Opportunity.amount", status="proposed")
print(statement["status"], statement["attribution"])
tr.abort()
```

Output:

```text
ERROR Error executing tool propose: A proposal takes only the fields ['evidence', 'kind', 'qualifiers', 'reason', 'subject', 'value']; 'status' is not one of them (a proposal's status and attribution are never the proposer's to state)
proposed {'agent': 'sales-assistant', 'on_behalf_of': 'dana', 'activity': 'propose'}
```

Together: the agent reads only what the model lets agents read, it writes only proposals, and every proposal says
which program wrote it and for whom. A person then accepts or rejects it under the acceptance policy of chapter 9,
which by default refuses an acceptance made *on behalf of* someone, so a program that impersonated the server's
attribution still could not accept as a person. The honest limit is chapter 0's: the attribution is the
operator's declaration, not a proof, and the server is as trustworthy as whoever configured it.

### A refusal it can act on

Every refusal above came back as prose, which a person reads and a model has to interpret. The same error result
carries a second text block: the refusal as data, one shape for every tool. It names the rule that refused by a
stable code (its refusal code), the field it concerns, one sentence on how to recover, and whether trying again can help:

```python
def refusal(tool, arguments):
    """The two text blocks of a tool error: the text as before, and the refusal as data."""
    async def session():
        with open(os.path.join(home.name, "server.log"), "a", encoding="utf-8") as errlog:
            async with stdio_client(SERVER, errlog=errlog) as (read, write):
                async with ClientSession(read, write) as client:
                    await client.initialize()
                    result = await client.call_tool(tool, arguments)
                    return result.content[0].text, json.loads(result.content[1].text)
    return asyncio.run(session())

text, shape = refusal("query", {"tree": {"from": ["extent", "erp.Opportunity"],
                                         "where": ["==", ["attr", "colour"], ["const", "red"]]}})
print(text)
print(sorted(shape))
for key in ("code", "field", "hint", "retry"):
    print(f"{key}: {shape[key]}")
```

Output:

```text
Error executing tool query: the query's 'where': the type 'erp.Opportunity' declares no attribute or role 'colour'
['code', 'entity', 'field', 'hint', 'message', 'retry', 'rule', 'values']
code: query.unknown_attribute
field: colour
hint: describe the type to see the attributes and roles it declares, or check_answerable the word; check_query names the step.
retry: after_change
```

A host branches on `code` and `retry`, never on the wording: `after_change` means the same call fails again until
something changes (here, the tree), `later` that the same call may succeed (a conflict, an unavailable store, a
limit a person clears) and `never` that no change of the call helps. The screening refusal of the previous section
is one of the `never` kind:

```python
_, withheld = refusal("query", {"tree": {"from": ["extent", "erp.User"],
                                         "where": ["==", ["attr", "name"], ["const", "Ann Lee"]],
                                         "aggregate": ["count"]}})
print(withheld["code"], withheld["field"], withheld["retry"])
```

Output:

```text
query.withheld name never
```

The codes, their hints and their retries are one table, `proto_db.refusals.REFUSALS`; a rule a module declares may
state its own hint, which the refusal then carries. A failure that is not the agent's (a damaged file, a storage
outage) stays content-free: its code names only the kind (`store.corrupt`, `store.unavailable`), and its message,
entity and values say nothing about the data. In Python, `proto_db.agent.operations.refusal(error)` gives the same
shape for any exception an operation raised.

What an agent can reach is inventoried the same way. One table, `proto_db.agent.surface.TOOLS`, the agent surface,
classifies every argument of every tool and every field of every answer and refusal: `model` (the catalog and its
statements, the same for every caller), `scoped` (what depends on who is asking, which chapter 16 restricts) or
`refused` (never served to a restricted caller: raw mode). Every call passes through the table, field by field, and
a field it does not classify never reaches an agent: the call fails content-free instead, and a test that lists
every tool and its answers fails first.

## A definition changed once, followed in another process

Carla, a person, reads the proposal and accepts it with a reason. Nothing is redeployed and the server is not told.
The next time any agent asks, through any server over this database, it reads the new meaning:

```python
db.run(lambda tr: semantic(tr).accept(statement["id"], reason="agreed with finance"), attribution={"agent": "carla"})
space.close()

_, _, (described,) = ask(("describe", {"type_name": "erp.Opportunity"}))
print(next(a["meaning"] for a in json.loads(described)["attributes"] if a["name"] == "amount"))
```

Output:

```text
The amount of the sale if it is won, taxes excluded, in the company's currency
```

This is chapter 14's experiment with a consumer outside the process: the server, a separate program whose answers
come from the catalog, not from a copy in its prompt or in its code, follows the change because it reads the catalog
at each call. An agent whose system prompt had
*copied* the meaning of `amount` would still be saying the old one.

## Who changed it, and why

A week later the manager asks: *"Since when do amounts exclude taxes, and who decided it?"* The answer is in the
database, as statements, each recording the version its commit produced and who made that commit, and the agent
reads it with `history`. It takes an element (here the attribute `amount`; a type, a rule or a defined concept work the same way)
or a statement id, and answers every statement about it, in commit order: what each one did, what it stated, why,
on which evidence, in which version, and who did it. Then `describe` with `as_of`, given that version number, reads
the model as it was when the change was proposed:

```python
_, _, (changes,) = ask(("history", {"subject": "erp.Opportunity.amount"}))
changes = json.loads(changes)["statements"]
for st in changes:
    by = st["attribution"]
    who = by["agent"] + (f" for {by['on_behalf_of']}" if "on_behalf_of" in by else "")
    print(f"version {st['version']['number']}: {st['status']} by {who}, in force: {st['in_force']} | "
          f"{st['reason']} | {st['evidence']}")
_, _, (then,) = ask(("describe", {"type_name": "erp.Opportunity", "as_of": changes[0]["version"]["number"]}))
then = json.loads(then)
print(f"as of version {then['version']['number']}:",
      next(a["meaning"] for a in then["attributes"] if a["name"] == "amount"))
```

Output:

```text
version 9: proposed by sales-assistant for dana, in force: False | the finance glossary says amounts exclude taxes | ['finance:glossary/amount']
version 10: accepted by carla, in force: True | agreed with finance | ['finance:glossary/amount']
as of version 9: The amount of the sale if it is won
```

So the answer to the manager is a sentence the agent can build without guessing: the sales assistant proposed it
for Dana, on the finance glossary; Carla accepted it in version 10, "agreed with finance"; before that, an amount
was "the amount of the sale if it is won", with nothing said about taxes. A figure an earlier answer gave "as of
version 7" was computed under that older meaning, and `describe` with that answer's `ref` shows exactly which.

`status` says what each statement *did*: `proposed`, `accepted`, `replaced` (a new value for a statement in force),
`retracted`, or `withdrawn` (a proposal closed without accepting it). `in_force` says whether it is in force now,
and `superseded_by` which statements closed it. Nothing here is a separate log that could disagree with the model:
it is the same statements the catalog is composed from, and the attribution of the commits that wrote them.

**History is screened like everything else.** A statement about what agents may not read (a personal or secret
attribute, or a computed attribute, a defined concept or a rule that reads one) keeps its kind, status, version and
attribution, and loses its content: no value, reason or evidence, and a `redacted` that says why, in the shape a
query's withheld term uses. A hidden label is never shown either. Here the agent proposes an example about a user's
name, which the model declares personal, and Carla withdraws it; the agent's own words do not come back:

```python
_, _, (named,) = ask(("propose", {"statement": {"kind": "example", "subject": "erp.User.name",
                                                "value": {"en": "Ann Lee, from the CRM"}, "reason": "a real user"}}))
space = ObjectSpace(FileStorage(PATH))
db = space.open_database("erp")
db.run(lambda tr: semantic(tr).withdraw(json.loads(named)["id"], reason="a person's name is no example"),
       attribution={"agent": "carla"})
space.close()

_, _, (told,) = ask(("history", {"subject": "erp.User.name"}))
for st in json.loads(told)["statements"]:
    print(st["status"], "by", st["attribution"]["agent"], "|", st["redacted"], "|", sorted(st))
print("the name is in the answer:", "Ann" in told)
```

Output:

```text
proposed by sales-assistant | {'reads': {'type_name': 'erp.User', 'name': 'name', 'sensitivity': 'personal'}} | ['attribution', 'id', 'in_force', 'kind', 'redacted', 'status', 'subject', 'superseded_by', 'supersedes', 'version']
withdrawn by carla | {'reads': {'type_name': 'erp.User', 'name': 'name', 'sensitivity': 'personal'}} | ['attribution', 'id', 'in_force', 'kind', 'redacted', 'status', 'subject', 'superseded_by', 'supersedes', 'version']
the name is in the answer: False
```

`describe` redacts the notes it shows by the same rule: an example, a scope note or any other note about such an
element keeps its kind and becomes `{"redacted": ...}`, because a free-text note is exactly where personal data gets
typed. `describe` still shows the meaning and the labels of a personal attribute (the words an agent needs to name
it); history is stricter there, because it also holds proposals and texts nobody accepted, so one rule covers
every statement about such an element. And the policy is today's: an attribute marked personal later redacts the
statements written about it before.

## Verified queries and their parameters

A [verified query](glossary.md#verified_query) is a question a person checked, with its tree, offered to agents so
that a common question is answered the way the business agreed, not rewritten by each agent. The agent lists the
ones about a type, with the parameters each declares, and runs one by reference:

```python
_, _, (offered,) = ask(("verified_queries", {"type_name": "erp.Opportunity"}))
by_owner, one_owner = json.loads(offered)
for query in (by_owner, one_owner):
    print(query["question"], query.get("parameters", {}))
_, _, answers = ask(("query", {"tree": {"verified": by_owner["id"]}}),
                    ("query", {"tree": {"verified": one_owner["id"], "parameters": {"login": "ann"}}}),
                    ("query", {"tree": {"verified": one_owner["id"]}}),
                    ("query", {"tree": {"verified": one_owner["id"], "parameters": {"login": 7}}}))
for answer in answers:
    print(shown(answer) if answer.startswith("ERROR") else json.loads(answer)["rows"])
print(shown(json.dumps(json.loads(answers[1])["trust"])))
print(answer_text(answers[1], "Won by ann"))
```

Output:

```text
How much has each owner won? {}
How much has one owner won? {'login': 'str'}
[{'group': ['ann'], 'sum': '3000'}, {'group': ['bob'], 'sum': '8000'}]
[{'sum': '3000'}]
ERROR Error executing tool query: The verified query stmt#... needs the parameters ['login']; it declares {'login': 'str'}
ERROR Error executing tool query: The parameter 'login' takes a value of the kind 'str'; the value given is not one
{"basis": "verified", "verified_query": "stmt#...", "verified_by": {"agent": "carla"}, "verified_in": {"number": 6}}
Won by ann: 3000 (as of version 12). A question carla verified, in version 6. The rule 'amount_cap' (warned) governs these figures; it has never been audited, and no write has reported a violation of it. The rule 'positive_amount' (audited) had 1 violation(s) at its last audit, version 3. The unit of erp.Opportunity.amount (currency:company) is not checked.
```

The answer of a verified query says so: its `trust` is `verified`, with the statement's id, the attribution of the
commit that accepted it (Carla, acting for herself) and that commit's version, so rule 5 of the answer policy is
stated by the server, not claimed by the host.

The second question declares one parameter, `login`, of the kind `str`, and its tree reads it as
`["param", "login"]`. A reference binds every declared parameter and no other; a value is judged by its declared
kind exactly as a write of that kind is (an `int` is accepted where a `decimal` is declared), and a refusal names
the parameter and the kind, never the value. The bound tree is then screened like any tree the agent writes, so a
parameter is no way around the withholding. The parameters are part of what the person verified: the tree stays
exactly the one checked, only values of the declared kinds fill it, so one verified question serves every owner
and the agent has no reason to compose its own. A question no verified query covers is answered with the
agent's own tree, which `check_query` checks but nobody verified, and the agent says so.

**A zero needs a second look.** A sum over no member answers zero in the declared kind of its term, `"0"`, a
decimal string like every other sum of `amount` (2a). So the verified question cannot tell "zed won nothing" from
"there is no user zed": both are `"0"`. When a question names something, the agent asks whether it exists before
it reports a zero about it:

```python
IS_THERE = {"from": ["extent", "erp.User"], "where": ["==", ["attr", "login"], ["const", "zed"]],
            "aggregate": ["count"]}
_, _, (zed, exists) = ask(("query", {"tree": {"verified": one_owner["id"], "parameters": {"login": "zed"}}}),
                          ("query", {"tree": IS_THERE}))
print("won by zed:", json.loads(zed)["rows"], "| users called zed:", json.loads(exists)["rows"])
```

Output:

```text
won by zed: [{'sum': '0'}] | users called zed: [{'count': 0}]
```

"No user has the login zed" is the answer, not "zed won 0". The person who verifies a parameterised question can
verify its companion too ("Is there a user with this login?", with the same parameter), so that both halves of the
answer are trees a person checked.

How does an agent find the right verified query for a question? By the same habit: `check_answerable` on the
words, then `verified_queries` on the types the words matched, then reading each `question`. Matching a user's
sentence to a verified question is the language model's job; the database's job is to say which questions exist and
to run them exactly.

## Fitting the model in a context window

`describe` answers everything about a type, and that is a lot of text for a model's context. The sizes, in
characters, of every type of this ERP:

```python
names = [entity["type_name"] for entity in json.loads(ask(("list_entities", {}))[2][0])["entities"]]
_, _, described = ask(*[("describe", {"type_name": name}) for name in names])
for name, text in zip(names, described):
    print(f"{name:16} {len(text):5}")
print("all:", sum(len(text) for text in described))
```

Output:

```text
erp.Group          873
erp.Membership     863
erp.Opportunity   5674
erp.Person        1234
erp.Quote         1234
erp.User          1843
all: 11721
```

Three habits keep it small, and all three are the "ask the model first" habit applied to the context:

* **describe only what the question touches.** `check_answerable` on the words of the question names the types;
  describe those, not the whole model. A question about deals needs one `describe`, not six.
* **page the list.** `list_entities` takes a `filter` and a `limit`, and answers `next` for the next page, so a
  model with hundreds of types reads the ones whose name, label, synonyms or meaning match.
* **measure it.** `--usage-log FILE` makes the server append one line per call with the bytes of the request and
  the answer, so the cost of a conversation is a measured number, not a guess.

A system prompt that pasted the whole model would be larger than all of this, and a copy.

> **The copy that drifts.** The tempting way to "give the agent the business" is to paste definitions into its
> system prompt: "amount is the sale amount; won deals are revenue; ignore lost deals". It works on the day it is
> written. After Carla's change above, the prompt still says the old meaning of `amount`, nothing tells the agent
> or its operator, and every answer the agent gives is confidently written against the copy. The server holds no
> such copy: its instructions say how to ask, and the meaning arrives with each `describe`. Compare the two:

```python
SYSTEM_PROMPT = "Definitions: amount is the amount of the sale if it is won."      # pasted in, once

_, _, (described,) = ask(("describe", {"type_name": "erp.Opportunity"}))
model_says = next(a["meaning"] for a in json.loads(described)["attributes"] if a["name"] == "amount")
print("the prompt is current:", model_says in SYSTEM_PROMPT)
print("the model says:       ", model_says)
```

Output:

```text
the prompt is current: False
the model says:        The amount of the sale if it is won, taxes excluded, in the company's currency
```

## Running it beside a live application

Everything so far started a fresh server for each list of calls, over a database nobody else was writing. In
production the application writes deals all day, and the server runs beside it, started once by the host and
kept for the whole conversation. That is supported, on one machine, without a cluster:

* **Two processes, one space.** A file space is a directory that several processes on one machine may open at the
  same time. Their commits are serialised by an operating-system lock on the space's root, each against the
  latest root, exactly as the commits of two threads of one process are (chapter 5 of the [complete
  tutorial](../05-concurrency.md)). Processes on *several* machines need the peer cluster of the complete
  tutorial's [chapter 10](../10-cluster.md).
* **The server reads the newest committed version at each call.** A deal the application commits is in the
  agent's next answer, and the answer's version says which commit it reflects.
* **The server writes only proposals**, which change the statements of the model, not the data, so they never
  conflict with the application's writes of deals.
* **A new module needs its code where the server imports from, not a restart.** When the application installs a
  module, the server's next call reads the new catalog, and every Python process that opens the database loads and
  verifies the listed modules' code (the loading rule, chapter 5), the server included: it loads the new module
  at that call and goes on. Deploy the module's code where the server imports from, then install it. If the code
  is not there, every tool answers that the server cannot load the module and that its operator must make the
  code importable; once that is done, the next call loads it, still without a restart. The operational
  consequence: the server's environment is coupled to the model's Python code and is deployed with it; only a
  reader in another language, through the format spec, is free of it.

All four, against the real process. The application keeps its own space open throughout; the server is started
once, and the application commits between two of its calls:

```python
def live(*steps):
    """One server session kept open, as a host keeps it: each step is a (tool, arguments) call, or a function the
    application runs between two calls."""
    async def session():
        with open(os.path.join(home.name, "server.log"), "a", encoding="utf-8") as errlog:
            async with stdio_client(SERVER, errlog=errlog) as (read, write):
                async with ClientSession(read, write) as client:
                    await client.initialize()
                    answers = []
                    for step in steps:
                        if callable(step):
                            step()
                            continue
                        result = await client.call_tool(*step)
                        answers.append(("ERROR " if result.isError else "") + result.content[0].text)
                    return answers
    return asyncio.run(session())

app = ObjectSpace(FileStorage(PATH))           # the application's process: its space stays open all along
app_db = app.open_database("erp")

def ann_wins_a_deal():
    def win(tr):
        s = semantic(tr)
        [ann] = s.query({"from": ["extent", "erp.User"],
                         "where": ["==", ["attr", "login"], ["const", "ann"]]})["rows"]
        [pat] = s.query({"from": ["extent", "erp.Person"]})["rows"]
        s.create("erp.Opportunity", number=5, title="deal 5", amount=Decimal("4000"), stage="won", owner=ann,
                 contact=pat)
    app_db.run(win, attribution={"agent": "crm-app"})

def deploy_the_forecast():
    app_db.run(lambda tr: tr.install_module("erp_forecast"), attribution={"agent": "carla"})

NOTE = {"kind": "definition", "subject": "erp.Opportunity.title", "value": {"en": "A short name for the deal"}}
before, after, described, proposed = live(("query", {"tree": WON}), ann_wins_a_deal, ("query", {"tree": WON}),
                                         deploy_the_forecast, ("describe", {"type_name": "erp.Opportunity"}),
                                         ("propose", {"statement": NOTE}))
for answer in (before, after):
    print(json.loads(answer)["rows"], "at version", json.loads(answer)["version"]["number"])
print("close_date described:", any(a["name"] == "close_date" for a in json.loads(described)["attributes"]))
print(shown(proposed))
```

Output:

```text
[{'sum': '11000'}] at version 12
[{'sum': '15000'}] at version 13
close_date described: True
{"id": "stmt#..."}
```

The second answer includes the deal the application committed while the server was running (4000 more, won), and
names the newer version. After the forecast module was installed, the server's `describe` already listed
`close_date`, read from the catalog of the version it read, and its next proposal was written: the server loaded
the forecast module's code at that call, as a restarted process would at its first.

### The host's configuration

A host (a chat application, an IDE, an agent framework) is told how to start a tool server in a configuration
file. MCP clients use the same shape, a command, its arguments, a working directory and an environment; the
names of the keys vary slightly between hosts, so take this as the content to put in yours, with the paths of your
installation:

```text
{
  "mcpServers": {
    "erp": {
      "command": "/srv/erp/venv/bin/python",
      "args": ["-m", "proto_db.agent",
               "--path", "/srv/erp/space", "--database", "erp", "--checked",
               "--agent-name", "sales-assistant", "--on-behalf-of", "dana",
               "--log", "/var/log/erp-agent/operator.log",
               "--usage-log", "/var/log/erp-agent/usage.jsonl"],
      "cwd": "/srv/erp/app",
      "env": {"PYTHONPATH": "/srv/erp/app"}
    }
  }
}
```

* `command` is the Python of the environment where `proto_db[agent]` and the application's model modules are
  installed; `cwd` or `PYTHONPATH` is where the server imports `erp_model` and the others from (the same code the
  application runs).
* The attribution is fixed here, by whoever writes this file: one configuration per person an assistant acts for,
  or one per shared assistant with `--on-behalf-of` naming the team. The agent can change none of it.
* `--log` keeps the operator's log (the original messages the agent is not told, which may hold stored data) in a
  file, never in the host; `--usage-log` appends the size of every call, which is the cost of a conversation.
* The space directory must be readable and writable by the user the host runs the server as, because proposals
  are commits.
* `--max-open-proposals N` (default 100) bounds the proposals this attribution may have waiting for a decision.
  Statements are never deleted, so an agent stuck in a loop would otherwise make every later read of the database
  pay for its proposals. At the limit, `propose` answers an error saying so; the agent tells its user, and a
  person makes room by accepting or withdrawing proposals (`semantic(tr).withdraw(id, reason=...)`), which the
  queue below lists.

### A reviewer's queue and a stricter acceptance policy

A proposal waits until a person decides on it. The queue is a question the model answers: the proposals no later
statement has accepted, rejected or withdrawn. The reviewers' application asks it, and shows, for each, who
proposed it and for whom, read from the attribution of its commit (the field of chapter 9; an agent reads the same
attribution with [`history`](#who-changed-it-and-why)):

```python
def proposed_by(db, statement_id):
    """The attribution the statement statement_id records (its commit's), or None (not found, not committed)."""
    tr = db.new_transaction()
    try:
        found = [st for st in semantic(tr).statements() if st["id"] == statement_id]
    finally:
        tr.abort()
    return found[0]["attribution"] if found else None

def queue(db):
    """The proposals no later statement has decided: the reviewers' queue."""
    tr = db.new_transaction()
    try:
        statements = semantic(tr).statements()
    finally:
        tr.abort()
    decided = {st["supersedes"] for st in statements if st["supersedes"]}
    return [st for st in statements if st["status"] == "proposed" and st["id"] not in decided]

for st in queue(app_db):
    by = proposed_by(app_db, st["id"])
    print(f"{st['kind']:15} {st['subject']:22} by {by['agent']} for {by.get('on_behalf_of')} | {st['reason']}")
```

Output:

```text
defined_concept erp.Opportunity.closed by sales-assistant for dana | the meaning of move_to: a won or lost opportunity is closed
definition      erp.Opportunity.title  by sales-assistant for dana | None
```

The default acceptance policy (chapter 9) refuses only an acceptance made *on behalf of* someone. That keeps an
agent from accepting, and nothing more: anyone acting for themselves may accept, including the person the agent
acted for, and a person may propose and accept in one commit. A team that wants a second pair of eyes says so in
its own policy, a function of the statement being decided and the attribution of the commit deciding it. This
one admits only the members of a review board, acting for themselves, who neither wrote the proposal nor asked
for it, which also rules out proposing and accepting in one commit:

```python
from proto_db import ProtoValidationError

REVIEW_BOARD = {"carla", "dana"}

def review_board(statement, attribution):
    """A reviewer, acting for themselves, who neither wrote the decided proposal nor had it written for them."""
    if attribution is None or "on_behalf_of" in attribution or attribution.get("agent") not in REVIEW_BOARD:
        return False
    proposer = proposed_by(review_db, statement.get("supersedes"))
    return proposer is not None and attribution["agent"] not in (proposer.get("agent"), proposer.get("on_behalf_of"))

review = ObjectSpace(FileStorage(PATH), accept_policy=review_board)     # the reviewers' application
review_db = review.open_database("erp")
[closed_proposal] = [st for st in queue(review_db) if st["subject"] == "erp.Opportunity.closed"]
for reviewer in ("ann", "dana", "carla"):
    try:
        review_db.run(lambda tr: semantic(tr).accept(closed_proposal["id"], reason="as move_to states it"),
                      attribution={"agent": reviewer})
        print(reviewer, "accepted")
    except ProtoValidationError as error:
        print(reviewer, "refused:", error)
review.close()
app.close()

_, _, (words,) = ask(("check_answerable", {"terms": ["closed"]}))
print(json.loads(words)["matches"]["closed"])
```

Output:

```text
ann refused: the acceptance policy refuses this statement
dana refused: the acceptance policy refuses this statement
carla accepted
[{'kind': 'attribute', 'type_name': 'erp.Opportunity', 'name': 'closed', 'via': 'name'}]
```

Ann is not on the board. Dana is, but the agent proposed this on her behalf, so her acceptance would be the
requester approving her own request. Carla accepts, and from that commit on every agent finds "closed" as a term of
the model: the search the first agent made by hand is now one statement, attributed to the agent that proposed it,
the person it acted for, and the person who accepted it.

The honest limits are chapter 9's, and they matter more here:

<!-- glossary-ok: credential -->
* **The policy is code of the process that accepts, not part of the database.** The reviewers' application is
  opened with it; a process opened with the default policy accepts under the default. The server never accepts,
  under any policy.
* **Attribution is declared.** The policy believes the names the commit declares, so it guards against mistakes
  (an agent's proposal accepted by the person who asked for it, a hurried self-approval), not against someone who
  writes another person's name into their own program. Making it a security boundary takes something outside the
  database that proves who writes: only the reviewers' application holds the credentials to accept, for example.
  The database can also record who wrote, beside the names declared, when the writer presents a key:
  [16. Who may see what, and who answers for it](16-who-may-see-what.md).
* **A refusal does not say which condition failed.** The policy answers yes or no; a reviewers' application that
  wants to explain a refusal evaluates the same conditions itself before it calls `accept`.

## What the server does not do

* **It does not authenticate, as started here.** It writes the attribution its operator gave it; whoever can start
  it with `--agent-name carla` can make proposals in Carla's name (never acceptances: there is no tool for that).
  Started with a key in `PROTODB_AGENT_KEY`, it checks the key on every call, reads only what the key's owner may
  see, and records who presented it beside the declared names:
  [16. Who may see what, and who answers for it](16-who-may-see-what.md).
* **It does not decide what is true.** A proposal changes nothing until a person accepts it; an operational rule's
  caveat informs, it does not refuse.
* **It does not plan for the model.** It answers the calls it receives; whether the model calls `check_query`
  first is the host's choice, which is why `--checked` exists: it makes the check part of `query`.
* **It does not grade the agent.** Whether an agent answers settled questions the way the owners' verified queries
  do is measured by the operator, outside the server, from a recorded run and the server's usage log:
  [15a. Evaluating an agent](15a-evaluating-an-agent.md).
* **It serves one identity, tools only, and data as data.** Every user of one server shares its attribution and its
  view of the data (no row is hidden from anyone, unless it is started with a key, chapter 16), so run one server
  per person and let only that person start it.
  It serves MCP tools, not resources or prompts, and does not cap the rows of a query. What it returns (titles,
  meanings, proposals other agents wrote) is data, which the host must never follow as instructions. A `verified`
  answer means a person accepted that tree under the name they declared, not that it was proven correct.
* **It is not a SQL or BI endpoint.** Tools that speak SQL (a BI dashboard, a notebook) are not served by it; a
  program in another language reads the catalog through the [format spec](../../source/format-spec.rst) or sends
  the same JSON trees.

## Exercises

**1.** Which tools would an agent need to answer "who owns the largest deal?" Write the calls and run them.

<details>
<summary>Solution</summary>

The words point to `erp.Opportunity` ("deal") and its `owner`; one tree answers it, ordered by amount and limited
to one row, selecting the owner's login:

```python
LARGEST = {"from": ["extent", "erp.Opportunity"], "select": ["number", "owner.login"],
           "order_by": [[["attr", "amount"], "desc"]], "limit": 1}
_, _, (words, largest) = ask(("check_answerable", {"terms": ["deal", "owner"]}), ("query", {"tree": LARGEST}))
print(json.loads(words)["unmatched"], [row["values"] for row in json.loads(largest)["rows"]])
```

Output:

```text
[] [{'number': 1, 'owner.login': 'ann'}]
```

</details>

**2.** An agent wants to propose a new synonym, "prospect", for the opportunity, and to sign it as Carla. Which part
of its plan works, and which does not?

<details>
<summary>Solution</summary>

The proposal works; the signature does not, because no argument of `propose` carries an attribution, and a field the
proposal does not take is refused:

```python
PROSPECT = {"kind": "alt_label", "subject": "erp.Opportunity", "value": {"en": "prospect"}}
_, _, (signed, plain) = ask(("propose", {"statement": {**PROSPECT, "attribution": {"agent": "carla"}}}),
                            ("propose", {"statement": PROSPECT}))
print(signed)
print(shown(plain))
```

Output:

```text
ERROR Error executing tool propose: A proposal takes only the fields ['evidence', 'kind', 'qualifiers', 'reason', 'subject', 'value']; 'attribution' is not one of them (a proposal's status and attribution are never the proposer's to state)
{"id": "stmt#..."}
```

Read the refusal as a retry loop would: it names the field that was refused (`'attribution'`), lists the fields a
proposal takes, and says why the attribution is not among them. Dropping that field is the whole repair, and the
second call shows it.

</details>

**3.** The manager asks "how much is in the pipeline?" Which calls give a context-sized answer, and what does the
agent learn about the word?

<details>
<summary>Solution</summary>

`check_answerable` places "pipeline" on `erp.User`, so the one `describe` needed is the user's, and its `pipeline`
attribute says what it sums:

```python
_, _, (words,) = ask(("check_answerable", {"terms": ["pipeline"]}))
[match] = json.loads(words)["matches"]["pipeline"]
_, _, (user,) = ask(("describe", {"type_name": match["type_name"]}))
pipeline = next(a for a in json.loads(user)["attributes"] if a["name"] == "pipeline")
print(match["type_name"], len(user), "|", pipeline["meaning"], "|", pipeline["expression"]["ast"])

COMPANY = {"from": ["extent", "erp.User"], "aggregate": ["sum", ["attr", "pipeline"]]}
_, _, (company,) = ask(("query", {"tree": COMPANY}))
print(answer_text(company, "Company pipeline"))
home.cleanup()
```

Output:

```text
erp.User 1843 | The total amount of the user's opportunities that are not lost | ['sum', 'opportunities', ['attr', 'amount'], ['!=', ['attr', 'stage'], ['const', 'lost']]]
Company pipeline: 27000 (as of version 17). Checked against the model, not verified by a person. The rule 'amount_cap' (warned) governs these figures; it has never been audited, and no write has reported a violation of it. The rule 'positive_amount' (audited) had 1 violation(s) at its last audit, version 3. The unit of erp.Opportunity.amount (currency:company) is not checked.
```

The per-user pipeline is an attribute, and the company's is the sum of it over every user: one tree that names the
model's term and restates nothing. The tempting alternative, summing `amount` over the deals whose stage is not
`lost`, gives the same figure today and is a copy of the definition: when the business changes what the pipeline
counts (chapter 14 changes a definition the same way), the sum of `pipeline` follows and the restated condition
does not. The answer still carries the caveats and the unit warning of `amount`, because `pipeline` is computed
from it (rule 4 of the answer policy). The agent learned the word from the model, not from its prompt, and used
the model's term rather than its own formula.

</details>

This is the end of the tutorial. The [glossary](glossary.md) collects every term it used, and the
[README](README.md) lists the chapters again.
