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
* where the boundary is, and why it holds: screening of personal data, no tool that accepts, and an attribution
  the agent cannot choose;
* how a verified query is reused, with the parameters a person declared for it;
* how `describe` fits in a context window, and how diagnostics and caveats feed a retry loop;
* one definition changed by a person, followed by the agent in another process.

The source-of-truth idea is the same as everywhere else, seen from the outside: the agent holds **no copy** of the
model. Its system prompt does not define "pipeline", "won" or "amount"; it asks the server, which reads the
catalog, every time.

The chapter needs the optional extra `agent` (`pip install proto_db[agent]`, the MCP SDK).

## The database the agent will serve

A database in a directory (the server opens it from there), with the ERP, its operational rules
(`erp_rules`, chapter 10), four deals, an audit of one rule, and two questions the sales manager verified, the
second with a parameter:

```python
import os
import tempfile
from decimal import Decimal

from proto_db import FileStorage, ObjectSpace
from proto_db.semantic import semantic

home = tempfile.TemporaryDirectory(prefix="agent-over-the-model-")
PATH = os.path.join(home.name, "space")

space = ObjectSpace(FileStorage(PATH))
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
space.close()
```

The space is closed before the server opens it. A file space is written by one process at a time unless a peer
cluster coordinates several (chapter 10 of the [complete tutorial](../10-cluster.md)); in this chapter the program
and the server take turns.

## Starting the server

An operator starts the server for one database, and decides, on the command line, three things the agent can never
change: which database it reads, which modules' code it may import (`--mapping`, the registry name to the import
path), and **in whose name it writes**:

```text
python -m proto_db.agent --path /srv/erp/space --database erp \
    --mapping erp_model=erp_model --mapping erp_rules=erp_rules \
    --checked --agent-name sales-assistant --on-behalf-of dana
```

`--checked` adds the `check_query` tool and makes `query` check a tree before running it. `--agent-name` and
`--on-behalf-of` are the [attribution](glossary.md#attribution) of every proposal this server writes: "the
sales assistant, acting for Dana". (In attribution, *agent* is the W3C PROV word for whoever acts: a person, a
program or an AI. Earlier chapters used it for Carla and Ann; here it names an AI.)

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
A proto_db database that describes itself.  Start with list_entities and describe to learn its entities, their attributes and roles, what each means and which module defined it.  check_answerable says whether the catalog names every term of a question; a term it does not match cannot be answered from this database (suggestions are only suggestions).  query runs a query tree on one version and answers its rows, explain(), the version read and the catalog terms used; personal and secret attributes are never returned; it refuses, rather than answering as empty, a comparison between values of different kinds and a root or a cell that does not exist in the version read.  Agents write only proposals: propose states a statement for a person to accept (an agent never accepts); verified_queries lists the questions a person verified, which query runs by reference.

list_entities    ['filter', 'limit', 'after'] | Where to start: the entity types of the database, with label and meaning, and per type the...
describe         ['type_name'] | The composed entity type_name: its attributes, roles, intents, constraints, the module tha...
verified_queries ['type_name'] | The questions a person verified about the entity type_name, each with its id, the question...
propose          ['statement'] | Propose a statement for a person to accept; you cannot accept one.  {"kind": definition | ...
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
* `describe` and `check_answerable` take names and words, never data.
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
{"answerable": false, "matches": {"deal": [{"kind": "entity", "type_name": "erp.Opportunity", "name": null, "via": "synonym"}], "won": [], "amount": [{"kind": "attribute", "type_name": "erp.Opportunity", "name": "amount", "via": "name"}, {"kind": "attribute", "type_name": "erp.Quote", "name": "amount", "via": "name"}]}, "unmatched": ["won"], "suggestions": {"won": []}}
4346 characters of describe; its stage and amount:
{"name": "stage", "kind": "field", "value_type": "str", "values": ["lead", "qualified", "proposal", "won", "lost"], "default": "lead", "label": {"und": "Stage"}, "provenance": ["erp_model"], "value_type_enforced": true}
{"name": "amount", "kind": "field", "value_type": "decimal", "required": true, "unit": "currency:company", "meaning": "The amount of the sale if it is won", "provenance": ["erp_model"], "value_type_enforced": true}
{"ok": true, "diagnostics": [{"code": "mixed_units", "severity": "warning", "path": "/aggregate/1", "element": "erp.Opportunity.amount", "catalog": {"meaning": "The amount of the sale if it is won", "unit": "currency:company"}, "repair": "unit not checked: erp.Opportunity.amount is in 'currency:company', and 'company' is not a path of erp.Opportunity, so the catalog does not say which unit each value is in: check that the values share one, or filter to one"}], "version": {"number": 6, "ref": "..."}}
{"rows": [{"sum": "11000"}], "explain": {"from": ["extent", "erp.Opportunity"], "plan": null, "indexed": [], "residual": [["==", ["attr", "stage"], ["const", "won"]]]}, "version": {"number": 6, "ref": "..."}, "query": {"from": ["extent", "erp.Opportunity"], "where": ["==", ["attr", "stage"], ["const", "won"]], "aggregate": ["sum", ["attr", "amount"]]}, "terms": [{"type_name": "erp.Opportunity", "name": "stage", "kind": "field", "certification": null, "sensitivity": "internal"}, {"type_name": "erp.Opportunity", "name": "amount", "kind": "field", "certification": null, "sensitivity": "internal"}], "caveats": [{"kind": "rule", "rule": "erp.Opportunity.amount_cap", "level": "warned", "report": null, "paths": ["/aggregate/1"]}, {"kind": "rule", "rule": "erp.Opportunity.positive_amount", "level": "audited", "report": {"rule": "erp.Opportunity.positive_amount", "kind": "audit", "version": 3, "checked": 4, "conforming": 3, "exempted": 0, "violators": ["erp.Opportunity#..."]}, "paths": ["/aggregate/1"]}], "diagnostics": [{"code": "mixed_units", "severity": "warning", "path": "/aggregate/1", "element": "erp.Opportunity.amount", "catalog": {"meaning": "The amount of the sale if it is won", "unit": "currency:company"}, "repair": "unit not checked: erp.Opportunity.amount is in 'currency:company', and 'company' is not a path of erp.Opportunity, so the catalog does not say which unit each value is in: check that the values share one, or filter to one"}]}
```

Read it as the model does:

1. `check_answerable` matched "deal" (a synonym of `erp.Opportunity`) and "amount" (a field of the opportunity, and
   one of the quote: the question is about deals, so the opportunity's). "won" is not a term of the model; it is a
   *value*: the next answer shows it among the values of `stage`. An unmatched word is not a failure, it is a
   question to settle before answering: here, settled by `describe`.
2. `describe` says what `amount` is (the amount of the sale *if it is won*, in the company's currency) and that
   `stage` takes five values, one of them `won`.
3. `check_query` found nothing wrong (`ok: true`) and states one thing it could **not** check: the unit. The model
   declares `amount` in `currency:company`, and `company` is not a path of an opportunity (chapter 1 explains the
   notation), so nothing in the catalog says which currency each amount is in, and a sum over two currencies would
   look the same as a sum over one. The warning says so instead of letting the figure pass as checked; `query`,
   with `--checked`, repeats it beside its rows.
4. `query` answered the sum, **as a string**, `"11000"` (a decimal is never sent as a float), with the version it
   read and the catalog terms it used, and two **caveats**: the amount is governed by two operational rules
   (chapter 10). The audit of `positive_amount` over version 3 found one deal that breaks it; `amount_cap` has never
   been audited.

So the honest answer to the manager is not "11000". It is the number *and* what the model knows about it. A host can
turn the caveats and the warnings into that sentence without a language model at all:

```python
def answer_text(answer):
    """What an agent says: the figure, the version it is true of, and every caveat in plain words."""
    payload = json.loads(answer)
    lines = [f"Won: {payload['rows'][0]['sum']} (as of version {payload['version']['number']})."]
    for caveat in payload.get("caveats", ()):
        report = caveat["report"]
        rule = caveat["rule"].rsplit(".", 1)[1]
        if report is None:
            lines.append(f"The rule '{rule}' ({caveat['level']}) governs these figures and has never been audited.")
        else:
            lines.append(f"The rule '{rule}' ({caveat['level']}) had {len(report['violators'])} violation(s) "
                         f"at its last audit, version {report['version']}.")
    for diagnostic in payload.get("diagnostics", ()):
        if diagnostic["repair"].startswith("unit not checked: "):
            lines.append(f"The unit of {diagnostic['element']} ({diagnostic['catalog']['unit']}) is not checked.")
    return " ".join(lines)

print(answer_text(won))
```

Output:

```text
Won: 11000 (as of version 6). The rule 'amount_cap' (warned) governs these figures and has never been audited. The rule 'positive_amount' (audited) had 1 violation(s) at its last audit, version 3. The unit of erp.Opportunity.amount (currency:company) is not checked.
```

A caveat is attached whenever an operational rule reads an attribute the answer depends on, directly or through
a computed attribute's expression (a sum of the users' `pipeline` carries the caveats of `amount`, chapter 10),
including a rule nobody has audited yet. That can look like noise; it is the model stating what it does not know. The way to quiet it is
not to drop the caveat but to give it a report: an operator who audits the rules on a schedule turns "never audited"
into "no violations at version N".

### A question with a word the model does not have

The manager asks next for the deals *"closed"* last quarter. A model that guesses writes `stage == "closed"`:

```python
CLOSED = {"from": ["extent", "erp.Opportunity"], "where": ["==", ["attr", "stage"], ["const", "closed"]],
          "aggregate": ["count"]}
_, _, (diagnosed, refused) = ask(("check_query", {"tree": CLOSED}), ("query", {"tree": CLOSED}))
print(shown(diagnosed))
print(shown(refused) == shown(diagnosed))
```

Output:

```text
{"ok": false, "diagnostics": [{"code": "undeclared_value", "severity": "error", "path": "/where", "element": "erp.Opportunity.stage", "catalog": {"values": ["lead", "qualified", "proposal", "won", "lost"]}, "repair": "erp.Opportunity.stage takes only 'lead', 'qualified', 'proposal', 'won', 'lost'; 'closed' is not one of them"}], "version": {"number": 6, "ref": "..."}}
True
```

The tree is well-formed, and without the check it would have answered `0`: no stored deal has that stage. The
check answers instead with a diagnostic, an `error`, and a **repair** naming the values the model declares; with
`--checked`, `query` itself answers the same diagnostics in place of rows. The repair is text written for the model
to read: put back in its context, it is what the next attempt is written from.

### A retry loop

That is the whole loop an agent needs, and a host can enforce it rather than hope for it: check, repair from the
diagnostics, check again, run, and answer with the caveats. Below, the model's part, rewriting the tree from the
repair, is scripted (a real host would send the diagnostic to the model and receive a new tree); everything else
is the server's:

```python
def scripted_model(tree, diagnostics):
    """Stands in for the language model: 'closed' means won or lost, the values the repair offers."""
    assert diagnostics[0]["code"] == "undeclared_value"
    return {**tree, "where": ["in", ["attr", "stage"], ["const", ["won", "lost"]]]}

def answer_with_retries(tree, attempts=3):
    for attempt in range(1, attempts + 1):
        _, _, (checked,) = ask(("check_query", {"tree": tree}))
        diagnostics = json.loads(checked)["diagnostics"]
        errors = [d for d in diagnostics if d["severity"] == "error"]
        print(f"attempt {attempt}: {[d['code'] for d in errors] or 'ok'}")
        if not errors:
            _, _, (answer,) = ask(("query", {"tree": tree}))
            return json.loads(answer)
        tree = scripted_model(tree, errors)
    raise RuntimeError("no answerable tree after the attempts allowed: say so to the user, do not guess")

closed = answer_with_retries(CLOSED)
print(closed["rows"], closed["query"]["where"])
```

Output:

```text
attempt 1: ['undeclared_value']
attempt 2: ok
[{'count': 2}] ['in', ['attr', 'stage'], ['const', ['won', 'lost']]]
```

Two rules make the loop safe. It is bounded, and when it runs out the agent says that it could not answer, never a
number it could not check. And a warning (`severity` `warning`, such as a caveat on a term) does not stop the
loop: the answer is meaningful and qualified, and the qualification travels with it.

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
print(statement["status"], next(e.attribution for e in db.history() if e.version == statement["transaction"]))
tr.abort()
```

Output:

```text
ERROR Error executing tool propose: A proposal is a map with a kind, a subject and a value, and optionally ['evidence', 'qualifiers', 'reason']; it states no status
proposed {'agent': 'sales-assistant', 'on_behalf_of': 'dana', 'activity': 'propose'}
```

Together: the agent reads only what the model lets agents read, it writes only proposals, and every proposal says
which program wrote it and for whom. A person then accepts or rejects it under the acceptance policy of chapter 9,
which by default refuses an acceptance made *on behalf of* someone, so a program that impersonated the server's
attribution still could not accept as a person. The honest limit is chapter 0's: the attribution is the
operator's declaration, not a proof, and the server is as trustworthy as whoever configured it.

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

This is chapter 14's experiment with a consumer outside the process: the server, a separate program that imported
no business definition, follows the change because it reads the catalog. An agent whose system prompt had
*copied* the meaning of `amount` would still be saying the old one.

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
```

Output:

```text
How much has each owner won? {}
How much has one owner won? {'login': 'str'}
[{'group': ['ann'], 'sum': '3000'}, {'group': ['bob'], 'sum': '8000'}]
[{'sum': '3000'}]
ERROR Error executing tool query: The verified query stmt#... needs the parameters ['login']; it declares {'login': 'str'}
ERROR Error executing tool query: The parameter 'login' takes a value of the kind 'str'; the value given is not one
```

The second question declares one parameter, `login`, of the kind `str`, and its tree reads it as
`["param", "login"]`. A reference binds every declared parameter and no other; a value is judged by its declared
kind exactly as a write of that kind is (an `int` is accepted where a `decimal` is declared), and a refusal names
the parameter and the kind, never the value. The bound tree is then screened like any tree the agent writes, so a
parameter is no way around the withholding. The parameters are part of what the person verified: the tree stays
exactly the one checked, only values of the declared kinds fill it, so one verified question serves every owner
and the agent has no reason to compose its own. A question no verified query covers is answered with the
agent's own tree, which `check_query` checks but nobody verified, and the agent says so.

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
erp.Group          578
erp.Membership     837
erp.Opportunity   4430
erp.Person         937
erp.Quote          927
erp.User          1268
all: 8977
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

## What the server does not do

* **It does not authenticate.** It writes the attribution its operator gave it; whoever can start it with
  `--agent-name carla` can make proposals in Carla's name (never acceptances: there is no tool for that).
* **It does not decide what is true.** A proposal changes nothing until a person accepts it; an operational rule's
  caveat informs, it does not refuse.
* **It does not plan for the model.** It answers the calls it receives; whether the model calls `check_query`
  first is the host's choice, which is why `--checked` exists: it makes the check part of `query`.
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
ERROR Error executing tool propose: A proposal is a map with a kind, a subject and a value, and optionally ['evidence', 'qualifiers', 'reason']; it states no status
{"id": "stmt#..."}
```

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
home.cleanup()
```

Output:

```text
erp.User 1268 | The total amount of the user's opportunities that are not lost | ['sum', 'opportunities', ['attr', 'amount'], ['!=', ['attr', 'stage'], ['const', 'lost']]]
```

The per-user pipeline is an attribute; the company's is the same condition over every deal, one tree over the extent
(chapter 8). The agent learned the condition from the model, not from its prompt.

</details>

This is the end of the tutorial. The [glossary](glossary.md) collects every term it used, and the
[README](README.md) lists the chapters again.
