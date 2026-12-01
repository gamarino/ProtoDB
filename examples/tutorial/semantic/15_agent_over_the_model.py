#!/usr/bin/env python3
"""15. An agent over the model

Generated from docs/tutorial/semantic-model/15-agent-over-the-model.md by ``python tests/docs/test_markdown_tutorials.py --write-scripts``:
the code below is the chapter's code blocks, verbatim and in order. After the blocks of each output the chapter
shows, ``_expect`` compares what they printed with it, so the script checks every figure the chapter shows,
exits with status 1 on the first difference, and prints "15_agent_over_the_model: OK" at the end. Edit the chapter, not this file.

Run it from anywhere: python examples/tutorial/semantic/15_agent_over_the_model.py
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


# -- 15-agent-over-the-model.md, line 34 ----------------------------------------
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

# -- 15-agent-over-the-model.md, line 105 ----------------------------------------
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

# -- 15-agent-over-the-model.md, line 150 ----------------------------------------
started, tools, _ = ask()
print(started.serverInfo.name)
print(started.instructions)
print()
for tool in tools:
    print(f"{tool.name:16} {list(tool.inputSchema['properties'])} | {tool.description[:90]}...")
_expect("""
proto_db
A proto_db database that describes itself.  Start with list_entities and describe to learn its entities, their attributes and roles, what each means and which module defined it.  check_answerable says whether the catalog names every term of a question; a term it does not match cannot be answered from this database (suggestions are only suggestions).  query runs a query tree on one version and answers its rows, explain(), the version read and the catalog terms used; personal and secret attributes are never returned; it refuses, rather than answering as empty, a comparison between values of different kinds and a root or a cell that does not exist in the version read.  Agents write only proposals: propose states a statement for a person to accept (an agent never accepts); verified_queries lists the questions a person verified, which query runs by reference.

list_entities    ['filter', 'limit', 'after'] | Where to start: the entity types of the database, with label and meaning, and per type the...
describe         ['type_name'] | The composed entity type_name: its attributes, roles, intents, constraints, the module tha...
verified_queries ['type_name'] | The questions a person verified about the entity type_name, each with its id, the question...
propose          ['statement'] | Propose a statement for a person to accept; you cannot accept one.  {"kind": definition | ...
check_answerable ['terms'] | Whether the catalog names every term of a question: per term its exact matches (case-folde...
query            ['tree'] | Run a query tree: {"from": ["via", ["cell", <cell name>], <role>, ...] or ["root", <name>]...
check_query      ['tree'] | Check a query tree against the catalog without running it: {"ok": bool, "diagnostics": [.....
""")

# -- 15-agent-over-the-model.md, line 191 ----------------------------------------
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
_expect("""
{"answerable": false, "matches": {"deal": [{"kind": "entity", "type_name": "erp.Opportunity", "name": null, "via": "synonym"}], "won": [], "amount": [{"kind": "attribute", "type_name": "erp.Opportunity", "name": "amount", "via": "name"}, {"kind": "attribute", "type_name": "erp.Quote", "name": "amount", "via": "name"}]}, "unmatched": ["won"], "suggestions": {"won": []}}
4346 characters of describe; its stage and amount:
{"name": "stage", "kind": "field", "value_type": "str", "values": ["lead", "qualified", "proposal", "won", "lost"], "default": "lead", "label": {"und": "Stage"}, "provenance": ["erp_model"], "value_type_enforced": true}
{"name": "amount", "kind": "field", "value_type": "decimal", "required": true, "unit": "currency:company", "meaning": "The amount of the sale if it is won", "provenance": ["erp_model"], "value_type_enforced": true}
{"ok": true, "diagnostics": [{"code": "mixed_units", "severity": "warning", "path": "/aggregate/1", "element": "erp.Opportunity.amount", "catalog": {"meaning": "The amount of the sale if it is won", "unit": "currency:company"}, "repair": "unit not checked: erp.Opportunity.amount is in 'currency:company', and 'company' is not a path of erp.Opportunity, so the catalog does not say which unit each value is in: check that the values share one, or filter to one"}], "version": {"number": 6, "ref": "..."}}
{"rows": [{"sum": "11000"}], "explain": {"from": ["extent", "erp.Opportunity"], "plan": null, "indexed": [], "residual": [["==", ["attr", "stage"], ["const", "won"]]]}, "version": {"number": 6, "ref": "..."}, "query": {"from": ["extent", "erp.Opportunity"], "where": ["==", ["attr", "stage"], ["const", "won"]], "aggregate": ["sum", ["attr", "amount"]]}, "terms": [{"type_name": "erp.Opportunity", "name": "stage", "kind": "field", "certification": null, "sensitivity": "internal"}, {"type_name": "erp.Opportunity", "name": "amount", "kind": "field", "certification": null, "sensitivity": "internal"}], "caveats": [{"kind": "rule", "rule": "erp.Opportunity.amount_cap", "level": "warned", "report": null, "paths": ["/aggregate/1"]}, {"kind": "rule", "rule": "erp.Opportunity.positive_amount", "level": "audited", "report": {"rule": "erp.Opportunity.positive_amount", "kind": "audit", "version": 3, "checked": 4, "conforming": 3, "exempted": 0, "violators": ["erp.Opportunity#..."]}, "paths": ["/aggregate/1"]}], "diagnostics": [{"code": "mixed_units", "severity": "warning", "path": "/aggregate/1", "element": "erp.Opportunity.amount", "catalog": {"meaning": "The amount of the sale if it is won", "unit": "currency:company"}, "repair": "unit not checked: erp.Opportunity.amount is in 'currency:company', and 'company' is not a path of erp.Opportunity, so the catalog does not say which unit each value is in: check that the values share one, or filter to one"}]}
""")

# -- 15-agent-over-the-model.md, line 240 ----------------------------------------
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
_expect("""
Won: 11000 (as of version 6). The rule 'amount_cap' (warned) governs these figures and has never been audited. The rule 'positive_amount' (audited) had 1 violation(s) at its last audit, version 3. The unit of erp.Opportunity.amount (currency:company) is not checked.
""")

# -- 15-agent-over-the-model.md, line 276 ----------------------------------------
CLOSED = {"from": ["extent", "erp.Opportunity"], "where": ["==", ["attr", "stage"], ["const", "closed"]],
          "aggregate": ["count"]}
_, _, (diagnosed, refused) = ask(("check_query", {"tree": CLOSED}), ("query", {"tree": CLOSED}))
print(shown(diagnosed))
print(shown(refused) == shown(diagnosed))
_expect("""
{"ok": false, "diagnostics": [{"code": "undeclared_value", "severity": "error", "path": "/where", "element": "erp.Opportunity.stage", "catalog": {"values": ["lead", "qualified", "proposal", "won", "lost"]}, "repair": "erp.Opportunity.stage takes only 'lead', 'qualified', 'proposal', 'won', 'lost'; 'closed' is not one of them"}], "version": {"number": 6, "ref": "..."}}
True
""")

# -- 15-agent-over-the-model.md, line 303 ----------------------------------------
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
_expect("""
attempt 1: ['undeclared_value']
attempt 2: ok
[{'count': 2}] ['in', ['attr', 'stage'], ['const', ['won', 'lost']]]
""")

# -- 15-agent-over-the-model.md, line 345 ----------------------------------------
_, _, (users, by_name) = ask(
    ("query", {"tree": {"from": ["extent", "erp.User"], "select": ["login", "name"],
                        "order_by": [[["attr", "login"], "asc"]]}}),
    ("query", {"tree": {"from": ["extent", "erp.User"], "where": ["==", ["attr", "name"], ["const", "Ann Lee"]],
                        "aggregate": ["count"]}}))
print([row["values"] for row in json.loads(users)["rows"]])
print([term for term in json.loads(users)["terms"] if term["name"] == "name"])
print(by_name)
_expect("""
[{'login': 'ann'}, {'login': 'bob'}]
[{'type_name': 'erp.User', 'name': 'name', 'kind': 'field', 'certification': None, 'sensitivity': 'personal', 'withheld': True, 'withheld_because': {'reads': {'type_name': 'erp.User', 'name': 'name', 'sensitivity': 'personal'}}}]
ERROR Error executing tool query: The query's 'where' reads the attribute 'name' of erp.User, which is personal: personal and secret attributes are kept from agents
""")

# -- 15-agent-over-the-model.md, line 367 ----------------------------------------
SHARPER = {"kind": "definition", "subject": "erp.Opportunity.amount",
           "value": {"en": "The amount of the sale if it is won, taxes excluded, in the company's currency"},
           "reason": "the finance glossary says amounts exclude taxes", "evidence": ["finance:glossary/amount"]}
_, _, (proposed, accepted) = ask(("propose", {"statement": SHARPER}), ("accept", {"id": "any"}))
print(shown(proposed))
print(accepted)
_expect("""
{"id": "stmt#..."}
ERROR Unknown tool: accept
""")

# -- 15-agent-over-the-model.md, line 387 ----------------------------------------
_, _, (forged,) = ask(("propose", {"statement": {**SHARPER, "status": "accepted"}}))
print(forged)

space = ObjectSpace(FileStorage(PATH))
db = space.open_database("erp")
tr = db.new_transaction()
[statement] = semantic(tr).statements(subject="erp.Opportunity.amount", status="proposed")
print(statement["status"], next(e.attribution for e in db.history() if e.version == statement["transaction"]))
tr.abort()
_expect("""
ERROR Error executing tool propose: A proposal is a map with a kind, a subject and a value, and optionally ['evidence', 'qualifiers', 'reason']; it states no status
proposed {'agent': 'sales-assistant', 'on_behalf_of': 'dana', 'activity': 'propose'}
""")

# -- 15-agent-over-the-model.md, line 417 ----------------------------------------
db.run(lambda tr: semantic(tr).accept(statement["id"], reason="agreed with finance"), attribution={"agent": "carla"})
space.close()

_, _, (described,) = ask(("describe", {"type_name": "erp.Opportunity"}))
print(next(a["meaning"] for a in json.loads(described)["attributes"] if a["name"] == "amount"))
_expect("""
The amount of the sale if it is won, taxes excluded, in the company's currency
""")

# -- 15-agent-over-the-model.md, line 441 ----------------------------------------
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
_expect("""
How much has each owner won? {}
How much has one owner won? {'login': 'str'}
[{'group': ['ann'], 'sum': '3000'}, {'group': ['bob'], 'sum': '8000'}]
[{'sum': '3000'}]
ERROR Error executing tool query: The verified query stmt#... needs the parameters ['login']; it declares {'login': 'str'}
ERROR Error executing tool query: The parameter 'login' takes a value of the kind 'str'; the value given is not one
""")

# -- 15-agent-over-the-model.md, line 484 ----------------------------------------
names = [entity["type_name"] for entity in json.loads(ask(("list_entities", {}))[2][0])["entities"]]
_, _, described = ask(*[("describe", {"type_name": name}) for name in names])
for name, text in zip(names, described):
    print(f"{name:16} {len(text):5}")
print("all:", sum(len(text) for text in described))
_expect("""
erp.Group          578
erp.Membership     837
erp.Opportunity   4430
erp.Person         937
erp.Quote          927
erp.User          1268
all: 8977
""")

# -- 15-agent-over-the-model.md, line 521 ----------------------------------------
SYSTEM_PROMPT = "Definitions: amount is the amount of the sale if it is won."      # pasted in, once

_, _, (described,) = ask(("describe", {"type_name": "erp.Opportunity"}))
model_says = next(a["meaning"] for a in json.loads(described)["attributes"] if a["name"] == "amount")
print("the prompt is current:", model_says in SYSTEM_PROMPT)
print("the model says:       ", model_says)
_expect("""
the prompt is current: False
the model says:        The amount of the sale if it is won, taxes excluded, in the company's currency
""")

# -- 15-agent-over-the-model.md, line 559 ----------------------------------------
LARGEST = {"from": ["extent", "erp.Opportunity"], "select": ["number", "owner.login"],
           "order_by": [[["attr", "amount"], "desc"]], "limit": 1}
_, _, (words, largest) = ask(("check_answerable", {"terms": ["deal", "owner"]}), ("query", {"tree": LARGEST}))
print(json.loads(words)["unmatched"], [row["values"] for row in json.loads(largest)["rows"]])
_expect("""
[] [{'number': 1, 'owner.login': 'ann'}]
""")

# -- 15-agent-over-the-model.md, line 583 ----------------------------------------
PROSPECT = {"kind": "alt_label", "subject": "erp.Opportunity", "value": {"en": "prospect"}}
_, _, (signed, plain) = ask(("propose", {"statement": {**PROSPECT, "attribution": {"agent": "carla"}}}),
                            ("propose", {"statement": PROSPECT}))
print(signed)
print(shown(plain))
_expect("""
ERROR Error executing tool propose: A proposal is a map with a kind, a subject and a value, and optionally ['evidence', 'qualifiers', 'reason']; it states no status
{"id": "stmt#..."}
""")

# -- 15-agent-over-the-model.md, line 609 ----------------------------------------
_, _, (words,) = ask(("check_answerable", {"terms": ["pipeline"]}))
[match] = json.loads(words)["matches"]["pipeline"]
_, _, (user,) = ask(("describe", {"type_name": match["type_name"]}))
pipeline = next(a for a in json.loads(user)["attributes"] if a["name"] == "pipeline")
print(match["type_name"], len(user), "|", pipeline["meaning"], "|", pipeline["expression"]["ast"])
home.cleanup()
_expect("""
erp.User 1268 | The total amount of the user's opportunities that are not lost | ['sum', 'opportunities', ['attr', 'amount'], ['!=', ['attr', 'stage'], ['const', 'lost']]]
""")

print("15_agent_over_the_model: OK")
