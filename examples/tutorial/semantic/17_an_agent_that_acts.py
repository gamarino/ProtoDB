#!/usr/bin/env python3
"""17. An agent that acts

Generated from docs/tutorial/semantic-model/17-an-agent-that-acts.md by ``python tests/docs/test_markdown_tutorials.py --write-scripts``:
the code below is the chapter's code blocks, verbatim and in order. After the blocks of each output the chapter
shows, ``_expect`` compares what they printed with it, so the script checks every figure the chapter shows,
exits with status 1 on the first difference, and prints "17_an_agent_that_acts: OK" at the end. Edit the chapter, not this file.

Run it from anywhere: python examples/tutorial/semantic/17_an_agent_that_acts.py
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


# -- 17-an-agent-that-acts.md, line 34 ----------------------------------------
from decimal import Decimal

from proto_db import MemoryStorage, ObjectSpace
from proto_db.semantic import semantic

space = ObjectSpace(MemoryStorage())
db = space.new_database("erp")
for name in ("erp_model", "erp_rules"):
    db.run(lambda tr, name=name: tr.install_module(name))

def load(tr):
    s = semantic(tr)
    ann = s.create("erp.User", login="ann", name="Ann Lee")
    pat = s.create("erp.Person", name="Pat Doe", company="Globex")
    deals = [s.create("erp.Opportunity", number=n, title=f"deal {n}", amount=Decimal(amount), owner=ann, contact=pat)
             for n, amount in ((1, "12000"), (2, "3000"), (3, "8000"))]
    return {"ann": ann, "pat": pat, "deals": deals}

erp = db.run(load, attribution={"agent": "loader"})
print(db.history()[0].version)
_expect("""
3
""")

# -- 17-an-agent-that-acts.md, line 66 ----------------------------------------
tr = db.new_transaction()
s = semantic(tr)
s.update(erp["deals"][0], amount=Decimal("60000"))
print(s.get(erp["deals"][0]).amount, s.commit_report())
tr.abort()
_expect("""
60000 []
""")

# -- 17-an-agent-that-acts.md, line 125 ----------------------------------------
answer = db.dry_run(lambda tr: semantic(tr).update(erp["deals"][0], amount=Decimal("60000")),
                    attribution={"agent": "ann-assistant"})
print(answer.commits, answer.version, db.history()[0].version)
for report in answer.reports:
    print(report["rule"], report["version"], report["checked"], report["violators"] == [erp["deals"][0].name])
_expect("""
True 3 3
erp.Opportunity.amount_cap 4 1 True
""")

# -- 17-an-agent-that-acts.md, line 143 ----------------------------------------
db.run(lambda tr: semantic(tr).update(erp["deals"][0], amount=Decimal("60000")),
       attribution={"agent": "ann-assistant"})
tr = db.new_transaction()
print([(report["rule"], report["version"]) for report in semantic(tr).commit_report()])
tr.abort()
_expect("""
[('erp.Opportunity.amount_cap', 4)]
""")

# -- 17-an-agent-that-acts.md, line 160 ----------------------------------------
def lower(tr):
    s = semantic(tr)
    s.update(erp["deals"][0], amount=Decimal("100"))
    return s.get(erp["ann"]).pipeline

print(db.dry_run(lower).result)
tr = db.new_transaction()
print(semantic(tr).get(erp["ann"]).pipeline)
tr.abort()
_expect("""
11100
71000
""")

# -- 17-an-agent-that-acts.md, line 184 ----------------------------------------
def ownerless(tr):
    semantic(tr).create("erp.Opportunity", number=9, title="walk-in", amount=Decimal("900"), contact=erp["pat"])

answer = db.dry_run(ownerless)
print(answer.refused, answer.refusal["code"], answer.refusal["field"], answer.refusal["retry"])
print(answer.refusal["hint"])
_expect("""
True rule.cardinality owner after_change
Give the role (in 'field') the number of targets its cardinality states; describe states it.
""")

# -- 17-an-agent-that-acts.md, line 203 ----------------------------------------
db.run(lambda tr: semantic(tr).update(erp["deals"][2], amount=Decimal("0")), attribution={"agent": "loader"})

def promote(tr):
    return semantic(tr).promote("erp.Opportunity.positive_amount", reason="every deal has an amount")

answer = db.dry_run(promote, attribution={"agent": "carla"})
print(answer.refused, answer.refusal["code"])
print(answer.refusal["message"].split(";")[0])
_expect("""
True rule.promotion_refused
The rule 'erp.Opportunity.positive_amount' cannot be promoted: at version 5, 1 violator(s) and 0 exception(s) in force
""")

# -- 17-an-agent-that-acts.md, line 223 ----------------------------------------
db.run(lambda tr: semantic(tr).update(erp["deals"][2], amount=Decimal("8000")), attribution={"agent": "loader"})
answer = db.dry_run(promote, attribution={"agent": "carla"})
audit = answer.audits["erp.Opportunity.positive_amount"]
print(answer.commits, audit["kind"], audit["checked"], audit["conforming"], audit["version"] == answer.version)
_expect("""
True audit 3 3 True
""")

# -- 17-an-agent-that-acts.md, line 238 ----------------------------------------
tr = db.new_transaction()
rule = next(c for c in semantic(tr).describe("erp.Opportunity")["constraints"] if c["name"] == "positive_amount")
print(rule["level"], db.history()[0].version == answer.version)
tr.abort()
_expect("""
audited True
""")

# -- 17-an-agent-that-acts.md, line 257 ----------------------------------------
from proto_db.agent import operations

agent = {"agent": "ann-assistant", "on_behalf_of": "ann", "activity": "propose"}
definition = {"kind": "definition", "subject": "erp.Opportunity", "value": {"en": "A possible sale"}}
answer = operations.propose(db, definition, attribution=agent, dry_run=True)
print(answer["dry_run"], answer["version"]["number"] == db.history()[0].version, answer["refusal"])

wrong = {"kind": "definition", "subject": "erp.Deal", "value": {"en": "A possible sale"}}
refusal = operations.propose(db, wrong, attribution=agent, dry_run=True)["refusal"]
print(refusal["code"], refusal["retry"])
_expect("""
True True None
proposal.invalid after_change
""")

# -- 17-an-agent-that-acts.md, line 285 ----------------------------------------
answer = db.dry_run(promote, attribution={"agent": "carla"})
db.run(lambda tr: semantic(tr).update(erp["deals"][1], amount=Decimal("0")), attribution={"agent": "loader"})
try:
    db.run(promote, attribution={"agent": "carla"})
except Exception as error:
    print(answer.commits, "at version", answer.version, "then refused at version", db.history()[0].version)
_expect("""
True at version 6 then refused at version 7
""")

# -- 17-an-agent-that-acts.md, line 303 ----------------------------------------
def commits_itself(tr):
    semantic(tr).update(erp["deals"][0], title="renamed")
    tr.commit()

print(db.dry_run(commits_itself).refusal["message"].split(":")[0])
print(db.dry_run(lambda tr: semantic(tr).get(erp["deals"][0]).title).commits)
_expect("""
A dry run's transaction is never committed
False
""")

# -- 17-an-agent-that-acts.md, line 327 ----------------------------------------
from proto_db.semantic import scopes

db.run(lambda tr: tr.install_module("erp_actions"))

def people(tr):
    s = semantic(tr)
    bob = s.create("erp.User", login="bob", name="Bob Ruiz")
    bobs_deal = s.create("erp.Opportunity", number=4, title="deal 4", amount=Decimal("5000"), owner=bob,
                         contact=erp["pat"])
    sales = scopes.create_role(s, "sales", ["erp.Opportunity", "erp.User", "erp.Person"],
                               intents=["erp.Opportunity.reassess", "erp.Opportunity.win",
                                        "erp.Opportunity.move_to"])
    ann = scopes.create_principal(s, "ann", kind="person", roles=[sales], bindings={"owner": [erp["ann"]]})
    assistant = scopes.create_principal(s, "ann-assistant", kind="agent", roles=[sales],
                                        bindings={"owner": [erp["ann"]]}, answerable=ann)
    return {"bob": bob, "bobs_deal": bobs_deal, "sales": sales, "ann_principal": ann, "assistant": assistant}

erp.update(db.run(people, attribution={"agent": "loader"}))
deal = erp["deals"][2]

tr = db.new_transaction()
try:
    semantic(tr, principal=erp["assistant"]).update(deal, probability=Decimal("0.6"))
except Exception as error:
    print(type(error).__name__, operations.refusal(error)["code"])
tr.abort()
_expect("""
ProtoValidationError scope.read_only
""")

# -- 17-an-agent-that-acts.md, line 410 ----------------------------------------
listed = operations.intents(db, deal.name, principal=erp["assistant"])
for entry in listed["intents"]:
    refusal = entry["refusal"]
    print(entry["name"], entry["agent"], entry["applicable"], refusal and refusal["code"])
_expect("""
move_to never False intent.reserved_to_people
reassess allowed True None
win propose False rule.requires
""")

# -- 17-an-agent-that-acts.md, line 429 ----------------------------------------
answer = operations.apply_intent(db, deal.name, "reassess", {"probability": Decimal("0.6")},
                                 principal=erp["assistant"], attribution={"agent": "ann-assistant"})
print(answer["applied"], answer["intent"], answer["version"]["number"] == db.history()[0].version)
entry = db.history()[0]
print(entry.authenticated["principal"] == erp["assistant"].name,
      entry.authenticated["answerable"] == erp["ann_principal"].name)
tr = db.new_transaction()
print(semantic(tr).get(deal).probability)
tr.abort()
_expect("""
True erp.Opportunity.reassess True
True True
0.6
""")

# -- 17-an-agent-that-acts.md, line 457 ----------------------------------------
db.run(lambda tr: semantic(tr, principal=erp["ann_principal"]).invoke(deal, "move_to", stage="proposal"))
answer = operations.apply_intent(db, deal.name, "win", principal=erp["assistant"],
                                 attribution={"agent": "ann-assistant"})
print(answer["applied"], answer["requested"])
request = answer["request"]["cell"]
mine = operations.intent_requests(db, principal=erp["assistant"])["requests"]
print([(item["intent"], item["status"]) for item in mine])
tr = db.new_transaction()
print(semantic(tr).get(deal).stage)
tr.abort()
_expect("""
False True
[('erp.Opportunity.win', 'open')]
proposal
""")

# -- 17-an-agent-that-acts.md, line 484 ----------------------------------------
from proto_db.semantic import intents

tr = db.new_transaction()
print([(item["intent"], item["principal"] == erp["assistant"]) for item in intents.requests(tr, status="open")])
tr.abort()

won = db.run(lambda tr: intents.accept_request(tr, request, principal=erp["ann_principal"],
                                               reason="signed today").stage)
print(won, db.history()[0].authenticated["principal"] == erp["ann_principal"].name)
decided = operations.intent_requests(db, principal=erp["assistant"])["requests"][0]
print(decided["status"], decided["decided"]["reason"])
_expect("""
[('erp.Opportunity.win', True)]
won True
accepted signed today
""")

# -- 17-an-agent-that-acts.md, line 509 ----------------------------------------
try:
    db.run(lambda tr: intents.refuse_request(tr, request, principal=erp["ann_principal"], reason="changed my mind"))
except Exception as error:
    print(operations.refusal(error)["code"])
_expect("""
intent.request_closed
""")

# -- 17-an-agent-that-acts.md, line 529 ----------------------------------------
second = erp["deals"][1]
before = db.history()[0].version
first = operations.apply_intent(db, second.name, "reassess", {"probability": Decimal("0.3")},
                                principal=erp["assistant"], idempotency_key="ann-assistant/0042")
again = operations.apply_intent(db, second.name, "reassess", {"probability": Decimal("0.3")},
                                principal=erp["assistant"], idempotency_key="ann-assistant/0042")
print(first["replayed"], again["replayed"], again["version"] == first["version"],
      db.history()[0].version - before)
_expect("""
False True True 1
""")

# -- 17-an-agent-that-acts.md, line 549 ----------------------------------------
try:
    operations.apply_intent(db, second.name, "reassess", {"probability": Decimal("0.9")},
                            principal=erp["assistant"], idempotency_key="ann-assistant/0042")
except Exception as error:
    print(operations.refusal(error, db=db, principal=erp["assistant"])["code"])
dry = operations.apply_intent(db, second.name, "reassess", {"probability": Decimal("0.9")},
                              principal=erp["assistant"], idempotency_key="ann-assistant/0043", dry_run=True)
print(dry["dry_run"], dry["applied"], dry["refusal"])
tr = db.new_transaction()
print(intents.read_key(tr, erp["assistant"].name, "ann-assistant/0043"))
tr.abort()
_expect("""
intent.idempotency_mismatch
True True None
None
""")

# -- 17-an-agent-that-acts.md, line 580 ----------------------------------------
missing = "erp.Opportunity#" + "0" * 32
for target in (erp["bobs_deal"].name, missing):
    try:
        operations.apply_intent(db, target, "reassess", {"probability": Decimal("0.5")}, principal=erp["assistant"])
    except Exception as error:
        shape = operations.refusal(error, db=db, principal=erp["assistant"])
        print(shape["code"], shape["message"].replace(target, "<deal>"))
_expect("""
intent.unavailable No intent 'reassess' is open to this caller on the entity '<deal>': the entity does not exist, this caller does not read it, or its roles do not open the intent
intent.unavailable No intent 'reassess' is open to this caller on the entity '<deal>': the entity does not exist, this caller does not read it, or its roles do not open the intent
""")

# -- 17-an-agent-that-acts.md, line 602 ----------------------------------------
try:
    operations.apply_intent(db, second.name, "reassess", {"probability": Decimal("1.5")}, principal=erp["assistant"])
except Exception as error:
    shape = operations.refusal(error, db=db, principal=erp["assistant"])
    print(shape["code"], "|", shape["message"])
_expect("""
rule.invariant | The intent 'reassess' was refused while it ran; what it read is not shown to this caller
""")

# -- 17-an-agent-that-acts.md, line 622 ----------------------------------------
db.run(lambda tr: tr.install_module("erp_rights"))

def bobs_side(tr):
    s = semantic(tr)
    s.update(erp["bobs_deal"], probability=Decimal("0.9"))
    s.update(erp["sales"], intents=[*s.get(erp["sales"]).intents, "erp.Opportunity.match_contact",
                                    "erp.Opportunity.check_contested"])

db.run(bobs_side, attribution={"agent": "loader"})

# -- 17-an-agent-that-acts.md, line 663 ----------------------------------------
first = erp["deals"][0]
print(db.dry_run(lambda tr: semantic(tr).invoke(first, "match_contact").probability).result)
operations.apply_intent(db, first.name, "match_contact", principal=erp["assistant"],
                        attribution={"agent": "ann-assistant"})
tr = db.new_transaction()
print(semantic(tr).get(first).probability)
tr.abort()
_expect("""
0.9
0.3
""")

# -- 17-an-agent-that-acts.md, line 688 ----------------------------------------
for entry in operations.intents(db, first.name, principal=erp["assistant"])["intents"]:
    print(entry["name"], entry["agent"], entry["runs_as"])
_expect("""
move_to never caller
reassess allowed caller
win propose caller
match_contact allowed caller
check_contested allowed definer
""")

# -- 17-an-agent-that-acts.md, line 716 ----------------------------------------
operations.apply_intent(db, first.name, "check_contested", principal=erp["assistant"],
                        attribution={"agent": "ann-assistant"})
tr = db.new_transaction()
print(semantic(tr, principal=erp["assistant"]).get(first).contested)
tr.abort()
print(operations.whoami(db, principal=erp["assistant"])["roles"][0]["runs_as"]["erp.Opportunity.check_contested"])
_expect("""
True
definer
""")

# -- 17-an-agent-that-acts.md, line 802 ----------------------------------------
def retype(tr):
    return semantic(tr).declare_migration("change_type", "erp.Opportunity.amount", to={"value_type": "int"},
                                          conversion=["attr", "amount"])

proposal = db.run(retype, attribution={"agent": "ann-assistant", "on_behalf_of": "ann"})
answer = db.dry_run(lambda tr: semantic(tr).accept(proposal), attribution={"agent": "carla"})
tr = db.new_transaction()
status = next(item["status"] for item in semantic(tr)._statement_items()[0] if item["id"] == proposal)
tr.abort()
print(answer.refusal["code"], status)

operations.propose(db, definition, attribution=agent, max_open=1)
refusal = operations.propose(db, definition, attribution=agent, max_open=1, dry_run=True)["refusal"]
print(refusal["code"], refusal["retry"])

answer = db.dry_run(lambda tr: semantic(tr).create("erp.Opportunity", title="no number", amount=Decimal("5"),
                                                   owner=erp["ann"], contact=erp["pat"]))
print(answer.refusal["code"], answer.refusal["field"])

try:
    operations.apply_intent(db, second.name, "move_to", {"stage": "qualified"}, principal=erp["assistant"])
except Exception as error:
    refusal = operations.refusal(error, db=db, principal=erp["assistant"])
    print(refusal["code"], refusal["retry"])

bob_assistant = db.run(lambda tr: scopes.create_principal(semantic(tr), "bob-assistant", kind="agent",
                                                          roles=[erp["sales"]], bindings={"owner": [erp["bob"]]}),
                       attribution={"agent": "loader"})
answer = operations.apply_intent(db, erp["bobs_deal"].name, "reassess", {"probability": Decimal("0.2")},
                                 principal=bob_assistant, idempotency_key="ann-assistant/0042")
print(answer["applied"], answer["replayed"])

listed = operations.intents(db, deal.name, principal=erp["assistant"])["intents"]
print([(entry["name"], entry["refusal"]["code"]) for entry in listed])

db.run(lambda tr: semantic(tr).update(erp["bobs_deal"], stage="lost"), attribution={"agent": "loader"})
operations.apply_intent(db, first.name, "check_contested", principal=erp["assistant"])
tr = db.new_transaction()
print(semantic(tr, principal=erp["assistant"]).get(first).contested)
tr.abort()
_expect("""
migration.conversion_failed proposed
proposal.limit later
rule.required number
intent.reserved_to_people never
True False
[('move_to', 'intent.reserved_to_people'), ('reassess', 'rule.requires'), ('win', 'rule.requires'), ('match_contact', 'rule.requires'), ('check_contested', 'rule.requires')]
False
""")

print("17_an_agent_that_acts: OK")
