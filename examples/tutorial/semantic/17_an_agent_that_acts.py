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


# -- 17-an-agent-that-acts.md, line 27 ----------------------------------------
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

# -- 17-an-agent-that-acts.md, line 59 ----------------------------------------
tr = db.new_transaction()
s = semantic(tr)
s.update(erp["deals"][0], amount=Decimal("60000"))
print(s.get(erp["deals"][0]).amount, s.commit_report())
tr.abort()
_expect("""
60000 []
""")

# -- 17-an-agent-that-acts.md, line 118 ----------------------------------------
answer = db.dry_run(lambda tr: semantic(tr).update(erp["deals"][0], amount=Decimal("60000")),
                    attribution={"agent": "ann-assistant"})
print(answer.commits, answer.version, db.history()[0].version)
for report in answer.reports:
    print(report["rule"], report["version"], report["checked"], report["violators"] == [erp["deals"][0].name])
_expect("""
True 3 3
erp.Opportunity.amount_cap 4 1 True
""")

# -- 17-an-agent-that-acts.md, line 136 ----------------------------------------
db.run(lambda tr: semantic(tr).update(erp["deals"][0], amount=Decimal("60000")),
       attribution={"agent": "ann-assistant"})
tr = db.new_transaction()
print([(report["rule"], report["version"]) for report in semantic(tr).commit_report()])
tr.abort()
_expect("""
[('erp.Opportunity.amount_cap', 4)]
""")

# -- 17-an-agent-that-acts.md, line 153 ----------------------------------------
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

# -- 17-an-agent-that-acts.md, line 177 ----------------------------------------
def ownerless(tr):
    semantic(tr).create("erp.Opportunity", number=9, title="walk-in", amount=Decimal("900"), contact=erp["pat"])

answer = db.dry_run(ownerless)
print(answer.refused, answer.refusal["code"], answer.refusal["field"], answer.refusal["retry"])
print(answer.refusal["hint"])
_expect("""
True rule.cardinality owner after_change
Give the role (in 'field') the number of targets its cardinality states; describe states it.
""")

# -- 17-an-agent-that-acts.md, line 196 ----------------------------------------
db.run(lambda tr: semantic(tr).update(erp["deals"][2], amount=Decimal("0")), attribution={"agent": "loader"})

def promote(tr):
    return semantic(tr).promote("erp.Opportunity.positive_amount", reason="every deal has an amount")

answer = db.dry_run(promote, attribution={"agent": "carla"})
print(answer.refused, answer.refusal["code"])
print(answer.refusal["message"].split(";")[0])
_expect("""
True validation.refused
The rule 'erp.Opportunity.positive_amount' cannot be promoted: at version 5, 1 violator(s) and 0 exception(s) in force
""")

# -- 17-an-agent-that-acts.md, line 216 ----------------------------------------
db.run(lambda tr: semantic(tr).update(erp["deals"][2], amount=Decimal("8000")), attribution={"agent": "loader"})
answer = db.dry_run(promote, attribution={"agent": "carla"})
audit = answer.audits["erp.Opportunity.positive_amount"]
print(answer.commits, audit["kind"], audit["checked"], audit["conforming"], audit["version"] == answer.version)
_expect("""
True audit 3 3 True
""")

# -- 17-an-agent-that-acts.md, line 231 ----------------------------------------
tr = db.new_transaction()
rule = next(c for c in semantic(tr).describe("erp.Opportunity")["constraints"] if c["name"] == "positive_amount")
print(rule["level"], db.history()[0].version == answer.version)
tr.abort()
_expect("""
audited True
""")

# -- 17-an-agent-that-acts.md, line 250 ----------------------------------------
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

# -- 17-an-agent-that-acts.md, line 278 ----------------------------------------
answer = db.dry_run(promote, attribution={"agent": "carla"})
db.run(lambda tr: semantic(tr).update(erp["deals"][1], amount=Decimal("0")), attribution={"agent": "loader"})
try:
    db.run(promote, attribution={"agent": "carla"})
except Exception as error:
    print(answer.commits, "at version", answer.version, "then refused at version", db.history()[0].version)
_expect("""
True at version 6 then refused at version 7
""")

# -- 17-an-agent-that-acts.md, line 296 ----------------------------------------
def commits_itself(tr):
    semantic(tr).update(erp["deals"][0], title="renamed")
    tr.commit()

print(db.dry_run(commits_itself).refusal["message"].split(":")[0])
print(db.dry_run(lambda tr: semantic(tr).get(erp["deals"][0]).title).commits)
_expect("""
A dry run's transaction is never committed
False
""")

# -- 17-an-agent-that-acts.md, line 343 ----------------------------------------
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
_expect("""
migration.conversion_failed proposed
proposal.limit later
rule.required number
""")

print("17_an_agent_that_acts: OK")
