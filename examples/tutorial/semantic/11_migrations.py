#!/usr/bin/env python3
"""11. Migrations

Generated from docs/tutorial/semantic-model/11-migrations.md by ``python tests/docs/test_markdown_tutorials.py --write-scripts``:
the code below is the chapter's code blocks, verbatim and in order. After the blocks of each output the chapter
shows, ``_expect`` compares what they printed with it, so the script checks every figure the chapter shows,
exits with status 1 on the first difference, and prints "11_migrations: OK" at the end. Edit the chapter, not this file.

Run it from anywhere: python examples/tutorial/semantic/11_migrations.py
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


# -- 11-migrations.md, line 22 ----------------------------------------
from decimal import Decimal

from proto_db import MemoryStorage, ObjectSpace, ProtoValidationError
from proto_db.semantic import semantic

space = ObjectSpace(MemoryStorage())
db = space.new_database("erp")
db.run(lambda tr: tr.install_module("erp_model"))

def load(tr):
    s = semantic(tr)
    ann = s.create("erp.User", login="ann", name="Ann Lee")
    pat = s.create("erp.Person", name="Pat Doe", company="Globex")
    return [s.create("erp.Opportunity", number=n, title=f"Deal {n}", amount=Decimal(1000 * n),
                     owner=ann, contact=pat) for n in range(1, 4)]

deals = db.run(load, attribution={"agent": "loader", "activity": "crm-import"})

# -- 11-migrations.md, line 71 ----------------------------------------
def rename_amount(tr):
    return semantic(tr).declare_migration("rename", "erp.Opportunity.amount", to={"name": "contract_value"})

proposal = db.run(rename_amount, attribution={"agent": "carla", "activity": "rename-amount"})
migration = db.run(lambda tr: semantic(tr).accept(proposal), attribution={"agent": "carla"})

tr = db.new_transaction()
s = semantic(tr)
deal = s.get(deals[0])
print(deal.contract_value, deal.amount, deal.expected)
print("stored as amount:", tr.get_mutable(deals[0].name).has_defined_attr("amount"))
print([(m["op"], m["from"]["name"], m["to"]["name"], m["state"]) for m in s.describe("erp.Opportunity")["migrations"]])
tr.abort()
_expect("""
1000 1000 100.0
stored as amount: True
[('rename', 'amount', 'contract_value', 'declared')]
""")

# -- 11-migrations.md, line 110 ----------------------------------------
tr = db.new_transaction()
semantic(tr).update(deals[1], amount=Decimal(2500))
stored = tr.get_mutable(deals[1].name)
print(stored.contract_value, stored.has_defined_attr("amount"))
tr.abort()
_expect("""
2500 False
""")

# -- 11-migrations.md, line 164 ----------------------------------------
def reuse(tr):
    return semantic(tr).propose("defined_concept", "erp.Opportunity.amount", ["const", 0])

try:
    db.run(reuse, attribution={"agent": "carla"})
except ProtoValidationError as error:
    print("refused:", str(error).split(": ", 1)[1].split(" (")[0])

before = db.history()[0]
retirement = db.run(lambda tr: semantic(tr).declare_migration("retire", "erp.Opportunity.title"),
                    attribution={"agent": "carla"})
db.run(lambda tr: semantic(tr).accept(retirement), attribution={"agent": "carla"})

def attributes(session):
    return [attribute["name"] for attribute in session.describe("erp.Opportunity")["attributes"]]

print("title now:", "title" in attributes(semantic(db.new_transaction())))
print("title before:", "title" in attributes(semantic(db.snapshot_at(before))))
try:
    db.run(lambda tr: semantic(tr).update(deals[0], title="Deal 1, again"))
except ProtoValidationError as error:
    print("refused:", str(error).split(": ", 1)[1].split(";")[0])
_expect("""
refused: the name 'amount' is perennial on 'erp.Opportunity'
title now: False
title before: True
refused: 'title' of 'erp.Opportunity' is retired (the 'retire' migration of erp.Opportunity.title)
""")

# -- 11-migrations.md, line 218 ----------------------------------------
from proto_db.semantic.migrations import backfill

batches = []
print(backfill(db, migration, batch=2, attribution={"agent": "carla"}, on_batch=batches.append))
print("batches:", batches)
print(backfill(db, migration, batch=2, attribution={"agent": "carla"}))

tr = db.new_transaction()
print("stored as amount:", tr.get_mutable(deals[0].name).has_defined_attr("amount"))
print([m["state"] for m in semantic(tr).describe("erp.Opportunity")["migrations"]])
tr.abort()
_expect("""
{'converted': 3, 'remaining': 0, 'state': 'complete'}
batches: [2, 1]
{'converted': 0, 'remaining': 0, 'state': 'complete'}
stored as amount: False
['complete', 'declared']
""")

# -- 11-migrations.md, line 272 ----------------------------------------
tr = db.new_transaction()
s = semantic(tr)
described = s.describe("erp.Opportunity")
value = next(a for a in described["attributes"] if a["name"] == "contract_value")
print("contract_value, also read as", value["aliases"])
for item in described["migrations"]:
    by = next(st["attribution"] for st in s.statements(kind="migration") if st["id"] == item["id"])
    print(f"{item['op']:7} {item['from']['name']:7} -> {item['to'].get('name', '-'):15} {item['state']:9}",
          "| by", by["agent"])
answer = s.query({"from": ["extent", "erp.Opportunity"], "aggregate": ["sum", ["attr", "amount"]]})
print("the old report's sum, by the old name:", answer["rows"])
tr.abort()
_expect("""
contract_value, also read as ['amount']
rename  amount  -> contract_value  complete  | by carla
retire  title   -> title           declared  | by carla
the old report's sum, by the old name: [{'sum': Decimal('6000')}]
""")

# -- 11-migrations.md, line 307 ----------------------------------------
TICKETS = {"rename amount": "done", "retire title": "done"}        # the tracker's copy

tr = db.new_transaction()
states = {f"{m['op']} {m['from']['name']}": m["state"] for m in semantic(tr).describe("erp.Opportunity")["migrations"]}
tr.abort()
for ticket, status in TICKETS.items():
    print(f"{ticket:14} ticket: {status:5} | the model: {states[ticket]}")
_expect("""
rename amount  ticket: done  | the model: complete
retire title   ticket: done  | the model: declared
""")

# -- 11-migrations.md, line 340 ----------------------------------------
from proto_db.semantic.migrations import dry_run

def retype(tr):
    return semantic(tr).declare_migration("change_type", "erp.Opportunity.contract_value",
                                          to={"value_type": "int"}, conversion=["attr", "contract_value"])

proposal = db.run(retype, attribution={"agent": "claude", "on_behalf_of": "carla"})
version = db.history()[0].version
report = dry_run(db, proposal)
print(report["converted"], len(report["failures"]), report["version"] == version == db.history()[0].version)
print(report["failures"][0]["error"].split(" gives ", 1)[1].split(", for")[0])
_expect("""
0 3 True
a value of the kind 'decimal', not a 'int'
""")

# -- 11-migrations.md, line 370 ----------------------------------------
from proto_db.errors import ProtoValidationError

try:
    db.run(lambda tr: semantic(tr).accept(proposal), attribution={"agent": "carla"})
except ProtoValidationError as refusal:
    print(str(refusal).split(" at version")[0])
print(db.history()[0].version == version)
_expect("""
The 'change_type' migration of 'erp.Opportunity.contract_value' cannot be accepted: its conversion fails on 3 of the 3 stored record(s) of its type
True
""")

# -- 11-migrations.md, line 420 ----------------------------------------
db.run(lambda tr: tr.install_module("erp_sales"))
globex = db.run(lambda tr: semantic(tr).create("erp.Company", name="Globex"))
db.run(lambda tr: semantic(tr).reclassify(globex, "erp.KeyAccount"), attribution={"agent": "carla"})
db.run(lambda tr: semantic(tr).update(globex, account_manager="Rosa Vega"))

tr = db.new_transaction()
account = semantic(tr).get(globex)
print(type(account.record).__type_name__, account.entity == globex, account.account_manager)
tr.abort()
try:
    db.run(lambda tr: semantic(tr).reclassify(globex, "erp.Party"))
except ProtoValidationError as error:
    print("refused:", str(error).split("): ", 1)[1])
_expect("""
erp.KeyAccount True Rosa Vega
refused: the cell is named for 'erp.Company', and holds an entity of that type or one of its subtypes; 'erp.Party' is not one
""")

# -- 11-migrations.md, line 470 ----------------------------------------
from proto_db import ProtoConstraintError

RULE = "erp.Opportunity.positive_amount"
db.run(lambda tr: tr.install_module("erp_rules"))
db.run(lambda tr: semantic(tr).update(deals[2], contract_value=Decimal("0")))

def promote(tr):
    return semantic(tr).promote(RULE, reason="every deal carries its value")

try:
    db.run(promote, attribution={"agent": "carla"})
except ProtoValidationError as error:
    print("refused:", str(error).split("promoted: ", 1)[1].split(";")[0])

db.run(lambda tr: semantic(tr).update(deals[2], contract_value=Decimal("3000")))
try:
    db.run(promote, attribution={"agent": "claude", "on_behalf_of": "carla"})
except ProtoValidationError as error:
    print("agent:", error)
accepted = db.run(promote, attribution={"agent": "carla"})

s = semantic(db.new_transaction())
proposal, acceptance = [st for st in s.statements(kind="migration") if st["value"]["op"] == "tighten"]
print(proposal["status"], acceptance["status"], acceptance["id"] == accepted,
      acceptance["transaction"] == proposal["transaction"], acceptance["sequence"] - proposal["sequence"])
report = s.reports()[RULE]
print(report["checked"], report["conforming"], report["violators"])
try:
    db.run(lambda tr: semantic(tr).update(deals[2], contract_value=Decimal("0")))
except ProtoConstraintError as error:
    print("refused:", error.constraint)
_expect("""
refused: at version 15, 1 violator(s) and 0 exception(s) in force
agent: the acceptance policy refuses this statement
proposed accepted True True 1
3 3 []
refused: positive_amount
""")

# -- 11-migrations.md, line 542 ----------------------------------------
import os
import pathlib
import subprocess
import sys
import tempfile

import erp_rules
from proto_db import FileStorage

promoted = tempfile.TemporaryDirectory(prefix="promoted-")
files_space = ObjectSpace(FileStorage(promoted.name, create=True))
files_db = files_space.new_database("erp")
files_db.run(lambda tr: tr.install_module("erp_model"))
files_db.run(lambda tr: tr.install_module("erp_rules"))

def one_deal(tr):
    s = semantic(tr)
    lee = s.create("erp.User", login="lee", name="Lee Park")
    sam = s.create("erp.Person", name="Sam Roe")
    s.create("erp.Opportunity", number=1, title="deal 1", amount=Decimal("10"), owner=lee, contact=sam)
files_db.run(one_deal)
files_db.run(lambda tr: semantic(tr).promote(RULE, reason="every deal carries its value"),
             attribution={"agent": "carla"})
files_space.close()

RESTART = """
import sys
from proto_db import FileStorage, ObjectSpace, ProtoValidationError
from proto_db.semantic import semantic
with ObjectSpace(FileStorage(sys.argv[1])) as space:
    tr = space.open_database("erp").new_transaction()
    try:
        [rule] = [c for c in semantic(tr).describe("erp.Opportunity")["constraints"] if c["name"] == sys.argv[2]]
        print("opens, and the model holds the rule", rule["level"])
    except ProtoValidationError as error:
        print("refused:", error)
"""
POSITIVE = 'name="positive_amount", enforced=False, level="audited"'      # as erp_rules.py declares them
CAP = 'name="amount_cap", enforced=False, level="warned"'

def restart_with(installed, declared):
    """Open the database from a new process whose erp_rules.py declares the rule `installed` as `declared`."""
    rule = installed.split('"')[1]
    with tempfile.TemporaryDirectory(prefix="erp-rules-edited-") as edited:
        source = pathlib.Path(erp_rules.__file__).read_text(encoding="utf-8")
        pathlib.Path(edited, "erp_rules.py").write_text(source.replace(installed, declared), encoding="utf-8")
        env = dict(os.environ, PYTHONPATH=os.pathsep.join([edited, *sys.path]))
        return subprocess.run([sys.executable, "-c", RESTART, promoted.name, rule], env=env, capture_output=True,
                              text=True).stdout.strip()

def show(stated, installed, declared):
    print(f"{stated}:\n  " + restart_with(installed, declared).replace(".  ", ".\n  ").replace("; ", ";\n  "))

show("positive_amount audited, as installed", POSITIVE, POSITIVE)
show("positive_amount structural, as now", POSITIVE, 'name="positive_amount"')
show("positive_amount warned, looser than both", POSITIVE, 'name="positive_amount", enforced=False, level="warned"')
show("amount_cap structural, never promoted", CAP, 'name="amount_cap"')
_expect("""
positive_amount audited, as installed:
  opens, and the model holds the rule structural
positive_amount structural, as now:
  opens, and the model holds the rule structural
positive_amount warned, looser than both:
  refused: The module file declares erp.Opportunity.positive_amount at level 'warned', looser than the stored model, which holds it at level 'structural';
  its install stored it at level 'audited'.
  A module file never weakens the stored model: declare it at level 'structural' or at level 'audited' (as its install stored it);
  to loosen the model, accept a 'relax' migration of erp.Opportunity.positive_amount to level 'warned' (declare_migration("relax", ...) and accept), which records who loosened it and why, and then the file may declare it.
amount_cap structural, never promoted:
  refused: The module file declares erp.Opportunity.amount_cap at level 'structural', stricter than the stored model, which holds it at level 'warned'.
  Nothing stricter takes effect over stored data without an audit: declare it at level 'warned', or promote it (promote('erp.Opportunity.amount_cap', reason=...), audited over the stored data), and then the file may declare it.
""")

# -- 11-migrations.md, line 630 ----------------------------------------
files_space = ObjectSpace(FileStorage(promoted.name))
files_space.open_database("erp").run(
    lambda tr: semantic(tr).promote("erp.Opportunity.amount_cap", reason="large deals need two approvals, always"),
    attribution={"agent": "carla"})
files_space.close()

show("amount_cap warned, as installed", CAP, CAP)
show("amount_cap audited, between the two", CAP, 'name="amount_cap", enforced=False, level="audited"')
promoted.cleanup()
_expect("""
amount_cap warned, as installed:
  opens, and the model holds the rule structural
amount_cap audited, between the two:
  refused: The module file declares erp.Opportunity.amount_cap at level 'audited', which is neither how its install stored it (at level 'warned') nor how the stored model holds it now (at level 'structural').
  A module file restates one of these two exactly: the install's record (the file as it was installed, which loads as the model holds it now) or the model's level now.
  A level between them would be a change of the model that no promotion, relaxation or statement made: declare it at level 'structural' or at level 'warned';
  to hold it at level 'audited', accept a 'relax' migration of erp.Opportunity.amount_cap to level 'audited' (declare_migration("relax", ...) and accept), which records who loosened it and why, and then the file may declare it.
""")

# -- 11-migrations.md, line 696 ----------------------------------------
old = semantic(db.snapshot_at(next(entry for entry in db.history() if entry.version == 2)))
print([a["name"] for a in old.describe("erp.Opportunity")["attributes"] if a["name"] in ("amount", "contract_value")])
print(old.get(deals[0]).amount)
_expect("""
['amount']
1000
""")

# -- 11-migrations.md, line 720 ----------------------------------------
try:
    db.run(lambda tr: semantic(tr).update(deals[0], amount=Decimal("1100")))
except ProtoValidationError as error:
    print("refused:", str(error).split(": ", 1)[1])
_expect("""
refused: 'amount' is an alias of 'contract_value' of 'erp.Opportunity', and its rename is complete: an alias is read, never written; write 'contract_value'
""")

# -- 11-migrations.md, line 745 ----------------------------------------
try:
    db.run(lambda tr: semantic(tr).declare_migration("rename", "erp.Opportunity.contract_value",
                                                     to={"name": "amount"}),
           attribution={"agent": "claude", "on_behalf_of": "carla"})
except ProtoValidationError as error:
    print("refused:", str(error).split(": ", 1)[1].split(" (")[0])
_expect("""
refused: the name 'amount' is perennial: erp.Opportunity.contract_value keeps it as an alias
""")

print("11_migrations: OK")
