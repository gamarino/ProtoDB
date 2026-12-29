#!/usr/bin/env python3
"""14a. A model over a legacy system of record

Generated from docs/tutorial/semantic-model/14a-a-legacy-system-of-record.md by ``python tests/docs/test_markdown_tutorials.py --write-scripts``:
the code below is the chapter's code blocks, verbatim and in order. After the blocks of each output the chapter
shows, ``_expect`` compares what they printed with it, so the script checks every figure the chapter shows,
exits with status 1 on the first difference, and prints "14a_a_legacy_system_of_record: OK" at the end. Edit the chapter, not this file.

Run it from anywhere: python examples/tutorial/semantic/14a_a_legacy_system_of_record.py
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


# -- 14a-a-legacy-system-of-record.md, line 15 ----------------------------------------
import sqlite3
from decimal import Decimal

from proto_db import MemoryStorage, ObjectSpace, ProtoConstraintError
from proto_db.agent import operations
from proto_db.semantic import semantic

legacy = sqlite3.connect(":memory:")
legacy.executescript("""
CREATE TABLE users (login TEXT PRIMARY KEY, name TEXT NOT NULL);
CREATE TABLE deals (number INTEGER PRIMARY KEY, title TEXT NOT NULL, amount TEXT NOT NULL, stage TEXT NOT NULL,
                    probability TEXT NOT NULL, owner TEXT NOT NULL REFERENCES users, contact TEXT NOT NULL);
INSERT INTO users VALUES ('ann', 'Ann Lee'), ('bob', 'Bob Ruiz');
INSERT INTO deals VALUES (1, 'ERP licences', '12000', 'proposal', '0.4', 'ann', 'Pat Doe'),
                         (2, 'Support plan', '3000', 'won', '1', 'ann', 'Pat Doe'),
                         (3, 'Data migration', '0', 'lead', '0.1', 'bob', 'Lou Kim'),
                         (4, 'Training', '2500', 'proposal', '1.5', 'bob', 'Lou Kim');
""")

# -- 14a-a-legacy-system-of-record.md, line 46 ----------------------------------------
space = ObjectSpace(MemoryStorage())
db = space.new_database("erp")
db.run(lambda tr: tr.install_module("erp_model"))
db.run(lambda tr: tr.install_module("erp_rules"))

SYNC = {"agent": "legacy-sync", "source": "sqlite:crm"}
ROWS = "SELECT number, title, amount, stage, probability, owner, contact FROM deals ORDER BY number"

def find(s, type_name, name, value):
    """The handle of the entity of type_name whose name equals value, or None."""
    tree = {"from": ["extent", type_name], "where": ["==", ["attr", name], ["const", value]]}
    members = s.query(tree, members=True)["members"]
    return members[0].entity if members else None

def copy_row(row):
    number, title, amount, stage, probability, owner, contact = row

    def write(tr):
        s = semantic(tr)
        user = find(s, "erp.User", "login", owner)
        if user is None:
            [name] = legacy.execute("SELECT name FROM users WHERE login = ?", (owner,)).fetchone()
            user = s.create("erp.User", login=owner, name=name)
        person = find(s, "erp.Person", "name", contact) or s.create("erp.Person", name=contact)
        fields = {"title": title, "amount": Decimal(amount), "stage": stage, "probability": Decimal(probability)}
        deal = find(s, "erp.Opportunity", "number", number)
        if deal is None:
            s.create("erp.Opportunity", number=number, owner=user, contact=person, **fields)
            return
        stored = s.get(deal)
        changed = {name: value for name, value in fields.items() if stored[name] != value}
        if changed:
            s.update(deal, **changed)
    db.run(write, attribution=SYNC)

def sync():
    """Copy every legacy deal; return the rows the model refused, with the rule that refused each."""
    refused = []
    for row in legacy.execute(ROWS).fetchall():
        try:
            copy_row(row)
        except ProtoConstraintError as error:
            refused.append((row[0], error.constraint))
    return refused

print("refused:", sync())
first_sync = db.history()[0]
tr = db.new_transaction()
copied = semantic(tr).query({"from": ["extent", "erp.Opportunity"], "select": ["number", "amount", "probability"],
                             "order_by": [[["attr", "number"], "asc"]]})["rows"]
print("copied: ", [(row["number"], str(row["amount"]), str(row["probability"])) for row in copied])
tr.abort()
_expect("""
refused: [(4, 'probability_range')]
copied:  [(1, '12000', '0.4'), (2, '3000', '1'), (3, '0', '0.1')]
""")

# -- 14a-a-legacy-system-of-record.md, line 120 ----------------------------------------
tr = db.new_transaction()
found = semantic(tr).write_reports()["erp.Opportunity.positive_amount"]
tr.abort()
print("positive_amount: a write found", len(found["violators"]), "violator(s) at version", found["version"])
_expect("""
positive_amount: a write found 1 violator(s) at version 5
""")

# -- 14a-a-legacy-system-of-record.md, line 137 ----------------------------------------
db.run(lambda tr: semantic(tr).audit("erp.Opportunity.positive_amount"), attribution={"agent": "dana"})
answer = operations.query(db, {"from": ["extent", "erp.Opportunity"], "aggregate": ["sum", ["attr", "amount"]]},
                          checked=True)
print(answer["rows"], "at version", answer["version"]["number"], "| trust:", answer["trust"]["basis"])
for caveat in answer["caveats"]:
    report = caveat["report"]
    print(" ", caveat["rule"], caveat["level"], "| audit:",
          f"version {report['version']}, {len(report['violators'])} violator(s)" if report else "none")
_expect("""
[{'sum': '15000'}] at version 6 | trust: checked
  erp.Opportunity.amount_cap warned | audit: none
  erp.Opportunity.positive_amount audited | audit: version 5, 1 violator(s)
""")

# -- 14a-a-legacy-system-of-record.md, line 160 ----------------------------------------
legacy.execute("UPDATE deals SET amount = '14000' WHERE number = 1")
legacy.execute("UPDATE deals SET amount = '15000' WHERE number = 1")
legacy.execute("UPDATE deals SET probability = '0.5' WHERE number = 4")
print("refused:", sync())

def amount_of_deal_1(snapshot):
    s = semantic(snapshot)
    return s.get(find(s, "erp.Opportunity", "number", 1)).amount

print("deal 1 now:", amount_of_deal_1(db.snapshot_at(db.history()[0])),
      "| as of the first sync:", amount_of_deal_1(db.snapshot_at(first_sync)))
_expect("""
refused: []
deal 1 now: 15000 | as of the first sync: 12000
""")

# -- 14a-a-legacy-system-of-record.md, line 193 ----------------------------------------
def amounts_of_deal_1():
    """Each amount deal 1 held in proto_db's history, oldest first, with the version that first held it."""
    held = []
    for entry in reversed(db.history()):
        if entry.attribution != SYNC:                       # only the sync writes deals
            continue
        s = semantic(db.snapshot_at(entry))
        deal = find(s, "erp.Opportunity", "number", 1)
        if deal is not None and (not held or held[-1][1] != s.get(deal).amount):
            held.append((entry, s.get(deal).amount))
    return held

print("deal 1's amounts in proto_db's history:", [str(amount) for _, amount in amounts_of_deal_1()])

tr = db.new_transaction()
sources = semantic(tr).coverage("erp.Opportunity")["attributes"]["amount"]["sources"]
tr.abort()
print("who wrote the copied amounts:", sources)

legacy.execute("UPDATE deals SET probability = '2' WHERE number = 2")      # the legacy application, directly
[legacy_value] = legacy.execute("SELECT probability FROM deals WHERE number = 2").fetchone()
tr = db.new_transaction()
s = semantic(tr)
print("deal 2's probability: legacy", legacy_value,
      "| proto_db", s.get(find(s, "erp.Opportunity", "number", 2)).probability)
tr.abort()
print("the next sync refuses it:", sync())
_expect("""
deal 1's amounts in proto_db's history: ['12000', '15000']
who wrote the copied amounts: {'sqlite:crm': 4}
deal 2's probability: legacy 2 | proto_db 1
the next sync refuses it: [(2, 'probability_range')]
""")

# -- 14a-a-legacy-system-of-record.md, line 293 ----------------------------------------
legacy.execute("UPDATE deals SET probability = '1' WHERE number = 2")            # the legacy row fixed first
legacy.execute("INSERT INTO deals VALUES (5, 'Audit', '900', 'closed', '1', 'bob', 'Lou Kim')")
print("refused:", sync())
tr = db.new_transaction()
answer = semantic(tr).query({"from": ["extent", "erp.Opportunity"],
                             "where": ["==", ["attr", "number"], ["const", 5]], "aggregate": ["count"]})
tr.abort()
print("deal 5 in the copy:", answer["rows"])
_expect("""
refused: [(5, 'erp.Opportunity.stage.enumeration')]
deal 5 in the copy: [{'count': 0}]
""")

# -- 14a-a-legacy-system-of-record.md, line 328 ----------------------------------------
[(copied_at, _)] = [(entry, amount) for entry, amount in amounts_of_deal_1() if amount == Decimal("15000")]
print("version", copied_at.version, "|", copied_at.attribution)
space.close()
legacy.close()
_expect("""
version 7 | {'agent': 'legacy-sync', 'source': 'sqlite:crm'}
""")

print("14a_a_legacy_system_of_record: OK")
