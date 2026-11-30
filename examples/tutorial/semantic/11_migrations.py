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


# -- 11-migrations.md, line 19 ----------------------------------------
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

# -- 11-migrations.md, line 68 ----------------------------------------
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

# -- 11-migrations.md, line 107 ----------------------------------------
tr = db.new_transaction()
semantic(tr).update(deals[1], amount=Decimal(2500))
stored = tr.get_mutable(deals[1].name)
print(stored.contract_value, stored.has_defined_attr("amount"))
tr.abort()
_expect("""
2500 False
""")

# -- 11-migrations.md, line 161 ----------------------------------------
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

print("11_migrations: OK")
