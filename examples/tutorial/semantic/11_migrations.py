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
    contacts = [s.create("erp.Person", name=name, company="Globex") for name in ("Pat Doe", "Lou Kim", "Max Roe")]
    return [s.create("erp.Opportunity", number=n, title=f"Deal {n}", amount=Decimal(1000 * n),
                     owner=ann, contact=contacts[n - 1]) for n in range(1, 4)]

deals = db.run(load, attribution={"agent": "loader", "activity": "crm-import"})

# -- 11-migrations.md, line 68 ----------------------------------------
def rename_amount(tr):
    return semantic(tr).declare_migration("rename", "erp.Opportunity.amount", to={"name": "contract_value"})

try:
    db.run(rename_amount, attribution={"agent": "carla"})
except ProtoValidationError as error:
    print("refused:", str(error).split(": ", 1)[1].split(" (")[0])
_expect("""
refused: 'erp.Opportunity.amount' is read by the catalog's own declarations
""")

# -- 11-migrations.md, line 89 ----------------------------------------
def rename_company(tr):
    return semantic(tr).declare_migration("rename", "erp.Person.company", to={"name": "organization"})

proposal = db.run(rename_company, attribution={"agent": "carla", "activity": "rename-company"})
migration = db.run(lambda tr: semantic(tr).accept(proposal), attribution={"agent": "carla"})

tr = db.new_transaction()
s = semantic(tr)
pat = s.get(deals[0]).contact
print(pat.organization, pat.company)
print("stored as company:", tr.get_mutable(pat.entity.name).has_defined_attr("company"))
print([(m["op"], m["from"]["name"], m["to"]["name"], m["state"]) for m in s.describe("erp.Person")["migrations"]])
tr.abort()
_expect("""
Globex Globex
stored as company: True
[('rename', 'company', 'organization', 'declared')]
""")

# -- 11-migrations.md, line 119 ----------------------------------------
lou = db.run(lambda tr: semantic(tr).get(deals[1]).contact.entity)
db.run(lambda tr: semantic(tr).update(lou, company="Initech"))

tr = db.new_transaction()
stored = tr.get_mutable(lou.name)
print(stored.organization, stored.has_defined_attr("company"))
tr.abort()
_expect("""
Initech False
""")

# -- 11-migrations.md, line 170 ----------------------------------------
def reuse(tr):
    return semantic(tr).propose("defined_concept", "erp.Person.company", ["const", "ACME"])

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
refused: the name 'company' is perennial on 'erp.Person'
title now: False
title before: True
refused: 'title' of 'erp.Opportunity' is retired
""")

print("11_migrations: OK")
