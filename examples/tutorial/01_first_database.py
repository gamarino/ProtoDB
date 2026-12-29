#!/usr/bin/env python3
"""1. Install and first database

Generated from docs/tutorial/01-first-database.md by ``python tests/docs/test_markdown_tutorials.py --write-scripts``:
the code below is the chapter's code blocks, verbatim and in order. After the blocks of each output the chapter
shows, ``_expect`` compares what they printed with it, so the script checks every figure the chapter shows,
exits with status 1 on the first difference, and prints "01_first_database: OK" at the end. Edit the chapter, not this file.

Run it from anywhere: python examples/tutorial/01_first_database.py
"""
import os as _os
import sys as _sys

_HERE = _os.path.dirname(_os.path.abspath(__file__))
_REPO = _os.path.normpath(_os.path.join(_HERE, *[_os.pardir] * 2))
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


# -- 01-first-database.md, line 91 ----------------------------------------
from proto_db import MemoryStorage, ObjectSpace

space = ObjectSpace(MemoryStorage())
db = space.new_database("erp")

with db.new_transaction() as tr:              # commits when the block ends, aborts if it raises
    tr.set_root_object("company", tr.new_object(name="ACME", currency="ARS"))
    tr.set_root_object("logins", tr.new_list().append_last("ann").append_last("bob"))

tr = db.new_transaction()
company = tr.get_root_object("company")
print(company.name, company.currency, list(tr.get_root_object("logins")))
tr.abort()
_expect("""
ACME ARS ['ann', 'bob']
""")

# -- 01-first-database.md, line 141 ----------------------------------------
from proto_db import ProtoUserError

tr = db.new_transaction()
print("active:", tr.is_active)
tr.set_root_object("company", tr.get_root_object("company").with_(currency="USD"))
tr.commit()
print("active after commit:", tr.is_active, "| version", tr.committed_version)
try:
    tr.set_root_object("company", None)
except ProtoUserError as error:
    print("a finished transaction refuses work:", type(error).__name__)

try:
    with db.new_transaction() as tr:
        tr.set_root_object("company", tr.get_root_object("company").with_(currency="EUR"))
        raise ValueError("the user cancelled")
except ValueError:
    pass
tr = db.new_transaction()
print("currency:", tr.get_root_object("company").currency)
tr.abort()
_expect("""
active: True
active after commit: False | version 2
a finished transaction refuses work: ProtoUserError
currency: USD
""")

# -- 01-first-database.md, line 184 ----------------------------------------
from proto_db import ProtoConflictError

ann, bob = db.new_transaction(), db.new_transaction()       # the same base
ann.set_root_object("company", ann.get_root_object("company").with_(currency="BRL"))
bob.set_root_object("company", bob.get_root_object("company").with_(name="ACME SA"))
ann.commit()
try:
    bob.commit()
except ProtoConflictError:
    print("Bob's commit is refused: the company changed since his base")
print("Bob's transaction is active:", bob.is_active)

tr = db.new_transaction()
company = tr.get_root_object("company")
print(company.name, company.currency)
tr.abort()
_expect("""
Bob's commit is refused: the company changed since his base
Bob's transaction is active: False
ACME BRL
""")

# -- 01-first-database.md, line 223 ----------------------------------------
def rename_company(name):
    def work(tr):
        tr.set_root_object("company", tr.get_root_object("company").with_(name=name))
    return work

def add_login(login):
    def work(tr):
        logins = tr.get_root_object("logins")
        tr.set_root_object("logins", logins.append_last(login))
        return len(logins) + 1
    return work

db.run(rename_company("ACME SA"))                     # Bob's change, redone on the newest version
print("logins now:", db.run(add_login("cy")))

tr = db.new_transaction()
company = tr.get_root_object("company")
print(company.name, company.currency, list(tr.get_root_object("logins")))
tr.abort()
_expect("""
logins now: 3
ACME SA BRL ['ann', 'bob', 'cy']
""")

# -- 01-first-database.md, line 263 ----------------------------------------
import os
import tempfile

from proto_db import FileStorage, ProtoValidationError

workdir = tempfile.TemporaryDirectory(prefix="proto_db-tutorial-")   # this chapter's own directory
home = os.getcwd()
os.chdir(workdir.name)                                # its files stay out of yours

disk = ObjectSpace(FileStorage("erp-space", create=True))
erp = disk.new_database("erp")
with erp.new_transaction() as tr:
    tr.set_root_object("company", tr.new_object(name="ACME", currency="ARS"))
disk.close()

reopened = ObjectSpace(FileStorage("erp-space"))
print(reopened.list_databases())
tr = reopened.open_database("erp").new_transaction()
print(tr.get_root_object("company").name)
tr.abort()

for attempt in (lambda: reopened.open_database("crm"), lambda: reopened.new_database("erp")):
    try:
        attempt()
    except ProtoValidationError as error:
        print("refused:", error)
_expect("""
['erp']
ACME
refused: Database 'crm' does not exist
refused: Database 'erp' already exists
""")

# -- 01-first-database.md, line 317 ----------------------------------------
print("databases:", space.list_databases())
print("versions, newest first:", [entry.version for entry in db.history()])
newest = db.history()[0]
print("roots of the newest version:", newest.root_names)

first = db.snapshot_at(db.history()[-2])          # version 1, the first commit
print("version", first.version, "held", first.get_root_object("company").currency,
      list(first.get_root_object("logins")))
try:
    first.set_root_object("company", None)
except ProtoUserError:
    print("a snapshot is read-only")

tr = db.new_transaction()
tr.set_root_object("logins", tr.get_root_object("logins").append_last("dee"))
tr.commit()
print("that commit published version", tr.committed_version)
reader = db.new_transaction()
reader.abort()
print("a transaction that only read published:", reader.committed_version)
_expect("""
databases: ['erp']
versions, newest first: [5, 4, 3, 2, 1, 0]
roots of the newest version: ('company', 'logins')
version 1 held ARS ['ann', 'bob']
a snapshot is read-only
that commit published version 6
a transaction that only read published: None
""")

# -- 01-first-database.md, line 370 ----------------------------------------
import json

def save(state):
    with open("erp.json", "w") as f:
        json.dump(state, f)

def load():
    with open("erp.json") as f:
        return json.load(f)

save({"company": {"name": "ACME", "currency": "ARS"}, "logins": ["ann", "bob"]})

ann_copy, bob_copy = load(), load()                   # two programs start
ann_copy["company"]["currency"] = "USD"
bob_copy["logins"].append("cy")
save(ann_copy)
save(bob_copy)                                        # Bob's copy still holds the old currency
print("after both saves:", load())

text = json.dumps({"company": {"name": "ACME", "currency": "EUR"}, "logins": ["ann", "bob", "cy"]})
with open("erp.json", "w") as f:                      # opening for writing empties the file
    f.write(text[:len(text) // 2])                    # the program dies here, half way
try:
    load()
except json.JSONDecodeError:
    print("after the crash: the file cannot be read, and the old state is gone")
_expect("""
after both saves: {'company': {'name': 'ACME', 'currency': 'ARS'}, 'logins': ['ann', 'bob', 'cy']}
after the crash: the file cannot be read, and the old state is gone
""")

# -- 01-first-database.md, line 410 ----------------------------------------
ann, bob = db.new_transaction(), db.new_transaction()
ann.set_root_object("company", ann.get_root_object("company").with_(currency="USD"))
bob.set_root_object("logins", bob.get_root_object("logins").append_last("eve"))
ann.commit()
bob.commit()
tr = db.new_transaction()
print(tr.get_root_object("company").currency, list(tr.get_root_object("logins")))
tr.abort()
_expect("""
USD ['ann', 'bob', 'cy', 'dee', 'eve']
""")

# -- 01-first-database.md, line 439 ----------------------------------------
db.run(add_login("fay"))
holding = [entry.version for entry in db.history()
           if "logins" in entry.root_names and "fay" in db.snapshot_at(entry).get_root_object("logins")]
print("versions holding fay:", holding, "| first:", min(holding))
print("it is the newest:", min(holding) == db.history()[0].version)
_expect("""
versions holding fay: [9] | first: 9
it is the newest: True
""")

# -- 01-first-database.md, line 462 ----------------------------------------
before = len(db.history())
tr = db.new_transaction()
tr.set_root_object("company", tr.new_object(name="Initech", currency="ARS"))
tr.abort()
print("versions before and after:", before, len(db.history()), "| published:", tr.committed_version)
tr = db.new_transaction()
print("company:", tr.get_root_object("company").name)
tr.abort()
_expect("""
versions before and after: 10 10 | published: None
company: ACME SA
""")

# -- 01-first-database.md, line 486 ----------------------------------------
erp = reopened.open_database("erp")
for currency in ("USD", "EUR"):
    erp.run(lambda tr, c=currency: tr.set_root_object("company", tr.get_root_object("company").with_(currency=c)))
reopened.close()

again = ObjectSpace(FileStorage("erp-space"))
erp = again.open_database("erp")
versions = erp.history()
print([entry.version for entry in versions])
print("now:", erp.snapshot_at(versions[0]).get_root_object("company").currency,
      "| before the changes:", erp.snapshot_at(versions[2]).get_root_object("company").currency)
_expect("""
[3, 2, 1, 0]
now: EUR | before the changes: ARS
""")

# -- 01-first-database.md, line 511 ----------------------------------------
again.close()
space.close()

os.chdir(home)
workdir.cleanup()                                     # removes only the directory this chapter created
print("closed and cleaned up")
_expect("""
closed and cleaned up
""")

print("01_first_database: OK")
