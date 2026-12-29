#!/usr/bin/env python3
"""2. Objects and immutable collections

Generated from docs/tutorial/02-values-and-collections.md by ``python tests/docs/test_markdown_tutorials.py --write-scripts``:
the code below is the chapter's code blocks, verbatim and in order. After the blocks of each output the chapter
shows, ``_expect`` compares what they printed with it, so the script checks every figure the chapter shows,
exits with status 1 on the first difference, and prints "02_values_and_collections: OK" at the end. Edit the chapter, not this file.

Run it from anywhere: python examples/tutorial/02_values_and_collections.py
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


# -- 02-values-and-collections.md, line 16 ----------------------------------------
from proto_db import MemoryStorage, ObjectSpace

space = ObjectSpace(MemoryStorage())
db = space.new_database("erp")
with db.new_transaction() as tr:
    tr.set_root_object("groups", tr.new_dictionary().set_at("sales", tr.new_set().add("ann").add("bob")))

tr = db.new_transaction()
groups = tr.get_root_object("groups")
groups.get_at("sales").add("dee")                     # the habit of Python: change it in place
groups.set_at("support", tr.new_set().add("cy"))      # the same habit, on the dictionary
tr.commit()                                           # no error
print("the commit published:", tr.committed_version)

tr = db.new_transaction()
print("sales:", sorted(tr.get_root_object("groups").get_at("sales")),
      "| groups:", list(tr.get_root_object("groups").keys()))
tr.abort()
_expect("""
the commit published: None
sales: ['ann', 'bob'] | groups: ['sales']
""")

# -- 02-values-and-collections.md, line 84 ----------------------------------------
from decimal import Decimal

from proto_db import ProtoUserError, ProtoValidationError

with db.new_transaction() as tr:
    pat = tr.new_object(name="Pat Doe", company="Globex", phones=["555-0100"], credit=Decimal("2500.00"))
    print(pat.name, pat.company, pat.phones, pat.credit)
    try:
        pat.company = "Initech"
    except ProtoUserError as error:
        print(error)
    moved = pat.with_(company="Initech")
    print(pat.company, "->", moved.company)
    try:
        pat.phones.append("555-0199")             # a stored list is frozen too
    except ProtoValidationError:
        print("the phone list is frozen")
_expect("""
Pat Doe Globex ['555-0100'] 2500.00
DBObject is immutable; use with_(company=...) to create a new version
Globex -> Initech
the phone list is frozen
""")

# -- 02-values-and-collections.md, line 135 ----------------------------------------
with db.new_transaction() as tr:
    persons = tr.new_dictionary()
    for number, (name, company) in enumerate([("Pat Doe", "Globex"), ("Lou Ray", "Initech"), ("Kim Wu", "Globex")]):
        persons = persons.set_at(number, tr.new_object(name=name, company=company))
    groups = (tr.new_dictionary()
              .set_at("sales", tr.new_set().add("ann").add("bob"))
              .set_at("support", tr.new_set().add("cy")))
    log = tr.new_list().append_last("import").append_last("first review")
    grants = tr.new_hash_dictionary().set_at(("ann", "sales"), "manager").set_at(("bob", "sales"), "member")
    reached = tr.new_counted_set().add("lead").add("lead").add("qualified")
    for name, value in (("persons", persons), ("groups", groups), ("log", log), ("grants", grants),
                        ("reached", reached)):
        tr.set_root_object(name, value)

tr = db.new_transaction()
persons, groups = tr.get_root_object("persons"), tr.get_root_object("groups")
print([p.name for p in persons.values()])
print(sorted(groups.get_at("sales")), "ann" in groups.get_at("sales"), "cy" in groups.get_at("sales"))
print(list(tr.get_root_object("log")), tr.get_root_object("grants").get_at(("ann", "sales")))
reached = tr.get_root_object("reached")
print(reached.count_of("lead"), reached.count_of("qualified"), reached.total_count)
tr.abort()
_expect("""
['Pat Doe', 'Lou Ray', 'Kim Wu']
['ann', 'bob'] True False
['import', 'first review'] manager
2 1 3
""")

# -- 02-values-and-collections.md, line 178 ----------------------------------------
reader = db.new_transaction()                         # opened before the change

with db.new_transaction() as tr:
    groups = tr.get_root_object("groups")
    sales = groups.get_at("sales")
    bigger = sales.add("dee")
    print(sorted(sales), sorted(bigger))
    tr.set_root_object("groups", groups.set_at("sales", bigger))

print("the reader still sees", sorted(reader.get_root_object("groups").get_at("sales")))
reader.abort()
tr = db.new_transaction()
print("a new transaction sees", sorted(tr.get_root_object("groups").get_at("sales")))
tr.abort()
_expect("""
['ann', 'bob'] ['ann', 'bob', 'dee']
the reader still sees ['ann', 'bob']
a new transaction sees ['ann', 'bob', 'dee']
""")

# -- 02-values-and-collections.md, line 211 ----------------------------------------
tr = db.new_transaction()
for label, attempt in (
        ("a Python set", lambda: tr.new_object(tags={"vip"})),
        ("a set inside a dict", lambda: tr.new_object(meta={"tags": {"vip"}})),
        ("a complex number", lambda: tr.new_object(ratio=complex(1, 2))),
        ("an object of your own class", lambda: tr.new_object(owner=object())),
        ("a Python set as a root", lambda: tr.set_root_object("tags", {"vip"})),
        ("a list as a key of a Dictionary", lambda: tr.new_dictionary().set_at(["ann"], 1))):
    try:
        attempt()
    except ProtoValidationError as error:
        print(f"{label}: refused ({error})")

phones = ["555-0100"]
pat = tr.new_object(name="Pat Doe", phones=phones)
phones.append("555-0199")                             # the program's own list, changed afterwards
print("the record kept:", list(pat.phones))
tags = tr.new_set().add("vip")                        # the stored set
print("a stored set is accepted:", sorted(tr.new_object(tags=tags).tags))
tr.abort()
_expect("""
a Python set: refused (Field 'tags' of proto_db.core.dbobject.DBObject: Unsupported value type: set)
a set inside a dict: refused (Field 'meta' of proto_db.core.dbobject.DBObject: Unsupported value type: set)
a complex number: refused (Field 'ratio' of proto_db.core.dbobject.DBObject: Unsupported value type: complex)
an object of your own class: refused (Field 'owner' of proto_db.core.dbobject.DBObject: Unsupported value type: object)
a Python set as a root: refused (Root 'tags': Unsupported value type: set)
a list as a key of a Dictionary: refused (FrozenList is not an orderable key)
the record kept: ['555-0100']
a stored set is accepted: ['vip']
""")

# -- 02-values-and-collections.md, line 273 ----------------------------------------
import os
import tempfile

from proto_db import FileStorage

workdir = tempfile.TemporaryDirectory(prefix="proto_db-tutorial-")   # this chapter's own directory
home = os.getcwd()
os.chdir(workdir.name)                                # its files stay out of yours

def directory_bytes(path):
    return sum(os.path.getsize(os.path.join(path, name)) for name in os.listdir(path))

disk = ObjectSpace(FileStorage("persons-space", create=True))
people_db = disk.new_database("erp")
with people_db.new_transaction() as tr:
    persons = tr.new_dictionary()
    for number in range(10_000):
        persons = persons.set_at(number, tr.new_object(name=f"person {number}", company=f"company {number % 50}"))
    tr.set_root_object("persons", persons)
loaded = directory_bytes("persons-space")

with people_db.new_transaction() as tr:
    persons = tr.get_root_object("persons")
    tr.set_root_object("persons", persons.set_at(4_242, persons.get_at(4_242).with_(company="Globex")))
edit = directory_bytes("persons-space") - loaded
print(f"10,000 persons: {loaded:,} bytes; one edit: {edit:,} bytes ({100 * edit / loaded:.2f} %)")
assert edit < loaded / 50                             # the edit wrote a path, not the collection
disk.close()
_sample()

# -- 02-values-and-collections.md, line 343 ----------------------------------------
tr = db.new_transaction()
pat = tr.get_root_object("persons").get_at(0)
print("Pat has a company:", pat.has_defined_attr("company"), "| a fax:", pat.has_defined_attr("fax"),
      "| pat.fax reads", pat.fax)
blank = tr.new_object(name="Lou Ray", fax=None)
print("a fax set to None is defined:", blank.has_defined_attr("fax"))

groups, reached = tr.get_root_object("groups"), tr.get_root_object("reached")
print("groups:", len(groups), "| sales members:", len(groups.get_at("sales")),
      "| distinct stages:", len(reached), "of", reached.total_count, "counted")
tr.abort()

for entry in db.history():
    if "groups" in entry.root_names:
        sales = db.snapshot_at(entry).get_root_object("groups").get_at("sales")
        print(f"version {entry.version}: sales = {sorted(sales)}")
_expect("""
Pat has a company: True | a fax: False | pat.fax reads None
a fax set to None is defined: True
groups: 2 | sales members: 3 | distinct stages: 2 of 3 counted
version 3: sales = ['ann', 'bob', 'dee']
version 2: sales = ['ann', 'bob']
version 1: sales = ['ann', 'bob']
""")

# -- 02-values-and-collections.md, line 387 ----------------------------------------
tr = db.new_transaction()
cache = {number: person.company for number, person in tr.get_root_object("persons").items()}
tr.abort()

def move(tr):                                         # Bob moves Lou Ray to Globex
    persons = tr.get_root_object("persons")
    tr.set_root_object("persons", persons.set_at(1, persons.get_at(1).with_(company="Globex")))
db.run(move)

cache[2] = "Umbrella"                                 # and the program "fixes" its copy by hand
tr = db.new_transaction()
stored = {number: person.company for number, person in tr.get_root_object("persons").items()}
tr.abort()
print("the copy:  ", cache)
print("the stored:", stored)
print("versions that held the copy:",
      [entry.version for entry in db.history() if "persons" in entry.root_names
       and {n: p.company for n, p in db.snapshot_at(entry).get_root_object("persons").items()} == cache])
_expect("""
the copy:   {0: 'Globex', 1: 'Initech', 2: 'Umbrella'}
the stored: {0: 'Globex', 1: 'Globex', 2: 'Globex'}
versions that held the copy: []
""")

# -- 02-values-and-collections.md, line 431 ----------------------------------------
def regroup(tr):
    groups = tr.get_root_object("groups")
    groups = groups.set_at("support", groups.get_at("support").add("eve"))
    groups = groups.set_at("managers", tr.new_set().add("ann"))
    tr.set_root_object("groups", groups)
db.run(regroup)

tr = db.new_transaction()
print({name: sorted(members) for name, members in tr.get_root_object("groups").items()})
tr.abort()
_expect("""
{'managers': ['ann'], 'sales': ['ann', 'bob', 'dee'], 'support': ['cy', 'eve']}
""")

# -- 02-values-and-collections.md, line 458 ----------------------------------------
tr = db.new_transaction()
stages = tr.new_counted_set()
for stage in ("lead", "lead", "qualified", "won", "lead"):
    stages = stages.add(stage)
fewer = stages.remove("lead")
print("lead:", stages.count_of("lead"), "| distinct:", len(stages), "| total:", stages.total_count)
print("after one removal:", fewer.count_of("lead"), "| the first still says:", stages.count_of("lead"))
tr.abort()
_expect("""
lead: 3 | distinct: 3 | total: 5
after one removal: 2 | the first still says: 3
""")

# -- 02-values-and-collections.md, line 482 ----------------------------------------
tr = db.new_transaction()
before = tr.get_root_object("persons")
tr.abort()

def change(tr):
    persons = tr.get_root_object("persons")
    persons = persons.set_at(2, persons.get_at(2).with_(company="Initech"))
    tr.set_root_object("persons", persons.set_at(3, tr.new_object(name="Ada Moss", company="Hooli")))
db.run(change)

tr = db.new_transaction()
after = tr.get_root_object("persons")
print("kept:", len(before), before.get_at(2).company, "| now:", len(after), after.get_at(2).company)
tr.abort()
_expect("""
kept: 3 Globex | now: 4 Initech
""")

# -- 02-values-and-collections.md, line 509 ----------------------------------------
space.close()

os.chdir(home)
workdir.cleanup()                                     # removes only the directory this chapter created
print("closed and cleaned up")
_expect("""
closed and cleaned up
""")

print("02_values_and_collections: OK")
