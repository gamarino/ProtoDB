# 2. Objects and immutable collections

[Tutorial](README.md) · [Glossary](glossary.md) · previous: [1. Install and first database](01-first-database.md) ·
next: [3. Modelling](03-modelling.md)

The ERP of chapter 1 holds a company and a list of logins. Now it needs more: the persons the company deals with,
the groups its users belong to, a log of what was done. This chapter shows the records and the collections that
hold them, and answers the question a Python programmer meets on the first day: **when Ann adds Dee to the sales
group, what changes, who sees it, and what does it cost?**

## The problem

Ann's program adds Dee to the sales group the way any Python program adds to a set: it reads the group and calls
`add`. Then it commits. No error is raised, and Dee is not in the group:

```python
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
```

Output:

```text
the commit published: None
sales: ['ann', 'bob'] | groups: ['sales']
```

Nothing changed. `add` and `set_at` did their work: each built a new collection, the set with Dee and the
dictionary with a support group, and returned it. The program dropped both answers, so the transaction had no
change to publish: `committed_version` is `None`, the mark of a commit that published nothing (chapter 1).

This is not an accident of the interface. A collection that changed in place would bring back every problem of
chapter 1: a reader that holds the sales group while Ann changes it would see half of her change, or would have to
wait for her; an old version of the group could not be kept without a copy; and every program that held the
group would need to be told that it had changed.

**The idea, in plain words.** A stored value never changes. A call that looks like a change (`add`, `set_at`,
`with_`) builds a new value and returns it, and leaves the old one exactly as it was, for whoever still holds it.
The new value is not a copy: it shares with the old one every part that did not change, so it costs about the
size of the change. The program keeps the answer and stores it: the new set into the dictionary, the new
dictionary into the root. A change whose answer is dropped changed nothing, and nothing fails.

**Its name.** A record holds [canonical values](glossary.md), the kinds of value the database knows how to store,
compare and order the same way in every program: numbers, strings, dates, lists, dictionaries and a few more. The
dictionaries, sets and lists the database stores are [immutable collections](glossary.md): every change returns a
new collection. They are trees, and a change copies only the nodes on the path from the changed element to the
top of the tree, [path copying](glossary.md); every other node is shared between the old collection and the new
one, [structural sharing](glossary.md).

**If you know SQL or an ORM.** An `UPDATE` changes a row in place, and an ORM object is changed by assigning to
its attributes and flushed later. Here neither happens: `with_` returns a new record, a collection's change
returns a new collection, and the program assigns the result. The canonical values are close to the column types
of a table, but a record may also hold a list, a dictionary or another record.

**If you know ZODB.** ZODB has the same trap the other way round: a plain Python list held by a persistent object
can be changed in place without ZODB noticing, unless the program sets `_p_changed`. In `proto_db` nothing is
ever changed in place, so there is nothing to mark as changed, and the one thing to remember is the opposite:
keep the answer.

## Examples

### 1. Simple: a record

A record is a `DBObject`: named attributes, immutable. It holds the canonical values (`None`, `bool`, `int`,
`float`, `Decimal`, `str`, `bytes`, dates and times, `UUID`, `tuple`, `list`, `dict`), other records and
collections.

```python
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
```

Output:

```text
Pat Doe Globex ['555-0100'] 2500.00
DBObject is immutable; use with_(company=...) to create a new version
Globex -> Initech
the phone list is frozen
```

`with_` returns a new record with the changes and leaves the original as it was. A list or a dictionary given to a
record is stored frozen: it reads like a Python list, and refuses a change. A missing attribute reads as `None`
(`pat.fax` is `None`); `has_defined_attr("fax")` tells "absent" from "set to `None`" ([Ask the
database](#ask-the-database) uses it).

### 2. Realistic: the ERP's collections, and a change that others do not see

The ERP keeps its data in these collections:

| Collection | In the ERP | What it gives |
|---|---|---|
| `Dictionary` | persons by number, opportunities by number, groups by name | a map ordered by key; ordered iteration and key ranges |
| `Set` | the logins of a group | membership, `union`, `intersection`, `difference` |
| `List` | an activity log | positions, `append_last`, `insert_at`, `slice` |
| `HashDictionary` | permissions by `(login, group)` | a map kept in the order of its keys' hashes: lookups by key, no key order or ranges |
| `CountedSet` | how many opportunities reached each stage | a multiset: `count_of`, `total_count` |
| `RepeatedKeysDictionary` | several records under one key | a multimap |

The last but one is a [counted set](glossary.md): it remembers how many times each element was added, and
`total_count` is the sum. Chapter 5 shows why two transactions that count at the same moment do not refuse each
other. The block builds one of each that the ERP uses, and reads them back:

```python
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
```

Output:

```text
['Pat Doe', 'Lou Ray', 'Kim Wu']
['ann', 'bob'] True False
['import', 'first review'] manager
2 1 3
```

Every loop line reads `persons = persons.set_at(...)`: the answer is kept each time, which is the whole lesson of
the problem. `tr.new_dictionary()`, `tr.new_set()` and the others make an empty collection; `get_at` reads a
key, `in` tests membership, `values()` iterates in key order.

**A change returns a new collection.** Every mutator (`set_at`, `remove_at`, `add`, `append_last`, ...) returns a
new collection and leaves its receiver untouched. Whoever still holds the old one, a variable, another record, an
open transaction, keeps seeing exactly what it saw. This time Ann keeps the answers, and a report that Bob began
before her change runs on:

```python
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
```

Output:

```text
['ann', 'bob'] ['ann', 'bob', 'dee']
the reader still sees ['ann', 'bob']
a new transaction sees ['ann', 'bob', 'dee']
```

The group changed by **assigning** a new version: the new set into the dictionary, the new dictionary into the
root. A version you derive and never assign publishes nothing.

### 3. At an edge: the values that are refused

A record, a root and a collection accept only canonical values. Anything else is refused when the value is given,
not later at the commit, so the error points at the line that made it:

```python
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
```

Output:

```text
a Python set: refused (Field 'tags' of proto_db.core.dbobject.DBObject: Unsupported value type: set)
a set inside a dict: refused (Field 'meta' of proto_db.core.dbobject.DBObject: Unsupported value type: set)
a complex number: refused (Field 'ratio' of proto_db.core.dbobject.DBObject: Unsupported value type: complex)
an object of your own class: refused (Field 'owner' of proto_db.core.dbobject.DBObject: Unsupported value type: object)
a Python set as a root: refused (Root 'tags': Unsupported value type: set)
a list as a key of a Dictionary: refused (FrozenList is not an orderable key)
the record kept: ['555-0100']
a stored set is accepted: ['vip']
```

Why these are refused. Every canonical value has one stored form and one equality, which every program that
reads the space shares, whatever its code: that is what lets a later version be compared with an earlier one. A
Python `set` (or `frozenset`) has no stored form of its own; the stored set is `proto_db`'s `Set`, made with
`tr.new_set()`. An object of a class of your program means what that class's code says, and the database does
not have the code. Rather than guess, the database refuses.

A key is held to one more rule: it must have a place in the database's one order of values, because a
`Dictionary` keeps its keys in that order (and a `Set` its elements). That order ranks the kinds of value
(`None` before booleans, booleans before numbers, numbers before strings, then bytes, dates and times, `UUID`,
tuples, records and collections, and one kind chapter 3 introduces) and orders the values inside each kind. A list and
a dictionary are given no place in it: they are canonical values, so a record holds them, but they are not keys.
The rule is the database's, by decision (D17), not a property of lists: a Python list is ordered and comparable,
and Python refuses it as a key of a `dict` too, for its own reason (it is mutable). A tuple is a key, as long as
everything inside it is one: `(1, 2)` is accepted, `(1, [2])` is refused. A complex number is refused everywhere,
and a float NaN is a value but not a key, because it is not equal to itself.

The last two lines show the other side of the rule: a list given to a record is copied into the record's frozen
form when the record is built, so a later change to the program's own list does not reach the record.

## Structural sharing: what a new version costs

A new version is not a copy. The collections are balanced trees, and a change copies only the path from the
changed leaf to the root of the tree (path copying); every other subtree is shared, by pointer, between the old
version and the new one. On disk, an edit therefore writes a few nodes, not the collection. The block measures it
on a space of 10,000 persons:

```python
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
```

Sample output (one run on the machine this sample was taken on, an AMD Ryzen 5 5500U, CPython 3.14.6 free-threaded;
the byte counts vary slightly from run to run, because each version stores its commit time):

```text
10,000 persons: 2,257,332 bytes; one edit: 3,249 bytes (0.14 %)
```

The `assert` is what the chapter checks on every run: the edit wrote less than a fiftieth of what loading the
collection wrote. The edit cost about the height of the tree, not the size of the collection. Every collection is
an AVL tree (`proto_db/collections/avl.py`): a binary tree, two children per node, in which the heights of the two
subtrees of every node differ by at most one. Its height grows with the logarithm of the size, and a tree of
10,000 entries is 14 to 18 levels deep. Fourteen is the least any binary tree can manage: 13 levels hold at most
8,191 nodes, 14 hold 16,383. Eighteen is the most an AVL tree can reach, the bound of about 1.44 log2 n: the
sparsest AVL tree of 19 levels already needs 10,945 nodes. If you know ZODB: this is not a `BTree` with wide
buckets of many keys per node; each node holds one key, so a path is longer and each node written is small. It is also permanent: nothing is ever deleted, so a space grows with every edit it keeps.

## Why values are immutable

Immutability is the first design principle of `proto_db`, and most of what the following chapters show follows
from it:

* **Snapshots are free.** A transaction's base is a pointer to one version; nothing can change under it, so
  readers never block writers and never see half of a commit (chapter 5).
* **History is free.** Old versions are not overwritten, so "as of last Tuesday" is a read, and the versions of
  a record, each pointing at the one before, are its audit trail (chapter 6).
* **Caches never go stale.** A pointer names one content forever, so a decoded object can be shared by every
  transaction of the process, in every thread, with no invalidation.
* **Lookup structures cannot drift.** The structures that chapter 4 adds to a collection, to find its elements
  by an attribute without reading them all, are part of the collection and rebuilt along the same path as the
  change, so no version of a collection has one that disagrees with it.

The price is that a change is a new version, with the write cost measured above, and that a space keeps what it
wrote.

## Ask the database

What does a record hold, and what does it lack? How large is a collection? What did a collection hold at an
earlier version? The database answers from the values themselves:

```python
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
```

Output:

```text
Pat has a company: True | a fax: False | pat.fax reads None
a fax set to None is defined: True
groups: 2 | sales members: 3 | distinct stages: 2 of 3 counted
version 3: sales = ['ann', 'bob', 'dee']
version 2: sales = ['ann', 'bob']
version 1: sales = ['ann', 'bob']
```

- `has_defined_attr(name)` is true when the record holds the attribute, even with the value `None`; reading an
  attribute a record does not hold gives `None`, so the two cannot be told apart by reading.
- `len` of a collection is its number of entries; for a counted set it is the number of distinct elements, and
  `total_count` is how many were added in all.
- `db.history()` and `db.snapshot_at` (chapter 1) read the collection at every version: Dee entered the sales
  group at version 3. The commit of the problem and the one of example 1 assigned nothing, so they published no
  version: version 2 is the one example 2 built. Version 0, the empty database, has no root `groups`.

## The copy that drifts

A program that reads the persons often is tempted to keep a Python `dict` copy of them, loaded once, and to read
from it instead of the database. The copy is a second place that claims to hold the persons, and nothing keeps it
in step with the first:

```python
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
```

Output:

```text
the copy:   {0: 'Globex', 1: 'Initech', 2: 'Umbrella'}
the stored: {0: 'Globex', 1: 'Globex', 2: 'Globex'}
versions that held the copy: []
```

The copy missed Bob's move, and it holds an edit that no version of the database ever held: it is not the
persons of any moment. `proto_db`'s answer is to keep the collection itself. A `Dictionary` read from a
transaction is the persons of one known version, whole, and it cannot be changed under the program, so holding
it is never wrong about the version it came from; a new transaction gives the newer version. Reading it again is
cheap: the space keeps the objects it decoded and shares them between its transactions and threads, by storage
pointer, and since what a pointer names never changes, that cache needs no invalidation and is never stale.

## Exercises

**1. Keep the answer.** Add `"eve"` to the support group and create a group `"managers"` holding `"ann"`, in one
transaction. Chain the changes: each is made on the answer of the one before, and the last answer is assigned to
the root.

Solution.

```python
def regroup(tr):
    groups = tr.get_root_object("groups")
    groups = groups.set_at("support", groups.get_at("support").add("eve"))
    groups = groups.set_at("managers", tr.new_set().add("ann"))
    tr.set_root_object("groups", groups)
db.run(regroup)

tr = db.new_transaction()
print({name: sorted(members) for name, members in tr.get_root_object("groups").items()})
tr.abort()
```

Output:

```text
{'managers': ['ann'], 'sales': ['ann', 'bob', 'dee'], 'support': ['cy', 'eve']}
```

The groups come back in key order, because a `Dictionary` is ordered by key.

**2. Count the stages.** Build a counted set from the stages `lead, lead, qualified, won, lead`. Print how often
`lead` was counted, the number of distinct stages and the total. Then remove one `lead` and show that the counted
set you started from is unchanged.

Solution.

```python
tr = db.new_transaction()
stages = tr.new_counted_set()
for stage in ("lead", "lead", "qualified", "won", "lead"):
    stages = stages.add(stage)
fewer = stages.remove("lead")
print("lead:", stages.count_of("lead"), "| distinct:", len(stages), "| total:", stages.total_count)
print("after one removal:", fewer.count_of("lead"), "| the first still says:", stages.count_of("lead"))
tr.abort()
```

Output:

```text
lead: 3 | distinct: 3 | total: 5
after one removal: 2 | the first still says: 3
```

**3. An old value stays whole.** Keep the persons dictionary of the current version in a variable, then commit
two changes: Kim Wu moves to Initech, and a fourth person, Ada Moss of Hooli, is added. Show that the variable
still holds three persons, with Kim at Globex, and that a new transaction sees four.

Solution.

```python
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
```

Output:

```text
kept: 3 Globex | now: 4 Initech
```

The variable is the dictionary of one version, and nothing that is committed later can change it.

The last block closes the space this chapter opened and removes its directory:

```python
space.close()

os.chdir(home)
workdir.cleanup()                                     # removes only the directory this chapter created
print("closed and cleaned up")
```

Output:

```text
closed and cleaned up
```

## What this does not do

- **No change in place, and no warning.** A change whose answer is dropped is lost silently: nothing tracks which
  values a program derived, and a commit with nothing assigned simply publishes nothing. `committed_version` being
  `None` is the only sign.
- **The list of values is closed.** Python sets, objects of the program's own classes and other types are refused;
  there is no hook to store an arbitrary Python object. Chapter 3 shows how the ERP describes its own kinds of
  thing to the database.
- **A list or a dictionary inside a record is part of the record.** Changing one element of it means a new record
  with a new list; it is not a collection with its own tree. Data that grows or changes element by element belongs
  in a `List`, a `Set` or a `Dictionary`.
- **Nothing is deleted.** Every version keeps the nodes it wrote, so the cost of an edit, measured above, stays on
  disk. Chapter 7 shows what a space holds.
- **A record checks nothing about its attributes.** Any name, any canonical value; chapter 3 adds the checks.

The reference pages: [the values and their order](../source/concepts.rst), [immutability in the design
guide](../source/design-guide/immutability.rst); the decision on the value model and its rank order is D17 in
[decisions.md](../decisions.md).

## What to take away

- A stored value never changes: `with_` and every collection mutator return a new value. Keep the answer, and
  assign the last one to the root.
- A dropped answer changes nothing and raises nothing; a commit with nothing assigned publishes no version.
- Only canonical values are stored; anything else is refused at the line that gave it.
- A new version shares every unchanged node with the old one: an edit costs a path through the tree, not the
  collection, and the old version stays whole for whoever holds it.

Depth: [modelling data](../source/tutorials/modelling-data.rst) (records, collections and values),
[immutability in the design guide](../source/design-guide/immutability.rst).

Next: [3. Modelling](03-modelling.md)
