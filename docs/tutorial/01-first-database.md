# 1. Install and first database

[Tutorial](README.md) · [Glossary](glossary.md) · previous: [0. The ideas, before the code](00-the-ideas.md) ·
next: [chapter 2](02-values-and-collections.md)

The tutorial builds a small ERP: users Ann, Bob and Cy, the groups they belong to, the persons the company deals
with and its opportunities. It is a model only, with no ERP features. This chapter stores its first two facts, the
company (its name and currency) and the list of the users' logins, and answers the first question any application
meets: **where does its state live, so that it outlives the program, can be read while someone else writes it,
and is never seen half written?**

## The problem

The obvious way is to keep the state in the program's memory, a Python `dict`, and to save it to a JSON file
after each change:

```text
state = {"company": {"name": "ACME", "currency": "ARS"}, "logins": ["ann", "bob"]}
json.dump(state, open("erp.json", "w"))
```

It works for one program on a quiet day. Three things go wrong as soon as the ERP is used:

- **A crash in the middle of a save.** Opening the file for writing empties it first. A program that dies
  after writing half of the new text leaves a file that is neither the old state nor the new one, and the
  next start cannot read it. Yesterday's state is gone too.
- **Two writers.** Ann's program and Bob's program each load the file, each make a change, each save. The
  second save writes the whole state as Bob loaded it, so Ann's change disappears, and nobody is told. A
  reader that loads the file while a writer is saving it may read half of it.
- **No way back.** The file holds only the latest state. "What was the currency yesterday?" has no answer,
  unless the program also keeps copies by hand.

Each of these has a known repair (write a temporary file and rename it, lock the file, keep dated copies), and
each program that keeps its state this way has to rediscover and get right all of them. [The copy that
drifts](#the-copy-that-drifts), near the end of this chapter, runs the first two.

**The idea, in plain words.** Keep the state in a store that never overwrites what it holds. A change is
prepared aside, against one fixed reading of the state that nobody else's change can disturb, and is then
published in one step as a whole new state, or not at all. Published states stay, so an old one can still be
read. And a writer whose change was prepared on a state that someone else changed meanwhile is told so, instead
of silently erasing the other change.

**Its name.** `proto_db` organises that store with four nouns:

* An [object space](glossary.md) (`ObjectSpace`) owns one [storage](glossary.md), the place where the states
  are kept: memory, or a directory of files.
* A [database](glossary.md) (`Database`) is a named set of [roots](glossary.md) inside the space. A root is a
  name bound to a stored value: a [record](glossary.md) (an object with named attributes), a list, a number.
  Everything stored is reached from a root.
* A [transaction](glossary.md) (`Transaction`) is the change prepared aside: it reads one committed state, its
  [base](glossary.md), and collects the changes it wants to make. It is an ordinary object: it is not tied to
  a thread, and several can be open at once.
* A [version](glossary.md) is one published state. A [commit](glossary.md) publishes the transaction's
  changes as a new version of the database, which shares everything unchanged with the version before; an
  [abort](glossary.md) drops them. Nothing is overwritten, so the database's [history](glossary.md), the list
  of its versions, stays readable, and a [snapshot](glossary.md) reads any one of them.

When the commit finds that something the transaction relied on was changed by another commit since its base, it
refuses: that refusal is a [conflict](glossary.md), and the work is done again on the newer version.

**If you know SQL or an ORM.** A transaction, a commit and an abort (`ROLLBACK`) mean what you expect, and a
conflict is close to a serialization failure. The likeness stops in four places. There is no server: the object
space is a library object inside your program. A root is not a table: it holds any one value, a record or a
whole collection. A transaction is not bound to a connection: it is a value you pass around. And every
committed version stays readable, where a relational database keeps only its current state.

**If you know ZODB.** The object space, the database and the named roots will look familiar. The difference is
in the change: in ZODB a persistent object is changed in place and `transaction.commit()` writes the objects that
changed; in `proto_db` a stored value never changes, and a change is a new value that the program stores
explicitly with `set_root_object`. Chapter 2 shows what that means.

## Install

`proto_db` needs Python 3.12 or later. The tutorial's scripts are in a clone of the repository
(`examples/tutorial/`), not in the installed package. Until 2.0.0 is final the published versions are release
candidates, so `pip` needs `--pre`:

```text
pip install --pre proto_db
```

`import proto_db` imports no optional package and starts no thread. The extras (`vectors` for chapter 9,
`parquet`, `s3`, `gcs`, `hnsw`) are listed in the [README](../../README.md#installation).

## Examples

### 1. Simple: a first transaction

The block opens a space in memory, creates the database `erp`, and commits the two facts in one transaction:

```python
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
```

Output:

```text
ACME ARS ['ann', 'bob']
```

Line by line:

- `ObjectSpace(MemoryStorage())` makes a space whose storage is the process's memory: nothing outlives the
  program, which is what a first example wants. Example 3 puts the same space on disk.
- `space.new_database("erp")` creates an empty database and returns it; `db.new_transaction()` begins a
  transaction on its newest version.
- `tr.new_object(...)` makes a record (a `DBObject`) and `tr.new_list()` an empty list. A record is
  immutable, and so is the list: `append_last` returned a new list, which is the one stored. Chapter 2
  explains why.
- `tr.set_root_object(name, value)` binds a root to a value in this transaction; `tr.get_root_object(name)`
  reads it (`None` for a root that does not exist).
- The `with` block commits when it ends. The second transaction only reads, so it ends with `tr.abort()`:
  it has nothing to publish.

**The life of a transaction.** A transaction goes through four steps, and the `with` block above hid three of
them:

1. **Begin.** `db.new_transaction()` takes the newest committed version as its base. Everything the
   transaction reads comes from that base, whatever other transactions commit meanwhile.
2. **Read and write.** `get_root_object` reads the base; `set_root_object` records a change. Nothing is
   visible to anyone else yet.
3. **Commit** (`tr.commit()`) checks that what the transaction relied on still holds (chapter 5 shows exactly
   what it checks) and publishes a new version. **Abort** (`tr.abort()`) drops the changes. A transaction that
   only read should be aborted: it has nothing to publish.
4. **Done.** A committed or aborted transaction accepts no more operations.

The same steps written out, with an exception that aborts the second transaction:

```python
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
```

Output:

```text
active: True
active after commit: False | version 2
a finished transaction refuses work: ProtoUserError
currency: USD
```

`with_(currency="USD")` returns a new record with that attribute changed (chapter 2). `is_active` is true until
the transaction commits or aborts. `committed_version` is the number of the version the commit published: the
empty database that `new_database` created is version 0, the first commit made version 1, and this one made
version 2. The exception inside the `with` block aborted its transaction, so the euro never reached the database.

### 2. Realistic: two users at once, and `Database.run`

Ann changes the company's currency while Bob, in another transaction begun at the same moment, corrects its
name. Both transactions read the same base; Ann commits first:

```python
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
```

Output:

```text
Bob's commit is refused: the company changed since his base
Bob's transaction is active: False
ACME BRL
```

Bob's new record was built from the company as his base held it, with the old currency. Publishing it would
have erased Ann's change, exactly as the second JSON save did. The commit refused it with
`ProtoConflictError`, a conflict, and ended the transaction; the database still holds Ann's version. The
remedy for Bob is to do the work again on the newest version, which now holds Ann's currency.

Doing it again is so common that the database does it for you. Most application code writes a transaction as a
[transaction function](glossary.md), a function of one transaction, and hands it to `Database.run`. `run` opens
a transaction, calls the function, commits, and returns what the function returned. When the commit meets a
conflict, `run` calls the function again on a fresh base, up to `retries` times (10 by default). The function
may therefore run more than once, so it should do nothing but read and write through the transaction it is
given.

```python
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
```

Output:

```text
logins now: 3
ACME SA BRL ['ann', 'bob', 'cy']
```

Both changes are in: Bob's name and Ann's currency. Chapter 5 shows what, exactly, a commit compares, and why
two transactions that change different things both commit.

### 3. At an edge: on disk, closed and reopened

`FileStorage` keeps a space in a directory. The code is the same; only the storage changes. The edge is the
program's end: a space is closed, and another run of the program, or another program, opens the directory
again and finds the commits there. The first open says `create=True`, because the space does not exist yet; a
later open leaves it out, so a mistyped path is refused instead of starting an empty space. Opening a database
that does not exist, and creating one twice, are refused.

```python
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
```

Output:

```text
['erp']
ACME
refused: Database 'crm' does not exist
refused: Database 'erp' already exists
```

`space.close()` releases the space's files; a space that is closed refuses further work. Closing writes nothing
more: a commit that returned has already reached the disk. By default `FileStorage` forces the commit's data
and then the file that names the newest version to the disk (`fsync`) before the commit returns, and it
replaces that file in one step, so a crash leaves either the previous version or the new one, never half of
one. Chapter 7 kills a process in the middle of a commit to show it, and shows the cheaper modes and what each
one risks.

The space works in a temporary directory of its own, so nothing is left behind; the last block of the chapter
closes it and removes the directory. An application passes the path where its space lives.

## Ask the database

The database answers questions about itself, with no bookkeeping by the program. Which databases does the space
hold? Which versions does a database have? What did the transaction I just committed publish? What did the
database hold at version 1?

```python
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
```

Output:

```text
databases: ['erp']
versions, newest first: [5, 4, 3, 2, 1, 0]
roots of the newest version: ('company', 'logins')
version 1 held ARS ['ann', 'bob']
a snapshot is read-only
that commit published version 6
a transaction that only read published: None
```

- `space.list_databases()` gives the names of the space's databases, sorted.
- `db.history()` lists the versions, newest first, as entries. Each has its `version` number, its
  `committed_at` time and its `root_names`. Version 0 is the empty database that `new_database` created; the
  commits so far made versions 1 to 5 (the refused commit of Bob made none).
- `db.snapshot_at(entry)` opens one version as a snapshot. It holds the whole database as it was at that
  version, every root, and it is read-only: it cannot commit, and a write raises `ProtoUserError`.
- `tr.committed_version` is the version a commit published, or `None` when the transaction published nothing
  (it aborted, it failed, or it only read).

Chapter 6 builds on this: reading the database as it was at any moment, and following the versions of one
record.

## The copy that drifts

The state kept in the program's memory and written to a file by hand is a copy: the true state is the file, and
each running program holds its own copy, which drifts from the file and from the other programs' copies. The
block runs the first two failures of [the problem](#the-problem), in the chapter's temporary directory:

```python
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
```

Output:

```text
after both saves: {'company': {'name': 'ACME', 'currency': 'ARS'}, 'logins': ['ann', 'bob', 'cy']}
after the crash: the file cannot be read, and the old state is gone
```

Ann's currency is lost with no error, and the half-written save destroyed the only state there was. `proto_db`
keeps no copy of the state in the program: each transaction reads one version from the storage, and each commit
publishes a whole new version or nothing. The same two changes, as two transactions on one base:

```python
ann, bob = db.new_transaction(), db.new_transaction()
ann.set_root_object("company", ann.get_root_object("company").with_(currency="USD"))
bob.set_root_object("logins", bob.get_root_object("logins").append_last("eve"))
ann.commit()
bob.commit()
tr = db.new_transaction()
print(tr.get_root_object("company").currency, list(tr.get_root_object("logins")))
tr.abort()
```

Output:

```text
USD ['ann', 'bob', 'cy', 'dee', 'eve']
```

Both changes are in. They touched different roots, so neither commit had to be refused; had they changed the
same thing, the second would have been refused, as Bob's was in example 2, not silently lost. A crash in the
middle of a commit leaves the previous version, whole (example 3, and chapter 7).

## Exercises

**1. Who added a login, and in which version?** Use `Database.run` with the transaction function `add_login`
of example 2 to add `"fay"`. Then walk `db.history()` and find the oldest version whose `logins` contain
`"fay"`; check that it is the version the commit published.

Solution.

```python
db.run(add_login("fay"))
holding = [entry.version for entry in db.history()
           if "logins" in entry.root_names and "fay" in db.snapshot_at(entry).get_root_object("logins")]
print("versions holding fay:", holding, "| first:", min(holding))
print("it is the newest:", min(holding) == db.history()[0].version)
```

Output:

```text
versions holding fay: [9] | first: 9
it is the newest: True
```

Version 0, the empty database, has no root `logins`: `root_names` says so before the snapshot is read. `history()`
and `snapshot_at` need no transaction: reading an old version never interferes with writers.

**2. An abort leaves no trace.** Begin a transaction, replace the company with a record named `"Initech"`,
abort it, and show that the number of versions did not change and that the company is still ACME SA.

Solution.

```python
before = len(db.history())
tr = db.new_transaction()
tr.set_root_object("company", tr.new_object(name="Initech", currency="ARS"))
tr.abort()
print("versions before and after:", before, len(db.history()), "| published:", tr.committed_version)
tr = db.new_transaction()
print("company:", tr.get_root_object("company").name)
tr.abort()
```

Output:

```text
versions before and after: 10 10 | published: None
company: ACME SA
```

**3. Yesterday, on disk.** On the space of example 3 (`reopened`), change the currency to `"USD"` and then to
`"EUR"`, in two commits. Close the space, open the directory again, and read the currency of the newest version
and of the version before the two changes.

Solution.

```python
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
```

Output:

```text
[3, 2, 1, 0]
now: EUR | before the changes: ARS
```

The history survived the close: the old versions are in the directory, not in the program's memory.

The last block closes the spaces this chapter opened and removes its directory:

```python
again.close()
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

- **No server, no network.** `proto_db` is a library: the program that opens a space runs the database
  inside its own process. There is no port to connect to; another program reaches the data only by opening
  the same storage.
- **No SQL.** Questions are asked in Python: chapter 4 builds queries over collections.
- **One machine per file space.** Several processes on one machine may open the same directory: each new
  transaction reads the newest version from the disk, and commits take turns on an operating-system lock of
  the file `space.lock`, held only while a commit is checked and published. Between machines, over a network
  file system, that lock is only as reliable as the file system's own locking; how several machines write one
  space safely is the subject of chapter 10. A `MemoryStorage` lives and dies with its
  process.
- **Nothing is deleted.** Every version stays, so a space grows with every commit it keeps. Chapter 7 shows
  what a space holds and how to back it up.
- **A record checks nothing.** It holds whatever attributes it is given; nothing here says which attributes a
  company must have. Chapter 3 describes the business to the database, which then checks it.

The reference pages: [concepts](../source/concepts.rst), [durability](../source/durability.rst) (what a file
storage does on a commit, and how several processes share a directory), and the decisions on the file storage
in [decisions.md](../decisions.md).

## What to take away

- An object space owns a storage; a database is a named set of roots; a root names one stored value.
- A transaction reads one base and collects changes; a commit publishes them all as a new version, or none;
  an abort drops them. A transaction that only read is aborted.
- A commit that would erase a change made since its base is refused (a conflict); `Database.run` redoes a
  transaction function on the newest version.
- Nothing is overwritten: `history()` lists every version, and `snapshot_at` reads any of them.

Depth: [getting started](../source/tutorials/getting-started.rst) and the [concepts](../source/concepts.rst).

Next: [chapter 2](02-values-and-collections.md), the records and collections themselves, and why they never change.
