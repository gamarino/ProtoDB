# 7. Durability and operations

[Tutorial](README.md) · [Glossary](glossary.md) · previous: [6. Time](06-time.md) · next: [8. Extensible models](08-extensible-models.md)

Chapters 1 to 6 used the ERP as its users see it: Ann, Bob and Cy read and commit, and the history keeps every
version. This chapter is for the person who runs it. It answers the questions an operator is asked on a bad day:
**what is on the disk after a crash, what did a returned commit promise, and how do you know that a backup is
good?** It ends with what a format version is, and what an upgrade to the current release means.

## The problem

Bob closes deal 7 and presses "save". Half way through his commit, the power goes out. When the machine comes
back, three questions need an answer before anyone works again. Is deal 7 won or not? Did the half-written
commit leave something on the disk that the next reader will take for data? And if the files are damaged, is
last night's copy of the directory a backup, or only a copy?

The obvious design answers none of them well. A program that rewrites its data file in place, record by record,
can stop between two records: the file then holds half of Bob's commit, and nothing on the disk says which half.
Databases that work this way keep a journal of what they were about to do, a write-ahead log, written and forced
before the data, and replay it at start-up. That works, and is well proven; but it is a second structure that
must be kept in step with the data, and read back after every crash. And a copy of a directory that nobody ever
opened proves only that some bytes were copied.

**The idea, in plain words.** Never change a byte that a reader may already rely on. A commit appends its new
records to the end of a file that only its own process writes. Then it makes sure those records are on the disk.
Only then does it replace one small file, the one that says where the newest version starts, and it replaces it
in one step, by writing a new file and renaming it over the old one. That rename is the moment the new version
exists. Before it, no reader can see Bob's commit; after it, every reader sees all of it. Whatever a crash
leaves after the last rename is bytes nothing points at, and they are never read. Every record also carries a
short fingerprint of its bytes, so a record damaged later, by the disk or by hand, is noticed when it is read
instead of being taken for data.

How sure "on the disk" is, is a choice: the operating system keeps written data in memory for a while, and only
an explicit request makes it write the data to the device and wait. Asking costs time on every commit.

**Its name.** The fingerprint is a [**checksum**](glossary.md) (a CRC32). How far a file storage goes to put a
commit on the device before it returns is its [**durability mode**](glossary.md). The file that only its own
process appends to is a [**segment**](glossary.md). The small file is the [**root record**](glossary.md),
`space.root`, and the number it carries, which tells readers and writers which rules the space follows, is its
[**format version**](glossary.md).

**If you know SQL or an ORM.** A relational database also refuses to report a commit before it is durable.
PostgreSQL's `synchronous_commit = off` trades some of that away safely: a crash loses the last few commits, and
the database still starts. The `flush` mode here is that trade: a power loss can lose the last commits, and the
space still opens, at an earlier commit (below). The `none` mode is closer to PostgreSQL's `fsync = off`. The
likeness also stops at recovery: there is no write-ahead log to replay and no recovery step at start-up. Opening
a space reads the last published root record; that is all. (The machines that vote in chapter 10's
several-machine mode keep a small log of their own, of the promises they made; it holds no data.)

## Examples

### 1. Simple: how a version is published

The chapter works in a temporary directory of its own, removed at its end. To look at the files a space is made
of afterwards, run it with `PROTO_DB_TUTORIAL_KEEP=1` in the environment: the directory is then kept, and
`workdir.name` is its path.

`FileStorage(path)` opens the space in the directory `path`, and refuses a path that holds none;
`FileStorage(path, create=True)` starts a new space there when there is none, creating the directory if needed.
`storage.read_root()` answers the root record the directory holds now: its format version, the segment file and
the offset at which the newest version starts, and its [**epoch**](glossary.md), a counter of the space that every
published root raises by one:

```python
import os
import signal
import subprocess
import sys
import tempfile
import time

from proto_db import FileStorage, ObjectSpace

keep = bool(os.environ.get("PROTO_DB_TUTORIAL_KEEP"))   # set it to keep the files for inspection
workdir = tempfile.TemporaryDirectory(prefix="proto_db-tutorial-", delete=not keep)
home = os.getcwd()
os.chdir(workdir.name)                                # its files stay out of yours

storage = FileStorage("first-space", create=True)
space = ObjectSpace(storage)
db = space.new_database("erp")
before = storage.read_root()
with db.new_transaction() as tr:
    tr.set_root_object("closed", 1)
after = storage.read_root()
print("files:", sorted("<uuid>.seg" if name.endswith(".seg") else name for name in os.listdir("first-space")))
print("durability:", storage.durability, "| format version:", after.version,
      "| epoch:", before.epoch, "->", after.epoch, "| same segment:", before.segment == after.segment,
      "| starts further on:", after.offset > before.offset)
space.close()
```

Output:

```text
files: ['<uuid>.seg', 'space.lock', 'space.root']
durability: fsync | format version: 7 | epoch: 1 -> 2 | same segment: True | starts further on: True
```

A space is a directory of plain files:

* `<uuid>.seg`, a **segment**: records appended one after another, each with its checksum. A process writes
  only to segments it created, and never rewrites a byte of one.
* `space.root`, the root record: the format version, where the newest version starts, and the epoch. It is
  replaced as a whole, never edited.
* `space.lock`, which only carries the lock that orders the commits of several processes.

Creating the database was the first commit (epoch 1); setting `closed` was the second (epoch 2). The commit
appended its records to the same segment, after the ones already there, and then replaced `space.root` with a
record that points further on.

The epoch is not the version of chapter 6. The version counts the commits of one database; the epoch counts the
roots published in the whole space. A space that holds two databases raises its epoch for a commit to either.
And commits that threads of one process make at the same moment are published together, under one root (a
group commit): each keeps its own version, and the epoch rises by one for all of them.

In order, a commit on a `FileStorage` does this:

1. it appends its records to its own segment;
2. it takes the lock and reads the newest published root. If another commit was published since its
   transaction started, it checks what that commit changed against what this one relied on, and reapplies its
   changes on the newest version, as chapter 5 showed; the records this adds are appended too;
3. it makes all its records durable, as far as the durability mode asks;
4. still under the lock, it writes the new root record, with the epoch one higher, to `space.root.tmp`, forces
   it to the disk, renames it over `space.root`, and forces the directory to the disk, so the rename itself is
   durable.

Data always reaches the disk before the root that refers to it. The durability mode says what "durable" means
in step 3, and whether the root's own writes are forced:

| Mode | The commit waits for | Survives a process kill | Survives a power loss |
|---|---|---|---|
| `fsync` (default) | the segment data forced to the device, then the root file and the directory | yes | yes |
| `flush` | the segment data and the new root file forced to the device; not the rename | yes | no: the space opens at an earlier commit |
| `none` | nothing | not promised | no |

`FileStorage(path, durability="flush")` chooses a mode, and `storage.durability` answers it.

What `flush` saves is the last step: the rename is not forced, so the commit does not wait for the directory.
After a power loss the file system may have kept an older `space.root`, from a commit some seconds earlier; the
commits after it are lost, although they had returned. Whichever root survives, the records it names were forced
before it, so the space opens, at that commit, and every version up to it reads whole. (Before decision D127 this
mode forced the root and not the records, so a power loss could leave a root naming records the disk never
kept, and the whole space refusing to open.) So use `fsync` for data you cannot afford to lose, and `flush` where
losing the last few seconds of commits is acceptable, such as a bulk load you can resume. `none` is for tests.

`none` forces nothing, not even the root's rename. In this release every mode hands the records to the
operating system before it replaces the root, so a process kill in `none` mode has in practice left a sound
space too; but that is not promised, and the crash tests do not check it.

What `fsync` costs is a property of the device. Each commit waits for its flushes under the space's one lock;
commits that threads of one process make at the same time share them (the group commit above), commits of
separate processes do not. The [operations tutorial](../source/tutorials/operations.rst) measures the cost on the
machine that builds the docs, and [performance](../source/performance.rst) has the measured rates by mode and by
number of writers.

So, for Bob in the default mode: if the power failed before the rename reached the disk, his commit does not
exist, and deal 7 is as it was; if it failed after, his commit exists whole. If it failed between the rename and
the moment his program heard back, the commit exists although his screen never said so: after a crash, the way
to learn whether a commit happened is to read the database, not to trust what the client last saw.

### 2. Realistic: a writer killed in the middle of its commits

The block starts a second Python process that commits in a loop, with two roots that must always agree, kills it
with `SIGKILL` in the middle of its work, and opens what it left (POSIX only: `SIGKILL` does not exist on
Windows):

```python
WRITER = """
import sys
from proto_db import FileStorage, ObjectSpace
space = ObjectSpace(FileStorage("crash-space", create=True))
db = space.new_database("erp")
i = 0
while True:
    with db.new_transaction() as tr:              # the count and the list must always agree
        tr.set_root_object("closed", i)
        tr.set_root_object("log", tr.new_list().append_last(i))
    if i == 20:
        print("committing", flush=True)
    i += 1
"""
env = dict(os.environ, PYTHONPATH=os.pathsep.join(sys.path))
writer = subprocess.Popen([sys.executable, "-c", WRITER], stdout=subprocess.PIPE, text=True, env=env)
assert writer.stdout.readline() == "committing\n"     # at least 21 commits are published
time.sleep(0.2)
writer.send_signal(signal.SIGKILL)                    # no clean-up, no close: a crash
writer.wait()

space = ObjectSpace(FileStorage("crash-space"))
tr = space.open_database("erp").new_transaction()
closed, log = tr.get_root_object("closed"), list(tr.get_root_object("log"))
print("killed by", signal.Signals(-writer.returncode).name, "| the two roots agree:", log == [closed],
      "| at least 21 commits:", closed >= 20)
tr.abort()
space.close()
```

Output:

```text
killed by SIGKILL | the two roots agree: True | at least 21 commits: True
```

The writer was killed between two arbitrary instructions, perhaps half way through writing a record. Opening
the space read the last root that was published, a complete commit; anything written after it is ignored.
There is no recovery step to run and no log to replay. The lock the killed process may have held is an
[**advisory lock**](glossary.md) of the operating system (`flock` on POSIX): a lock that only the programs that
ask for it respect, and that the system releases when the process ends, so the next writer goes on at once. The
half-written bytes stay at the end of the dead process's segment: no process ever appends to a segment it did
not create, so nothing is ever written after them.

### 3. At an edge: damage is loud

A crash leaves bytes that nothing points at. Damage is different: a byte changed inside something that is
pointed at. A damaged root record is refused; it never opens as an empty database. The block flips one byte of
the root record of a copy of the crashed space:

```python
import shutil

from proto_db import ProtoCorruptionError, ProtoValidationError

shutil.copytree("crash-space", "erp-damaged")
with open(os.path.join("erp-damaged", "space.root"), "r+b") as f:
    f.seek(10)
    byte = f.read(1)
    f.seek(10)
    f.write(bytes([byte[0] ^ 0xFF]))                  # flip one byte of the root record
try:
    FileStorage("erp-damaged")
except ProtoCorruptionError as error:
    print("refused:", type(error).__name__)

shutil.copytree("crash-space", "erp-rootless")
os.remove(os.path.join("erp-rootless", "space.root"))    # a copy that lost its root record
for path in ("erp-rootless", "erp-damgaed"):             # and a mistyped path
    try:
        FileStorage(path)
    except ProtoValidationError as error:
        print("refused:", type(error).__name__, "|", str(error).split(" (")[0].split(": ", 1)[1])
print("erp-damgaed created:", os.path.exists("erp-damgaed"))
```

Output:

```text
refused: ProtoCorruptionError
refused: ProtoValidationError | it holds no space.root
refused: ProtoValidationError | it does not exist
erp-damgaed created: False
```

Opening checks the checksum of the root record and of the record it points at, and refuses a damaged or
truncated one. A *missing* `space.root` is refused too, as no space at all: a copy that lost its root record, or
a mistyped path, never opens as an empty database, and nothing is created (decision D129). Only
`FileStorage(path, create=True)` starts a new space where there is none. A record damaged inside a segment is found when it is read, by its checksum, and
raises `ProtoCorruptionError` naming the record. Opening does not read every record, so a space
can open and still hold a damaged record that no one has read yet: the next section shows how to look for one.
There is no repair tool: restore the backup.

## Ask the database

"Is this space sound?" is a question the space answers itself. `proto_db.tools.verify` (also
`python -m proto_db.tools.verify <directory>`) decodes every record reachable from the root, every version of
every database, and checks the checksums. It checks that each record of the current format is in its canonical
encoding, the one exact byte form the format allows for that value, so a record that decodes but was written
in another form, by a faulty writer, is reported. It validates every collection and index. It never writes: it
reads one published root, so it can run beside writers, and its time grows with the whole history, not with
the current data. `verify(path)` answers a report and a list of failures, empty when everything was sound:

```python
from proto_db.tools.verify import verify

import erp_app

space = ObjectSpace(FileStorage("erp-space", create=True))
db = space.new_database("erp")
erp_app.seed(db, opportunities=300)
erp_app.advance(db, 7, "won", "bob")
print("databases:", space.list_databases(), "| versions:", [entry.version for entry in db.history()])
space.close()

report, failures = verify("erp-space")
print("root record version:", report["root"]["version"], "| collections:", report["collections"],
      "| failures:", failures)
print("roots:", [name for name, _ in report["databases"]["erp"]["roots"]])
```

Output:

```text
databases: ['erp'] | versions: [2, 1, 0]
root record version: 7 | collections: 13 | failures: []
roots: ['groups', 'opportunities', 'persons']
```

`erp_app.seed` created the database (version 0) and stored the ERP's users, groups, persons and 300
opportunities (version 1); `advance` moved deal 7 to "won" for Bob (version 2). `collections` counts every
distinct collection object `verify` reached and validated: the database's own tables of roots and cells in each
version, as well as the application's. A collection that no commit changed is shared by the versions and
counted once, so the figure is not one per root. `roots` lists the roots of the newest version.

Now the case opening cannot see. The block copies the space and flips one byte in the middle of its segment,
then opens the copy and runs `verify` on it:

```python
shutil.copytree("erp-space", "erp-rotten")
segment = next(os.path.join("erp-rotten", name) for name in os.listdir("erp-rotten") if name.endswith(".seg"))
middle = os.path.getsize(segment) // 2
with open(segment, "r+b") as f:
    f.seek(middle)
    byte = f.read(1)
    f.seek(middle)
    f.write(bytes([byte[0] ^ 0xFF]))                  # one damaged byte, inside some record

FileStorage("erp-rotten").close()                     # opening reads the root and its first record only
report, failures = verify("erp-rotten")
print("opened: True | verify found damage:", bool(failures),
      "| reported as:", sorted({line.split(": ")[1] for line in failures}))
```

Output:

```text
opened: True | verify found damage: True | reported as: ['ProtoCorruptionError']
```

Each failure is a line `FAILED <where>: <exception class>: <message>`, and `verify` goes on with the next record,
so one run lists every failure it can reach. Run `verify` on a restored backup, and on a space another
implementation wrote, before trusting it. A record of an application type the process cannot import is read as
an opaque atom, its stored fields without the class that would give them behaviour, and listed under
`report["opaque_types"]`: not a failure, but usually a missing import.

## Format versions and upgrading

The `root record version: 7` that `verify` printed is the space's format version. The numbers this code knows
are in `proto_db.storage.format`:

```python
from proto_db.storage import format as fmt

print("reads:", sorted(fmt.READABLE_FORMAT_VERSIONS), "| highest:", fmt.FORMAT_VERSION)
print("a segment is written at", fmt.WRITE_FORMAT_VERSION, "unless a feature needs more:", fmt.FEATURE_VERSIONS)
print("a root record is written at", fmt.ROOT_WRITE_VERSION, "at least")
with open(segment.replace("erp-rotten", "erp-space"), "rb") as f:
    print("this space's segment:", fmt.segment_header_version(f.read(fmt.SEGMENT_HEADER_SIZE)))
```

Output:

```text
reads: [2, 3, 4, 5, 6, 7, 8, 9] | highest: 9
a segment is written at 4 unless a feature needs more: {'parents': 5, 'registry': 5, 'catalog': 6, 'preconditions': 7, 'semantic_evolution': 8, 'agent_ready': 9}
a root record is written at 7 at least
this space's segment: 4
```

A writer marks each segment, in its header, with the version its records need: a record that needs a higher
version than the segment it would go to starts a new segment. It marks the root record with the highest of the
versions it wrote, never lower than the root it replaces. The plain ERP records of this chapter need nothing
added after version 4, so their segment is version 4. Every root record is at least 7. Version 7 marks the
commit checks of chapter 5. A program older than those checks would let the last writer win; it refuses a
version-7 space instead of writing it. Version 8 is written once a space holds a record of the newer parts of
the semantic model (statements about the model, declared migrations, the attribution of commits of chapter 6,
unknown values, and the rest the [semantic model tutorial](semantic-model/README.md) teaches); from then on
every root of that space is at least version 8. Version 9 is written once a space holds a record of the agent-ready
parts of the semantic model (a type's scope, a rule's stated hint, a commit's authenticated author, semantic
chapter 16); a space that holds none of them is written as before.

What an upgrade means. The rule is short: a format version only goes up, so back up before the first commit by
a newer release. The details below matter only for a space an older release wrote. They are those of `2.0.0rc6`
(released 2026-12-13); `2.0.0rc7` (released 2026-12-30), the code these chapters run, writes what `2.0.0rc6` writes until a space
holds a record of format 9.

* **Opening an older space needs no migration.** A space whose root is version 2 to 6 (written by `2.0.0rc4` or
  earlier) opens as it is; no segment or record is rewritten. Its first commit by this code writes a version-7
  root. A space of `2.0.0rc5` (version 7) opens as it is too.
* **Every step up is one-way.** Once a space holds a version-7 root, `2.0.0rc4` and earlier refuse it. Once it
  holds a version-8 root, `2.0.0rc5` refuses it, with `ProtoNotSupportedError` (the error for a format or a
  feature the running code does not support), and once it holds a version-9 root, `2.0.0rc6` refuses it the same
  way. A space that never stores a record of the newer semantic model stays at version 7, and `2.0.0rc5` keeps
  opening it.
* **Back up first.** Copy the closed space, restore the copy and verify it (below) before the first commit by a
  newer release, if you may need to go back.
* **Several machines** running one space (chapter 10) speak a protocol whose version is 17 in `2.0.0rc6` and 18
  in `2.0.0rc7`; machines of different protocols (`2.0.0rc5` speaks 16) do not exchange messages. There is
  no rolling upgrade: stop every machine, upgrade them all, and start them again.
* **protoBaseST**, the Smalltalk implementation of the format, says in its README that its 0.6.0 reads formats
  2 to 8 and writes as `2.0.0rc6` does without a semantic write (records of format 4 under roots of version 7),
  so it reads and writes the spaces `2.0.0rc6` writes; the writes of the semantic layer are refused there, and
  0.5.0 reads version-7 spaces but refuses to write them.

The [CHANGELOG](../../CHANGELOG.md) lists every change of each release, and [the storage
format](../source/format-spec.rst) states which feature puts a record at which version.

## The copy that drifts

The tempting backup is a nightly copy of the directory to another disk, which nobody ever opens. It drifts
from the truth in silence: the copy job copied an empty directory after a path changed, or stopped half way
when the disk filled, or copied a damaged segment faithfully. Every one of these copies looks like a backup
until the day it is needed.

A copy of a `proto_db` space can be made a real backup cheaply, because nothing in a space directory is
rewritten in place: segments are append-only and the root is replaced atomically. A copy of a **closed** space,
one that no process has open, is a backup, and it has the whole history. Closing is up to you: stop every
program that uses the space, the ERP's workers included, because nothing in the directory says whether one still
does. What makes the copy a backup is to restore it, verify it and read it (opening it and running `verify`
leave its files as they were):

```python
shutil.copytree("erp-space", "erp-backup")
report, failures = verify("erp-backup")
restored = ObjectSpace(FileStorage("erp-backup"))
db = restored.open_database("erp")
tr = db.new_transaction()
print("verified:", not failures, "| deal 7:", tr.get_root_object("opportunities").get_at(7).stage,
      "| versions:", len(db.history()))
tr.abort()
restored.close()
```

Output:

```text
verified: True | deal 7: won | versions: 3
```

And here is the copy that stopped half way, the last half of its segment missing:

```python
shutil.copytree("erp-space", "erp-half-copied")
segment = next(os.path.join("erp-half-copied", n) for n in os.listdir("erp-half-copied") if n.endswith(".seg"))
with open(segment, "r+b") as f:
    f.truncate(os.path.getsize(segment) // 2)         # the copy job stopped half way
report, failures = verify("erp-half-copied")
print("verified:", not failures, "|", failures[0].split(": ")[1])
```

Output:

```text
verified: False | ProtoCorruptionError
```

The copy is refused the first time anyone tries it, which is the point: try it the night it is made, not the
day it is needed.

An **open** space can be copied too, if `space.root` is copied *first* and the segments after it: data is always
written before the root that refers to it, so the copy is the state a crash would have left. The
[operations tutorial](../source/tutorials/operations.rst) runs that procedure against a live writer; it is a
consequence of the design, not a backup API. The directory of one machine of chapter 10's several-machine mode
is not a backup of the whole.

## Exercises

**1.** Open a `FileStorage` in a new directory `scratch` with the durability mode `"sync"`, catch the
`ProtoValidationError` it raises (chapter 1), and print its message. Then
open it in `"flush"` mode and print its mode.

Solution.

```python
try:
    FileStorage("scratch", durability="sync", create=True)
except ProtoValidationError as error:
    print("refused:", error)
quick = FileStorage("scratch", durability="flush", create=True)
print("mode:", quick.durability)
quick.close()
```

Output:

```text
refused: durability must be one of ('fsync', 'flush', 'none')
mode: flush
```

A mode is checked when the storage is opened; there is no fourth mode. `flush` is the right choice for a bulk
load you can resume from its source, never for the ERP's daily work.

**2.** A backup holds the whole history. In `erp-backup`, read deal 7 as of every version, oldest first, with
`db.snapshot_at(entry)` (chapter 6).

Solution.

```python
restored = ObjectSpace(FileStorage("erp-backup"))
db = restored.open_database("erp")
for entry in reversed(db.history()):
    deals = db.snapshot_at(entry).get_root_object("opportunities")
    print(entry.version, None if deals is None else deals.get_at(7).stage)
restored.close()
```

Output:

```text
0 None
1 qualified
2 won
```

Version 0 is the empty database, before the seed stored any opportunity; version 1 holds deal 7 as the seed
imported it, "qualified". The backup can answer "what was deal 7 before Bob closed it", which a copy of only the
current state could not.

**3.** Write `backup_is_good(path, newest_version)`: it answers `True` only when `path` holds a space, `verify`
finds no failure, the database `erp` opens and holds the root `opportunities`, and its newest version is at
least `newest_version`, the version the live database had when the copy was due; it answers `False` in every
other case, and never creates anything. Apply it to the four copies this chapter made, and to a path with a
typo.

Solution. `verify` and `FileStorage(path)` both refuse a path that holds no space, and neither creates anything, so
the function needs no check of its own for that. The version check catches the copy job that stopped running: an
old copy verifies perfectly.

```python
from proto_db import ProtoDBError

def backup_is_good(path, newest_version):
    """A backup is good when it verifies, the application's data reads from it, and it is recent enough."""
    try:
        report, failures = verify(path)
    except Exception:                                 # no space here, or a root record that cannot be read
        return False
    if failures:
        return False
    restored = ObjectSpace(FileStorage(path))
    try:
        db = restored.open_database("erp")
        tr = db.new_transaction()
        found = tr.get_root_object("opportunities") is not None
        tr.abort()
        return found and db.history()[0].version >= newest_version
    except ProtoDBError:                              # no database "erp", for one
        return False
    finally:
        restored.close()

for path in ("erp-backup", "erp-damaged", "erp-rotten", "erp-half-copied", "erp-bakcup"):
    print(path, backup_is_good(path, newest_version=2))
print("erp-bakcup created:", os.path.exists("erp-bakcup"))

os.chdir(home)
if not keep:
    workdir.cleanup()                                 # removes only the directory this chapter created
```

Output:

```text
erp-backup True
erp-damaged False
erp-rotten False
erp-half-copied False
erp-bakcup False
erp-bakcup created: False
```

## What this does not do

* **No repair tool.** A damaged record or root is reported, never repaired. The answer to damage is a backup;
  `verify` tells you which copy to trust.
* **`create=True` trusts the caller.** A space exists from its first published root. A directory whose root file
  was lost holds segments and no `space.root`: it is refused, unless the program passes `create=True`, which
  starts a new, empty space there, beside the old segments, and `verify` then reports the new space as sound.
  Pass it where the program means to start a space when there is none, as an application does with its own data
  directory at start-up; a program that reads a space made elsewhere (a backup check, a report, a tool) leaves it
  out, and is told when the path holds no space. A space whose first
  commit never reached the disk (a crash or, in `flush` mode, a power loss before it) is refused alike: it holds
  no commit, and `create=True` starts it again.
* **No backup tool, no point-in-time restore.** A backup is a copy of the directory, made in the order above;
  nothing schedules it, copies it or checks it for you, and there is no incremental or continuous procedure:
  what a restore can bring back is the last copy. An old version can be read from any copy (exercise 2), but
  making it current again means committing its values as a new version.
* **No compaction.** Every version is kept forever, and so is every record of a commit that lost its race or of
  a process that crashed: the directory only grows, by the amounts chapter 6 measured
  ([decisions](../decisions.md), D32 and D43). It also gathers files: every process that opens the space and
  commits starts a segment of its own, so a service whose workers restart often leaves many small segments.
* **A full disk, a failed write.** A write or a forced flush that fails, a full disk included, fails the commit
  with `ProtoUnexpectedError`, and that storage object refuses every later write (reads keep working): a failed
  forced flush cannot be safely retried, because the system may have dropped the data. Open a new
  `FileStorage` once the cause is fixed; the space holds the last root that was published. A failure during the
  rename or the flush of the directory leaves that one commit's outcome uncertain: the commit reads the root
  back to decide, and if even that fails it raises `ProtoOutcomeUnknownError`; read the database to learn the
  truth, as example 1 says.
* **Local disks, as tested.** The ordering and the lock rely on the file system: an atomic rename, forced
  writes, and the advisory lock. They are tested on local file systems, on Linux. A network file system (NFS, SMB)
  implements locks and renames unevenly, and is not tested: keep a space on a local disk, and use chapter 10 to
  share it between machines. On Windows a directory cannot be forced to the disk, so the rename itself is not
  made durable.
* **No encryption at rest.** The files hold the data in clear; encrypt the disk if it needs it.
* **A checksum is not a seal.** A CRC32 catches damaged bytes. It does not catch a whole record that a faulty
  device wrote in the wrong place, nor a deliberate change.
* **What a crash may lose, by mode.** In `fsync` mode, no commit that returned is lost; a commit that had not
  returned may be lost or published whole. In `flush` mode, a process crash loses nothing that was
  returned, and a power loss can lose the latest returned commits; the space opens at an earlier commit. In
  `none` mode, even a process crash is not promised, and a power loss can leave the space unopenable.
* **Devices that lie.** All of this assumes that the disk keeps what it said it wrote. A device or a file system
  that acknowledges and then drops forced writes is outside what is tested
  ([durability and recovery](../source/durability.rst) describes the crash tests).
* **Going back a version.** An older release cannot read a space a newer one marked; there is no downgrade
  except a backup taken before.

## What to take away

* A version exists from the moment the new `space.root` is renamed into place; data is always on the disk
  before the root that points at it, so a crash leaves the last published commit and nothing half-made.
* The durability mode decides what a returned commit survives: `fsync` survives a power loss; `flush` a
  process crash, and a power loss loses only its latest commits: the space opens at an earlier one.
* Every record carries a checksum: damaged bytes are refused when they are read. Opening checks the root record
  and the record it points at; `verify` checks everything. A path without a root file is refused: only
  `create=True` starts a new space.
* A copy is a backup only once it has been restored, verified and read.
* The format version only goes up; back up before the first commit of a newer release.

Depth: [operations](../source/tutorials/operations.rst), [durability and recovery](../source/durability.rst),
[the storage format](../source/format-spec.rst), [compatibility in the concurrency
model](../source/concurrency-model.rst).

Next: [8. Extensible models](08-extensible-models.md)
