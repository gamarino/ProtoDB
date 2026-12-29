#!/usr/bin/env python3
"""7. Durability and operations

Generated from docs/tutorial/07-durability-and-operations.md by ``python tests/docs/test_markdown_tutorials.py --write-scripts``:
the code below is the chapter's code blocks, verbatim and in order. After the blocks of each output the chapter
shows, ``_expect`` compares what they printed with it, so the script checks every figure the chapter shows,
exits with status 1 on the first difference, and prints "07_durability_and_operations: OK" at the end. Edit the chapter, not this file.

Run it from anywhere: python examples/tutorial/07_durability_and_operations.py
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


# -- 07-durability-and-operations.md, line 64 ----------------------------------------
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
_expect("""
files: ['<uuid>.seg', 'space.lock', 'space.root']
durability: fsync | format version: 7 | epoch: 1 -> 2 | same segment: True | starts further on: True
""")

# -- 07-durability-and-operations.md, line 168 ----------------------------------------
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
_expect("""
killed by SIGKILL | the two roots agree: True | at least 21 commits: True
""")

# -- 07-durability-and-operations.md, line 219 ----------------------------------------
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
_expect("""
refused: ProtoCorruptionError
refused: ProtoValidationError | it holds no space.root
refused: ProtoValidationError | it does not exist
erp-damgaed created: False
""")

# -- 07-durability-and-operations.md, line 272 ----------------------------------------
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
_expect("""
databases: ['erp'] | versions: [2, 1, 0]
root record version: 7 | collections: 13 | failures: []
roots: ['groups', 'opportunities', 'persons']
""")

# -- 07-durability-and-operations.md, line 307 ----------------------------------------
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
_expect("""
opened: True | verify found damage: True | reported as: ['ProtoCorruptionError']
""")

# -- 07-durability-and-operations.md, line 340 ----------------------------------------
from proto_db.storage import format as fmt

print("reads:", sorted(fmt.READABLE_FORMAT_VERSIONS), "| highest:", fmt.FORMAT_VERSION)
print("a segment is written at", fmt.WRITE_FORMAT_VERSION, "unless a feature needs more:", fmt.FEATURE_VERSIONS)
print("a root record is written at", fmt.ROOT_WRITE_VERSION, "at least")
with open(segment.replace("erp-rotten", "erp-space"), "rb") as f:
    print("this space's segment:", fmt.segment_header_version(f.read(fmt.SEGMENT_HEADER_SIZE)))
_expect("""
reads: [2, 3, 4, 5, 6, 7, 8, 9] | highest: 9
a segment is written at 4 unless a feature needs more: {'parents': 5, 'registry': 5, 'catalog': 6, 'preconditions': 7, 'semantic_evolution': 8, 'agent_ready': 9}
a root record is written at 7 at least
this space's segment: 4
""")

# -- 07-durability-and-operations.md, line 411 ----------------------------------------
shutil.copytree("erp-space", "erp-backup")
report, failures = verify("erp-backup")
restored = ObjectSpace(FileStorage("erp-backup"))
db = restored.open_database("erp")
tr = db.new_transaction()
print("verified:", not failures, "| deal 7:", tr.get_root_object("opportunities").get_at(7).stage,
      "| versions:", len(db.history()))
tr.abort()
restored.close()
_expect("""
verified: True | deal 7: won | versions: 3
""")

# -- 07-durability-and-operations.md, line 431 ----------------------------------------
shutil.copytree("erp-space", "erp-half-copied")
segment = next(os.path.join("erp-half-copied", n) for n in os.listdir("erp-half-copied") if n.endswith(".seg"))
with open(segment, "r+b") as f:
    f.truncate(os.path.getsize(segment) // 2)         # the copy job stopped half way
report, failures = verify("erp-half-copied")
print("verified:", not failures, "|", failures[0].split(": ")[1])
_expect("""
verified: False | ProtoCorruptionError
""")

# -- 07-durability-and-operations.md, line 463 ----------------------------------------
try:
    FileStorage("scratch", durability="sync", create=True)
except ProtoValidationError as error:
    print("refused:", error)
quick = FileStorage("scratch", durability="flush", create=True)
print("mode:", quick.durability)
quick.close()
_expect("""
refused: durability must be one of ('fsync', 'flush', 'none')
mode: flush
""")

# -- 07-durability-and-operations.md, line 488 ----------------------------------------
restored = ObjectSpace(FileStorage("erp-backup"))
db = restored.open_database("erp")
for entry in reversed(db.history()):
    deals = db.snapshot_at(entry).get_root_object("opportunities")
    print(entry.version, None if deals is None else deals.get_at(7).stage)
restored.close()
_expect("""
0 None
1 qualified
2 won
""")

# -- 07-durability-and-operations.md, line 519 ----------------------------------------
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
_expect("""
erp-backup True
erp-damaged False
erp-rotten False
erp-half-copied False
erp-bakcup False
erp-bakcup created: False
""")

print("07_durability_and_operations: OK")
