#!/usr/bin/env python3
"""10. Cluster: several machines, one database

Generated from docs/tutorial/10-cluster.md by ``python tests/docs/test_markdown_tutorials.py --write-scripts``:
the code below is the chapter's code blocks, verbatim and in order. After the blocks of each output the chapter
shows, ``_expect`` compares what they printed with it, so the script checks every figure the chapter shows,
exits with status 1 on the first difference, and prints "10_cluster: OK" at the end. Edit the chapter, not this file.

Run it from anywhere: python examples/tutorial/10_cluster.py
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


# -- 10-cluster.md, line 269 ----------------------------------------
import os
import tempfile
import time

from proto_db import ClusterCoordinator, ObjectSpace, Peer, ProtoOutcomeUnknownError, TieredStorage
from proto_db.cluster.transport import InProcessNetwork

from memory_store import MemoryObjectStore

workdir = tempfile.TemporaryDirectory(prefix="proto_db-tutorial-")   # this chapter's own directory
home = os.getcwd()
os.chdir(workdir.name)                                # its files stay out of yours

store, network = MemoryObjectStore(), InProcessNetwork(seed=1)
peers = [Peer(node_id, "127.0.0.1", 0) for node_id in ("n0", "n1", "n2")]
# Short timers so the chapter runs fast. They drive liveness only: no safety rule depends on them.
FAST = dict(lease_duration=0.9, request_timeout=0.1, startup_grace=0.0, backoff=(0.001, 0.02),
            persist_interval=0.02, persist_lag=0.3)
nodes = {p.node_id: ClusterCoordinator(p.node_id, peers, transport=network.endpoint(), **FAST) for p in peers}
for node in nodes.values():
    node.start()
spaces = {i: ObjectSpace(TieredStorage(os.path.join("nodes", i), store, durability="none", ship_interval=0.02),
                         coordinator=nodes[i], lock_timeout=5.0) for i in nodes}
while any(node.stats()["rejoining"] for node in nodes.values()):
    time.sleep(0.005)                                 # wait until every node has joined

writer = spaces["n0"].new_database("erp")
reader = spaces["n1"].open_database("erp")
print("voters:", sorted(nodes["n0"].voters))
_expect("""
voters: ['n0', 'n1', 'n2']
""")

# -- 10-cluster.md, line 336 ----------------------------------------
def close_deal(k):
    """Set the last closed deal to k on n0: True if acknowledged, False if the outcome is unknown."""
    try:
        writer.run(lambda tr: tr.set_root_object("last_closed", k), retries=200)
        return True
    except ProtoOutcomeUnknownError:
        return False

stale = acknowledged = k = 0
while acknowledged < 10 and k < 100:
    k += 1
    if close_deal(k):
        acknowledged += 1
        tr = reader.new_transaction()
        stale += tr.get_root_object("last_closed") != k
        tr.abort()
assert acknowledged == 10
print(f"local reads on n1 that missed the commit just acknowledged on n0: {stale} of {acknowledged}")
_sample()

# -- 10-cluster.md, line 382 ----------------------------------------
def linearizable(database, attempts=10):
    """A transaction that sees every commit acknowledged before this call started."""
    for attempt in range(attempts):
        try:
            database.run(lambda tr: tr.set_root_object("_read_barrier", True), retries=200)
            return database.new_transaction()
        except ProtoOutcomeUnknownError:
            if attempt == attempts - 1:
                raise

missed = acknowledged = 0
k = 1000
while acknowledged < 10 and k < 1100:
    k += 1
    if close_deal(k):
        acknowledged += 1
        tr = linearizable(reader)
        missed += tr.get_root_object("last_closed") != k
        tr.abort()
assert acknowledged == 10
print(f"linearizable reads that missed it: {missed} of {acknowledged}")
_expect("""
linearizable reads that missed it: 0 of 10
""")

# -- 10-cluster.md, line 428 ----------------------------------------
from proto_db import ProtoConflictError

cy = reader.new_transaction()                     # Cy's snapshot, taken now on n1
k = 2000
while not close_deal(k := k + 1):                 # Bob's commit on n0, acknowledged after Cy's snapshot
    pass
cy.set_root_object("seen_by_cy", cy.get_root_object("last_closed"))
try:
    cy.commit()
    print("committed a stale value")
except ProtoConflictError:
    print("refused: ProtoConflictError")

def copy_newest(tr):
    tr.set_root_object("seen_by_cy", tr.get_root_object("last_closed"))

for attempt in range(10):                         # an unknown outcome is tried again: the copy is the same
    try:
        reader.run(copy_newest, retries=200)
        break
    except ProtoOutcomeUnknownError:
        pass
tr = linearizable(reader)
print("with Database.run, Cy's root holds the newest value:", tr.get_root_object("seen_by_cy") == k)
tr.abort()
_expect("""
refused: ProtoConflictError
with Database.run, Cy's root holds the newest value: True
""")

# -- 10-cluster.md, line 480 ----------------------------------------
def describe(node):
    stats = node.stats()
    return (f"{node.node_id}: voter={node.is_voter} majority={node.majority} of {len(node.voters)} "
            f"healthy={stats['healthy']} fenced={stats['fenced']} tier_failed={stats['tier_failed']} "
            f"rejoining={stats['rejoining']}")

for node in nodes.values():
    print(describe(node))
_expect("""
n0: voter=True majority=2 of 3 healthy=True fenced=False tier_failed=False rejoining=False
n1: voter=True majority=2 of 3 healthy=True fenced=False tier_failed=False rejoining=False
n2: voter=True majority=2 of 3 healthy=True fenced=False tier_failed=False rejoining=False
""")

# -- 10-cluster.md, line 506 ----------------------------------------
members = sorted(nodes)
close_deal(3000)
for node in nodes.values():
    known, root, term, committer, _, _ = node.committed_root()
    assert known and members[term % 4096] in members
    print(f"{node.node_id}: committed epoch {node.committed_epoch}, term {term} won by "
          f"{members[term % 4096]}, owner it believes in: {node.owner}")
spaces["n0"].sync(timeout=10)
print("n0 persisted every commit it knows:", spaces["n0"].persisted_epoch == spaces["n0"].committed_epoch)
assert spaces["n0"].persisted_epoch == spaces["n0"].committed_epoch
_sample()

# -- 10-cluster.md, line 548 ----------------------------------------
class NodeCache:
    """A read cache kept by the application on one node: filled on the first read, then trusted."""

    def __init__(self, database):
        self.database, self.values = database, {}

    def get(self, name):
        if name not in self.values:
            tr = self.database.new_transaction()
            self.values[name] = tr.get_root_object(name)
            tr.abort()
        return self.values[name]

cache = NodeCache(reader)
first = cache.get("last_closed")
acknowledged, k = 0, 4000
while acknowledged < 5:
    k += 1
    acknowledged += close_deal(k)
tr = linearizable(reader)
newest = tr.get_root_object("last_closed")
tr.abort()
tr = reader.new_transaction()
print("the cache still answers its first value:", cache.get("last_closed") == first)
print("a linearizable read answers the last acknowledged commit:", newest == k)
print("and so does every local read on n1 after it:", tr.get_root_object("last_closed") == k)
tr.abort()
_expect("""
the cache still answers its first value: True
a linearizable read answers the last acknowledged commit: True
and so does every local read on n1 after it: True
""")

# -- 10-cluster.md, line 601 ----------------------------------------
def close_with_revenue(k):
    try:
        writer.run(lambda tr: (tr.set_root_object("deals_won", k), tr.set_root_object("revenue", 1000 * k)),
                   retries=200)
        return True
    except ProtoOutcomeUnknownError:
        return False

readers = [spaces[i].open_database("erp") for i in ("n1", "n2")]
reads = mixtures = 0
k = 5000
while reads < 20:
    k += 1
    if close_with_revenue(k):
        for database in readers:
            tr = database.new_transaction()
            won, revenue = tr.get_root_object("deals_won"), tr.get_root_object("revenue")
            tr.abort()
            reads += 1
            mixtures += won is not None and revenue != 1000 * won
print(f"local reads that saw half a commit: {mixtures} of {reads}")
_expect("""
local reads that saw half a commit: 0 of 20
""")

# -- 10-cluster.md, line 640 ----------------------------------------
tr = linearizable(reader)                         # n1 now knows every acknowledged commit
tr.abort()
before = len(reader.history())
reader.run(lambda tr: tr.get_root_object("last_closed"))        # reads, writes nothing
after_read = len(reader.history())
linearizable(reader).abort()                                     # one barrier
after_barrier = len(reader.history())
print("versions added by a read-only run:", after_read - before, "| by a barrier, at least one:",
      after_barrier - after_read >= 1)
_expect("""
versions added by a read-only run: 0 | by a barrier, at least one: True
""")

# -- 10-cluster.md, line 668 ----------------------------------------
spaces["n2"].close()
nodes["n2"].stop()
acknowledged, k = 0, 6000
while acknowledged < 10:
    k += 1
    acknowledged += close_deal(k)
tr = linearizable(reader)
print("with n2 stopped,", acknowledged, "commits acknowledged by a majority of",
      nodes["n0"].majority, "| n1 reads the last:", tr.get_root_object("last_closed") == k)
tr.abort()
_expect("""
with n2 stopped, 10 commits acknowledged by a majority of 2 | n1 reads the last: True
""")

# -- 10-cluster.md, line 692 ----------------------------------------
for space in spaces.values():
    space.close()                                     # closing a closed space does nothing
for node in nodes.values():
    node.stop()
network.close()

os.chdir(home)
workdir.cleanup()                                     # removes only the directory this chapter created
print("closed")
_expect("""
closed
""")

print("10_cluster: OK")
