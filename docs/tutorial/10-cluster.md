# 10. Cluster: several machines, one database

[Tutorial](README.md) · [Glossary](glossary.md) · previous: [9. Vector search](09-vector-search.md) ·
next: [11. Where to go next](11-where-next.md)

The ERP has outgrown one machine. Ann's office, Bob's and Cy's each run an application server, every server
embeds `proto_db` in its own process, and all of them must write the same opportunities. If one server dies,
no deal any server confirmed may be lost, and the other two must go on working. This chapter answers the
question that setting raises: **how do several machines agree on one order of commits, without trusting a
clock and without a database server in the middle, and what may a reader on one machine assume about the
writes of another?** It explains the ideas in plain words first, then starts three nodes, writes on one,
reads on another, and shows the one decision a cluster application has to make, **which reads may lag**. The
normative text is the [coordinator protocol](../source/coordinator-protocol.rst); this chapter states nothing
it does not say.

## The problem

In one process, chapter 5's commit has a simple setting: the commits of the process are ordered in that
process, each new version is built on the newest one, and a commit whose preconditions no longer hold is
refused. Three processes on three machines have no shared memory to order their commits in. Two of them may
build a new version on the same predecessor at the same moment, and publishing both would lose one; a version
one of them confirmed to Bob must survive that machine's disk burning.

The obvious approach is to let the shared storage decide: put a lock on it, or publish each new version with a
conditional write ("replace the current version only if it is still the one I built on"), and let the loser
retry. Both fail:

- **A lock that is held cannot be taken back.** If the process that holds it pauses (a long garbage collection,
  a frozen virtual machine, a network partition), every writer waits. Making the lock expire does not help by
  itself: the paused holder does not know its time ran out. It wakes up, finishes the write it had started, and
  overwrites the work of whoever took the lock after it. An expiring lock needs a second half that refuses the
  late write, whatever the late writer's clock says.
- **The storage as arbiter is slow under contention.** `proto_db`'s first cluster design did exactly this,
  with the object store's conditional write deciding every commit, and it was reverted (decisions D5 and D44):
  every lost race cost object-store round trips and a retry of the transaction, so the rate of writes was set by
  the store's latency instead of the network's between the machines.

**The idea, in plain words.** Let the machines agree among themselves, by voting. A fixed group of them votes;
any decision needs more than half of the votes, and any two such halves share at least one voter, who remembers
what it promised. One machine at a time wins the right to order the commits, by collecting promises under a
number higher than any it has seen; a promise made under a higher number refuses everything sent under a lower
one, so a machine that lost the right without noticing is refused, not believed. Each machine still does its own
work: it builds its own commits under a short permission handed out in turn, and a commit counts once more than
half of the voters have written it to disk. The storage keeps one check of its own, as a safety net, and is
written later, off the commit path. Timers decide only when to try again or give up, never what is safe.

**Its name.** The machines together are a [cluster](glossary.md); in each process the part that takes part in
the agreement is its [coordinator](glossary.md) (`ClusterCoordinator`). The machines that vote are the
[voters](glossary.md), and more than half of them is a [majority](glossary.md). The right to order commits for
a while is a [lease](glossary.md), held under a numbered *term*; the short right to commit one round is a
[write permission](glossary.md). Refusing a machine that lost its authority is [fencing](glossary.md). A
commit whose fate the committer could not learn ends with an [unknown outcome](glossary.md). A read of what
this node already knows is a [local read](glossary.md); a read guaranteed to see every commit acknowledged
anywhere before it started is a [linearizable read](glossary.md).

**If you know SQL or an ORM.** A replicated relational database has a primary and replicas: a read from a
replica may lag, a read from the primary does not. The likeness holds for the two kinds of read below. It stops
at the primary: here no member is the server of the others. The owner of the current term only hands out
permissions; every member builds and replicates its own commits, and when the owner disappears another member
takes the next term without a failover step.

## The ideas behind the cluster

Every rule in this section is a rule of the [coordinator protocol](../source/coordinator-protocol.rst), told
in plain words. The code under `proto_db/cluster/` and `proto_db/transactions.py` is the authority; the
protocol page cites the decision behind each rule.

### Members, voters and majorities

A cluster has a fixed list of members, each a `Peer(node_id, host, port)`; there is no dynamic membership. A
member's **rank** is its index among the sorted member ids. A fixed, odd set of `V = 2f + 1` members are the
voters: by default the first three ids in sorted order, or every member of a cluster of fewer than three. A
majority is `f + 1` voters: two of three. The other members are **learners**: they never grant, accept or
count, but they may own a term and commit.

Why an odd, fixed set? Because two majorities of the same voters always share a voter. That shared voter is
what every safety argument below rests on: whatever one majority promised or accepted, any later majority holds
someone who remembers it. Messages carry a checksum of the sender's voter set, and a member configured with
another set drops them, so a misconfigured set never forms a majority of its own.

### Terms are ballots

A member that needs to commit and knows no owner tries to own a **term**. A term is a number: the smallest
number above everything the member has seen whose low 12 bits are its rank, so two members never ask for the
same number. It sends the request to the voters. A voter grants it only if the number is not below the highest term
it has seen, was never granted or closed there, and no other holder's grant is still active on its clock; it writes the promise to its log and forces
it to disk (`fsync`) **before** the grant leaves, in every durability mode, and restores it after a restart. So
a term is never granted twice. The member that collects grants from a majority owns the term.

A promise under a higher term refuses everything sent under a lower one, for ever. That is the whole trick, and
no clock appears in it:

```text
n0 asks the voters for term 4096      n1 and n2 promise 4096: n0 owns it
n0 pauses for a long time             (it still believes it owns 4096)
n1 asks for term 4097                 n0's grants expired on n1 and n2: they promise 4097
n0 wakes up, sends a root of 4096     n1 and n2 refuse it: they promised 4097
```

Every version a commit publishes carries a **label**, the term it was replicated under, and versions are
ordered by label first, then by epoch, the way Raft orders a log by term, then index. Database people know this
as the first phase of Paxos.

### The lease, and why timing never decides safety

A grant is also a lease: the voter refuses other holders for `lease_duration` on its own clock. The holder
believes in its lease for less, `lease_duration - drift_margin`, measured from the moment it **sent** its
request. The code requires a `drift_margin` of at least two thirds of the lease, so the holder believes for at
most a third of what its voters promised: that covers timers that run up to three times apart. While it has
work, the owner renews when half of its belief is left; idle for a quarter of the lease, it releases the term.

That timing argument is **not** what keeps commits safe. `proto_db` holds a principle
([P5 of the design principles](../design-principles.md)): every safety argument holds under arbitrary delay,
loss, duplication and reordering of messages and arbitrary pauses of processes. Timers drive liveness only:
suspecting an owner, renewing, retrying, giving up. When one fires, the result is always a conservative
failure: a timeout, an abandoned term, a refused or retried commit, or an unknown outcome. The margin only keeps
two holders from wasting each other's work. What keeps a paused old owner from doing damage is the rule above:
once a majority promised a newer term, no root of the older term can gain a majority, whatever its timer says.

### Write permissions

The owner of a term does not commit for the others ([principle P3](../design-principles.md): each node owns its
work). It hands out short **write permissions**, in sequence, first come first served; its own threads queue
like any other member's. A permission carries the base to build on and how long it is valid, measured by the
holder from the moment it sent its request. The threads of one process are grouped first: one round runs per
node at a time, and it carries every commit queued on that node. The lease costs a round of grants per change of
owner, and nothing per commit.

Inside its permission the holder builds each queued transaction on the version the previous one produced, with
chapter 5's rules: its preconditions are validated and its intentions reapplied, on the building node, the same
way on every node; a conflicting transaction fails alone. One rule protects the end of the window: with less
than a reserve of validity left, the round sends nothing, and its commits get a `ProtoConflictError`, which
`Database.run` retries. Sending at the last instant would turn a commit that could be retried into one whose
outcome nobody knows.

### The commit point

The holder sends the new root, with its records, to a few members that keep durable copies, and makes its own
acceptance durable meanwhile; then it sends the root to the other voters. A voter **accepts** the root only
when its label is not below the highest term it promised (the ballot rule), it orders at or above the root the
voter accepted, it is built on that very root (within one term), and enough members hold its records; it
writes the acceptance to its log, forces it to disk, and only then acknowledges.

The root is committed when a majority of voters (the holder included) has acknowledged it, **and the holder saw
that majority within its permission**. Only then does the commit return to the application. The holder then
tells every member, and each learns the new committed root. Later, off the commit path, each node's
*persister* writes the newest committed root to the object store, by a conditional write that never moves it
backwards.

Why a majority, and not "the owner wrote it"? Because the next owner learns the past from a majority of
promises, and that majority shares a voter with the majority that acknowledged every committed root. So a new
term always builds on every acknowledged commit.

### Three outcomes

| Outcome | What it means | `Database.run` |
| --- | --- | --- |
| committed | a majority of voters acknowledged the root within the permission | returns |
| `ProtoConflictError` | nothing a voter may accept left the node, and no acceptance of its own was logged | retries |
| `ProtoOutcomeUnknownError` | something acceptable left, and the majority was not seen in time | never retries |

"Unknown" is the honest answer of a distributed system. After the root has left, a lost acknowledgement or a
stalled thread can keep the holder from learning what the voters did. Reporting a failure would be a lie if a
majority accepted it; retrying would apply the work twice. The owner abandons the term, and the next owner's
first phase decides: once the cluster converges, every acknowledged commit is present, and every unknown one is
present on every member or absent on every member. The application learns which by reading.

### Fencing

The word names two different things:

- **The fencing token is the term itself**, checked in two places. At the voters, by the ballot rule: a root
  labelled below a voter's promise is refused, which fences a holder whose lease ended without its knowing (a
  pause, a partition, a slow timer). At the object store, by the conditional write of the persisted root: a
  slow or partitioned persister holding an older root cannot overwrite a newer one ([principle
  P4](../design-principles.md): the storage's conditional write is only a fencing safety net).
- **A fenced node.** An unexpected exception in one of the coordinator's threads (a bug, not a failed write)
  fences that node for the life of its process: it grants, acknowledges and acquires nothing more, and the rest
  of the cluster goes on without it. A restart brings it back. A failed **write** on its disk is a different
  state, *tier failed*: the node refuses everything until its space is reopened on a healthy disk.

### A node that restarts

A process that restarts with its disk intact reloads its promises and its accepted root from its log, so it
never grants a term twice. Before its first read, its space runs an empty commit under a permission, which
makes it learn a committed root at or above every acknowledged commit: reads never go backwards across a
restart. (That commit is tried once; if it fails, the read starts from the newest committed root the node
knows, an older state but a committed one, never a wrong one.) A node that lost its disk rejoins by a ballot of its own, never by waiting for time to pass.

## Examples

### 1. Simple: three nodes in one process

The nodes talk over an in-process simulated network and share an in-memory object store
(`examples/tutorial/memory_store.py`), so the chapter runs anywhere. A deployment gives each node its own
process and machine, a `TcpTransport` (the default) and `S3ObjectStore` or `GCSObjectStore`; nothing else in
the code changes.

```python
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
```

Output:

```text
voters: ['n0', 'n1', 'n2']
```

Each `ClusterCoordinator(node_id, peers, transport=...)` is one member: it knows the whole list of peers and
which one it is. `start()` starts its threads. Each node's `ObjectSpace` has a `TieredStorage`: a local
directory (its log and its cache) plus the shared object store. `durability="none"` is the test setting for the
local data files; the acceptances that make a commit durable are forced to disk in every mode. A fresh node
first *rejoins* (here, a cluster's first start: it asks the others and finds nothing), and the loop waits for
that. `FAST` shortens every timer so that the chapter runs in about a second.

The nodes have three [voters](glossary.md), so they tolerate the loss of one. `writer` is the ERP's database
as node `n0` sees it, `reader` the same database on `n1`.

### 2. Realistic: a dashboard on another node

Bob closes deals on `n0`; a dashboard on `n1` reads right after each commit returns. The commit is
acknowledged once a majority has it, and `n1` learns of it asynchronously. Each write stores a value no other
commit writes, so an unknown outcome could be resolved by looking for it; the loop simply skips them.

```python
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
```

Sample output (one run on the machine this sample was taken on, an AMD Ryzen 5 5500U, CPython 3.14.6 free-threaded;
the count varies from run to run, from none to most of them):

```text
local reads on n1 that missed the commit just acknowledged on n0: 10 of 10
```

That is the definition of a local read: it never waits and never contends with writers, and what it sees is
always a state that was committed, never a mixture. No bound on the lag is promised. For a dashboard, a report
or a search page it is the right trade.

**A linearizable read.** When a read must see every commit acknowledged anywhere before it started (the user's
own refresh after closing a deal, a check before an irreversible action), the reading node first runs a
**barrier commit**, and reads after it returns. The commit asks for the write permission, and the permission
round makes the node learn the newest root first:

```python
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
```

Output:

```text
linearizable reads that missed it: 0 of 10
```

The barrier must **write** something (a transaction that writes nothing asks for no permission and teaches the
node nothing) and must **return normally**. Its cost is a commit, a round trip to a majority, and it is
permanent: each barrier adds a version to the history. Use it where the guarantee is worth that, and local
reads for the rest. `space.sync()` is not a barrier: it waits until the commits a node already knows are in
the object store (durability, not visibility). The barrier is the one write `linearizable` repeats after an
unknown outcome: every attempt writes the same value, so a repeated barrier only adds one more version.

### 3. At an edge: a stale snapshot that writes

A local read may be old. Is it dangerous to *write* from one? Cy opens a transaction on `n1`, Bob closes
another deal on `n0` meanwhile, and Cy's transaction then copies the last closed deal it reads into a root of
its own, as if it were the newest:

```python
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
```

Output:

```text
refused: ProtoConflictError
with Database.run, Cy's root holds the newest value: True
```

The snapshot was stale, and the commit refused it: Cy's transaction read `last_closed`, and the commit, built on
the newest root under its permission, found that root changed since Cy's base, exactly as chapter 5's
preconditions do in one process. `Database.run` redoes the work on a newer base, and the value written is the
newest. So a stale local read is safe **inside the database**: what a transaction read and then wrote from is
checked at commit. It is unsafe only when its result leaves the database before any commit checks it: an e-mail
sent, a payment made, a screen that says "nobody else took this deal". That is where a linearizable read
belongs.

## Ask the database

What does a node know about itself and about the cluster? The coordinator answers: who votes and how many votes
make a majority, whether the node is healthy, and what it knows of the newest commit. `committed_root()`
returns `(known, root, label, committer, learnt_at, version)`: the label is the term the root was replicated
under, and its low 12 bits are the rank of the member that won that term.

```python
def describe(node):
    stats = node.stats()
    return (f"{node.node_id}: voter={node.is_voter} majority={node.majority} of {len(node.voters)} "
            f"healthy={stats['healthy']} fenced={stats['fenced']} tier_failed={stats['tier_failed']} "
            f"rejoining={stats['rejoining']}")

for node in nodes.values():
    print(describe(node))
```

Output:

```text
n0: voter=True majority=2 of 3 healthy=True fenced=False tier_failed=False rejoining=False
n1: voter=True majority=2 of 3 healthy=True fenced=False tier_failed=False rejoining=False
n2: voter=True majority=2 of 3 healthy=True fenced=False tier_failed=False rejoining=False
```

`stats()` is a dictionary of counters and health flags: `healthy` is False once the node is fenced, its disk
failed or its persister stopped, and `failure` then names the exception; `rejoin_blocked` says why a rejoin
cannot complete. What each node knows of the newest commit varies with timing, so the next block prints it as a
sample, and asserts what always holds:

```python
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
```

Sample output (one run; which node owns the term, and how far each node lags, vary from run to run):

```text
n0: committed epoch 35, term 17592186048512 won by n0, owner it believes in: n0
n1: committed epoch 34, term 17592186048512 won by n0, owner it believes in: n0
n2: committed epoch 34, term 17592186048512 won by n0, owner it believes in: n0
n0 persisted every commit it knows: True
```

The epoch numbers the space's committed roots, in order. A node whose epoch is lower has not yet learnt the newest commit:
that is the lag of its local reads, made visible. The term is large because a cluster that starts with nothing
on any disk *refounds*, which raises its term floor by `2**44` (the protocol page, "Choosing the base of a
term's first root", step 4); its low 12 bits still name the winner's rank.
`owner` is the member this node believes owns the current term, a hint learnt from messages, which may be out of
date. `space.committed_epoch` and `space.persisted_epoch` are the newest version the node knows committed and
the newest its persister wrote to the object store; `space.sync(timeout)` waits until they are equal.

## The copy that drifts

The tempting fix for a lagging read is a cache of one's own: each application server keeps the values it read
in a dictionary, so that the next read is free. It serves the first value it saw, for ever:

```python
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
```

Output:

```text
the cache still answers its first value: True
a linearizable read answers the last acknowledged commit: True
and so does every local read on n1 after it: True
```

The cache is a copy of the database's state that nothing updates: it lags by as much as it has lived, and no
commit checks what was read from it. A local read lags too, but differently: it is always a committed state,
the node moves it forward as it learns of commits, it never goes backwards across a restart, and when a
transaction writes from it, the commit checks what it read (the edge example). The other tempting mistake is
the same one without a dictionary: taking a local snapshot and assuming it is the newest, before an action that
leaves the database. Ask for a linearizable read there, and nowhere else.

## Exercises

**1.** A commit on `n0` sets two roots, `deals_won` to `k` and `revenue` to `1000 * k`. Show that a local read
on `n1` or `n2`, made right after the commit returns, may be old but never sees one root of a commit without the
other.

Solution.

```python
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
```

Output:

```text
local reads that saw half a commit: 0 of 20
```

A read is of one committed root, and a root holds the whole of each commit before it. (`won is not None` skips
the reads made before the node learnt the first of these commits.)

**2.** Show that a barrier adds one version to the history and that a transaction function that writes nothing
adds none.

Solution.

```python
tr = linearizable(reader)                         # n1 now knows every acknowledged commit
tr.abort()
before = len(reader.history())
reader.run(lambda tr: tr.get_root_object("last_closed"))        # reads, writes nothing
after_read = len(reader.history())
linearizable(reader).abort()                                     # one barrier
after_barrier = len(reader.history())
print("versions added by a read-only run:", after_read - before, "| by a barrier, at least one:",
      after_barrier - after_read >= 1)
```

Output:

```text
versions added by a read-only run: 0 | by a barrier, at least one: True
```

The read-only run asked for no permission and so learnt nothing; the barrier is a real commit, and stays in
the history for good. It is "at least one" because `linearizable` repeats a barrier whose outcome was unknown,
and the first attempt may have taken effect too; on a quiet machine the count is 1.

**3.** Stop the voter `n2` (close its space, then stop its coordinator) and show that `n0` still commits and
that a linearizable read on `n1` sees its last commit. The last block of the chapter then closes everything.

Solution.

```python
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
```

Output:

```text
with n2 stopped, 10 commits acknowledged by a majority of 2 | n1 reads the last: True
```

Two voters of three are a majority, so the cluster goes on. Stop a second voter and no commit can be
acknowledged any more: that is the price of never acknowledging a commit that one more failure could lose.

Close every space before stopping its node, and stop the nodes before the network:

```python
for space in spaces.values():
    space.close()                                     # closing a closed space does nothing
for node in nodes.values():
    node.stop()
network.close()

os.chdir(home)
workdir.cleanup()                                     # removes only the directory this chapter created
print("closed")
```

Output:

```text
closed
```

## What this does not do

* **No dynamic membership.** The list of members and the set of voters are fixed in the configuration of every
  node.
* **Losing a majority of the voters stops writes.** Learners keep serving reads. Losing the logs of a majority
  of voters is outside the failure model: an operator must establish the loss and use `force_rejoin()`, and
  commits not yet in the object store may be lost. A commit not yet in the object store whose durable copies are
  all lost is lost: there is no re-replication.
* **No bound on the lag of a local read**, and no API to wait until a node reaches a given epoch. A read-only
  linearizable read (`ObjectSpace.read_barrier`) is proposed and not implemented: the barrier is a write, and
  each one adds a version to the history.
* **An unknown outcome is not resolved for you.** `Database.run` never retries it; the application finds out by
  reading, which is why each write above stores a value no other commit writes
  ([unknown outcomes](../source/design-guide/unknown-outcomes.rst)).
* **A backup of one node's directory is not a backup of the cluster.** A consistent copy is the object store at
  a persisted root (`sync()` waits for it). Never copy a node's directory or its log onto another node.
* **It is not faster than one process.** A commit costs at least a round trip to a majority and a synced write
  on each of them. A single-node database commits faster when you do not need the cluster's guarantees.
* **It is new.** The cluster is documented, tested and measured in this repository, and it has no production
  history. Under heavy write contention on one hot key from many processes it can be unfair between writers
  (open defect D-LIVE-2).
* The decisions behind the protocol are D44 to D55 in the [decision log](../decisions.md); the rules, every
  timer and the counterexamples that shaped them are in the [coordinator
  protocol](../source/coordinator-protocol.rst).

## What to take away

* The machines agree among themselves, never through the storage: an owner wins a numbered term from a majority
  of voters, and hands out write permissions; each node builds and replicates its own commits.
* A commit counts when a majority of voters has forced it to disk and the holder saw that within its permission;
  `ProtoConflictError` means nothing left the node, `ProtoOutcomeUnknownError` that nobody can yet say.
* Timers decide only when to retry or give up. Fencing by the term refuses a paused old owner whatever its
  clock says.
* A local read never waits and may lag; a linearizable read costs a barrier commit and sees every acknowledged
  commit. A stale read that feeds a write is checked at commit; one that feeds an action outside the database is
  not.
* Ask the coordinator: `voters`, `majority`, `committed_root()`, `owner` and `stats()` say what a node knows.

Depth: [the cluster tutorial](../source/tutorials/cluster.rst), [the coordinator
protocol](../source/coordinator-protocol.rst), [unknown outcomes](../source/design-guide/unknown-outcomes.rst).

Next: [11. Where to go next](11-where-next.md)
