Design principles
=================

Every decision record in ``docs/decisions.md`` cites these principles, and a change that contradicts one is
treated as conceptual debt and resolved before it is built. They are summarised here, in the order they are
numbered in ``docs/design-principles.md`` (the authoritative text, kept in the repository root).

P1. Everything is immutable
   A stored value never changes. A modification creates a new version, shares structure with the old one, and
   becomes visible only by publishing a new root. A pointer identifies one content forever, history is never
   lost, and no compaction or release drops a data version. Caches keyed by pointer never go stale and can be
   shared across transactions, threads, processes and nodes; snapshots are stable, so pagination is stable;
   any past root stays readable.

P2. A transaction is an explicit object; its commit concerns only its own work
   A transaction is not bound to a thread, a connection or a context variable, and its commit validates what
   it read and wrote and nothing else. What the model allows but cannot protect is documented prominently
   instead of being policed with costly checks (reusing objects of a failed commit; a read-modify-write split
   across two transactions).

P3. Each node owns its work
   The work of a commit is done by the node that commits, and is never forwarded. Contention is resolved
   locally first. A node holds durable copies only of what it writes or replicates, and other data is fetched
   on demand. Durability uses a bounded replication factor, so the cluster's size does not multiply the cost
   of a commit.

P4. Contention is resolved among the processes, never by the storage
   Ordering between writers is agreed among the peers (a lease, permissions, ballots and quorums). The
   storage's conditional write is only a fencing safety net, and the object store is written after the commit
   point. Snapshot reads never contend with writers.

P5. Safety never depends on time
   Every safety argument holds under arbitrary delay, loss, duplication and reordering of messages and under
   arbitrary pauses of processes. Timers drive liveness only; timing can cause only conservative failures (a
   timeout, an abandoned term, a refused or retried commit, an unknown outcome), never a lost or forked
   committed commit.

P6. Known techniques, honestly measured
   Where a mechanism has an established form (Paxos ballots and quorums, Raft learners, GFS/HDFS replication,
   BookKeeper ensembles, VR recovery) ``proto_db`` adopts and cites it. Every performance claim carries a
   measurement on stated hardware, every benchmark verifies the work it reports, and comparisons state where
   ``proto_db`` loses.

P7. Correct before fast
   A slower correct mechanism beats a faster one with a gap. The failure model is never narrowed to escape a
   finding, and optimisations are attributed to measured causes.

Evolving semantic model (E1-E6)
-------------------------------

These principles extend P1-P7, and the semantic-layer principles S1-S7 of ``docs/design-principles.md``, for
the evolution of the semantic model: how its structure and its meaning change over time (:doc:`semantic-evolution`;
decisions D74-D102). The P- and S-principles still bind every one of them.

E1. One primitive
   Every change to the model or its meaning is an attributed statement, written by an ordinary commit. A
   statement is never edited or deleted; it is superseded or retracted by a later statement.

E2. The commit trusts structure only
   A commit is accepted or refused by structural rules alone. Operational rules describe, warn and report; they
   never refuse a commit. A rule that must refuse is structural by definition.

E3. Names are perennial
   A name in the model is never removed and never reused. Renaming leaves an alias; retiring hides the element
   from current reads and keeps the name taken (Datomic's discipline).

E4. Model changes are safe under any schedule
   Every model change holds under arbitrary delay, loss, duplication and reordering (P5). It is bound by
   preconditions (D73), and every read-time conversion is a pure function of stored data and catalog versions.
   No timing assumption enters a safety argument.

E5. Absent stays the evolution signal
   Reading an absent attribute keeps returning ``None``. Any finer distinction is opt-in per attribute and never
   changes what an existing program reads.

E6. Evidence before mechanism
   A phase that claims to help agents is gated by a measurement that can fail.
