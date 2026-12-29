# 0. The ideas, before the code

[Tutorial](README.md) · [Glossary](glossary.md) · next: [1. Install and first database](01-first-database.md)

This chapter has no code. It states, in plain words, the eight ideas the rest of the tutorial makes run, each from a
situation in the small business application the tutorial builds. Read it first, or come back to it when a chapter
leaves you asking *why it works this way*. Each idea ends with the chapter that shows it running, and the table at
the end maps all of them.

The application is a small **ERP**, the software a company runs its business on, reduced to four things: the
**users** who work in it (Ann, Bob and Cy), the **groups** they belong to (sales, support), the **persons** the
company deals with (customers' contacts), and the **opportunities**, possible sales (a "deal"), each owned by a
user and moving through stages: lead, qualified, proposal, won or lost. It is a model only, with no ERP features:
enough to show every part of the database on data that means something.

`proto_db` is an object database for Python: a program stores its own objects (records, dictionaries, lists,
sets) rather than rows in tables, and reads them back as objects. It is a library, not a server: the program that
opens a database is the database engine, in its own process.

## Who this is for

- **A Python programmer who knows a relational database**, from SQL or from an ORM such as SQLAlchemy or Django's.
  Where an idea looks like something you know (a transaction, an index, an isolation level, an audit table), the
  chapter says where the likeness holds and where it stops. [Coming from SQL](coming-from-sql.md) maps the
  concepts one by one.
- **A programmer who knows ZODB**, Python's long-standing object database. Much will look familiar, and some of it
  works the other way round. [Coming from ZODB](coming-from-zodb.md) maps the concepts one by one.
- **A programmer who knows neither**, from a course. Nothing is assumed beyond Python. Each chapter starts from a
  problem, says the idea in plain words, and names it afterwards; the [glossary](glossary.md) lists every name
  with the chapter that teaches it.

## 1. A stored value never changes

Ann opens deal 5 to read it while Bob is changing its amount. In most databases one of two things happens: Ann
waits for Bob, or Ann reads a deal that is half old and half new, or the database keeps an old copy aside just
for her until she is done.

`proto_db` does none of these, because nothing stored is ever changed in place. Bob's change does not edit deal 5:
it builds a *new* deal 5, which shares with the old one everything that did not change. Ann keeps reading the old
one, which is still whole, for as long as she likes. When Bob publishes his change, the next reader sees the new
one. Nobody waits, and nobody sees half of anything.

The same holds for the collections that hold the deals. Adding a deal to a dictionary of ten thousand does not copy
the ten thousand: the collections are trees, and a change copies only the short path from the changed element to
the top. Everything else is shared, by pointer, between the old collection and the new one.

```text
   old dictionary          new dictionary
        (A)                     (A')          a change copies the path A' -> C' -> deal 5'
       /   \                   /   \
     (B)   (C)              (B)    (C')       B and everything under it is shared, not copied
     ...   / \                     /  \
        d4   d5                  d4    d5'
```

The price is that a change is a new value, and that the program must keep the new value it was given: a change
whose result is thrown away changed nothing. Runs in [chapter 2](02-values-and-collections.md).

## 2. Every commit is a version, and every version stays

A commit publishes a new version of the whole database, which shares what did not change with the one before.
Because no version is ever overwritten, each one stays readable: "the pipeline as it was last Tuesday" is not a
backup to restore or a history table to query, it is an ordinary read of an older version.

Each record can also point at the record it replaced, so the versions of one deal form a chain: lead, then
qualified by Ann, then proposal by Bob. Asking "who changed this deal, and what was it before?" is following that
chain.

The price is disk: a database keeps what it wrote, and grows with every change it keeps. Runs in
[chapter 1](01-first-database.md) and [chapter 6](06-time.md).

## 3. A transaction is an object that reads one version

A transaction is a plain Python object: it reads one committed version, fixed when it began, and collects the
changes it wants to make. It is not tied to a thread or a connection; a program may hold several at once and hand
one from thread to thread. Until it commits, nothing it wrote exists for anybody else. When it commits, it publishes
all of its changes as one new version, or none of them. Runs in [chapter 1](01-first-database.md).

## 4. The commit checks what you relied on, not what you locked

Ann moves deal 5 to "qualified" while Bob closes deal 6. Both read the same version of the deals, and both commit.
Should the second commit be refused?

The usual answers are to lock what you are about to change, so that others wait, or to remember a version number
of the whole table and refuse the commit if anything in it changed. The first makes people wait. The second
refuses Bob for a change to a deal he never looked at.

`proto_db` records, for each operation, what it relied on ("key 6 still holds the deal I read") and what it wants
to do ("key 6 becomes this new deal"). At commit, it checks only what this transaction relied on, against the
newest version. Ann's change did not touch key 6, so Bob's commit succeeds, and his change is applied to the deals
as Ann left them: both changes are kept. Had they both changed deal 5, the second commit would be refused, and its
work redone on the new version, where it sees the first change. No lock is ever taken on the data, and nobody
waits while they work: the only step taken one at a time is the brief check and publication of each commit. And no
update is lost, on one condition: a transaction reads what it changes inside itself. A value carried over from an
older transaction and written back is not checked against what was committed meanwhile, and replaces it; chapter
5 shows the case and the habit that avoids it.

The guarantee is that the committed transactions have the same effect as running them one after the other, in the
order they committed; a relational database calls this level of isolation *serializable*. Runs in [chapter 5](05-concurrency.md).

## 5. Some things keep their identity while their facts change

When Ann's surname is corrected, every deal she owns must show the corrected name. When a deal moves to a new
stage, the deal as it was must stay as it was, because a quote was sent on it.

These are two different kinds of thing. A deal at a moment is a *fact*: it does not change, and its next state is a
new record that points at it. Ann is a *thing with an identity*: what matters is the current state of Ann, and
whoever refers to her must see it. `proto_db` keeps the first kind as plain immutable records, and the second in a
named place of its own, a *cell*, whose value a commit replaces; a record that refers to Ann holds a small reference
to that cell, and always reads her current state through it. (The named entry points of a database, chapter 1's
roots, are also replaced by commits; what sets a cell apart is that other records can refer to it.) Deciding, for each thing, which kind it is, is the first step of
modelling. Runs in [chapter 3](03-modelling.md).

## 6. An index is part of the value it indexes

A list of a thousand deals can be searched for "every proposal" by reading all thousand. A program in a hurry keeps
beside it a dictionary from stage to deal numbers, and then has to remember to update it on every change, in every
program, forever; the day one writer forgets, the two disagree and nobody can tell which one is right.

In `proto_db`, an index is part of the collection itself: it is rebuilt along the same short path as every change,
in the same step, so no version of the collection can have an index that disagrees with it. A planner chooses, for
each query, the cheapest way to read, and can always say what it chose. Search by meaning ("deals like this one")
is one more kind of index, and works the same way. Runs in [chapter 4](04-indexes-and-queries.md) and
[chapter 9](09-vector-search.md).

## 7. The meaning of the data can live in the database too

What a deal *is*, that its owner is a user, that a user has deals, that its amount is in the company's currency,
that "pipeline" sums the open deals: in most systems that knowledge lives in copies, in the application's classes,
in a report's SQL, in a wiki, in the instructions given to an AI assistant, in people's heads. The copies drift
apart and nobody notices.

`proto_db` can keep that description, the *model*, in the database, next to the data it describes. Every program,
tool or assistant reads it from there, the database checks the data written through the model against its rules at
every commit (a raw write of a stored record is not checked), and every change of meaning is recorded with who made
it and why. Modules from different teams can add to one kind of thing without editing each other, and every reader
composes them in the same order. Runs in [chapter 3](03-modelling.md), [chapter 8](08-extensible-models.md), and in
depth in the [semantic model tutorial](semantic-model/README.md).

## 8. Durability is publishing, and agreement is not a lock

A commit that returned must survive a power cut. `proto_db` writes a new version beside the old ones and then
publishes it in one step; a crash before that step leaves the previous version, whole, and a crash after it leaves
the new one. There is never a half-written database to repair. Runs in
[chapter 7](07-durability-and-operations.md).

When several machines must write one database, the obvious answer is a lock in the shared storage. `proto_db`
instead has the machines agree among themselves, by majorities, on one order of commits, and uses the storage only
as a last safety net. No safety rule depends on a clock or a timeout: slow machines and lost messages can make a
commit fail or its outcome unknown, never make it wrong. Runs in [chapter 10](10-cluster.md).

## From idea to chapter

| Idea | In plain words | Where it runs |
| --- | --- | --- |
| 1. A stored value never changes | A change builds a new value that shares what did not change; readers never wait and never see half a change | [2. Values and collections](02-values-and-collections.md) |
| 2. Every commit is a version | Every version stays readable; a record can point at the one it replaced | [1. First database](01-first-database.md), [6. Time](06-time.md) |
| 3. A transaction reads one version | A plain object, fixed on one version, publishing all its changes or none | [1. First database](01-first-database.md) |
| 4. The commit checks what you relied on | No locks on data; unrelated writers both commit; an update read and written in one transaction is never lost | [5. Concurrency](05-concurrency.md) |
| 5. Identity that outlives its facts | Facts at a moment are records; things whose current state matters live in a named place | [3. Modelling](03-modelling.md) |
| 6. An index is part of the value | It cannot disagree with its collection; a planner chooses how to read | [4. Indexes and queries](04-indexes-and-queries.md), [9. Vector search](09-vector-search.md) |
| 7. The meaning lives in the database | One description that every reader asks, checked at commit, its changes attributed | [3. Modelling](03-modelling.md), [8. Extensible models](08-extensible-models.md), [the semantic model tutorial](semantic-model/README.md) |
| 8. Publishing, and agreement | A commit is published in one step; machines agree by majorities, never by the clock | [7. Durability](07-durability-and-operations.md), [10. Cluster](10-cluster.md) |

The principles behind these ideas, and the decisions that follow from them, are in
[the design principles](../design-principles.md) and [the decision record](../decisions.md).

Next: [1. Install and first database](01-first-database.md)
