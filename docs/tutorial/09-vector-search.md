# 9. Vector search

[Tutorial](README.md) · [Glossary](glossary.md) · previous: [8. Extensible models](08-extensible-models.md) ·
next: [chapter 10](10-cluster.md)

Bob is preparing a proposal for opportunity 42, a licence renewal, and would like to reuse what worked before.
He asks the ERP a question that none of the earlier chapters can answer: **which other opportunities are like
this one?** Not "in the same stage" or "for a larger amount", but about the same thing. This chapter shows how
a database can answer a question of resemblance, which part of the work is the database's and which is not,
and why the answer belongs inside the database rather than beside it. It runs with numpy installed
(`pip install --pre "proto_db[vectors]"`); [What this does not do](#what-this-does-not-do) says what changes
without it.

## The problem

The queries of chapter 4 compare an attribute with a value: `stage == "won"`, `amount >= 50000`. "Like deal 42"
is not a value of any attribute. Two deals are alike when their descriptions are about the same thing, and the
words can differ completely: "renewal of 200 seats" and "subscription extension for the sales team" are the
same kind of deal.

The obvious ways both fail:

- **Match keywords in the titles.** Search the other deals for the words of deal 42's title. The two titles above
  share no word, so the search misses the one deal Bob wanted; and "server licence" and "licence plate reader"
  share a word and nothing else, so it finds a deal he did not want. Keywords compare spelling, not meaning.
- **Keep the meaning in a second store.** A dedicated vector database, or a dictionary in the application,
  beside the ERP: one entry per deal, written by a job that runs after each change. It answers resemblance
  well, but it is a second copy of the deals, and it drifts. When Cy deletes a duplicate deal, or Ann rewrites a
  deal's description, the ERP changes in one commit and the second store changes later, or never if the job
  failed. Until then it answers with deals that no longer exist and with what deals used to be about. [The copy
  that drifts](#the-copy-that-drifts) runs exactly that.

**The idea, in plain words.** Let a model that understands text turn each description into a list of numbers,
the same length for every text, placed so that texts about similar things get lists that point in nearly the
same direction. Think of each list as an arrow in a space with many directions: "licence renewal" and
"subscription extension" point almost the same way, "server hardware" points elsewhere. "Like deal 42" then
becomes a question about numbers, **whose arrow points closest to deal 42's?**, and a database can answer it.
The database does not need to understand the text, only to store the lists and find the closest ones quickly.
And if the lists are stored in the deals themselves, and the structure that finds the closest is part of the
collection, a deal and its list change in the same commit, and no second copy exists to drift.

**Its name.** The list of numbers is an [embedding](glossary.md). It is computed by an embedding model outside
the database (a hosted service or a local model); **`proto_db` never computes embeddings**: it stores the ones
you give it and searches them. The elements whose embeddings are closest to a given one are its [nearest
neighbours](glossary.md), and a [vector index](glossary.md) is the index that finds them without comparing the
query with every element by hand. How "closest" is measured is the index's *metric*: `"cosine"` compares only
the direction of the arrows (1 means the same direction, 0 at right angles, -1 opposite; what a value means for
resemblance depends on the model, and many models put almost every pair above 0.5), `"l2"` is the straight-line
distance between their tips, and `"ip"`, the inner product, multiplies the components and adds them up. A
vector index is a third index kind, beside the two of chapter 4, and works like them: it belongs to a collection,
every change of the collection keeps it current, and the planner uses it, so `near` combines with ordinary
conditions in one query.

**If you know SQL or an ORM.** Vector extensions of relational databases, such as pgvector, also keep the
embeddings in the table, next to the row they describe, for the same reason: no second copy. The likeness holds
there, and `ORDER BY embedding <-> query LIMIT k` is the nearest neighbours query. A PostgreSQL snapshot, too,
sees only the embeddings of its own version. Two things differ. Because the vector index is part of the
collection's value (chapter 4), any past version can be searched (chapter 6), not only the versions a running
snapshot still holds. And the other conditions of a query are searched together with the vector, where
pgvector's approximate indexes filter the rows after the index scan, so a `WHERE` clause can leave fewer than
`k` rows (pgvector 0.8 added iterative scans to ease that).

## Examples

### 1. Simple: opportunities with embeddings

In an application the embeddings come from an embedding model. Here they are seeded random vectors, so the
chapter is deterministic, and each opportunity's vector is a small random perturbation of one of three "topics"
(licences, hardware, services), so that neighbours exist. A real model gives hundreds or thousands of numbers
per text; eight are enough to see every mechanism:

```python
import math
import random

from proto_db import F, MemoryStorage, ObjectSpace, VectorIndex, from_collection

DIM = 8
rng = random.Random(11)
TOPICS = {name: [rng.uniform(-1, 1) for _ in range(DIM)] for name in ("licences", "hardware", "services")}

def embedding(topic):
    return tuple(x + rng.gauss(0, 0.35) for x in TOPICS[topic])

def cosine(a, b):
    dot = sum(x * y for x, y in zip(a, b))
    return dot / (math.sqrt(sum(x * x for x in a)) * math.sqrt(sum(y * y for y in b)))

space = ObjectSpace(MemoryStorage())
db = space.new_database("erp")
rows = [(n, list(TOPICS)[n % 3], ("lead", "qualified", "proposal", "won")[n % 4]) for n in range(600)]
with db.new_transaction() as tr:
    deals = tr.new_dictionary().add_index(VectorIndex("by_meaning", "vec", DIM, metric="cosine"))
    for number, topic, stage in rows:
        deals = deals.set_at(number, tr.new_object(number=number, topic=topic, stage=stage, vec=embedding(topic)))
    tr.set_root_object("opportunities", deals)

tr = db.new_transaction()
deals = tr.get_root_object("opportunities")
print(len(deals), deals.index_names(), deals.get_index("by_meaning").explain()["kind"])
tr.abort()
```

Output:

```text
600 ['by_meaning'] VectorIndex
```

`embedding(topic)` stands in for the model: it returns a tuple of eight floats. `cosine(a, b)` is the cosine
similarity written out, used below to check the index's answers by brute force. The opportunity keeps its
embedding in an ordinary attribute, `vec`, like its stage.

`VectorIndex(name, path, dim, metric, backend)` fixes the attribute the index reads (`"vec"`), the dimension
(every embedding has `DIM` numbers), the metric and the backend, the algorithm that searches, `"exact"` by
default (Choosing a backend, below). `add_index` attaches it to the collection, as in chapter 4; every
`set_at` afterwards keeps it current.

### 2. Realistic: the deals most like deal 42

`F.vec.near(target, k=5)` is a query condition: "the 5 elements whose `vec` is nearest to `target`". The
helper `plan_of` prints the plan's steps from the top down, as chapter 4 did:

```python
def plan_of(query):
    names, node = [], query.explain()
    while node:
        names.append(node["plan"])
        node = node["children"][0] if node.get("children") else None
    return " <- ".join(names)

tr = db.new_transaction()
deals = tr.get_root_object("opportunities")
target = deals.get_at(42).vec
like_42 = from_collection(deals).where(F.vec.near(target, k=5))
found = [d.number for d in like_42.to_list()]
brute = [n for n, _ in sorted(((n, cosine(target, deals.get_at(n).vec)) for n in range(600)), key=lambda p: -p[1])][:5]
print(plan_of(like_42), "|", found, "| same as brute force:", found == brute)
print("topics:", {deals.get_at(n).topic for n in found})
```

Output:

```text
VectorSearch <- VectorExact | [42, 378, 384, 573, 348] | same as brute force: True
topics: {'licences'}
```

The plan is a `VectorSearch` over the index's own search, `VectorExact`. The `exact` backend scores every
vector. With numpy it first screens them all at once in floating point, keeping a safety margin, and then
re-scores exactly every candidate that could be among the nearest, so its answer equals brute force (`brute`
sorts all 600 deals by cosine similarity with deal 42). Up to ties: two deals whose vectors score exactly the
same are ordered by an internal identity of the element, not by their number, so the order of a tie is the same
for every query of one version but can differ between two collections built from the same data. Results come nearest first, and opportunity 42 is its own first neighbour. All five
are licence deals, the topic of deal 42: resemblance found from the numbers alone.

**Nearest among the ones that match.** Bob wants won deals, because their proposals were accepted. "The three
won deals most like this one" is not "the three nearest, then keep the won ones", which here returns none:
none of the five nearest is won. The other conditions go to the index, which finds the k nearest among the
elements that satisfy them:

```python
won_like_42 = from_collection(deals).where(F.vec.near(target, k=3) & (F.stage == "won"))
got = [d.number for d in won_like_42.to_list()]
expected = [n for n in sorted(range(600), key=lambda n: -cosine(target, deals.get_at(n).vec))
            if deals.get_at(n).stage == "won"][:3]
print(got, [deals.get_at(n).stage for n in got], got == expected)
close = from_collection(deals).where(F.vec.near(target, threshold=0.9)).to_list()
print(len(close), "with cosine similarity >= 0.9:",
      {d.number for d in close} == {n for n in range(600) if cosine(target, deals.get_at(n).vec) >= 0.9})
```

Output:

```text
[87, 327, 183] ['won', 'won', 'won'] True
2 with cosine similarity >= 0.9: True
```

`expected` is the definition, by brute force: every deal sorted by similarity, the won ones kept, the first
three taken. Give `k`, a `threshold`, or both ("the k nearest among those at least this similar"). With the
cosine metric the threshold is a similarity: 0.9 keeps the deals whose arrows point almost exactly as deal 42's
does, here deal 42 itself and one other. With `ip` it is also a least score, but with `l2` it is a greatest
distance: `threshold=0.5` keeps the vectors at most 0.5 away, so a threshold kept when the metric changes asks
for something else.

### 3. At an edge: a deal without a usable embedding

Not every deal has an embedding: the model may not have run yet on a new deal, or a bug may store a vector of
the wrong length. Such a deal is not refused. It stays in the collection, the index counts it as invalid, and
no search ever returns it. A query vector of another dimension than the index's, on the other hand, is refused,
because the index cannot answer it and `near` cannot be checked element by element, and so is a query vector of
zeros under cosine, which has no direction to compare:

```python
from proto_db import ProtoNotSupportedError, ProtoValidationError

def add_deal(collection, number, **attributes):
    return collection.set_at(number, tr.new_object(number=number, topic="services", stage="lead", **attributes))

edge = add_deal(deals, 600, vec=(1.0, 2.0))                   # two numbers where the index wants eight
edge = add_deal(edge, 601)                                    # no embedding at all
edge = add_deal(edge, 602, vec=(float("nan"),) * DIM)         # eight numbers, but not finite ones
info = edge.get_index("by_meaning").explain()
print(len(edge), "deals |", info["vectors"], "valid vectors |", info["invalid"], "invalid")
print("ever returned:", {d.number for d in from_collection(edge).where(F.vec.near(target, k=603)).to_list()}
      & {600, 601, 602})
try:
    from_collection(edge).where(F.vec.near((1.0, 2.0), k=3)).to_list()
except ProtoNotSupportedError as error:
    print(type(error).__name__ + ":", str(error).rsplit(": ", 1)[1])
try:
    from_collection(edge).where(F.vec.near((0.0,) * DIM, k=3)).to_list()
except ProtoValidationError as error:
    print(type(error).__name__ + ":", str(error).split(":")[0])
```

Output:

```text
603 deals | 600 valid vectors | 3 invalid
ever returned: set()
ProtoNotSupportedError: the vector index 'by_meaning' on vec holds vectors of dimension 8, and the query vector has 2 numbers (D156)
ProtoValidationError: The query vector of the 'near[]' term on vec is all zeros
```

<!-- glossary-ok: term -->
`k=603` asks for every deal, and still none of the three comes back. The index keeps the three in a group of
their own, so it accounts for every element of the collection (600 valid and 3 invalid make the 603 deals): a
deal is never silently lost from the index, only kept out of the search. The refusal names the index and both
dimensions, and a query that asks for another metric than the index's is told both metrics the same way
(decision D156). The vector of zeros is refused before anything is searched. The collection `edge` was never
stored: the transaction is still open and is ended later.

## Choosing a backend

The backend is how the index searches. The choice trades exactness for speed:

* `exact` is the default and never approximate; its cost grows with the collection, because it reads every
  vector.
* `ivf_flat` groups the vectors around `nlist` centres and searches only the `nprobe` groups whose centres are
  nearest to the query: it trades **recall**, the share of the true nearest neighbours it finds, for speed. The
  centres are found by k-means, which places them where the vectors gather by averaging repeatedly, from a
  fixed seed. The index computes them when it first holds `nlist` vectors, and again whenever it has grown to
  `retrain_growth` times (4 by default) the size it was trained at; the write that crosses the mark pays for it.
  In between, a new vector joins the group of its nearest centre, so recall can drift as the data changes. With
  other conditions, it widens its search until it finds `k` elements that match them (or has searched every
  group): it returns `k` when `k` match, but which ones is approximate too. Measure recall on your own data
  before choosing it; the [vector search tutorial](../source/tutorials/vector-search.rst) shows how.
* `hnsw` is optional (`pip install --pre "proto_db[hnsw]"`). It searches a graph built by the `hnswlib` package,
  rebuilt in each process for each new version of the collection, and approximate. Importing `hnswlib`
  re-enables the GIL, the lock that lets only one thread run Python code at a time, in the whole process, on the
  free-threaded build of CPython 3.14 that runs threads in parallel without it.
* Under concurrency the `exact` and `hnsw` indexes keep the fine units of chapter 5: writers of different
  opportunities do not conflict. An `ivf_flat` index cannot (its lists depend on the whole collection), so
  every write to a collection that carries one takes the whole collection.
* A vector search depends on the whole collection, whatever the backend: a transaction that searches and then
  writes, even elsewhere, conflicts with any concurrent write to the collection (the unit `WHOLE` of chapter 5).
  To search and then record what was found, search in a transaction that only reads, and write in another one,
  accepting that the collection may have changed in between.

Recall measured, on these 600 deals: the same index with the `ivf_flat` backend, 16 groups, searching 1 of them
and then all 16, against the exact answer, for the 10 nearest neighbours of 30 new query vectors, drawn like the
deals' but stored in none of them. (A stored deal's own vector would find that deal first in every group it
searches, which flatters the figure.) `remove_index` and `add_index` answer a new collection with the other
index; nothing is stored:

```python
held_out = random.Random(5)
QUERIES = [tuple(x + held_out.gauss(0, 0.35) for x in TOPICS[list(TOPICS)[i % 3]]) for i in range(30)]

def recall(nprobe, queries=QUERIES, k=10):
    ivf = deals.remove_index("by_meaning").add_index(
        VectorIndex("by_meaning", "vec", DIM, metric="cosine", backend="ivf_flat", nlist=16, nprobe=nprobe))
    found = 0
    for vector in queries:
        exact = {d.number for d in from_collection(deals).where(F.vec.near(vector, k=k)).to_list()}
        approximate = {d.number for d in from_collection(ivf).where(F.vec.near(vector, k=k)).to_list()}
        found += len(exact & approximate)
    return found, k * len(queries)

for nprobe in (1, 16):
    found, wanted = recall(nprobe)
    print(f"nprobe={nprobe:2}: {found} of {wanted} true neighbours found ({found / wanted:.0%})")
```

Output:

```text
nprobe= 1: 162 of 300 true neighbours found (54%)
nprobe=16: 300 of 300 true neighbours found (100%)
```

Searching one group of sixteen misses almost half of the true neighbours here (162 of 300 found); searching every group is exact again
(`nprobe == nlist`), and costs what `exact` costs. The figures are of this data: a real embedding model gives
other ones, which is why they must be measured, not assumed. Measured latency and recall by backend and size
are in [performance](../source/performance.rst).

## Ask the database

Which backend answers a query, with which metric, and whether the other conditions were given to the index or
left to a filter: `explain()` says it. The index's own `explain()` says how many elements it searches and how
many it keeps aside:

```python
step = like_42.explain()["children"][0]
print(step["plan"], "| backend:", step["backend"], "| metric:", step["metric"], "| rows expected:",
      step["estimate"]["rows"])
print("given to the index with near:", won_like_42.explain()["children"][0]["where"])
index = deals.get_index("by_meaning").explain()
print({key: index[key] for key in ("backend", "dim", "metric", "params", "vectors", "invalid")})
```

Output:

```text
VectorExact | backend: exact | metric: cosine | rows expected: 5.0
given to the index with near: {'path': 'stage', 'op': '==', 'value': 'won'}
{'backend': 'exact', 'dim': 8, 'metric': 'cosine', 'params': {'numpy': True}, 'vectors': 600, 'invalid': 0}
```

The `where` of the index step is the condition `stage == "won"`, searched by the index together with `near`,
not filtered after it: the planner hands the other conditions to the index whenever `k` is set, which is why
the three won deals were found. `params` holds the backend's parameters: `{'numpy': True}` means the exact
backend uses numpy, when it is installed, to screen the candidates before it re-scores them exactly. An
`ivf_flat` index reports `nlist`, `nprobe` and its seed there, and also `lists` and `trained_size`.

## The copy that drifts

The tempting design keeps the embeddings in a second store beside the database, here a dictionary from deal
number to vector, filled once from the deals and searched by brute force. Then Cy deletes deal 378, a
duplicate, and Ann rewrites deal 384, which turns out to be a hardware deal, so its embedding changes. Both
changes are committed; the job that should update the second store did not run:

```python
side_store = {d.number: d.vec for d in deals.values()}              # the second copy, taken once

def side_nearest(vector, k):
    return sorted(side_store, key=lambda n: -cosine(vector, side_store[n]))[:k]

tr.abort()
with db.new_transaction() as tr:
    current = tr.get_root_object("opportunities")
    current = current.remove_at(378)                                 # Cy deletes a duplicate
    current = current.set_at(384, current.get_at(384).with_(topic="hardware", vec=embedding("hardware")))
    tr.set_root_object("opportunities", current)

tr = db.new_transaction()
deals = tr.get_root_object("opportunities")
from_side = side_nearest(target, 5)
print("second store:", from_side, "| still a deal:", [deals.get_at(n) is not None for n in from_side])
print("vector index:", [d.number for d in from_collection(deals).where(F.vec.near(target, k=5)).to_list()])
```

Output:

```text
second store: [42, 378, 384, 573, 348] | still a deal: [True, False, True, True, True]
vector index: [42, 573, 348, 87, 450]
```

The second store still answers deal 378, which no longer exists, and deal 384 as a licence deal. Updating it
"right after the commit" does not close the gap: a crash between the commit and the update leaves the two
apart, a transaction that updates the store and then aborts leaves them apart the other way, and a reader in
between sees one state in the ERP and another in the store. Nor can it answer for the past: a report run on
last week's snapshot (chapter 6) would search this week's vectors.

The vector index has none of these gaps, because it is not a copy: it is part of the collection, the removal
and the new embedding changed it in the same commit, and every snapshot searches the embeddings of its own
version.

## Exercises

**1.** Find the four deals in stage `proposal` most like deal 7, among those with a cosine similarity of at
least 0.8 to it, and check the answer against brute force.

Solution.

```python
seven = deals.get_at(7).vec
query = from_collection(deals).where(F.vec.near(seven, k=4, threshold=0.8) & (F.stage == "proposal"))
got = [d.number for d in query.to_list()]
expected = sorted((d.number for d in deals.values() if d.stage == "proposal" and cosine(seven, d.vec) >= 0.8),
                  key=lambda n: -cosine(seven, deals.get_at(n).vec))[:4]
print(got, got == expected, "| plan:", plan_of(query))
```

Output:

```text
[466, 478, 166, 82] True | plan: VectorSearch <- VectorExact
```

`k` and `threshold` together mean "the k nearest among those at least this similar", and the stage condition
is searched with them.

**2.** With 16 groups, how many must an `ivf_flat` index search, at least, to find 99% of the true neighbours
on this data? Use `recall` from "Choosing a backend".

Solution. Try 1, 2, 3, ... groups and stop at the first that is enough:

```python
for nprobe in range(1, 17):
    found, wanted = recall(nprobe)
    print(f"nprobe={nprobe}: {found} of {wanted} ({found / wanted:.1%})")
    if found >= 0.99 * wanted:
        break
```

Output:

```text
nprobe=1: 172 of 300 (57.3%)
nprobe=2: 246 of 300 (82.0%)
nprobe=3: 285 of 300 (95.0%)
nprobe=4: 296 of 300 (98.7%)
nprobe=5: 300 of 300 (100.0%)
```

Four groups find 296 of the 300 (98.7%), just short; five groups of sixteen, about a third of the vectors,
are the least that is enough here, and find all 300. The answer is a fact of this data and these parameters (and of this version of the deals,
after the two changes above), not a rule: measure on yours.

**3.** The space is still open, and so is a transaction. End both.

Solution.

```python
tr.abort()
space.close()
print("closed")
```

Output:

```text
closed
```

## What this does not do

* **It computes no embedding.** `proto_db` stores and searches the vectors you give it. Choosing the embedding
  model, calling it, and storing its result in the deal (in the same transaction as the text it describes, so
  that the two never disagree) is the application's work. When the model changes, every embedding must be
  recomputed: vectors from two models are not comparable.
* **The dimension and the metric are fixed by the index.** A query of another dimension is refused, as the edge
  example showed, and so is a query that asks for another metric than the index's (`near(..., metric="l2")`); the
  refusal names the index and what it expects. To change either, remove the index and add a new one, as `recall` does; the new
  index is built over the whole collection.
* **A stored vector of zeros is not refused.** It has no direction: under cosine a query vector of zeros is
  refused (D156), but a stored one counts as a valid vector and scores 0 against every query, so it ties with
  every deal unrelated to the query. Keep zero vectors out of the collection. Under `l2` and `ip` a vector of
  zeros is an ordinary point, and a query of zeros is answered.
* **`exact` reads every vector.** Its answer equals brute force up to ties, and its cost grows with the
  collection. The first query of a new version of the collection pays for building the search's snapshot of the
  vectors, proportional to their number; a commit that does not change the collection does not make a new one.
  Once, on one machine, with numpy: about 40 ms for 20,000 vectors of 8 numbers, then 1 to 2 ms a query. The
  same holds for an `hnsw` graph, whose rebuild costs more. Measured latency by backend and size is in
  [performance](../source/performance.rst).
* **`ivf_flat` and `hnsw` are approximate.** They find fewer neighbours than exist, by an amount that depends on
  the data and on their parameters, with or without other conditions; every write to a collection that carries
  an `ivf_flat` index conflicts with every other write to it. `hnsw` needs an extra package, turns the GIL back
  on, and builds its graph with its own random choices.
* **A vector search conflicts with every write to its collection** (Choosing a backend): search in a
  transaction that only reads, then write in another.
* **Embeddings take room, and history keeps every one.** A vector is stored in its record as a tuple of floats:
  once, with `FileStorage`, 1,000 embeddings of 768 numbers took about 7 KB each. Every new embedding of a deal
  is a new version of the deal, and chapter 7 keeps every version: recomputing all embeddings after a change of
  model adds a full second copy of them, which nothing removes.
* **No text index.** `proto_db` has no built-in keyword or full-text search to combine with the vectors; the
  [custom index tutorial](../source/tutorials/custom-index.rst) builds a trigram index for substring search.
* **numpy is optional for the exact backend.** Without it the exact backend scores in pure Python, with the same
  answers; numpy makes the screening faster. An `ivf_flat` index trained without numpy may compute slightly
  different centres, which changes which group holds a vector, not the correctness of an answer, and so may
  change a measured recall like the one above.
* The decision behind the index and its backends is D39 in the [decision log](../decisions.md); the reference
  is the [vector search tutorial](../source/tutorials/vector-search.rst) and the
  [indexing framework](../source/indexing-framework.rst).

## What to take away

* An embedding turns "about the same thing" into "pointing the same way", a question a database can answer; it
  is computed outside the database, which only stores and searches it.
* A vector index finds the nearest neighbours of a vector and, combined with other conditions, the nearest
  among the elements that satisfy them, which is not the same as filtering the nearest.
* `exact` equals brute force, up to ties; `ivf_flat` trades recall for speed, and its recall must be measured,
  with queries that are not stored vectors.
* `explain()` says which backend answered, with which metric, and which conditions the index searched itself.
* Kept in the deals and indexed in the collection, embeddings change in the same commit as the deals; a second
  vector store is a copy that drifts.

Depth: [vector search](../source/tutorials/vector-search.rst) and [range and vector queries in the queries
tutorial](queries/05-range-vector-and-custom-indexes.md).

Next: [chapter 10](10-cluster.md), one database written by several machines.
