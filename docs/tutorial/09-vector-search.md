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
the direction of the arrows (1 means the same direction, 0 unrelated, -1 opposite), `"l2"` is the straight-line
distance between their tips, and `"ip"`, the inner product, multiplies the components and adds them up. A
vector index is the third index kind of chapter 4, and works like the other two: it belongs to a collection,
every change of the collection keeps it current, and the planner uses it, so `near` combines with ordinary
conditions in one query.

**If you know SQL or an ORM.** Vector extensions of relational databases, such as pgvector, also keep the
embeddings in the table, next to the row they describe, for the same reason: no second copy. The likeness holds
there. What `proto_db` adds is what chapter 4 said of every index: the vector index is part of the collection's
value, so a snapshot or an as-of read (chapter 6) searches the embeddings of its own version.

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

The plan is a `VectorSearch` over the index's own search, `VectorExact`. The `exact` backend ranks every vector
and re-scores the candidates exactly, so its answer equals brute force (`brute` sorts all 600 deals by cosine
similarity with deal 42). Results come nearest first, and opportunity 42 is its own first neighbour. All five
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
does, here deal 42 itself and one other.

### 3. At an edge: a deal without a usable embedding

Not every deal has an embedding: the model may not have run yet on a new deal, or a bug may store a vector of
the wrong length. Such a deal is not refused. It stays in the collection, the index counts it as invalid, and
no search ever returns it. A query vector of another dimension than the index's, on the other hand, is refused,
because no index can answer it and `near` cannot be checked element by element:

```python
from proto_db import ProtoNotSupportedError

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
    print(type(error).__name__ + ":", str(error).split(";")[1].strip())
```

Output:

```text
603 deals | 600 valid vectors | 3 invalid
ever returned: set()
ProtoNotSupportedError: add a vector index on its path
```

`k=603` asks for every deal, and still none of the three comes back. The invalid group lets `validate`
account for every element of the collection, so a deal is never silently lost from the index; it is only kept
out of the search. The collection `edge` was never stored: the transaction is still open and is ended later.

## Choosing a backend

The backend is how the index searches. The choice trades exactness for speed:

* `exact` is the default and never approximate; its cost grows with the collection, because it reads every
  vector.
* `ivf_flat` groups the vectors around `nlist` centres (by k-means, from a fixed seed) and searches only the
  `nprobe` groups whose centres are nearest to the query: it trades **recall**, the share of the true nearest
  neighbours it finds, for speed. Measure recall on your own data before choosing it; the
  [vector search tutorial](../source/tutorials/vector-search.rst) shows how.
* `hnsw` is optional (`pip install --pre "proto_db[hnsw]"`); `hnswlib` re-enables the GIL on free-threaded
  CPython when it is imported.
* Under concurrency the `exact` and `hnsw` indexes keep the fine units of chapter 5: writers of different
  opportunities do not conflict. An `ivf_flat` index cannot (its lists depend on the whole collection), so
  every write to a collection that carries one takes the whole collection. A vector search itself reads the
  whole collection.

Recall measured, on these 600 deals: the same index with the `ivf_flat` backend, 16 groups, searching 1 of them
and then all 16, against the exact answer, for the 10 nearest neighbours of 30 deals. `remove_index` and
`add_index` answer a new collection with the other index; nothing is stored:

```python
def recall(nprobe, queries=range(0, 600, 20), k=10):
    ivf = deals.remove_index("by_meaning").add_index(
        VectorIndex("by_meaning", "vec", DIM, metric="cosine", backend="ivf_flat", nlist=16, nprobe=nprobe))
    found = 0
    for n in queries:
        exact = {d.number for d in from_collection(deals).where(F.vec.near(deals.get_at(n).vec, k=k)).to_list()}
        approximate = {d.number for d in from_collection(ivf).where(F.vec.near(deals.get_at(n).vec, k=k)).to_list()}
        found += len(exact & approximate)
    return found, k * len(queries)

for nprobe in (1, 16):
    found, wanted = recall(nprobe)
    print(f"nprobe={nprobe:2}: {found} of {wanted} true neighbours found ({found / wanted:.0%})")
```

Output:

```text
nprobe= 1: 180 of 300 true neighbours found (60%)
nprobe=16: 300 of 300 true neighbours found (100%)
```

Searching one group of sixteen misses four true neighbours in ten here; searching every group is exact again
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

**2.** With 16 groups, how many must an `ivf_flat` index search to find at least 99% of the true neighbours
on this data? Use `recall` from "Choosing a backend".

Solution.

```python
for nprobe in (2, 4, 8):
    found, wanted = recall(nprobe)
    print(f"nprobe={nprobe}: {found} of {wanted}")
```

Output:

```text
nprobe=2: 266 of 300
nprobe=4: 300 of 300
nprobe=8: 300 of 300
```

Two groups find 266 of the 300 (89%), not enough; four groups of sixteen, about a quarter of the vectors,
find all 300 here. The answer is a fact of this data and these parameters (and of this version of the deals,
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
  example showed, and so is a query that asks for another metric than the index's.
* **`exact` reads every vector.** Its answer equals brute force, and its cost grows with the collection. The
  first query of a new version pays for building the search's snapshot of the vectors.
* **`ivf_flat` is approximate.** It finds fewer neighbours than exist, by an amount that depends on the data and
  on `nprobe`, and every write to a collection that carries one conflicts with every other write to it. `hnsw`
  needs an extra package and turns the GIL back on.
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
* `exact` equals brute force; `ivf_flat` trades recall for speed, and its recall must be measured.
* `explain()` says which backend answered, with which metric, and which conditions the index searched itself.
* Kept in the deals and indexed in the collection, embeddings change in the same commit as the deals; a second
  vector store is a copy that drifts.

Depth: [vector search](../source/tutorials/vector-search.rst) and [range and vector queries in the queries
tutorial](queries/05-range-vector-and-custom-indexes.md).

Next: [chapter 10](10-cluster.md), one database written by several machines.
