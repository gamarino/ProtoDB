# 5. Range, vector and custom indexes

The three built-in index kinds are equality, range and vector. This chapter goes through range queries and
their bounds, vector queries combined with ordinary conditions, and the two ways to go beyond the built-in
kinds: an index over a **computed key**, and an **`Index` subclass** of your own.

## The problem

Three questions from the sales team. Cy wants the opportunities whose title starts with `"opportunity 99"`.
Ann wants the notes closest in meaning to one note, but only among the notes of deals worth 8,000 or more. Bob
wants "the proposals between 9,000 and 9,999" to be answered in one step. The obvious ways each fall short:
`startswith` reads every title in Python (chapter 1); taking the four nearest notes and then dropping the small
ones returns fewer than four; and two conditions on two indexes read one index and check the other condition
row by row (chapter 3).

**The idea, in plain words.** Ask each question in a shape an index can answer. The strings that start with a
prefix are a range: from the prefix itself up to, but not including, the smallest string that sorts after all of
them (the prefix with its last character replaced by the next one). A similarity search can be restricted
before it ranks, so that it finds the nearest among the rows that qualify. And when no stored attribute is the
key you need, index a function of the record that computes it.

**Its name.** The first is a *range* with its *bounds*; the second a *filtered vector search* (`near` combined
with `&`); the third an index over a *computed key*, given by a registered *extractor*. Beyond these, an `Index`
subclass adds a new kind of index.

**If you know SQL or an ORM.** A range is `BETWEEN` or `>= ... AND < ...`, and a prefix as a range is what a
B-tree does for `LIKE 'x%'` (in PostgreSQL only under the C collation or with a `text_pattern_ops` index; here
strings always sort by code point). An index over an extractor is an expression index, and a range index over a
tuple key does much of what a composite index does. Where it stops: the planner does not rewrite `startswith`
into a range for you, nor two conditions into a tuple key; you write the range, or query the tuple key.

## The data

```python
from proto_db import F, MemoryStorage, ObjectSpace, RangeIndex, from_collection

import erp_app
from erp_app import plan_of

space = ObjectSpace(MemoryStorage())
db = space.new_database("erp")
erp_app.seed(db)
tr = db.new_transaction()
deals = tr.get_root_object("opportunities")
```

## Range bounds

`between(low, high)` includes both bounds; the variants exclude one or both, and `range(low, high, bounds)`
spells the bounds as an interval. The two smallest amounts in the data are 1,000 and 1,001:

```python
amounts = lambda query: sorted(d.amount for d in query.to_list())
for label, condition in [
    ("between(1000, 1001)", F.amount.between(1000, 1001)),
    ("between_open", F.amount.between_open(1000, 1001)),
    ("between_left_open", F.amount.between_left_open(1000, 1001)),
    ("between_right_open", F.amount.between_right_open(1000, 1001)),
    ('range(1000, 1001, "[)")', F.amount.range(1000, 1001, "[)")),
    ("amount < 1001", F.amount < 1001),
]:
    query = from_collection(deals).where(condition)
    print(f"{label:24} {plan_of(query):12} {amounts(query)}")
```

Output:

```text
between(1000, 1001)      IndexRange   [1000, 1001]
between_open             IndexRange   []
between_left_open        IndexRange   [1001]
between_right_open       IndexRange   [1000]
range(1000, 1001, "[)")  IndexRange   [1000]
amount < 1001            IndexRange   [1000]
```

A range compares values of one kind only, the kind of its bound, and an index and a scan agree on it. Numbers of
every type are one kind and compare exactly (`1 == 1.0 == Decimal(1)`); strings compare in code-point order.
`None`, booleans, strings and tuples are other kinds: `F.amount < 1001` never matches them, although a sort puts
them before or after the numbers. A date, a naive datetime and an aware datetime are three kinds too, so
`F.when < date(2027, 1, 1)` never matches a datetime. The order of the kinds is in
[decision D17](../../decisions.md).

## A prefix is a range

`startswith` is a `PythonFilter`, which no index can answer. Over a `RangeIndex` on a string, the same
question is a range from the prefix to the prefix with its last character replaced by the next one, and the
index answers it (exercise 2 handles the empty prefix and the last code point, which have no next character):

```python
with db.new_transaction() as wtr:
    wtr.set_root_object("opportunities", wtr.get_root_object("opportunities").add_index(RangeIndex("by_title", "title")))
tr.abort()
tr = db.new_transaction()
deals = tr.get_root_object("opportunities")

prefix = "opportunity 99"
as_filter = from_collection(deals).where(F.title.startswith(prefix))
as_range = from_collection(deals).where(F.title.range(prefix, prefix[:-1] + chr(ord(prefix[-1]) + 1), "[)"))
print(plan_of(as_filter), as_filter.count(), "|", plan_of(as_range), as_range.count(),
      "| same rows:", {d.number for d in as_filter.to_list()} == {d.number for d in as_range.to_list()})
```

Output:

```text
PythonFilter <- CollectionScan 11 | IndexRange 11 | same rows: True
```

## Vector queries

A `VectorIndex` answers `near`: the k nearest, the ones above a similarity threshold, or both. Combined with
other conditions by `&`, the other conditions go to the vector index, which checks them itself on each element
and finds the nearest **among** the elements that satisfy them; the conditions need no index of their own. The embeddings below are seeded random vectors, one cluster per topic (an
application gets them from an embedding model; `proto_db` never computes them). This section needs numpy.

```python
import random

from proto_db import VectorIndex

rng = random.Random(5)
centres = [[rng.uniform(-1, 1) for _ in range(4)] for _ in range(3)]
with db.new_transaction() as wtr:
    notes = wtr.new_dictionary().add_index(VectorIndex("by_meaning", "vec", 4, metric="cosine"))
    for n in range(300):
        vec = tuple(x + rng.gauss(0, 0.3) for x in centres[n % 3])
        notes = notes.set_at(n, wtr.new_object(number=n, topic=n % 3, amount=1000 + (n * 37) % 9000, vec=vec))
    wtr.set_root_object("notes", notes)

tr.abort()                                            # a new transaction sees the notes just committed
tr = db.new_transaction()
deals = tr.get_root_object("opportunities")
notes = tr.get_root_object("notes")
probe = notes.get_at(7).vec
for label, condition in [
    ("near, k=4", F.vec.near(probe, k=4)),
    ("near, k=4, amount >= 8000", F.vec.near(probe, k=4) & (F.amount >= 8000)),
    ("near, threshold 0.99", F.vec.near(probe, threshold=0.99)),
]:
    query = from_collection(notes).where(condition)
    found = query.to_list()
    print(f"{label:28} {plan_of(query):30} {[d.number for d in found]} topics {sorted({d.topic for d in found})}")
print("handed to the vector index:", from_collection(notes).where(F.vec.near(probe, k=4) & (F.amount >= 8000)).explain()["where"])
```

Output:

```text
near, k=4                    VectorSearch <- VectorExact    [7, 130, 22, 67] topics [1]
near, k=4, amount >= 8000    VectorSearch <- VectorExact    [208, 214, 232, 211] topics [1]
near, threshold 0.99         VectorSearch <- VectorExact    [7, 130, 22, 67, 154, 208, 214, 46, 31, 295, 79, 124] topics [1]
handed to the vector index: {'path': 'amount', 'op': '>=', 'value': 8000}
```

`VectorSearch` is the search; its child `VectorExact` is the `exact` backend, which compares the probe with every
stored vector. The plan's names do not show the other condition, but `explain()` does: the `VectorSearch` node
carries it under `"where"`. The second query returned four elements of 8,000 or more, nearest first; filtering
the four nearest afterwards would have returned fewer. Two `where` calls are one condition, so
`.where(F.vec.near(probe, k=4)).where(F.amount >= 8000)` means the same; to filter the four nearest afterwards,
filter the list in Python. The approximate backends restrict their search the same way: `ivf_flat` probes more
lists, and `hnsw` asks its graph for more candidates, doubling until k elements satisfy the condition (`hnsw`
ends with an exact search of every vector if they do not), so a very selective condition costs more, up to the
cost of the exact backend. The backends (`exact`, `ivf_flat`, optional `hnsw`), their recall and
their behaviour under concurrency are in the [vector search tutorial](../../source/tutorials/vector-search.rst)
and in chapter 9 of the [complete tutorial](../09-vector-search.md).

## An index over a computed key

Most needs beyond "this attribute" are a function of the element: a lower-cased name, a bucket, a combination
of two fields. A registered extractor gives it a name; an equality or range index over it is an ordinary
index, and `F["@name"]` queries it:

```python
from proto_db import EqualityIndex, KeySpec, register_extractor

register_extractor("stage_and_band", lambda deal: (deal.stage, deal.amount // 1000), version="1")

with db.new_transaction() as wtr:
    wtr.set_root_object("opportunities", wtr.get_root_object("opportunities")
                        .add_index(EqualityIndex("by_stage_band", KeySpec.extractor("stage_and_band"))))
tr.abort()
tr = db.new_transaction()
deals = tr.get_root_object("opportunities")
both = from_collection(deals).where(F["@stage_and_band"] == ("proposal", 9))
apart = from_collection(deals).where((F.stage == "proposal") & (F.amount.between(9000, 9999)))
print(plan_of(both), both.count(), "|", plan_of(apart), apart.count())
print("estimated cost:", round(both.explain()["estimate"]["cost"]), "|", round(apart.explain()["estimate"]["cost"]))
```

Output:

```text
IndexLookup 36 | Filter <- IndexRange 36
estimated cost: 41 | 334
```

The tuple key answers in one lookup what the two conditions answer with an index read and a residual filter,
and the planner's estimate (chapter 3) says so. It answers only the whole tuple, though: an equality index over
`(stage, band)` cannot answer `stage == "proposal"` alone, and the band matches `between(9000, 9999)` only
because the amounts are whole numbers.

A **range** index over a tuple key goes further. Tuples sort element by element, and a shorter tuple sorts
before every tuple it starts: `("proposal",)` before `("proposal", 0)`. So a range over `(stage, amount)`
answers a range on the amount within one stage, and a range from `("proposal",)` to `("proposal\x00",)` (the
next string after `"proposal"`) answers the stage alone:

```python
register_extractor("stage_and_amount", lambda deal: (deal.stage, deal.amount), version="1")

with db.new_transaction() as wtr:
    wtr.set_root_object("opportunities", wtr.get_root_object("opportunities")
                        .add_index(RangeIndex("by_stage_amount", KeySpec.extractor("stage_and_amount"))))
tr.abort()
tr = db.new_transaction()
deals = tr.get_root_object("opportunities")
in_range = from_collection(deals).where(F["@stage_and_amount"].between(("proposal", 8500), ("proposal", 9999)))
leading = from_collection(deals).where(F["@stage_and_amount"].range(("proposal",), ("proposal\x00",), "[)"))
two_conditions = from_collection(deals).where((F.stage == "proposal") & (F.amount >= 8500))
print(plan_of(in_range), in_range.count(), "|", plan_of(leading), leading.count(), "|",
      plan_of(two_conditions), two_conditions.count())
```

Output:

```text
IndexRange 54 | IndexRange 333 | Filter <- IndexRange 54
```

Unlike a composite index in SQL, the planner never uses the tuple key for the ordinary two conditions (the last
query): only a query written on `F["@stage_and_amount"]` reads it. The rules for extractors are those of
chapter 3: registered in every process, pure, versioned.

## An `Index` subclass

A question no equality, range or vector index can answer (substrings, geometry, a custom similarity) needs a
new index kind. A subclass of `proto_db.Index` implements a few hooks, and the planner, the collections and
the storage need no change:

| Hook | What it does |
|---|---|
| `__init__(name, key_spec)` | an empty index; its public attributes are its persisted state |
| `with_added(element)`, `with_removed(element)` | return a **new** index; never modify the receiver |
| `supports(term)` | can this index answer this term with exactly a scan's result? (its plan may narrow to candidates and recheck each, as a PostgreSQL index with recheck does) |
| `estimate(term)`, `plan(term)` | the planner compares estimates, then runs the chosen plan |
| `supports_order` / `ordered_plan`, `supports_filtered` / `filtered_plan` | optional: ordered reads, filtered searches |

Two rules carry the correctness. The answer must equal a scan's for **every** element, including the awkward
ones (a missing attribute, a list where a string was expected), so a plan prunes and then checks each
candidate with the term's own rule. And the class must be importable in every process that opens the
database, under a stable `__type_name__`.

Concurrency adds a third rule. Two transactions that write different keys of one collection normally both
commit (complete tutorial, [chapter 5](../05-concurrency.md)). With a custom index on the collection that stays
true only if the index declares that it can be updated from precomputed keys (the class attribute
`_keyed_reapplication = True` and the `with_added_key`, `with_removed_key` and `with_replaced_keys` hooks: the
leading underscore notwithstanding, this is the documented contract of
[the index framework](../../source/indexing-framework.rst)). Otherwise every write to that collection counts as
a change of the whole collection, and concurrent writers of it conflict.

[Writing a custom index](../../source/tutorials/custom-index.rst) builds a trigram index for substring search
step by step, and proves it with the repository's index contract (`tests/contracts/index_contract.py`), which
also rejects a deliberately broken variant. Before writing one, check whether a computed key answers the
question: it usually does.

## Exercises

**1.** Which amounts are above 9,982 and at most 9,991? Write it twice: with a `between` variant and with
`range`.

Solution. Open on the left, closed on the right: `between_left_open`, or the interval `"(]"`. `amounts` is the
helper of "Range bounds":

```python
for condition in (F.amount.between_left_open(9982, 9991), F.amount.range(9982, 9991, "(]")):
    query = from_collection(deals).where(condition)
    print(plan_of(query), amounts(query))
```

Output:

```text
IndexRange [9991]
IndexRange [9991]
```

**2.** Write a function that turns any prefix into a range condition on the title, and check it against
`startswith` for `"opportunity 12"`.

Solution. The upper bound is the prefix with its last character replaced by the next one. Three prefixes have
no such bound and need care: the empty prefix, a prefix that ends with the last code point U+10FFFF, and a last
character just before the surrogates (U+D800 to U+DFFF, which no stored string may hold):

```python
def title_prefix(prefix):
    stem = prefix.rstrip("\U0010ffff")                 # U+10FFFF has no next character
    if not stem:
        return F.title >= prefix                       # every string from here on starts with the prefix
    after = ord(stem[-1]) + 1
    if 0xD800 <= after <= 0xDFFF:
        after = 0xE000                                 # skip the surrogates
    return F.title.range(prefix, stem[:-1] + chr(after), "[)")

as_range = from_collection(deals).where(title_prefix("opportunity 12"))
as_filter = from_collection(deals).where(F.title.startswith("opportunity 12"))
print(plan_of(as_range), sorted(d.number for d in as_range.to_list()),
      "| same as startswith:", {d.number for d in as_range.to_list()} == {d.number for d in as_filter.to_list()})
print("empty prefix:", from_collection(deals).where(title_prefix("")).count(), "titles")
```

Output:

```text
IndexRange [12, 120, 121, 122, 123, 124, 125, 126, 127, 128, 129] | same as startswith: True
empty prefix: 1000 titles
```

**3.** Which three notes are nearest to note 7 among the notes of topic 0 (another cluster than note 7's)?

Solution. The condition on the topic goes with `&`, so the search ranks only notes of topic 0. The last lines
close what the chapter opened:

```python
notes = tr.get_root_object("notes")                   # from the transaction opened last
nearest_other = from_collection(notes).where(F.vec.near(probe, k=3) & (F.topic == 0)).to_list()
print([d.number for d in nearest_other], "topics", sorted({d.topic for d in nearest_other}))
tr.abort()
space.close()
```

Output:

```text
[18, 6, 54] topics [0]
```

The search still returned three, though none of them is close to note 7: "nearest among" does not mean "near".
Add a `threshold` when only close matches will do.

## What this does not do

* The planner does not turn `startswith`, `lower()` or any computed condition into a range or an index read;
  you write the range, or index the computed key.
* There is no composite index as SQL has it. A tuple key over an extractor plays its part, but only for queries
  written on that key (`F["@name"]`); the planner does not match two ordinary conditions to it. An equality
  index over a tuple answers only the whole tuple; a range index also answers its leading elements, through
  the bounds shown above.
* `proto_db` never computes an embedding: the vectors are the application's, and the vector index needs numpy.
* `near` combined by `&` always means "the nearest among": there is no way to write "the nearest, then
  filtered" in the query; filter the list in Python. A `near` with only a threshold is the exception where the
  two readings agree, and the planner then filters after the search. Inside an `|`, `near` keeps its set
  meaning: `near(probe, k=3) | (F.amount > 9900)` is the three nearest plus the large notes.
* `ProtoNotSupportedError` is raised, rather than an answer of another meaning, for a negated `near`, a `near`
  combined by `|` or `~` with a Python predicate, `near` on a computed value, and `near` with other conditions
  on a custom index that cannot restrict its search (`supports_filtered`). The built-in `VectorIndex`
  restricts its search by any condition, a lambda included, on every backend
  ([the query planner](../../source/query-planner.rst), "Vector search").
* An extractor or a custom index class is code, not data: every process that opens the database must register
  the same extractor, or import the same class. An extractor is known by its name and version, never by its
  code: registering another function under the same name and version is a promise, not checked across
  processes, that it computes the same keys ([the index framework](../../source/indexing-framework.rst)).
  An impure extractor (one that reads the clock) gives stale results, silently, and worse: its index keeps the
  key computed when the element was written, while a residual filter or a scan computes it again, so the index
  and a scan can disagree, which breaks the invariant of chapter 3 (an index plan returns what a scan returns).

Next: [6. Queries under concurrency](06-queries-under-concurrency.md)
