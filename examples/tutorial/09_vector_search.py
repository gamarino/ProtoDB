#!/usr/bin/env python3
"""9. Vector search

Generated from docs/tutorial/09-vector-search.md by ``python tests/docs/test_markdown_tutorials.py --write-scripts``:
the code below is the chapter's code blocks, verbatim and in order. After the blocks of each output the chapter
shows, ``_expect`` compares what they printed with it, so the script checks every figure the chapter shows,
exits with status 1 on the first difference, and prints "09_vector_search: OK" at the end. Edit the chapter, not this file.

Run it from anywhere: python examples/tutorial/09_vector_search.py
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


# -- 09-vector-search.md, line 72 ----------------------------------------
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
_expect("""
600 ['by_meaning'] VectorIndex
""")

# -- 09-vector-search.md, line 124 ----------------------------------------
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
_expect("""
VectorSearch <- VectorExact | [42, 378, 384, 573, 348] | same as brute force: True
topics: {'licences'}
""")

# -- 09-vector-search.md, line 162 ----------------------------------------
won_like_42 = from_collection(deals).where(F.vec.near(target, k=3) & (F.stage == "won"))
got = [d.number for d in won_like_42.to_list()]
expected = [n for n in sorted(range(600), key=lambda n: -cosine(target, deals.get_at(n).vec))
            if deals.get_at(n).stage == "won"][:3]
print(got, [deals.get_at(n).stage for n in got], got == expected)
close = from_collection(deals).where(F.vec.near(target, threshold=0.9)).to_list()
print(len(close), "with cosine similarity >= 0.9:",
      {d.number for d in close} == {n for n in range(600) if cosine(target, deals.get_at(n).vec) >= 0.9})
_expect("""
[87, 327, 183] ['won', 'won', 'won'] True
2 with cosine similarity >= 0.9: True
""")

# -- 09-vector-search.md, line 195 ----------------------------------------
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
_expect("""
603 deals | 600 valid vectors | 3 invalid
ever returned: set()
ProtoNotSupportedError: the vector index 'by_meaning' on vec holds vectors of dimension 8, and the query vector has 2 numbers (D156)
ProtoValidationError: The query vector of the 'near[]' term on vec is all zeros
""")

# -- 09-vector-search.md, line 268 ----------------------------------------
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
_expect("""
nprobe= 1: 162 of 300 true neighbours found (54%)
nprobe=16: 300 of 300 true neighbours found (100%)
""")

# -- 09-vector-search.md, line 305 ----------------------------------------
step = like_42.explain()["children"][0]
print(step["plan"], "| backend:", step["backend"], "| metric:", step["metric"], "| rows expected:",
      step["estimate"]["rows"])
print("given to the index with near:", won_like_42.explain()["children"][0]["where"])
index = deals.get_index("by_meaning").explain()
print({key: index[key] for key in ("backend", "dim", "metric", "params", "vectors", "invalid")})
_expect("""
VectorExact | backend: exact | metric: cosine | rows expected: 5.0
given to the index with near: {'path': 'stage', 'op': '==', 'value': 'won'}
{'backend': 'exact', 'dim': 8, 'metric': 'cosine', 'params': {'numpy': True}, 'vectors': 600, 'invalid': 0}
""")

# -- 09-vector-search.md, line 335 ----------------------------------------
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
_expect("""
second store: [42, 378, 384, 573, 348] | still a deal: [True, False, True, True, True]
vector index: [42, 573, 348, 87, 450]
""")

# -- 09-vector-search.md, line 379 ----------------------------------------
seven = deals.get_at(7).vec
query = from_collection(deals).where(F.vec.near(seven, k=4, threshold=0.8) & (F.stage == "proposal"))
got = [d.number for d in query.to_list()]
expected = sorted((d.number for d in deals.values() if d.stage == "proposal" and cosine(seven, d.vec) >= 0.8),
                  key=lambda n: -cosine(seven, deals.get_at(n).vec))[:4]
print(got, got == expected, "| plan:", plan_of(query))
_expect("""
[466, 478, 166, 82] True | plan: VectorSearch <- VectorExact
""")

# -- 09-vector-search.md, line 402 ----------------------------------------
for nprobe in range(1, 17):
    found, wanted = recall(nprobe)
    print(f"nprobe={nprobe}: {found} of {wanted} ({found / wanted:.1%})")
    if found >= 0.99 * wanted:
        break
_expect("""
nprobe=1: 172 of 300 (57.3%)
nprobe=2: 246 of 300 (82.0%)
nprobe=3: 285 of 300 (95.0%)
nprobe=4: 296 of 300 (98.7%)
nprobe=5: 300 of 300 (100.0%)
""")

# -- 09-vector-search.md, line 428 ----------------------------------------
tr.abort()
space.close()
print("closed")
_expect("""
closed
""")

print("09_vector_search: OK")
