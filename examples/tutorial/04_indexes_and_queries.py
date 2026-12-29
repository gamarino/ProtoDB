#!/usr/bin/env python3
"""4. Indexes and queries

Generated from docs/tutorial/04-indexes-and-queries.md by ``python tests/docs/test_markdown_tutorials.py --write-scripts``:
the code below is the chapter's code blocks, verbatim and in order. After the blocks of each output the chapter
shows, ``_expect`` compares what they printed with it, so the script checks every figure the chapter shows,
exits with status 1 on the first difference, and prints "04_indexes_and_queries: OK" at the end. Edit the chapter, not this file.

Run it from anywhere: python examples/tutorial/04_indexes_and_queries.py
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


# -- 04-indexes-and-queries.md, line 20 ----------------------------------------
from proto_db import F, MemoryStorage, ObjectSpace, from_collection

import erp_app

space = ObjectSpace(MemoryStorage())
db = space.new_database("erp")
erp_app.seed(db, indexes=False)

def walk(deals, stage):
    """The obvious search: read every opportunity, keep those at ``stage``."""
    read, found = 0, []
    for deal in deals.values():
        read += 1
        if deal.stage == stage:
            found.append(deal.number)
    return read, found

tr = db.new_transaction()
read, found = walk(tr.get_root_object("opportunities"), "proposal")
print(f"read {read} opportunities to find {len(found)} proposals")
read, found = walk(tr.get_root_object("opportunities"), "won")
print(f"read {read} opportunities to find {len(found)} won")
tr.abort()
_expect("""
read 1000 opportunities to find 333 proposals
read 1000 opportunities to find 0 won
""")

# -- 04-indexes-and-queries.md, line 64 ----------------------------------------
with db.new_transaction() as tr:
    by_stage = tr.new_dictionary()
    for number, deal in tr.get_root_object("opportunities").items():
        numbers = by_stage.get_at(deal.stage) if by_stage.has(deal.stage) else tr.new_set()
        by_stage = by_stage.set_at(deal.stage, numbers.add(number))
    tr.set_root_object("deals_by_stage", by_stage)

tr = db.new_transaction()
print("proposals, from the hand-kept lookup:", len(tr.get_root_object("deals_by_stage").get_at("proposal")))
tr.abort()
_expect("""
proposals, from the hand-kept lookup: 333
""")

# -- 04-indexes-and-queries.md, line 118 ----------------------------------------
def plan_of(query):
    """The node names of a query's plan, from the root down."""
    names, node = [], query.explain()
    while node:
        names.append(node["plan"])
        node = node["children"][0] if node.get("children") else None
    return " <- ".join(names)

tr = db.new_transaction()
deals = tr.get_root_object("opportunities")
proposals = from_collection(deals).where(F.stage == "proposal")
print(plan_of(proposals), "->", proposals.count(), "of", len(deals))
tr.abort()
_expect("""
Filter <- CollectionScan -> 333 of 1000
""")

# -- 04-indexes-and-queries.md, line 149 ----------------------------------------
from proto_db import EqualityIndex, RangeIndex

with db.new_transaction() as tr:
    deals = (tr.get_root_object("opportunities")
             .add_index(EqualityIndex("by_stage", "stage"))
             .add_index(RangeIndex("by_amount", "amount"))
             .add_index(EqualityIndex("by_owner", "owner")))
    tr.set_root_object("opportunities", deals)

tr = db.new_transaction()
deals = tr.get_root_object("opportunities")
print(deals.index_names())
for label, query in [
    ("stage == proposal", from_collection(deals).where(F.stage == "proposal")),
    ("amount >= 9000", from_collection(deals).where(F.amount >= 9000)),
    ("owned by Ann", from_collection(deals).where(F.owner == erp_app.user("ann"))),
    ("proposal and amount >= 9000", from_collection(deals).where((F.stage == "proposal") & (F.amount >= 9000))),
]:
    print(f"{label:28} {plan_of(query):24} {query.count()} rows")
tr.abort()
_expect("""
['by_amount', 'by_owner', 'by_stage']
stage == proposal            IndexLookup              333 rows
amount >= 9000               IndexRange               108 rows
owned by Ann                 IndexLookup              334 rows
proposal and amount >= 9000  Filter <- IndexRange     36 rows
""")

# -- 04-indexes-and-queries.md, line 201 ----------------------------------------
with db.new_transaction() as tr:
    small = tr.new_dictionary().add_index(EqualityIndex("by_stage", "stage"))
    for n in range(3):
        small = small.set_at(n, tr.new_object(number=n, stage=erp_app.STAGES[n % 3]))
    tr.set_root_object("small", small)

tr = db.new_transaction()
deals, small = tr.get_root_object("opportunities"), tr.get_root_object("small")
for label, query in [
    ("title == opportunity 5", from_collection(deals).where(F.title == "opportunity 5")),
    ("3 deals, stage != lead", from_collection(small).where(F.stage != "lead")),
    ("1000 deals, stage != lead", from_collection(deals).where(F.stage != "lead")),
    ("proposal or amount > 9000", from_collection(deals).where((F.stage == "proposal") | (F.amount > 9000))),
]:
    print(f"{label:26} {plan_of(query):24} {query.count()} rows")
tr.abort()
_expect("""
title == opportunity 5     Filter <- CollectionScan 1 rows
3 deals, stage != lead     Filter <- CollectionScan 2 rows
1000 deals, stage != lead  IndexComplement          666 rows
proposal or amount > 9000  Union <- IndexLookup     405 rows
""")

# -- 04-indexes-and-queries.md, line 240 ----------------------------------------
from proto_db import Agg

tr = db.new_transaction()
deals = tr.get_root_object("opportunities")
top = (from_collection(deals).where(F.stage == "proposal")
       .order_by(F.amount, descending=True).then_by(F.number).take(3)
       .select({"number": F.number, "amount": F.amount}))
print(top.to_list())
per_owner = (from_collection(deals)
             .group_by(F.owner, {"owner": Agg.key(), "n": Agg.count(), "largest": Agg.max(F.amount)})
             .to_list())
print(sorted((row["owner"].get(tr).name, row["n"], row["largest"]) for row in per_owner))
print(erp_app.pipeline(deals))
tr.abort()
_expect("""
[{'number': 242, 'amount': 9954}, {'number': 485, 'amount': 9945}, {'number': 728, 'amount': 9936}]
[('Ann Lee', 334, 9991), ('Bob Ruiz', 333, 9917), ('Cy Park', 333, 9954)]
[('lead', 334, 1808821), ('proposal', 333, 1795500), ('qualified', 333, 1783179)]
""")

# -- 04-indexes-and-queries.md, line 279 ----------------------------------------
tr = db.new_transaction()
plan = from_collection(tr.get_root_object("opportunities")).where(F.amount.between(9000, 9100)).explain()
print(plan["plan"], plan["index"]["index"], plan["index"]["kind"], "| estimated rows:", plan["estimate"]["rows"])
tr.abort()
_expect("""
IndexRange by_amount RangeIndex | estimated rows: 11.0
""")

# -- 04-indexes-and-queries.md, line 295 ----------------------------------------
tr = db.new_transaction()
query = from_collection(tr.get_root_object("opportunities")).where((F.stage == "proposal") & (F.amount >= 9000))
node = query.explain()
while node:
    detail = node.get("predicate") or node.get("term")
    print(f"{node['plan']:12} {node.get('index', {}).get('index', ''):10} {detail}  estimated rows {node['estimate']['rows']}")
    node = node["children"][0] if node["children"] else None
print("actual rows:", query.count())
tr.abort()
_expect("""
Filter                  {'path': 'stage', 'op': '==', 'value': 'proposal'}  estimated rows 54.0
IndexRange   by_amount  {'path': 'amount', 'op': '>=', 'value': 9000}  estimated rows 108.0
actual rows: 36
""")

# -- 04-indexes-and-queries.md, line 338 ----------------------------------------
with db.new_transaction() as tr:
    pager = tr.pager("opportunities", where=[["stage", "==", "proposal"]], order_by=[("amount", True), "number"],
                     page_size=100)
    print(pager.rows, "rows in", pager.pages, "pages; the first starts with", pager.page(0)[0].number)
_expect("""
333 rows in 4 pages; the first starts with 242
""")

# -- 04-indexes-and-queries.md, line 359 ----------------------------------------
def cy_imports(tr):
    deals = tr.get_root_object("opportunities")
    deal = tr.new_object(number=1000, title="opportunity 1000", stage="proposal", amount=5_000,
                         owner=erp_app.user("cy"), contact=0, changed_by="cy", previous=None)
    tr.set_root_object("opportunities", deals.set_at(1000, deal))

db.run(cy_imports)

tr = db.new_transaction()
deals = tr.get_root_object("opportunities")
read, found = walk(deals, "proposal")
print("the walk:            ", len(found), "proposals")
print("the hand-kept lookup:", len(tr.get_root_object("deals_by_stage").get_at("proposal")), "proposals")
query = from_collection(deals).where(F.stage == "proposal")
print("the index:           ", query.count(), "proposals, by", plan_of(query))
tr.abort()
_expect("""
the walk:             334 proposals
the hand-kept lookup: 333 proposals
the index:            334 proposals, by IndexLookup
""")

# -- 04-indexes-and-queries.md, line 403 ----------------------------------------
tr = db.new_transaction()
query = from_collection(tr.get_root_object("opportunities")).where(
    (F.owner == erp_app.user("bob")) & F.amount.between(5000, 5100))
plan = query.explain()
index_node = plan["children"][0]
print(plan_of(query), "| index:", index_node["index"]["index"], "| range estimated", index_node["estimate"]["rows"],
      "| filter estimated", plan["estimate"]["rows"], "| actual", query.count())
tr.abort()
_expect("""
Filter <- IndexRange | index: by_amount | range estimated 12.0 | filter estimated 6.0 | actual 4
""")

# -- 04-indexes-and-queries.md, line 428 ----------------------------------------
def contact_7(tr):
    return from_collection(tr.get_root_object("opportunities")).where(F.contact == 7)

tr = db.new_transaction()
print("before:", plan_of(contact_7(tr)), contact_7(tr).count())
tr.abort()

with db.new_transaction() as tr:
    tr.set_root_object("opportunities",
                       tr.get_root_object("opportunities").add_index(EqualityIndex("by_contact", "contact")))

tr = db.new_transaction()
print("after: ", plan_of(contact_7(tr)), contact_7(tr).count())
tr.abort()
_expect("""
before: Filter <- CollectionScan 5
after:  IndexLookup 5
""")

# -- 04-indexes-and-queries.md, line 460 ----------------------------------------
with db.new_transaction() as tr:
    pager = tr.pager("opportunities", where=[["owner", "==", erp_app.user("bob")], ["amount", ">=", 9000]],
                     order_by=[("amount", True), "number"], page_size=10)
    print(pager.rows, "rows in", pager.pages, "pages; the last:",
          [(deal.number, deal.amount) for deal in pager.page(pager.pages - 1)])
space.close()
_expect("""
36 rows in 4 pages; the last: [(706, 9122), (949, 9113), (217, 9029), (460, 9020), (703, 9011), (946, 9002)]
""")

print("04_indexes_and_queries: OK")
