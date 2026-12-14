#!/usr/bin/env python3
"""13a. Relationships with identity, and valid time

Generated from docs/tutorial/semantic-model/13a-identity-and-valid-time.md by ``python tests/docs/test_markdown_tutorials.py --write-scripts``:
the code below is the chapter's code blocks, verbatim and in order. After the blocks of each output the chapter
shows, ``_expect`` compares what they printed with it, so the script checks every figure the chapter shows,
exits with status 1 on the first difference, and prints "13a_identity_and_valid_time: OK" at the end. Edit the chapter, not this file.

Run it from anywhere: python examples/tutorial/semantic/13a_identity_and_valid_time.py
"""
import os as _os
import sys as _sys

_HERE = _os.path.dirname(_os.path.abspath(__file__))
_REPO = _os.path.normpath(_os.path.join(_HERE, *[_os.pardir] * 3))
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


# -- 13a-identity-and-valid-time.md, line 25 ----------------------------------------
from datetime import date
from decimal import Decimal

from proto_db import MemoryStorage, ObjectSpace, ProtoConstraintError
from proto_db.semantic import semantic

space = ObjectSpace(MemoryStorage())
db = space.new_database("erp")
for name in ("erp_model", "erp_sales", "erp_pricing"):
    db.run(lambda tr, name=name: tr.install_module(name))

def setup(tr):
    s = semantic(tr)
    usd = s.create("erp.Currency", code="USD", name="US dollar")
    return {"list": s.create("erp.PriceList", name="2026 USD", currency=usd),
            "widget": s.create("erp.Product", name="Widget")}

erp = db.run(setup)
tr = db.new_transaction()
described = semantic(tr).describe("erp.PriceAgreement")
print(described["identified"], described["validity"])
tr.abort()
_expect("""
True {'start': 'valid_from', 'end': 'valid_to', 'kind': 'date'}
""")

# -- 13a-identity-and-valid-time.md, line 61 ----------------------------------------
def agree(tr):
    return semantic(tr).relate("erp.PriceAgreement", price_list=erp["list"], product=erp["widget"],
                               price=Decimal("26.47"), valid_from=date(2026, 1, 1)).entity

agreement = db.run(agree, attribution={"agent": "pricing"})
print(agreement.name.split("#")[0])
_expect("""
erp.PriceAgreement
""")

# -- 13a-identity-and-valid-time.md, line 80 ----------------------------------------
typo = db.history()[0]
db.run(lambda tr: semantic(tr).update(agreement, price=Decimal("24.67")), attribution={"agent": "pricing"})
db.run(lambda tr: semantic(tr).note(agreement, "correction", "the list price was typed as 26.47"))

tr = db.new_transaction()
s = semantic(tr)
print("now:", s.get(agreement).price, "| notes:", s.notes(agreement))
tr.abort()
print("as typed:", semantic(db.snapshot_at(typo)).get(agreement).price)
_expect("""
now: 24.67 | notes: {'correction': 'the list price was typed as 26.47'}
as typed: 26.47
""")

# -- 13a-identity-and-valid-time.md, line 104 ----------------------------------------
june = db.run(lambda tr: semantic(tr).supersede(agreement, date(2026, 6, 1), price=Decimal("26.00")).entity,
              attribution={"agent": "pricing"})

def price_at(day):
    tr = db.new_transaction()
    try:
        tree = {"from": ["via", ["cell", erp["widget"].name], "agreements"], "select": ["price"]}
        if day is not None:
            tree["valid_at"] = day
        return semantic(tr).query(tree)
    finally:
        tr.abort()

for day in (date(2026, 3, 15), date(2026, 7, 1)):
    print(day, [row["price"] for row in price_at(day)["rows"]])
everything = price_at(None)
print("no date:", sorted(row["price"] for row in everything["rows"]),
      [c["kind"] for c in everything["caveats"]])
_expect("""
2026-03-15 [Decimal('24.67')]
2026-07-01 [Decimal('26.00')]
no date: [Decimal('24.67'), Decimal('26.00')] ['valid_time_unrestricted']
""")

# -- 13a-identity-and-valid-time.md, line 142 ----------------------------------------
tr = db.new_transaction()
march = {"from": ["via", ["cell", erp["widget"].name], "agreements"], "select": ["price"],
         "valid_at": date(2026, 3, 15)}
print("known now:", [r["price"] for r in semantic(tr).query(march)["rows"]])
print("known then:", [r["price"] for r in semantic(db.snapshot_at(typo)).query(march)["rows"]])
tr.abort()
_expect("""
known now: [Decimal('24.67')]
known then: [Decimal('26.47')]
""")

# -- 13a-identity-and-valid-time.md, line 164 ----------------------------------------
def overlapping(tr):
    semantic(tr).relate("erp.PriceAgreement", price_list=erp["list"], product=erp["widget"],
                        price=Decimal("25.00"), valid_from=date(2026, 8, 1))

try:
    db.run(overlapping)
except ProtoConstraintError as refused:
    print("refused:", refused.constraint)
_expect("""
refused: erp.PriceAgreement.key
""")

# -- 13a-identity-and-valid-time.md, line 186 ----------------------------------------
def quote(tr):
    s = semantic(tr)
    ann = s.create("erp.User", login="ann", name="Ann Lee")
    pat = s.create("erp.Person", name="Pat Doe", company="Globex")
    deal = s.create("erp.Opportunity", number=1, title="Widgets", amount=Decimal(500), owner=ann, contact=pat)
    s.relate("erp.PriceQuote", opportunity=deal, agreement=agreement, current=agreement, quantity=Decimal(20))
    return deal

deal = db.run(quote)
tr = db.new_transaction()
s = semantic(tr)
[quoted] = s.get(deal).price_quotes
print(quoted.quantity, "at", quoted.agreement.price, "valid from", quoted.agreement.valid_from)
tr.abort()
_expect("""
20 at 24.67 valid from 2026-01-01
""")

# -- 13a-identity-and-valid-time.md, line 221 ----------------------------------------
tr = db.new_transaction()
for day in (date(2026, 3, 15), date(2026, 7, 1)):
    s = semantic(tr, valid_at=day)
    [quoted] = s.get(deal).price_quotes
    print(day, "quoted:", quoted.agreement.price, "| current:", quoted.current.price,
          "| the widget's agreements:", [str(a.price) for a in s.get(erp["widget"]).agreements])
for member in semantic(tr).lineage(agreement):
    print(member["start"], "to", member["end"], "succeeds", len(member["predecessors"]), "agreement(s)")
tr.abort()
_expect("""
2026-03-15 quoted: 24.67 | current: 24.67 | the widget's agreements: ['24.67']
2026-07-01 quoted: 24.67 | current: 26.00 | the widget's agreements: ['26.00']
2026-01-01 to 2026-06-01 succeeds 0 agreement(s)
2026-06-01 to None succeeds 1 agreement(s)
""")

print("13a_identity_and_valid_time: OK")
