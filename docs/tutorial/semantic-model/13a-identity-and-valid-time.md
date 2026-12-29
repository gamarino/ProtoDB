# 13a. Relationships with identity, and valid time

A companion page of [chapter 13](13-richer-models.md). Chapter 2 stored a relationship that carries data as one
record found by its ends, with no identity of its own: an *atom*, in chapter 13's word. That is right for most
relationships, and chapter 13 keeps it. Two needs break it.

- A relationship that changes. The price of a product in a price list is corrected, annotated, quoted, and its
  history is asked for. An atom cannot be updated, so a correction is a removal and a new atom, and nothing can
  point at "this price".
- A fact that is true for a period. The database already answers "what did we know on Monday" (every version is
  readable as of itself, chapter 7). It cannot answer "what was the price on Monday" when the price changed in the
  world, because a change in the world and a correction of a typo are the same `update`.

The obvious answer to the first is to give every relationship an identity; to the second, to add a "date" field and
filter on it in every query. The first changes how every stored relationship is kept, for relationships that never
needed it. The second leaves every query that forgets the filter summing every period, silently. The design is two
opt-in declarations instead, on the module `erp_pricing` (`examples/tutorial/erp_pricing.py`):

- `__identified__ = True` keeps each atom of a relationship in a cell of its own, like an entity: it is updated in
  place, read as of any version, carries notes and may be the target of another relationship's role.
- `__validity__ = Validity(start="valid_from", end="valid_to", kind="date")` gives a type a **valid-time period**,
  `[valid_from, valid_to)`, open when `valid_to` is absent. A query reads the world at a date with `valid_at`; a
  query that reads such a type without it says so in a caveat. A relationship key holds per period.

```python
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
```

Output:

```text
True {'start': 'valid_from', 'end': 'valid_to', 'kind': 'date'}
```

## An agreement with identity

The widget is priced from January, and the clerk types 26.47. `relate` returns the agreement's version, and
because the relationship is identified the version names a cell:

```python
def agree(tr):
    return semantic(tr).relate("erp.PriceAgreement", price_list=erp["list"], product=erp["widget"],
                               price=Decimal("26.47"), valid_from=date(2026, 1, 1)).entity

agreement = db.run(agree, attribution={"agent": "pricing"})
print(agreement.name.split("#")[0])
```

Output:

```text
erp.PriceAgreement
```

The price was typed wrong: it was always 24.67. That is a **correction**, so it is an `update` of the agreement, in
place, with a note saying why. The version before the correction still says 26.47, as every earlier version says
what it said:

```python
typo = db.history()[0]
db.run(lambda tr: semantic(tr).update(agreement, price=Decimal("24.67")), attribution={"agent": "pricing"})
db.run(lambda tr: semantic(tr).note(agreement, "correction", "the list price was typed as 26.47"))

tr = db.new_transaction()
s = semantic(tr)
print("now:", s.get(agreement).price, "| notes:", s.notes(agreement))
tr.abort()
print("as typed:", semantic(db.snapshot_at(typo)).get(agreement).price)
```

Output:

```text
now: 24.67 | notes: {'correction': 'the list price was typed as 26.47'}
as typed: 26.47
```

## A change in the world

From June the widget costs 26.00. That is not a correction: the old price was right until June. `supersede` ends
the agreement's period at the date and relates its successor, with the same roles, from that date:

```python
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
```

Output:

```text
2026-03-15 [Decimal('24.67')]
2026-07-01 [Decimal('26.00')]
no date: [Decimal('24.67'), Decimal('26.00')] ['valid_time_unrestricted']
```

At each date one price is in force. Without a date the query reads both periods, and the answer says that it did:
a sum or an average over it would mix two moments, and the caveat is what keeps that from passing for a figure about
one of them.

## Both times at once

The two times combine. `as_of` says which version of the database to read (what it knew), `valid_at` which moment
of the world to ask about. Before the correction was committed, the database held the typo as the price for March:

```python
tr = db.new_transaction()
march = {"from": ["via", ["cell", erp["widget"].name], "agreements"], "select": ["price"],
         "valid_at": date(2026, 3, 15)}
print("known now:", [r["price"] for r in semantic(tr).query(march)["rows"]])
print("known then:", [r["price"] for r in semantic(db.snapshot_at(typo)).query(march)["rows"]])
tr.abort()
```

Output:

```text
known now: [Decimal('24.67')]
known then: [Decimal('26.47')]
```

## One key per period

The key of an agreement is its price list and product, and it holds per period: a second agreement for the widget
that overlaps June is refused at commit, while one that starts where another ends is the ordinary case `supersede`
already made.

```python
def overlapping(tr):
    semantic(tr).relate("erp.PriceAgreement", price_list=erp["list"], product=erp["widget"],
                        price=Decimal("25.00"), valid_from=date(2026, 8, 1))

try:
    db.run(overlapping)
except ProtoConstraintError as refused:
    print("refused:", refused.constraint)
```

Output:

```text
refused: erp.PriceAgreement.key
```

## A relationship that names another

A quote records the agreement it was made at, so the quote keeps pointing at the March price after June's change.
`erp.PriceQuote`'s role `agreement` targets the identified relationship; that is what its identity makes possible:

```python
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
```

Output:

```text
20 at 24.67 valid from 2026-01-01
```

## Following what succeeded it

The quote also wants the list price as it stands, to show how far the quoted price has drifted. Pointing at January
cannot give it: January's agreement ended in June, and June's is another cell. `supersede` therefore records that
June's agreement succeeds January's (a **lineage** link, in both cells: succession in the world, not the data
lineage of a catalog, which says where a derived value came from), and a role chooses what it follows.
`agreement` is bound by identity, as before: it stays at the cell it was given. `current` is declared
`Role("erp.PriceAgreement", binding="lineage")`: it was given the same January cell, and reading it follows the
lineage to the agreement in force at the date read.

The date read is the session's. `semantic(tr, valid_at=...)` opens a session that reads the world at that date;
without one, a lineage role reads at today's date in UTC, from the clock of the process that reads.

```python
tr = db.new_transaction()
for day in (date(2026, 3, 15), date(2026, 7, 1)):
    s = semantic(tr, valid_at=day)
    [quoted] = s.get(deal).price_quotes
    print(day, "quoted:", quoted.agreement.price, "| current:", quoted.current.price,
          "| the widget's agreements:", [str(a.price) for a in s.get(erp["widget"]).agreements])
for member in semantic(tr).lineage(agreement):
    print(member["start"], "to", member["end"], "succeeds", len(member["predecessors"]), "agreement(s)")
tr.abort()
```

Output:

```text
2026-03-15 quoted: 24.67 | current: 24.67 | the widget's agreements: ['24.67']
2026-07-01 quoted: 24.67 | current: 26.00 | the widget's agreements: ['26.00']
2026-01-01 to 2026-06-01 succeeds 0 agreement(s)
2026-06-01 to None succeeds 1 agreement(s)
```

In July the quote still says it was made at 24.67, and its current price is June's 26.00: the same stored cell, read
two ways, and the declaration says which. The session's date also keeps, of a `many` end it navigates, the members
whose period holds then (the widget's `agreements` in July are June's alone), and it is the `valid_at` of a query that
gives none. `lineage` lists the agreements that succeeded one another, in the order of their periods.

## What it costs, and what it does not do

- An identified atom is a cell: one more stored object per atom (an "atom" here is a relationship's record; the
  queries tutorial's chapter 7 uses the word for any stored object). A commit that changes an end with a key reads
  every atom of the end through the transaction, so it costs a read per atom, and a concurrent update of any one of
  them makes it conflict and run again. Declare it where the relationship changes, is annotated or is pointed at;
  leave the rest as atoms.
- A stored relationship does not become identified, and a stored type does not gain a period, by editing the
  module: the install is refused while records exist. Converting them is a migration that is not built yet. The
  path by hand is a new relationship type, declared as wanted, filled from the old one by `relate` and the old
  atoms removed by `unrelate`.
- `valid_at` is a key of a query and of a session (`semantic(tr, valid_at=...)`). A session's date is the date a
  lineage-bound role reads at and the date of each query that gives none, and it keeps, of a `many` end it
  navigates, the members whose period holds then. `get` of a handle ignores the session's date and reads the record
  as stored, whatever its period: a cell is one record. A session without a date reads every period, except through
  a lineage-bound role, which reads at today's date (UTC; for periods of datetimes, the current UTC instant).
- **Without a date, a version no longer fixes the answer.** Through a lineage-bound role, the same version read on
  another day can give another price: a successor that starts in the future is read from its first day on, with no
  commit in between. The query's caveat says so: a type read through such a role carries `valid_time_now`, not
  `valid_time_unrestricted` (decision D155). A report that must be reproducible always gives `valid_at`.
- The period is the record's, not each field's: a change in the world is a new record from a date.
- No update holds for part of a period (SQL:2011's `UPDATE ... FOR PORTION OF`). `supersede` takes an instant
  inside the current period and refuses one outside it, and a correction in place rewrites the whole record, so a
  price wrong from March to May only is rebuilt by hand from `supersede` calls. Nothing relates the date of a quote
  to the period of the agreement it names.
- A maintained aggregate over records with a period stores the total of every period; a read at a date computes it
  over the members that hold then (decision D109).

- Only `supersede` writes lineage links, one successor per change. Splitting one agreement into several, or merging
  several into one, is not built yet; a lineage role refuses to pick when more than one member holds at the date.

Decisions D108 (identity), D109 (valid time) and D111 (lineage) in [`decisions.md`](../../decisions.md) give the
rules in full.
