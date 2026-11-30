# 11. Migrations

> **Draft.** The prose is complete. The samples up to "Names are perennial" run: they are generated into the
> chapter's script, `examples/tutorial/semantic/11_migrations.py`, with their outputs. The later samples are
> marked `python-pending`: they show the API as designed, they are not run yet, and the outputs under
> `Output (pending):` are what the design says they print. Each names the task of the
> [implementation plan](../../superpowers/plans/2026-11-30-semantic-model-evolution.md) that makes it run
> (`# pending: Task N`).

Chapter 6 changed a model by installing a module over a database that already held data: a new field with a
default, a new aggregate. Those are changes that add. The changes that hurt are the ones that *rename*, *retype*
or *move*: the field that was called `amount` and should have been called `contract_value`, the number that
should have been a decimal, the attribute that turned out to be a relationship. Every database that lives long
enough needs them, and the first design that comes to mind for them is wrong in an instructive way.

The design is the [evolving semantic model](../../superpowers/specs/2026-11-30-semantic-model-evolution-design.md),
section 7. The ERP of chapters 1 to 7 is the example throughout.

```python
from decimal import Decimal

from proto_db import MemoryStorage, ObjectSpace, ProtoValidationError
from proto_db.semantic import semantic

space = ObjectSpace(MemoryStorage())
db = space.new_database("erp")
db.run(lambda tr: tr.install_module("erp_model"))

def load(tr):
    s = semantic(tr)
    ann = s.create("erp.User", login="ann", name="Ann Lee")
    pat = s.create("erp.Person", name="Pat Doe", company="Globex")
    return [s.create("erp.Opportunity", number=n, title=f"Deal {n}", amount=Decimal(1000 * n),
                     owner=ann, contact=pat) for n in range(1, 4)]

deals = db.run(load, attribution={"agent": "loader", "activity": "crm-import"})
```

## Renaming a field the obvious way

The obvious rename is a rewrite: read every `Opportunity`, write its `amount` under the name `contract_value`,
drop the old name, commit. It is easy to explain, and it fails twice.

It is a **huge transaction**. It reads and writes every entity of the type, so it conflicts with every
concurrent writer to any of them, and under the precondition model of chapter 5 of the complete tutorial the
losers are not the rewrite but the ordinary work of the people using the database, retried against a changing
target. On a large type the rewrite never finds a quiet moment, and a rewrite that is split into batches leaves
the database in a state, half renamed, that no version of the model describes.

And it **loses something history promised to keep**. The database never changes a stored version (P1), so a
reader of an old version, the as-of read of chapter 7 or the report that read version 12, must be able to ask
for `amount` and get it. A rewrite either leaves those readers with an error, or rewrites history, which is the
one thing the design refuses to do.

The alternatives are all in the same family: do the work in one go, and hide the change from whoever is
reading at the wrong time. The design takes the opposite course: **declare the change, do not perform it**,
and let readers see through it.

## Declare and convert on read

A rename is declared as a `migration` statement (chapter 9): its value is a `Migration` record that names the
element before and after and, for a change of type, a **conversion**, an expression of the language of chapter 3
that turns an old value into a new one. Declaring it writes one small record and rewrites no entity; like any
statement, it is proposed and then accepted, and only the acceptance changes the model.

The rename this chapter opened with, `amount` to `contract_value`, is declared and then accepted:

```python
def rename_amount(tr):
    return semantic(tr).declare_migration("rename", "erp.Opportunity.amount", to={"name": "contract_value"})

proposal = db.run(rename_amount, attribution={"agent": "carla", "activity": "rename-amount"})
migration = db.run(lambda tr: semantic(tr).accept(proposal), attribution={"agent": "carla"})

tr = db.new_transaction()
s = semantic(tr)
deal = s.get(deals[0])
print(deal.contract_value, deal.amount, deal.expected)
print("stored as amount:", tr.get_mutable(deals[0].name).has_defined_attr("amount"))
print([(m["op"], m["from"]["name"], m["to"]["name"], m["state"]) for m in s.describe("erp.Opportunity")["migrations"]])
tr.abort()
```

Output:

```text
1000 1000 100.0
stored as amount: True
[('rename', 'amount', 'contract_value', 'declared')]
```

An entity written before the migration is **converted when it is read**: the stored record still says
`amount`, and the reader is handed the record as the current model describes it. Nothing is rewritten, so
nothing conflicts, and the old reader and the new one read the same stored bytes.

The old name keeps working everywhere a name is read, not only in `deal.amount`. `expected` is declared as
`amount * probability`, and `User.pipeline` sums `amount`: those declarations are the model's code, and they
were not touched. They read the alias, which resolves to `contract_value`, so every expected value is what it
was. The same holds for Python code: a computed attribute or an intent written as `self.amount` reads the
value stored under the new name. The alternative, refusing to rename anything the catalog reads, would make the
most important names, the ones the model computes with, the ones that can never be fixed.

A write converts first, so what it stores has the new shape; written by the old name, the alias, while the
migration is not complete, it lands under the new one (the transaction is aborted, so the stored deals stay as
they were for the next sections):

```python
tr = db.new_transaction()
semantic(tr).update(deals[1], amount=Decimal(2500))
stored = tr.get_mutable(deals[1].name)
print(stored.contract_value, stored.has_defined_attr("amount"))
tr.abort()
```

Output:

```text
2500 False
```

What makes this safe is one invariant, and it is worth stating before any detail: **the conversion is a pure
function of what is stored.** Its inputs are the stored entity version, the entity's stored notes at that
version (chapter 12), and the migration records. Nothing else: no clock, no process state, no code outside the
expression language. Because every input is stored history, every process and every language computes the same
result, and a conversion read tomorrow gives what it gave today. A conversion that read the time, or a counter in
the process, would let two readers of one version disagree, and no later tool could say which was right.

Which migrations apply to a record is decided by the **shape of the record**, not by the model that wrote it. The
first design reached for that model: every version belongs to one commit, and that commit's version has its own
catalog. But a stored record does not say which commit wrote it, and finding out would mean walking history on
every read. The shape says enough, because every element is stored under a **storage key** that changes with
it: a rename of `amount` applies to a record that holds `amount`; a change of type moves the attribute to a
fresh key (`amount~1` for the first, `amount~2` for the next), so it applies to a record that holds the key from
before it. A record already in the new shape is left as it is, so converting twice changes nothing, and a change
of type back to an earlier kind is not mistaken for an old value: the value is under a key no earlier migration
moves. The first design used the value's kind as the shape, and it fails exactly there: change an `int` to a
`Decimal` and back to an `int`, and a value written after the second change looks like one from before the
first. The rule is sound only because of the next section's rule: since a name (and a key) is never reused, a
record that holds an old one holds it from before the migration.

A migration races ordinary writes safely for the same reason every commit does: the acceptance changes the
catalog, and every semantic write records the catalog it read as a precondition, so a write that read the old
model conflicts and retries, converting first. No timing is involved: whenever a record in the old shape is
written, by an old program, a restored backup or a late commit, the next read converts it.

## Names are perennial

The rename above leaves the old name working. That is a rule, not a convenience: **a name in the model is
never removed and never reused** (principle E3, after the discipline of Datomic's schema).

The reason is a reuse that looks harmless. Rename `amount` to `contract_value` and, a year later, add a new
`amount` meaning the list price. Every stored record that says `amount` now has two possible meanings, the old
and the new, and nothing in the record tells which. Every old report, every old agent proposal, every saved
query that said `amount` changes meaning without anyone touching it. The only way to make a name safe to read
in an old record is to make it impossible to give it a second meaning.

So a rename keeps the old name as an **alias**, resolved on read. Once the migration is complete, writing under
the alias is refused, so new data uses the new name. **Retiring** an element hides it from current reads and
from `describe`, and keeps the name taken. Neither frees a name.

```python
def reuse(tr):
    return semantic(tr).propose("defined_concept", "erp.Opportunity.amount", ["const", 0])

try:
    db.run(reuse, attribution={"agent": "carla"})
except ProtoValidationError as error:
    print("refused:", str(error).split(": ", 1)[1].split(" (")[0])

before = db.history()[0]
retirement = db.run(lambda tr: semantic(tr).declare_migration("retire", "erp.Opportunity.title"),
                    attribution={"agent": "carla"})
db.run(lambda tr: semantic(tr).accept(retirement), attribution={"agent": "carla"})

def attributes(session):
    return [attribute["name"] for attribute in session.describe("erp.Opportunity")["attributes"]]

print("title now:", "title" in attributes(semantic(db.new_transaction())))
print("title before:", "title" in attributes(semantic(db.snapshot_at(before))))
try:
    db.run(lambda tr: semantic(tr).update(deals[0], title="Deal 1, again"))
except ProtoValidationError as error:
    print("refused:", str(error).split(": ", 1)[1].split(";")[0])
```

Output:

```text
refused: the name 'amount' is perennial on 'erp.Opportunity'
title now: False
title before: True
refused: 'title' of 'erp.Opportunity' is retired (the 'retire' migration of erp.Opportunity.title)
```

The snapshot of the version before the retirement still describes `title`: a retirement changes what is current,
never what an earlier version said.

## Backfill

Reading through a conversion costs a little on every read of an old entity, and an old reader of the new model
(a program that has not been updated) still sees old names. When the cost or the gap matters, the entities can
be rewritten, at leisure, by a **backfill**: ordinary commits, in batches, each storing the converted record.

Two properties make a backfill something one can start on a live database and stop at any moment. It is
**idempotent**: an entity already converted converts to itself, so running the batch twice, or two batches over
the same entity, changes nothing the second time. It is **resumable**: it keeps no cursor outside the data. It
asks the database which entities are still unconverted and takes the next batch, so a crash, a restart or a
second process picks up exactly where the work stands.

Safety against concurrent writers is not a timing argument either. Each batch records what it read as
preconditions, as every commit does (D73), so a user who changed an entity between the batch's read and write
conflicts the batch, which retries against the new value. When none is left, one statement moves the migration
to `complete`; until it does, the migration is in `declared` or `backfilling` and reads still convert.

```python-pending
# pending: Task 16
from proto_db.semantic.migrations import backfill

progress = backfill(db, "erp.Opportunity.amount", batch=2, attribution={"agent": "backfill"})
print(progress)
print(backfill(db, "erp.Opportunity.amount", batch=2, attribution={"agent": "backfill"}))
```

Output (pending):

```text
{'converted': 2, 'remaining': 1, 'state': 'backfilling'}
{'converted': 1, 'remaining': 0, 'state': 'complete'}
```

## Dry run

A migration that cannot be undone by hand should be seen before it is made. A migration proposed but not
accepted (chapter 9: agents propose, people accept) can be **dry-run**: the conversion is evaluated over a
snapshot of a chosen version, and the result is a report of the entities converted, the failures and a sample.
A dry run writes nothing, not even to a scratch area, so it is safe to run on production and as often as
wanted. A retyping from `Decimal` to `int` that would fail on the fourth entity says so *before* the third
has been rewritten.

```python-pending
# pending: Task 16
from proto_db.semantic.migrations import Retype, dry_run

proposal = db.run(lambda tr: semantic(tr).propose_migration(Retype("erp.Opportunity.amount", "int")),
                  attribution={"agent": "claude", "on_behalf_of": "carla"})
print(dry_run(db, proposal))
```

Output (pending):

```text
{'checked': 3, 'converted': 3, 'failed': 0, 'sample': [(1, 1000), (2, 2000), (3, 3000)]}
```

## Reclassification

Some changes are not of a field but of what an entity *is*: an `Opportunity` that turned out to be a `Project`,
a `Person` who is also a `User`. The obvious design for a relational model copies the row into the new table,
re-points every foreign key and deletes the old row; the entity has a new identity and every link to it is
stale until repaired.

In a prototype-based model the change is smaller. An entity's type is its parent, and a parent can change while
the object stays the object: its identity, its history and every link that points at it are unchanged. The
`reclassify` migration is exactly that change of parent. ER and UML have no equivalent: a row is in a table,
and moving it is a new row. The design says so as a strength of the model, not an implementation accident.

```python-pending
# pending: Task 16
from proto_db.semantic.migrations import Reclassify

db.run(lambda tr: semantic(tr).declare_migration(Reclassify(deals[2], "erp.Project")),
       attribution={"agent": "carla"})
tr = db.new_transaction()
print(semantic(tr).get(deals[2]).type_name, tr.read(deals[2]) is not None)
tr.abort()
```

Output (pending):

```text
erp.Project True
```

## Promoting a rule

Chapter 10 separated rules that refuse from rules that warn, and said an operational rule may be promoted to a
structural one. The promotion is a migration, of op `tighten`, and the reasoning is the same as for a rename:
an invariant the database advertises ("every stored entity satisfies this") must stay true.

So the acceptance carries its own proof. The audit runs **in the accepting transaction**, and it accepts only if
the audit finds no violation and no exception. The audit's scans record **WHOLE reads** of the collections
they cover (D73), so a write between the audit and the commit conflicts the acceptance, which reruns the audit
on the new state. A check that ran in a *separate* transaction first would be true at the time of the check and
false at the time of the commit, and a promotion built on it would let a violating entity in through the gap.

```python-pending
# pending: Task 17
from proto_db.semantic.migrations import Tighten

proposal = db.run(lambda tr: semantic(tr).propose_migration(Tighten("erp.positive_amount")),
                  attribution={"agent": "claude", "on_behalf_of": "carla"})
accepted = db.run(lambda tr: semantic(tr).accept(proposal, reason="audit clean"), attribution={"agent": "carla"})
print(accepted["status"], accepted["audit"]["violations"])
```

Output (pending):

```text
accepted 0
```

Next: [12. Data modules and notes](12-data-modules-and-notes.md)
