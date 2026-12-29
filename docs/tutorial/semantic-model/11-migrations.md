# 11. Migrations

A source of truth has to survive its own mistakes. The field that was called `amount` and should have been called
`contract_value`, the number that should have been a decimal, the attribute that turned out to be a relationship,
the rule that should have been structural from the start: every model that lives long enough needs to rename,
retype and move what it says. Chapter 6 changed a model by *adding* to it. This chapter is about the changes that
hurt, and about a property that makes them safe: **the model says what changed, and every reader, old or new,
sees the data through that statement**, so no program has to know the history of a name to read it correctly.

The tool is the **[migration](glossary.md#migration)**: a [statement](glossary.md#statement) (chapter 9) that
declares a change of the model (a `rename`, a `change_type`, a `retire`, a `reclassify`, a `tighten`...), is
proposed and accepted like any other, and is applied on read by a pure [conversion](glossary.md#conversion), never
by rewriting history. A name it replaces stays as an [alias](glossary.md#alias), because names are
[perennial](glossary.md#perennial-name) (principle [E3](glossary.md#e1-e6)). The stored data catches up when
someone chooses, by a resumable [backfill](glossary.md#backfill), and a migration whose effect is uncertain is
first seen by a [dry run](glossary.md#dry-run). The first design that comes to mind for all of this is wrong in an
instructive way, and the chapter starts there.

The design is the [evolving semantic model](../../superpowers/specs/2026-11-30-semantic-model-evolution-design.md),
section 7. The ERP of chapters 1 to 7 is the example throughout, with three deals:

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

And it **loses something history promised to keep**. The database never changes a stored version (everything stored is immutable), so a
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

What makes this safe is one invariant, and it is worth stating before any detail: **the conversion is a pure function
of what is stored.** Its inputs are the stored entity version, the values stored on the entity outside its declared
fields at that version (chapter 12), and the migration records. Nothing else: no clock, no process state, no code
outside the expression language. Because every input is stored history, every process and every language computes the
same result, and a conversion read tomorrow gives what it gave today. A conversion that read the time, or a counter
in the process, would let two readers of one version disagree, and no later tool could say which was right.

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

The rename above leaves the old name working. That is a rule, not a convenience: **a name in the model is never
removed and never reused**: it is a **perennial name** (principle E3, after the discipline of Datomic's schema).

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
preconditions, as every commit does (the precondition model of the complete tutorial's chapter 5), so a user who changed an entity between the batch's read and write
conflicts the batch, which retries against the new value. When none is left, one statement moves the migration
to `complete`; until it does, the migration is in `declared` or `backfilling` and reads still convert.

```python
from proto_db.semantic.migrations import backfill

batches = []
print(backfill(db, migration, batch=2, attribution={"agent": "carla"}, on_batch=batches.append))
print("batches:", batches)
print(backfill(db, migration, batch=2, attribution={"agent": "carla"}))

tr = db.new_transaction()
print("stored as amount:", tr.get_mutable(deals[0].name).has_defined_attr("amount"))
print([m["state"] for m in semantic(tr).describe("erp.Opportunity")["migrations"]])
tr.abort()
```

Output:

```text
{'converted': 3, 'remaining': 0, 'state': 'complete'}
batches: [2, 1]
{'converted': 0, 'remaining': 0, 'state': 'complete'}
stored as amount: False
['complete', 'declared']
```

The first batch rewrote two deals and moved the migration to `backfilling`; the second rewrote the last one and,
having found nothing left, moved it to `complete` in the same commit. Each record was rewritten as the current
model reads it, so the retirement of `title` was applied to it too, though that migration stays `declared`: a
record converts by every migration it is in the shape of. The second call finds the migration complete and writes
nothing.

`complete` is a claim, so it is checked like one. The statement that moves a migration to `complete` is refused
unless its own transaction reads every cell of the type and finds no record still in the old shape; those reads are
preconditions, so a record written in the old shape while the check runs conflicts the commit. The claim is about
the current version only. History is never rewritten: a snapshot of a version before the backfill still holds the
records that say `amount`, and they are still converted when that snapshot is read, whatever the migration's state. The
price of a check that cannot be fooled is that it conflicts with every write to the type that lands while it runs:
on a type under a steady stream of writes, the completing commit retries like any commit that reads what others
write.

A conversion that cannot succeed blocks the backfill rather than writing something wrong. When an
`attribute_to_role` migration turns a text field holding cell names into a role, a record whose field names a cell
that was removed before the backfill reached it has no valid conversion: the migration never writes a dangling
link, so every batch that picks that record is refused, and the migration cannot become `complete`. A
[dry run](#dry-run) lists such records under `failures`. The way out is a repair of the data, not of the
migration: rewrite the stored field of that record (to nothing, or to a cell that exists) or restore the cell,
and run the backfill again.

## Ask the model: what is this field called, and is the data converted?

A developer maintaining an old report finds `amount` in it and needs to know whether that is still right. The
obvious answers are a changelog, a ticket or a colleague. The model answers from its own statements: the element's
aliases, the migrations of the type, the state of each, and who wrote the statement that put it in that state (for
the rename, the backfill's last batch, which moved it to `complete`):

```python
tr = db.new_transaction()
s = semantic(tr)
described = s.describe("erp.Opportunity")
value = next(a for a in described["attributes"] if a["name"] == "contract_value")
print("contract_value, also read as", value["aliases"])
for item in described["migrations"]:
    by = next(st["attribution"] for st in s.statements(kind="migration") if st["id"] == item["id"])
    print(f"{item['op']:7} {item['from']['name']:7} -> {item['to'].get('name', '-'):15} {item['state']:9}",
          "| by", by["agent"])
answer = s.query({"from": ["extent", "erp.Opportunity"], "aggregate": ["sum", ["attr", "amount"]]})
print("the old report's sum, by the old name:", answer["rows"])
tr.abort()
```

Output:

```text
contract_value, also read as ['amount']
rename  amount  -> contract_value  complete  | by carla
retire  title   -> title           declared  | by carla
the old report's sum, by the old name: [{'sum': Decimal('6000')}]
```

The report still works: a query that reads `amount` reads `contract_value` through the alias. The developer
learns that the name is old, that the stored data is fully converted (`complete`), and that `title` is retired;
the report can be updated at leisure, and nothing it printed was wrong meanwhile.

> **The copy that drifts.** The tempting record of a migration is outside the model: a changelog entry, a ticket
> marked "done", a mapping table in the ETL. Each one is a claim nobody checks. The ticket says "rename done" the
> day the script ran, though a late writer may have stored a record in the old shape since; the ETL's table does
> not know that `title` was retired. In the model, a migration's state is a checked claim (`complete` is refused
> while one record still holds the old shape), and every reader converts through it, so the copy can only be
> compared with the model, never trusted over it:

```python
TICKETS = {"rename amount": "done", "retire title": "done"}        # the tracker's copy

tr = db.new_transaction()
states = {f"{m['op']} {m['from']['name']}": m["state"] for m in semantic(tr).describe("erp.Opportunity")["migrations"]}
tr.abort()
for ticket, status in TICKETS.items():
    print(f"{ticket:14} ticket: {status:5} | the model: {states[ticket]}")
```

Output:

```text
rename amount  ticket: done  | the model: complete
retire title   ticket: done  | the model: declared
```

> The retirement was accepted, so the model already hides `title` from current reads and refuses writes to it;
> what is not done is the rewrite of the stored records, which nothing requires. The ticket's "done" cannot say
> which of the two it meant. The model can.

## Dry run

A migration that cannot be undone by hand should be seen before it is made. A migration proposed but not
accepted (chapter 9: agents propose, people accept) can be **dry-run**: the conversion is evaluated over a
snapshot of a chosen version, and the result is a report of the entities converted, the failures and a sample.
A dry run writes nothing, not even to a scratch area, so it is safe to run on production and as often as
wanted. A retyping that would fail says so *before* anything has been rewritten. The expression language has no
cast from a decimal to an integer, so an agent's proposal to make `contract_value` an `int` by keeping the value
gives a decimal, which is not of the new kind, on every deal. (The "agent" here is a Python program writing in the
assistant's name, as in chapter 9; `declare_migration` is not a tool of the agent server of chapter 15, whose only
write is `propose`.)

```python
from proto_db.semantic.migrations import dry_run

def retype(tr):
    return semantic(tr).declare_migration("change_type", "erp.Opportunity.contract_value",
                                          to={"value_type": "int"}, conversion=["attr", "contract_value"])

proposal = db.run(retype, attribution={"agent": "claude", "on_behalf_of": "carla"})
version = db.history()[0].version
report = dry_run(db, proposal)
print(report["converted"], len(report["failures"]), report["version"] == version == db.history()[0].version)
print(report["failures"][0]["error"].split(" gives ", 1)[1].split(", for")[0])
```

Output:

```text
0 3 True
a value of the kind 'decimal', not a 'int'
```

Nothing was converted, all three deals failed, and the database is at the version it was before. A dry run of a
migration that converts cleanly reports the conversions instead, with a sample of the stored keys before and
after each.

The dry run is advice; the acceptance does not depend on anyone reading it. A migration is never retracted, and a
record whose conversion fails is refused on every read, so a conversion that fails on stored data would leave the
type unreadable with no way back through the model. The acceptance therefore runs the same computation as part of its
commit, over every stored record of the type, and is refused while one fails, naming how many:

```python
from proto_db.errors import ProtoValidationError

try:
    db.run(lambda tr: semantic(tr).accept(proposal), attribution={"agent": "carla"})
except ProtoValidationError as refusal:
    print(str(refusal).split(" at version")[0])
print(db.history()[0].version == version)
```

Output:

```text
The 'change_type' migration of 'erp.Opportunity.contract_value' cannot be accepted: its conversion fails on 3 of the 3 stored record(s) of its type
True
```

Like the promotion audit later in this chapter, it reads the type's cells through the accepting transaction, so a
record written in the old shape while it runs conflicts the commit, whose retry audits it too. A record that only a
raw write puts back in an old shape after the acceptance, or whose role target is removed before the backfill
reaches it, still fails on read, as the backfill section showed; the acceptance cannot see the future, only the
data it accepts over.

## Reclassification

Some changes are not of a field but of what an entity *is*: an `Opportunity` that turned out to be a `Project`,
a `Person` who is also a `User`. The obvious design for a relational model copies the row into the new table,
re-points every foreign key and deletes the old row; the entity has a new identity and every link to it is
stale until repaired.

In a prototype-based model the change is smaller. In `proto_db` every stored object has a *parent*, the object it
inherits its behaviour and its defaults from (chapter 8 of the [complete tutorial](../08-extensible-models.md) shows
parents and the registry); an entity's type is that parent. A parent can change while the object stays the object:
its identity, its history and every link that points at it are unchanged. The
`reclassify` migration is exactly that change of parent. ER and UML have no equivalent: a row is in a table,
and moving it is a new row. The design says so as a strength of the model, not an implementation accident.

The sales module, `erp_sales` (`examples/tutorial/erp_sales.py`, whose types chapter 13 lists and uses), has the
hierarchy for it:

```text
erp.Party (abstract: every party is one of its subtypes)
 ├── erp.Company           (disjoint with erp.Individual)
 │    ├── erp.KeyAccount   a company with an account manager (disjoint with erp.Distributor)
 │    └── erp.Distributor
 └── erp.Individual
```

A company that becomes a key account is reclassified, and its cell, its history and its links stay:

```python
db.run(lambda tr: tr.install_module("erp_sales"))
globex = db.run(lambda tr: semantic(tr).create("erp.Company", name="Globex"))
db.run(lambda tr: semantic(tr).reclassify(globex, "erp.KeyAccount"), attribution={"agent": "carla"})
db.run(lambda tr: semantic(tr).update(globex, account_manager="Rosa Vega"))

tr = db.new_transaction()
account = semantic(tr).get(globex)
print(type(account.record).__type_name__, account.entity == globex, account.account_manager)
tr.abort()
try:
    db.run(lambda tr: semantic(tr).reclassify(globex, "erp.Party"))
except ProtoValidationError as error:
    print("refused:", str(error).split("): ", 1)[1])
```

Output:

```text
erp.KeyAccount True Rosa Vega
refused: the cell is named for 'erp.Company', and holds an entity of that type or one of its subtypes; 'erp.Party' is not one
```

The one limit is the cell's name. A cell is named for the type it was created as (`erp.Company#...`), and a reader
that sees the name must be able to rely on it: the entity in it is of that type or one of its subtypes. So an entity
moves down from the type of its cell and back, never above it. Moving back up has a second condition: no link may
still designate the entity through a role that requires the narrower type (an end declared to hold a `KeyAccount`
refuses a plain `Company`), so the reclassification reads the cells that could hold such a link and is refused while
one does; a link committed meanwhile conflicts it. A reclassification is also a data write of one entity, not a
statement about the model: it is attributed, conflicts like any write, and the invariants of the new type are checked
when it commits.

## Promoting a rule

Chapter 10 separated rules that refuse from rules that warn, and said an operational rule may be promoted to a
structural one. The promotion is a migration, of op `tighten`, and the reasoning is the same as for a rename:
an invariant the database advertises ("every entity written through the model satisfies this") must stay true.

So the acceptance carries its own proof. The audit runs **in the accepting transaction**, and it accepts only if
the audit finds no violation and no exception in force. It evaluates the rule over the version the transaction
started from, and reads the list of cells and every cell of the type through the transaction, so a write
committed between the audit and the commit conflicts the acceptance, which reruns the audit on the new state. A
check that ran in a *separate* transaction first would be true at the time of the check and false at the time of
the commit, and a promotion built on it would let a violating entity in through the gap.

`promote` does the whole of it in one transaction: the audit, then the `tighten` proposed and accepted in the same
commit, with the audit's report. The acceptance is a statement like any other, so the acceptance policy of chapter
9 judges it: an agent can propose a `tighten`, never accept one. Here the rules of chapter 10 are installed, one
deal is set to zero, and the promotion is refused until it is fixed:

```python
from proto_db import ProtoConstraintError

RULE = "erp.Opportunity.positive_amount"
db.run(lambda tr: tr.install_module("erp_rules"))
db.run(lambda tr: semantic(tr).update(deals[2], contract_value=Decimal("0")))

def promote(tr):
    return semantic(tr).promote(RULE, reason="every deal carries its value")

try:
    db.run(promote, attribution={"agent": "carla"})
except ProtoValidationError as error:
    print("refused:", str(error).split("promoted: ", 1)[1].split(";")[0])

db.run(lambda tr: semantic(tr).update(deals[2], contract_value=Decimal("3000")))
try:
    db.run(promote, attribution={"agent": "claude", "on_behalf_of": "carla"})
except ProtoValidationError as error:
    print("agent:", error)
accepted = db.run(promote, attribution={"agent": "carla"})

s = semantic(db.new_transaction())
proposal, acceptance = [st for st in s.statements(kind="migration") if st["value"]["op"] == "tighten"]
print(proposal["status"], acceptance["status"], acceptance["id"] == accepted,
      acceptance["transaction"] == proposal["transaction"], acceptance["sequence"] - proposal["sequence"])
report = s.reports()[RULE]
print(report["checked"], report["conforming"], report["violators"])
try:
    db.run(lambda tr: semantic(tr).update(deals[2], contract_value=Decimal("0")))
except ProtoConstraintError as error:
    print("refused:", error.constraint)
```

Output:

```text
refused: at version 15, 1 violator(s) and 0 exception(s) in force
agent: the acceptance policy refuses this statement
proposed accepted True True 1
3 3 []
refused: positive_amount
```

The first attempt names what stands in the way and at which version; nothing was written. The agent's attempt is
refused by the policy, not by the data. The person's attempt writes the proposal and its acceptance in one
commit, one after the other, with the audit report of the version it checked, and from then on the rule refuses
the write it used to warn about. The rule reads `amount`, which this chapter renamed `contract_value`: the alias
keeps resolving, and the check follows the value under its new name.

There is no window under any schedule. A write that commits before the promotion changed a cell the audit read,
so the promotion conflicts and audits again. A write that commits after it read the catalog where the rule was
operational, and every semantic write holds the catalog as a precondition, so it conflicts and its retry meets the
structural rule. A write of the promoting transaction itself is checked by that transaction's commit. A field is
promoted the same way: `promote("Type.attr", reason=...)` makes a stored field required, once every entity of the
type holds a value for it.

### What the module file may say after a promotion

`erp_rules.py`, which declares the rule `audited`, need not change (chapter 6, "After the promotion: the module file
and a restart"): the structural level is stored state of the model. The rule is one sentence, the same in chapters
6, 11 and 13: *a module file states each level exactly as its install stored it, or exactly as the model holds it
now; any other level is refused when a process opens the database, and the refusal names the path that gives that
level in the database: `promote` for a stricter one, a `relax` migration for a looser one (between two operational
levels of a rule, a `rule_level` statement).*

A module file is read when a process opens the database, so the only honest demonstration is a restart. The block
below promotes `positive_amount` (installed `audited`) in a database on files, then edits a copy of `erp_rules.py`
and opens the database from a **new process** for each edit, with the edited copy first on its import path, as a
deployment of the edited file would. Each edit changes one rule's declaration, and the process prints that rule's
level, or the refusal:

```python
import os
import pathlib
import subprocess
import sys
import tempfile

import erp_rules
from proto_db import FileStorage

promoted = tempfile.TemporaryDirectory(prefix="promoted-")
files_space = ObjectSpace(FileStorage(promoted.name, create=True))
files_db = files_space.new_database("erp")
files_db.run(lambda tr: tr.install_module("erp_model"))
files_db.run(lambda tr: tr.install_module("erp_rules"))

def one_deal(tr):
    s = semantic(tr)
    lee = s.create("erp.User", login="lee", name="Lee Park")
    sam = s.create("erp.Person", name="Sam Roe")
    s.create("erp.Opportunity", number=1, title="deal 1", amount=Decimal("10"), owner=lee, contact=sam)
files_db.run(one_deal)
files_db.run(lambda tr: semantic(tr).promote(RULE, reason="every deal carries its value"),
             attribution={"agent": "carla"})
files_space.close()

RESTART = """
import sys
from proto_db import FileStorage, ObjectSpace, ProtoValidationError
from proto_db.semantic import semantic
with ObjectSpace(FileStorage(sys.argv[1])) as space:
    tr = space.open_database("erp").new_transaction()
    try:
        [rule] = [c for c in semantic(tr).describe("erp.Opportunity")["constraints"] if c["name"] == sys.argv[2]]
        print("opens, and the model holds the rule", rule["level"])
    except ProtoValidationError as error:
        print("refused:", error)
"""
POSITIVE = 'name="positive_amount", enforced=False, level="audited"'      # as erp_rules.py declares them
CAP = 'name="amount_cap", enforced=False, level="warned"'

def restart_with(installed, declared):
    """Open the database from a new process whose erp_rules.py declares the rule `installed` as `declared`."""
    rule = installed.split('"')[1]
    with tempfile.TemporaryDirectory(prefix="erp-rules-edited-") as edited:
        source = pathlib.Path(erp_rules.__file__).read_text(encoding="utf-8")
        pathlib.Path(edited, "erp_rules.py").write_text(source.replace(installed, declared), encoding="utf-8")
        env = dict(os.environ, PYTHONPATH=os.pathsep.join([edited, *sys.path]))
        return subprocess.run([sys.executable, "-c", RESTART, promoted.name, rule], env=env, capture_output=True,
                              text=True).stdout.strip()

def show(stated, installed, declared):
    print(f"{stated}:\n  " + restart_with(installed, declared).replace(".  ", ".\n  ").replace("; ", ";\n  "))

show("positive_amount audited, as installed", POSITIVE, POSITIVE)
show("positive_amount structural, as now", POSITIVE, 'name="positive_amount"')
show("positive_amount warned, looser than both", POSITIVE, 'name="positive_amount", enforced=False, level="warned"')
show("amount_cap structural, never promoted", CAP, 'name="amount_cap"')
```

Output:

```text
positive_amount audited, as installed:
  opens, and the model holds the rule structural
positive_amount structural, as now:
  opens, and the model holds the rule structural
positive_amount warned, looser than both:
  refused: The module file declares erp.Opportunity.positive_amount at level 'warned', looser than the stored model, which holds it at level 'structural';
  its install stored it at level 'audited'.
  A module file never weakens the stored model: declare it at level 'structural' or at level 'audited' (as its install stored it);
  to loosen the model, accept a 'relax' migration of erp.Opportunity.positive_amount to level 'warned' (declare_migration("relax", ...) and accept), which records who loosened it and why, and then the file may declare it.
amount_cap structural, never promoted:
  refused: The module file declares erp.Opportunity.amount_cap at level 'structural', stricter than the stored model, which holds it at level 'warned'.
  Nothing stricter takes effect over stored data without an audit: declare it at level 'warned', or promote it (promote('erp.Opportunity.amount_cap', reason=...), audited over the stored data), and then the file may declare it.
```

The first two open, and the model holds the rule structural whichever of the two the file states: the install's
record or the level now. The other two are refused before the process reads anything, and each message is the path.
A looser level is a decision to loosen the rule: a `relax` migration a person accepts with a reason, after which the
file may say `warned`. A stricter level is a promotion, with its audit: `amount_cap` was never promoted, so a file
that declares it structural is refused, naming `promote`.

The last case is the one that surprises: a level *between* the two the file may state. `amount_cap` is installed
`warned`; once it is promoted, the file may say `warned` (the install's record) or structural (the model now), and
`audited`, which sits between them, is refused, because the file would claim a change of the model that no
promotion, relaxation or statement made:

```python
files_space = ObjectSpace(FileStorage(promoted.name))
files_space.open_database("erp").run(
    lambda tr: semantic(tr).promote("erp.Opportunity.amount_cap", reason="large deals need two approvals, always"),
    attribution={"agent": "carla"})
files_space.close()

show("amount_cap warned, as installed", CAP, CAP)
show("amount_cap audited, between the two", CAP, 'name="amount_cap", enforced=False, level="audited"')
promoted.cleanup()
```

Output:

```text
amount_cap warned, as installed:
  opens, and the model holds the rule structural
amount_cap audited, between the two:
  refused: The module file declares erp.Opportunity.amount_cap at level 'audited', which is neither how its install stored it (at level 'warned') nor how the stored model holds it now (at level 'structural').
  A module file restates one of these two exactly: the install's record (the file as it was installed, which loads as the model holds it now) or the model's level now.
  A level between them would be a change of the model that no promotion, relaxation or statement made: declare it at level 'structural' or at level 'warned';
  to hold it at level 'audited', accept a 'relax' migration of erp.Opportunity.amount_cap to level 'audited' (declare_migration("relax", ...) and accept), which records who loosened it and why, and then the file may declare it.
```

The refusal names both levels the file may state, and the path that would make `audited` true in the database: a
`relax` migration of the promoted rule to `audited`, accepted by a person. The file follows the database, never the
other way round.

## What this does not do

- **An accepted migration is never undone.** It is never retracted, because the names it made perennial would be
  freed. A mistaken rename is corrected by a further rename to a new name, and the old names stay as aliases
  (exercise 3); decision D78 in [the decision log](../../decisions.md).
- **A conversion reads one stored value and constants.** It may not read another field, a role, a cell or an
  aggregate, so "join first and last name into one field" is not a conversion: it is a new field, filled by ordinary
  writes. The language also has no cast from a decimal to an integer, as the dry run showed.
- **Nothing runs the backfill for you.** It is a call somebody makes, and until it completes every read of an old
  record converts, each time it is read: a busy type is worth backfilling soon. The answers are right meanwhile,
  because a query's `where`, order and totals read converted values; a change of a field that an index files
  records by is refused at declaration. A backfill batch is a commit like any other, so a writer, or a second
  backfill, that changes an entity the batch read makes one of them conflict and run again. Completing it never
  rewrites history: an old snapshot still holds the old shape.
- **Accepting a conversion rewrites the maintained totals over it.** A maintained aggregate (chapter 3) is moved by
  deltas, and a conversion changes every member's value at once without writing one. So the commit that accepts a
  `change_type` (or another migration that converts records) recomputes, from the members, every maintained
  aggregate over the converted type, and writes each owner whose total changed (decision D128): a conversion from
  cents to units leaves no total in cents. Like the audit of the conversion, it reads the type's entities in that
  commit, so on a large type the acceptance costs a scan of the owners and their members, and conflicts with a
  writer that changes one of them meanwhile; the retry recomputes.
- **Retiring is not erasing.** A retired value disappears from current reads, and stays in every earlier version,
  where the as-of reads of chapter 7 find it.
- **This dry run previews a migration's conversion, record by record, nothing else.** The other writes of this
  chapter (an acceptance, a reclassification, a promotion) are previewed by the dry run of any write,
  `db.dry_run(fn)` of [chapter 17](17-an-agent-that-acts.md), which runs everything their commit would (the
  acceptance's audit of the conversion included) and writes nothing; it answers what the commit would refuse or
  report, not a sample of conversions. `migrations.dry_run` is not offered by the agent server of chapter 15: its
  sample shows stored values that no sensitivity screen has removed.

## Exercises

**1.** Read the model as it was before the rename: which name did version 2 give the deal's value, and what did
deal 1 hold under it?

<details>
<summary>Solution</summary>

A snapshot of a version reads that version's catalog and records, and an earlier catalog has no migration to
apply. Version 2 is the load:

```python
old = semantic(db.snapshot_at(next(entry for entry in db.history() if entry.version == 2)))
print([a["name"] for a in old.describe("erp.Opportunity")["attributes"] if a["name"] in ("amount", "contract_value")])
print(old.get(deals[0]).amount)
```

Output:

```text
['amount']
1000
```

Nothing that version said was changed by the rename, the backfill or the promotion: an old report re-run at its
version gives the figure it gave.

</details>

**2.** The rename is complete. A program written before it writes `amount=Decimal("1100")`. Predict what happens,
and say why it is different from a read by the same name.

<details>
<summary>Solution</summary>

```python
try:
    db.run(lambda tr: semantic(tr).update(deals[0], amount=Decimal("1100")))
except ProtoValidationError as error:
    print("refused:", str(error).split(": ", 1)[1])
```

Output:

```text
refused: 'amount' is an alias of 'contract_value' of 'erp.Opportunity', and its rename is complete: an alias is read, never written; write 'contract_value'
```

An alias is read forever, so old reports and old code keep *reading* correctly. Once the migration is complete, it
is never *written*: new data uses the new name, so the stored records never drift back to the old shape and the
`complete` claim stays true.

</details>

**3.** An agent proposes to rename `contract_value` to `amount` again ("the old name was better"). What does the
model answer, and what would the agent have to do instead?

<details>
<summary>Solution</summary>

```python
try:
    db.run(lambda tr: semantic(tr).declare_migration("rename", "erp.Opportunity.contract_value",
                                                     to={"name": "amount"}),
           attribution={"agent": "claude", "on_behalf_of": "carla"})
except ProtoValidationError as error:
    print("refused:", str(error).split(": ", 1)[1].split(" (")[0])
```

Output:

```text
refused: the name 'amount' is perennial: erp.Opportunity.contract_value keeps it as an alias
```

`amount` is taken for ever, as an alias: giving it back as a name would make every record that says `amount`
ambiguous. If the team prefers another word, it is a new name (a further rename) or a synonym, which a statement
adds (`alt_label`, chapter 9) without touching the name.

</details>

Next: [12. Data modules and notes](12-data-modules-and-notes.md)
