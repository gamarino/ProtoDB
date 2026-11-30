# 12. Data modules and notes

> **Draft.** The samples of this chapter are marked `python-pending`: they show the API as designed, they are
> not run yet, and the outputs under `Output (pending):` are what the design says they print. Each sample names
> the task of the [implementation plan](../../superpowers/plans/2026-11-30-semantic-model-evolution.md) that
> makes it run (`# pending: Task N`). The prose is complete.

A model is changed by the people who know the domain, and they do not always have a code release at hand.
A sales team learns that every opportunity needs a "competitor" and a "next step date" this quarter; an agent
reading the data notices that half the titles carry a region nobody declared. This chapter is about the two
ways a database can take a fact its code does not know yet, and the line between them: **data modules** (a
declared change, without code) and **notes** (a value, without a declaration).

The design is the [evolving semantic model](../../superpowers/specs/2026-11-30-semantic-model-evolution-design.md),
section 10.

```python-pending
# pending: Task 18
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
    return s.create("erp.Opportunity", number=1, title="ERP licences", amount=Decimal("12000"),
                    owner=ann, contact=pat)

licences = db.run(load)
```

## A field the code does not know

The catalog records of chapter 1 have a field named `ext`, set aside for whatever a tool wants to attach. The
obvious answer to "store this extra value" is to put it there, or in a free dictionary on the entity.

It fails because of what `ext` *is*. The catalog reserves it as **never interpreted**: the engine does not
read it, validate it, query it or convert it, and another language reading the database is told to ignore it.
That promise is what lets any tool put anything there without breaking anyone. A value stored in `ext` is
therefore invisible to a query tree, to a rule, to an aggregate, to a migration and to `describe`. It is a
note-to-self that happens to be stored in the catalog, and the first person who needs to *use* the value
discovers that it is in the one place the model refuses to look.

The need is real, and so the design gives it two proper homes, for two different situations.

## Data modules: declarations without code

If the fact is a *declaration*, a new field, role, computed attribute or invariant, it belongs in the model,
and a model is a module. A **data module** is a module whose content is data: a `data_extension` statement
(chapter 9) carrying an extension record of the same shape chapter 5 composed from code, restricted to the
declarative elements: types, fields, roles, computed attributes and invariants as expressions of the language
of chapter 3.

```python-pending
# pending: Task 18
from proto_db.semantic.data_modules import DataExtension, Field

competitor = DataExtension(
    "erp.Opportunity",
    fields=[Field("competitor", "str", required=False, meaning={"en": "The vendor we are competing against"})],
    computed={"large": "amount >= 10000"},
)
proposal = db.run(lambda tr: semantic(tr).propose("data_extension", "erp.Opportunity", competitor),
                  attribution={"agent": "claude", "on_behalf_of": "carla"})
db.run(lambda tr: semantic(tr).accept(proposal), attribution={"agent": "carla"})

def record(tr):
    s = semantic(tr)
    s.update(licences, competitor="Initech")
    return s.get(licences).large

print(db.run(record))
```

Output (pending):

```text
True
```

What a data module does not carry is **behaviour**. An intent's implementation is code (chapter 4), and code
cannot be stored as data without making the database an interpreter for arbitrary programs, which no
principle of the design allows. Behaviour stays in code, and a data module can only describe what is stored
and what is true of it.

### The loading rule

Chapter 5 gave the rule by which a runtime registry loads modules and *verifies* each against the catalog the
database recorded: a module whose catalog differs from what was installed is refused, because code that
disagrees with the data it will read is the failure the rule exists to stop. A data module raises a question
about that rule: it is part of the model, and the code has not seen it.

The answer is that **only the code layer is verified**. The model composes in three layers, in a fixed order:
the code modules, then the data-defined extensions, then the other accepted statements. Loading compares the
database's record of the *code layer* with the code actually loaded. The data layers are the database's own
and nothing in the running code can disagree with them, because the code never declared them. So a database
with data modules still opens, byte for byte as before, with a build of the code that knows none of them; and a
database that never used one is written exactly as it always was.

One thing a data module may not do is change a *structural* field of an existing element, such as a type or
a cardinality, without a migration (chapter 11). That is the line between adding to a model, which anyone
may propose, and changing what stored data means, which is declared and converted.

## Notes: a separate namespace

Sometimes there is no declaration to make. The agent found a region in half the titles; nobody has decided
that `region` is a field. The entity needs to carry a value now, and the model will learn what it is later,
or never.

An entity may carry values under names its type does not declare, in a **separate namespace**: written only
through `entity.note(name, value)`, read through `entity.notes()`, and stored beside the entity but never in
the catalog.

```python-pending
# pending: Task 19
def annotate(tr):
    s = semantic(tr)
    s.get(licences).note("region", "EMEA")

db.run(annotate, attribution={"agent": "claude", "on_behalf_of": "ann"})
tr = db.new_transaction()
deal = semantic(tr).get(licences)
print(deal.notes())
print(deal.region)
tr.abort()
```

Output (pending):

```text
{'region': 'EMEA'}
None
```

The second line is the point. Reading `deal.region` returns `None`, as it does for any name the entity does not
have (principle E5: absent stays the evolution signal). A note is **not a field in disguise**: it does not
appear as an attribute, so no program that reads fields changes behaviour because someone wrote a note.

### Why plain writes keep refusing

The temptation is to let a plain write, `update(licences, region="EMEA")`, store an undeclared name, and call
it flexibility. It would also make every typo a stored fact. A misspelt `amout` would be written, read back as
`None` by the code that spells it right, and found a quarter later in a report. The refusal of chapter 4 is
the model's only defence against that, and notes keep it intact by being a *different door*: a program that
wants to store an undeclared name has to say `note`, which is a statement that it knows the name is undeclared.

```python-pending
# pending: Task 19
def typo(tr):
    semantic(tr).update(licences, amout=Decimal("1"))

try:
    db.run(typo)
except ProtoValidationError as error:
    print("refused:", str(error).split(": ", 1)[-1])
```

Output (pending):

```text
refused: 'erp.Opportunity' declares no attribute 'amout'
```

### Promotion as a migration

A note that proves useful should become a field, and the way it does is the way everything in chapter 11
changes: by a declared migration, of op `promote_note`. A usage report counts the notes by type and name, with
frequency, so that "region appears on 4,300 of 5,000 opportunities" is a fact someone can act on. Promotion
declares the field, with a data module if no code is to change, and converts the stored notes to values of
that field when the entity is read. The conversion is the same pure function as any other: its inputs include
the entity's stored notes at the version it reads, so two readers of one version agree on what the field holds.

```python-pending
# pending: Task 19
from proto_db.semantic.migrations import PromoteNote

print(db.run(lambda tr: semantic(tr).note_usage("erp.Opportunity")))
db.run(lambda tr: semantic(tr).declare_migration(PromoteNote("erp.Opportunity", "region", field_type="str")),
       attribution={"agent": "carla"})
tr = db.new_transaction()
print(semantic(tr).get(licences).region)
tr.abort()
space.close()
```

Output (pending):

```text
[{'name': 'region', 'count': 1, 'of': 1}]
EMEA
```

Next: [13. Richer models](13-richer-models.md)
