# 12. Data modules and notes

> **Draft.** The prose is complete, and every sample of this chapter runs: they are generated into the chapter's
> script, `examples/tutorial/semantic/12_data_modules_and_notes.py`, with their outputs.

A model is changed by the people who know the domain, and they do not always have a code release at hand.
A sales team learns that every opportunity needs a "competitor" and a "next step date" this quarter; an agent
reading the data notices that half the titles carry a region nobody declared. This chapter is about the two
ways a database can take a fact its code does not know yet, and the line between them: **data modules** (a
declared change, without code) and **notes** (a value, without a declaration).

The design is the [evolving semantic model](../../superpowers/specs/2026-11-30-semantic-model-evolution-design.md),
section 10.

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

If the fact is a *declaration*, a new field, role, computed attribute or rule, it belongs in the model, and a
model is a module. A **data module** is a module whose content is data: a `data_extension` statement (chapter 9)
carrying an extension record of the same shape chapter 5 composed from code, restricted to the declarative
elements: fields, roles, computed attributes and operational rules, the last two as expressions of the language
of chapter 3. `extend` proposes one, in the items of the neutral model that `describe` shows; like every
statement, it composes only once a person accepts it.

```python
def propose_competitor(tr):
    return semantic(tr).extend("erp.Opportunity", module="sales_q3", elements=[
        {"name": "competitor", "kind": "field", "value_type": "str",
         "meaning": "The vendor we are competing against"},
        {"name": "large", "kind": "computed", "value_type": "bool", "expression": "amount >= 10000"}])

proposal = db.run(propose_competitor, attribution={"agent": "claude", "on_behalf_of": "carla"})
db.run(lambda tr: semantic(tr).accept(proposal), attribution={"agent": "carla"})

def record(tr):
    s = semantic(tr)
    s.update(licences, competitor="Initech")
    deal = s.get(licences)
    return deal.competitor, deal.large

print(db.run(record))
tr = db.new_transaction()
competitor = next(a for a in semantic(tr).describe("erp.Opportunity")["attributes"] if a["name"] == "competitor")
print(competitor["provenance"][0], competitor["meaning"])
tr.abort()
```

Output:

```text
('Initech', True)
data:sales_q3 The vendor we are competing against
```

The field is written and read like a field the code declares, and the computed attribute is evaluated from its
expression, since no code computes it. The element's provenance names the data module, `data:sales_q3`, and
then the statement that declared it: the answer to "where does this field come from" is in the catalog, with
its author in the history of that statement's commit.

What a data module does not carry is **behaviour**. An intent's implementation is code (chapter 4), and code
cannot be stored as data without making the database an interpreter for arbitrary programs, which no
principle of the design allows. Behaviour stays in code, and a data module can only describe what is stored
and what is true of it. For the same reason it declares no maintained aggregate (code keeps one up to date at
every write) and no default (code resolves it): a data-declared field that holds no value reads `None`, as
any absent attribute does.

```python
def ship(tr):
    return semantic(tr).extend("erp.Opportunity", elements=[{"name": "ship", "meaning": "Ship the order"}])

try:
    db.run(ship, attribution={"agent": "carla"})
except ProtoValidationError as error:
    print("refused:", str(error).split(": ", 2)[-1])
```

Output:

```text
refused: 'ship' is an intent: a data module declares no behaviour (an intent's implementation is code)
```

### The loading rule

Chapter 5 gave the rule by which a runtime registry loads modules and *verifies* each against the catalog the
database recorded: a module whose catalog differs from what was installed is refused, because code that
disagrees with the data it will read is the failure the rule exists to stop. A data module raises a question
about that rule: it is part of the model, and the code has not seen it.

The answer is that **only the code layer is verified**. The model composes in three layers, in a fixed order:
the code modules, then the data-defined extensions, then the other accepted statements. Loading compares the
database's record of the *code layer* with the code actually loaded. The data layers are the database's own
and nothing in the running code can disagree with them, because the code never declared them. So a database
with data modules opens with a build of the code that knows none of them, and its data-declared fields are
written and read there as in the process that declared them; a database that never used one is written exactly
as it always was. The other direction is refused: code installed later that disagrees with an accepted data
extension (a field it declares with another type, say) is not installed, rather than silently winning or losing.

Of an element that already exists, a data module changes only what *describes* it: its label, help, meaning,
synonyms, examples, caveats and its place in a presentation (of a rule, its meaning and message). Anything else,
such as a type, a list of values, a unit, a cardinality or a sensitivity, stays as the code declared it; a type
changes through a migration (chapter 11). That is the line between adding to a model, which anyone may propose,
and changing what stored data means, which is declared and converted. It also keeps a data module from making a
withheld field visible to agents by lowering its sensitivity.

```python
def retype(tr):
    return semantic(tr).extend("erp.Opportunity", elements=[{"name": "amount", "kind": "field", "value_type": "int"}])

try:
    db.run(retype, attribution={"agent": "carla"})
except ProtoValidationError as error:
    print("refused:", str(error).split(": ", 3)[-1].split(", and")[0])
```

Output:

```text
refused: its field 'value_type' is 'decimal'
```

The same line keeps a data module from making a model *stricter* behind the stored data's back. A new field it
declares is never required, a role it declares is optional at both ends, and a rule it declares is operational:
it warns, audits and reports (chapter 10), and becomes structural only by a promotion, which audits every
stored entity first (chapter 11). And a data module reuses no name: a name a rename left or a retirement kept
is refused to it as to a code module (principle E3), and a data extension, once accepted, is never retracted,
since that would free the names it declared.

## Notes: a separate namespace

Sometimes there is no declaration to make. The agent found a region in half the titles; nobody has decided
that `region` is a field. The entity needs to carry a value now, and the model will learn what it is later,
or never.

An entity may carry values under names its type does not declare, in a **separate namespace**: written only
through `entity.note(name, value)`, read through `entity.notes()`, and stored beside the entity but never in
its record or in the catalog.

```python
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

Output:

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

```python
def typo(tr):
    semantic(tr).update(licences, amout=Decimal("1"))

try:
    db.run(typo)
except ProtoValidationError as error:
    print("refused:", str(error).split(": ", 1)[-1])
```

Output:

```text
refused: 'erp.Opportunity' has no attribute or role 'amout'
```

### Promotion as a migration

A note that proves useful should become a field, and the way it does is the way everything in chapter 11
changes: by a declared migration, of op `promote_note`. A usage report, `notes_usage`, counts the entities
that carry each note, by type and name, so that "region appears on 4,300 of 5,000 opportunities" is a fact
someone can act on. Promotion takes two steps. First the field is declared, with a data module if no code is to
change; from then on the name belongs to the model, so a note of that name is refused ("write the field") and
a plain write stores the field. Then the migration promotes the note to it: nothing is rewritten, and an entity
whose record lacks the field while it carries the note reads the note's value as the field's.

```python
print(db.run(lambda tr: semantic(tr).notes_usage("erp.Opportunity")))

carla = {"agent": "carla"}
def declare_region(tr):
    return semantic(tr).extend("erp.Opportunity", module="regions", elements=[
        {"name": "region", "kind": "field", "value_type": "str", "meaning": "The sales region"}])

declared = db.run(declare_region, attribution=carla)
db.run(lambda tr: semantic(tr).accept(declared), attribution=carla)
promotion = db.run(lambda tr: semantic(tr).declare_migration("promote_note", "erp.Opportunity.region"),
                   attribution=carla)
db.run(lambda tr: semantic(tr).accept(promotion), attribution=carla)
tr = db.new_transaction()
deal = semantic(tr).get(licences)
print(deal.region, deal.notes())
tr.abort()
space.close()
```

Output:

```text
{'erp.Opportunity': {'region': 1}}
EMEA {'region': 'EMEA'}
```

The conversion is the same pure function as any other in chapter 11: its inputs include the entity's stored
notes at the version it reads, so two readers of one version agree on what the field holds, and a reader of an
earlier version, whose catalog has no such migration, still reads `None`. A migration may state a conversion,
which reads the note under the field's name, and its result must be of the field's type, as for a change of
type. The note itself stays: notes are history too, and a backfill (chapter 11) writes the field into each
record without removing them.

Next: [13. Richer models](13-richer-models.md)
