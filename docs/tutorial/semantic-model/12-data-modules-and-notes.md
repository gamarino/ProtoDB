# 12. Data modules and notes

A model is changed by the people who know the domain, and they do not always have a code release at hand. A sales
team learns that every opportunity needs a "competitor" this quarter; an agent reading the data notices that half
the titles carry a region nobody declared. If the model can only change by a code release, those facts go where
they can be written today: a spreadsheet beside the database, a free-form dictionary on the entity, a column the
model does not know. Each is a copy outside the source of truth, invisible to queries, rules and agents.

This chapter gives such facts two homes inside the database, and draws the line between them. A
**[data module](glossary.md#data-module)** is a *declaration* without code: fields, roles, computed attributes and
operational rules, written as a statement (chapter 9) and composed into the model as its own
[layer](glossary.md#layer) once a person accepts it. A **[note](glossary.md#note)** is a *value* without a
declaration: something an entity carries under a name its type does not declare, kept apart from its fields until
the model decides what it is. Both keep the model the place where the truth is, and neither lets a typo become a
field.

The design is the [evolving semantic model](../../superpowers/specs/2026-11-30-semantic-model-evolution-design.md),
section 10. The data is one deal:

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

The elements are dictionaries in the shape `describe` shows them, so a data module can be written by reading
`describe` and copying a shape. Three kinds matter here:

| Element | Keys | Example |
|---|---|---|
| field | `name`, `kind: "field"`, `value_type`, optional `meaning`, `unit` | the `competitor` above |
| computed attribute | `name`, `kind: "computed"`, `value_type`, `expression` (text in the language of chapter 3) | the `large` above |
| operational rule | `name`, `scope: "entity"`, `enforced: False`, `level` (`described`, `warned` or `audited`, chapter 10), `meaning`, `expression: {"ast": tree}`, a condition every entity should satisfy | exercise 1 below |

A rule's expression is a tree of the [query reference](02a-query-reference.md#expressions-where). One operator
matters for rules over new fields: **`is_missing`** is true when the entity holds no value under the name, which
is how a rule says "names its competitor" (`["not", ["is_missing", ["attr", "competitor"]]]`). A comparison with a
missing value is false, `==` and `!=` alike, and so `not` of it is true ([query
reference](02a-query-reference.md#missing-values)): a rule `competitor != "Acme"` would be *broken* by every deal
that names no competitor, and its `not` would hold for them. A rule over an optional field therefore says what it
means for an absent value explicitly, with `is_missing`.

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

## A new type as data

The facts a business learns most often are not a field of a type it tracks but a thing it never tracked: a site
visit, a warranty claim, a supplier's certificate. A data module may also declare a **[data type](glossary.md#data-type)**:
a `data_type` statement, proposed with `declare_type`, that declares a new entity type with its supertypes, fields,
computed attributes, roles and rules. Once a person accepts it, the type composes in the data layer like a type a
module declares, and its records are created, read, queried, noted and reclassified through the session like any
other.

```python
from datetime import date

def propose_visits(tr):
    return semantic(tr).declare_type("erp.SiteVisit", module="field_ops", entity={"meaning": "A visit to a client's site"},
                                     elements=[
        {"name": "day", "kind": "field", "value_type": "date", "required": True},
        {"name": "minutes", "kind": "field", "value_type": "int"},
        {"name": "opportunity", "target": "erp.Opportunity", "cardinality": "0..1", "inverse": "visits",
         "inverse_cardinality": "many"},
        {"name": "positive_minutes", "scope": "entity",
         "expression": {"ast": [">", ["attr", "minutes"], ["const", 0]]}}])

proposal = db.run(propose_visits, attribution={"agent": "claude", "on_behalf_of": "carla"})
db.run(lambda tr: semantic(tr).accept(proposal), attribution={"agent": "carla"})
db.run(lambda tr: semantic(tr).create("erp.SiteVisit", day=date(2026, 9, 14), minutes=90, opportunity=licences))

tr = db.new_transaction()
s = semantic(tr)
print(s.query({"from": ["via", ["cell", licences.name], "visits"], "select": ["day", "minutes"]})["rows"])
print(s.describe("erp.SiteVisit")["provenance"][0])
tr.abort()
```

Output:

```text
[{'day': datetime.date(2026, 9, 14), 'minutes': 90}]
data:field_ops
```

No class was written for `erp.SiteVisit`: the record class is built from the catalog, as a subclass of its
supertypes' classes, so a process that opens the database with no code for the type reads its records. Because
the type is new, it has no stored records to break, and so its *own* fields may be required and its *own* rules
enforced, which a data extension of an existing type may not do (above). What it adds to an existing type stays
under the rules of a data extension: the inverse end `visits` it gives `erp.Opportunity` is optional there.

```python
def too_short(tr):
    semantic(tr).create("erp.SiteVisit", day=date(2026, 9, 15), minutes=0)

try:
    db.run(too_short)
except ProtoValidationError as error:
    print("refused:", type(error).__name__)
```

Output:

```text
refused: ProtoConstraintError
```

The other guarantees of the catalog hold for a data type as for a code type. Its name is perennial: it is never
retracted, a later data extension adds to it, and a migration retires it. Code installed later that declares a
type of the same name is accepted only when it states the same type; otherwise the install is refused, since the
stored catalog is the authority on what its records are. And a data type carries no behaviour: an intent, a
maintained aggregate or a default is refused to it, as to any data module.

## Notes: a separate namespace

Sometimes there is no declaration to make. The agent found a region in half the titles; nobody has decided
that `region` is a field. The entity needs to carry a value now, and the model will learn what it is later,
or never. (As in chapter 9, "the agent" in this chapter's samples is a Python program writing in the assistant's
name with a transaction of its own: a note is a data write, and it is not a tool of the agent server of chapter 15,
which only reads and proposes. An assistant behind that server that finds such a region proposes a field, or tells
a person.)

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

## Ask the model: where does this field come from, and what is not declared yet?

An analyst finds `competitor` and `region` in a query result and has never seen either in the code. Before using
them, the analyst asks where they come from. The obvious answer is to search the repositories, which finds nothing,
because neither was declared by code. The model answers from its provenance and the history of the statements that
declared them, and says which values are still only notes:

```python
tr = db.new_transaction()
s = semantic(tr)
for name in ("competitor", "large", "region"):
    element = next(a for a in s.describe("erp.Opportunity")["attributes"] if a["name"] == name)
    module, statement = element["provenance"][0], element["provenance"][1]
    accepted = next(st for st in s.statements(kind="data_extension") if st["id"] == statement)
    print(f"{name:10} {element['kind']:8} from {module:15} accepted by {accepted['attribution']['agent']}")
print("still notes:", s.notes_usage("erp.Opportunity"))
tr.abort()
```

Output:

```text
competitor field    from data:sales_q3   accepted by carla
large      computed from data:sales_q3   accepted by carla
region     field    from data:regions    accepted by carla
still notes: {'erp.Opportunity': {'region': 1}}
```

All three were declared without code, each by an accepted statement whose author the history names; the note
`region` is still carried, and still counted, beside the field it was promoted to.

> **The copy that drifts.** The tempting home for a value the model does not know is beside the database: a
> spreadsheet of deal numbers and regions, or a free dictionary in the entity's `ext`. Neither is seen by a query,
> a rule, an aggregate or an agent, and nothing keeps it in step with the deals. Here a region is corrected in the
> model; the spreadsheet still says what it said, and only the model's answer can be grouped, checked and dated:

```python
SPREADSHEET = {1: "EMEA"}                         # deal number -> region, kept by hand

db.run(lambda tr: semantic(tr).update(licences, region="APAC"), attribution={"agent": "ann"})
tr = db.new_transaction()
s = semantic(tr)
print("spreadsheet:", SPREADSHEET[s.get(licences).number])
answer = s.query({"from": ["extent", "erp.Opportunity"],
                  "aggregate": ["sum", ["attr", "amount"]], "group_by": [["attr", "region"]]})
print("the model:  ", answer["rows"], "at version", answer["version"]["number"])
tr.abort()
```

Output:

```text
spreadsheet: EMEA
the model:   [{'group': ['APAC'], 'sum': Decimal('12000')}] at version 14
```

## What this does not do

- **A note is invisible to the model's readers.** No query tree, rule, aggregate or `describe` reads it, and the agent
  server of chapter 15 does not show it (decision D82 in [the decision log](../../decisions.md)). It is used only
  after it is promoted to a field. So a note is the wrong home for the reason of a data correction that readers
  need: attribution has no reason field, and a statement carries a reason for a change of meaning, not of data.
  Record that reason in the commit's `activity`, or in a field the model declares for it.
- **A note has no declaration.** It has no meaning, unit, type or sensitivity, and any value is accepted except a link
  to an entity (a link is a role, which the model declares). A misspelt name is stored as readily as a correct one;
  only `notes_usage` shows it, as exercise 3 did.
- **A promotion keeps the note's name.** `promote_note` fills the field of the same name; a better name is a rename
  afterwards (chapter 11). It is refused for a field with a default (a record without the field would read the
  default, not the note), a list of values (enforced or not), or a field a relationship's `index_by` names (a value
  converted on read is filed under no key).
- **A data module or a data type cannot be taken back.** An accepted one is never retracted; an element it declared
  is hidden by a `retire` migration, and its name stays taken.
- **Behaviour still needs a release.** An intent, a maintained aggregate or a field's `default` is resolved by code
  (the intent runs, the aggregate is moved at every write, the default is filled in by the type's class when a
  record lacks the field), so a data module or a data type never declares one, even a constant default.

## Exercises

**1.** The sales team wants a reminder, not a refusal: "a large deal names its competitor". Declare it without code
and show what a commit that breaks it reports.

<details>
<summary>Solution</summary>

A data module may declare an operational rule, as an expression; it warns and never refuses (a data module never
makes the model stricter):

```python
RULE = {"name": "large_names_competitor", "scope": "entity", "enforced": False, "level": "warned",
        "meaning": "A large deal names its competitor",
        "expression": {"ast": ["or", ["not", ["attr", "large"]], ["not", ["is_missing", ["attr", "competitor"]]]]}}
reminder = db.run(lambda tr: semantic(tr).extend("erp.Opportunity", module="sales_q3_rules", elements=[RULE]),
                  attribution={"agent": "ann"})
db.run(lambda tr: semantic(tr).accept(reminder), attribution={"agent": "carla"})

def big_deal(tr):
    s = semantic(tr)
    owner = s.get(licences).owner
    s.create("erp.Opportunity", number=2, title="Data centre", amount=Decimal("40000"), owner=owner.entity,
             contact=s.get(licences).contact.entity)

db.run(big_deal, attribution={"agent": "ann"})
tr = db.new_transaction()
s = semantic(tr)
print([line for line in s.verbalization("erp.Opportunity") if "large_names_competitor" in line])
print([(report["rule"], len(report["violators"])) for report in s.commit_report()])
tr.abort()
```

Output:

```text
['Rule large_names_competitor (warned): A large deal names its competitor.']
[('erp.Opportunity.large_names_competitor', 1)]
```

</details>

**2.** Can a data module make the new field `competitor` required? Try it, and explain the answer.

<details>
<summary>Solution</summary>

```python
def required(tr):
    return semantic(tr).extend("erp.Opportunity", elements=[
        {"name": "competitor", "kind": "field", "value_type": "str", "required": True}])

try:
    db.run(required, attribution={"agent": "carla"})
except ProtoValidationError as error:
    print("refused:", str(error).split(": ", 3)[-1])
```

Output:

```text
refused: its field 'required' is False, and the extension states True
```

The field already exists (the first data module declared it), and of an existing element a data module changes
only what describes it: `required` is structure, so the extension must state what the model already says, `False`.
Behind the rule is the line of this chapter: "required" is a requirement over every stored deal (and the deal
created above has no competitor), so a data module never states it, not even for a new field. Making a field
required is a promotion, which audits the stored deals first (chapters 6 and 11).

</details>

**3.** An agent writes `note("regoin", "LATAM")` on the new deal. What happens, and how would anyone notice? (To
find the deal, a query with `members=True` returns the versions it found, not only their values: [query
reference](02a-query-reference.md#the-members-themselves-memberstrue).)

<details>
<summary>Solution</summary>

A note is allowed under any name the type does not declare, so the misspelt note is stored: notes are the door for
values the model does not know yet. It is not a field, so no query, rule or program reads it by accident, and the
usage report shows it at once, beside the correct names:

```python
def misspelt(tr):
    s = semantic(tr)
    deal = s.query({"from": ["extent", "erp.Opportunity"],
                    "where": ["==", ["attr", "number"], ["const", 2]]}, members=True)["members"][0]
    s.get(deal.entity).note("regoin", "LATAM")

db.run(misspelt, attribution={"agent": "claude", "on_behalf_of": "ann"})
print(db.run(lambda tr: semantic(tr).notes_usage("erp.Opportunity")))
space.close()
```

Output:

```text
{'erp.Opportunity': {'region': 1, 'regoin': 1}}
```

</details>

Next: [13. Richer models](13-richer-models.md)
