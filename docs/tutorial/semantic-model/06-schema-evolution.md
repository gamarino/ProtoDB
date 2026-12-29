# 6. Schema evolution

A database outlives its first model. New fields, new aggregates and new rules arrive as new modules, installed into a
database that already holds entities. The moment is dangerous for a source of truth, because the model is about to
say something new about data that was written before anyone said it. If the new model claims "every opportunity has a
region" over a database where none does, the model lies, and everything that relies on it (the planner, `describe`,
an agent, a report) is wrong about the data with full confidence.

So the rule of this chapter is that the model never claims more than the data supports. Nothing is rewritten at
installation: the catalog changes in one commit, and the existing entities meet the new declarations as they are read
and written. A declaration that would make the model *stricter* than the stored data (a required field, a `one` end,
a bound) is checked by an **[audit](glossary.md#audit)** of the stored entities first, and refused while any would
violate it. This chapter shows what that means for each kind of addition, and how to bring the data up to the model
when the model needs it.

The change is `examples/tutorial/erp_regions.py`:

```text
regions = module("erp_regions", depends=("erp_model",))

class OpportunityRegion(Extension):
    __extends__ = "erp.Opportunity"
    region = Field(str, label="Region")

class UserWon(Extension):
    __extends__ = "erp.User"
    won = Aggregate(over="opportunities", where="stage == 'won'", sum="amount", maintained=True)
```

## A database that already holds data

Three opportunities are stored, then the change is installed. The first attempt is the natural first draft,
`examples/tutorial/erp_regions_required.py`, which declares the region **required**; it is refused, for the reason
the section on required fields explains. The second, `erp_regions`, declares it optional and installs:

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
    deals = [s.create("erp.Opportunity", number=n, title=f"deal {n}", amount=Decimal(amount), stage=stage,
                      owner=ann, contact=pat)
             for n, amount, stage in ((1, "12000", "proposal"), (2, "3000", "won"), (3, "5000", "won"))]
    return ann, pat, deals

ann, pat, deals = db.run(load)
try:
    db.run(lambda tr: tr.install_module("erp_regions_required"))
except ProtoValidationError as error:
    print("refused:", str(error).split(" (first: ")[0])
db.run(lambda tr: tr.install_module("erp_regions"))

tr = db.new_transaction()
s = semantic(tr)
print(tr.installed_modules())
print("ann won:", s.get(ann).won, "| stored:", s.get(ann).record.has_defined_attr("won"))
print("regions:", [s.get(deal).region for deal in deals])
tr.abort()
```

Output:

```text
refused: The install adds to the stored type 'erp.Opportunity' the required field 'region', which 3 stored entities do not satisfy
('base', 'erp_model', 'erp_regions')
ann won: 8000 | stored: False
regions: [None, None, None]
```

## A new maintained aggregate

The existing user has no stored `won`. Until its first write stores it, reading it computes it from the
relation, so the value is right from the first read; the first change that moves it stores it, and from then
on it is maintained like any other:

```python
db.run(lambda tr: semantic(tr).update(deals[2], amount=Decimal("5500")))
tr = db.new_transaction()
s = semantic(tr)
print("ann won:", s.get(ann).won, "| stored:", s.get(ann).record.has_defined_attr("won"))
tr.abort()
```

Output:

```text
ann won: 8500 | stored: True
```

## A new required field

Every opportunity should have a region, so the natural first draft declares it required: `erp_regions_required` is
`erp_regions` with `region = Field(str, required=True)`. But the three opportunities were stored before the field
existed, and none has a region. A model that says "every opportunity has a region" over a database where none does
would be a model that lies, and every reader that relies on it (the planner, `describe`, an agent, a report) would be
wrong about the data.

So an install that adds a requirement to a type with stored entities (a required field, a `one` or `1..*` end, a
bound) **audits** those entities before anything is written: it reads them from the version the transaction started
from, outside every lock, and is refused while any of them would violate the new requirement. A concurrent write to
them makes the install's commit fail, so the audit is never out of date when the catalog changes. A type with no
stored entities is not affected, and nothing is rewritten. That is the refusal the first block printed, and that is
why `erp_regions` declares the region **optional**. The path to a required field is the one the refusal names, in
three steps: declare it optional, give the stored entities their values, then make it required with a promotion,
which audits them first.

## Ask the model: how far is the data from the model?

Before anyone decides to make the region required, the question is how many opportunities have one, and who wrote
them. The obvious way is a script that loops over the deals and counts; the model already answers it, from the
data and the attribution of the commits, with `coverage`:

```python
def regions(label):
    tr = db.new_transaction()
    region = semantic(tr).coverage("erp.Opportunity")["attributes"]["region"]
    print(f"{label:16} {region['with_value']} of 3 have a region, from {region['sources']}")
    tr.abort()

regions("before the fill:")
```

Output:

```text
before the fill: 0 of 3 have a region, from {}
```

The model knows the field and the data does not have it yet: exactly the gap the refused install pointed at. The
next section closes it, and the same question is asked again afterwards.

## Migrating the data

A migration is ordinary code: a transaction that reads the entities and writes the new field. Run it through
`Database.run`: a concurrent change of the same entities makes the commit fail, as it would any commit, and `run`
redoes the backfill on the new version instead of failing:

```python
def backfill(tr):
    s = semantic(tr)
    changed = 0
    for opportunity in s.get(ann).opportunities:
        if opportunity.region is None:
            # .entity: the handle of the version's cell
            s.update(opportunity.entity, region="south" if opportunity.number % 2 else "north")
            changed += 1
    return changed

print("backfilled:", db.run(backfill, attribution={"agent": "carla", "activity": "backfill-regions"}))
tr = db.new_transaction()
s = semantic(tr)
print([(s.get(deal).number, s.get(deal).region) for deal in deals])
tr.abort()
regions("after the fill:")
```

Output:

```text
backfilled: 3
[(1, 'south'), (2, 'north'), (3, 'south')]
after the fill:  3 of 3 have a region, from {'carla': 3}
```

Coverage now finds a region on every opportunity, and names where the values came from: the backfill's commit,
which declared its agent. A backfill run without an attribution would show `None` there, an unknown source;
declaring one is the habit that keeps "who wrote this?" answerable.

A large migration is better split into batches, each its own `Database.run`: one transaction that writes every entity
collides with every concurrent writer of any of them (the [concurrency chapter](../05-concurrency.md) of the complete
tutorial).

## Making the field required

Once every opportunity has a region, `promote` makes the field required. It runs the same audit as the install
(every stored opportunity holds a region), records it as a `tighten` migration (chapter 11), and from then on the
requirement is structural: a new opportunity without a region is refused, on every write through the semantic
session (chapter 4 names the raw write it does not see).

```python
db.run(lambda tr: semantic(tr).promote("erp.Opportunity.region", reason="Every deal has a region"),
       attribution={"agent": "carla"})

def create_without(tr):
    semantic(tr).create("erp.Opportunity", number=4, title="deal 4", amount=Decimal(1), owner=ann, contact=pat)

try:
    db.run(create_without)
except ProtoValidationError as error:
    print("a new one without a region:", str(error).split(": ", 1)[1])
```

Output:

```text
a new one without a region: 'erp.Opportunity' has the required fields ['region'] with no value; required fields are given at creation
```

The [format spec](../../source/format-spec.rst) states the rules ("Constraints"). The audit reads the entities of
one type family when a requirement is added to it, once; it writes nothing, and it costs nothing for a type that
has no entities yet. Had the promotion found an opportunity without a region, it would have been refused naming
the number of violators, and the model would have stayed as it was.

## After the promotion: the module file and a restart

`erp_regions.py` still says `region = Field(str, ...)`, optional, and the database now holds the region required. The
two do not disagree: the file declares the **shape** of the model (that an opportunity has a region, of type `str`),
and how strongly the model holds it (required or optional, a rule's level, a bound, an enforced list) is **stored
state** of the model, which promotions change, each after an audit, and the database keeps. Restarting with the file
unchanged keeps the promoted level. The chapter's database lives in memory, so this block repeats the story on files
in a temporary directory, closes the space, and opens the same files again with the same code, as a restarted process
does:

```python
import tempfile

from proto_db import FileStorage

files_home = tempfile.TemporaryDirectory()
folder = files_home.name
with ObjectSpace(FileStorage(folder, create=True)) as before:
    files = before.new_database("erp")
    files.run(lambda tr: tr.install_module("erp_model"))
    files.run(lambda tr: tr.install_module("erp_regions"))

    def one_deal(tr):
        s = semantic(tr)
        lee = s.create("erp.User", login="lee", name="Lee Park")
        sam = s.create("erp.Person", name="Sam Roe")
        s.create("erp.Opportunity", number=1, title="deal 1", amount=Decimal(1), region="north", owner=lee,
                 contact=sam)
    files.run(one_deal)
    files.run(lambda tr: semantic(tr).promote("erp.Opportunity.region", reason="Every deal has a region"),
              attribution={"agent": "carla"})

with ObjectSpace(FileStorage(folder)) as after:            # the restart: same files, same erp_regions.py
    files = after.open_database("erp")
    tr = files.new_transaction()
    [region] = [a for a in semantic(tr).describe("erp.Opportunity")["attributes"] if a["name"] == "region"]
    print("after the restart, region required:", region["required"])
    tr.abort()
files_home.cleanup()
```

Output:

```text
after the restart, region required: True
```

In one sentence: **the file says what the model has; the database says how strongly it holds it**, and for the
second, the stored catalog is the source of truth from the promotion on. What you do with the `.py` file after a
promotion:

* **Nothing is required.** Leave `erp_regions.py` as it is. The stored catalog is the source of truth for how
  strongly the model holds its data; `describe`, every semantic write, the agent interface and every process read the
  promoted level from it, whatever the file says.
* **You may restate it.** Editing the file to `region = Field(str, required=True, ...)`, so that a reader of the code
  sees the level too, loads the same model. The stored catalog is never rewritten from the file.
* **A file never changes the level.** The rule is one sentence, the same in chapters 6, 11 and 13: *a module file
  states each level exactly as its install stored it, or exactly as the model holds it now; any other level is
  refused when a process opens the database, and the refusal names the path that gives that level in the database:
  `promote` for a stricter one, a `relax` migration for a looser one (between two operational levels of a rule, a
  recorded `rule_level` change, chapter 10).* "Any other" includes a level between the two: a rule installed `warned`
  and promoted to structural may be stated `warned` or structural, and a file that states it `audited` is refused.
  Each path is a decision in the database, accepted by a person with a reason, and nothing stricter takes effect over
  stored data without an audit. Chapter 11 runs the three cases, a restart each, on a promoted rule ("[What the
  module file may say after a promotion](11-migrations.md#what-the-module-file-may-say-after-a-promotion)").

## What a module cannot change

* **Structure.** A later module may add elements, change labels, meanings and defaults, and add rules. It may not
  change an element's kind, value type, a relation's target or cardinality, or a role's binding: that is refused at
  installation ("a structural field is refused without a declared migration", chapter 5). Such a change is either a
  migration declared in the database (chapter 11: a rename or a change of type, converted on read) or a new element
  (a new field, a new relation) filled by ordinary writes, as this chapter did.
* **The code in other processes.** The database stores module names, not code. A process whose code declares a listed
  module differently from the stored catalog is refused with `ProtoValidationError`, naming the module and the
  element (section 8 of [extensible models](../../source/tutorials/extensible-models.rst) shows the refusal); the one
  difference allowed is a level restated as a promotion stored it ("After the promotion", above). A process that
  started before an installation keeps the registry it built: its semantic reads and writes are refused with
  `ProtoValidationError`, which names `ObjectSpace.reload_registry(database)`, until it calls it; chapter 8 of the
  complete tutorial shows it. So a change rolls out as a new module: deploy its code everywhere first (a module the
  database does not list is harmless), install it from one process, then reload or restart the others. Changing an
  installed module's declarations in place is refused (chapter 5).
* **The past.** Old versions keep the catalog they were committed with (chapter 7).

> **The copy that drifts.** The tempting way to say "every opportunity has a region" is where it is convenient: in
> the import's validator, in the onboarding wiki, in the agent's prompt ("every deal has a region; group by it").
> Each copy states a rule the stored data does not meet, and nothing checks it: the agent groups by region and
> silently drops three deals. The model refused to state it until it was true (the first block of this chapter),
> and once it was promoted, it holds on every write through the semantic session. A rule that lives in the model
> cannot be ahead of the data, because the database audits it before it takes effect.

## Exercises

**1.** Who made the region required, when and why? Answer from the model, not from the chapter's code.

<details>
<summary>Solution</summary>

A promotion is recorded the way every change of meaning is: as a record of the model that says what changed, with a
reason, written by an attributed commit. Chapter 9 teaches these records, and chapter 11 the `migration` kind a
promotion belongs to; to read this one you need only four of its fields: `value["op"]` is `"tighten"` for a
promotion, `reason` is why, `transaction` is the version its commit wrote, and `attribution` is who that commit
declared it was:

```python
tr = db.new_transaction()
s = semantic(tr)
[tighten] = [st for st in s.statements(kind="migration", status="accepted") if st["value"]["op"] == "tighten"]
print(tighten["subject"], "| by", tighten["attribution"]["agent"], "at version", tighten["transaction"], "|", tighten["reason"])
tr.abort()
```

Output:

```text
erp.Opportunity.region | by carla at version 6 | Every deal has a region
```

</details>

**2.** Create deal 4 in the "north" region, win it, and predict Ann's `won` before reading it.

<details>
<summary>Solution</summary>

`won` sums the amounts of Ann's won deals: 3000 and 5500 so far, plus the new 4000 once it is won.

```python
def deal_4(tr):
    s = semantic(tr)
    return s.create("erp.Opportunity", number=4, title="deal 4", amount=Decimal("4000"), region="north",
                    owner=ann, contact=pat)

fourth = db.run(deal_4)
db.run(lambda tr: semantic(tr).update(fourth, stage="won"))
tr = db.new_transaction()
print("ann won:", semantic(tr).get(ann).won)
tr.abort()
```

Output:

```text
ann won: 12500
```

</details>

**3.** An edge case: a contact is stored without a company. Can `company` be made required now?

<details>
<summary>Solution</summary>

A promotion audits every stored person first, and is refused while one lacks the value; the model stays as it
was, and the refusal says how many entities stand in the way:

```python
db.run(lambda tr: semantic(tr).create("erp.Person", name="Lou Kim"))
try:
    db.run(lambda tr: semantic(tr).promote("erp.Person.company", reason="Every contact has a company"),
           attribution={"agent": "carla"})
except ProtoValidationError as error:
    print("refused:", str(error).split(": ", 1)[-1].split(";")[0])
space.close()
```

Output:

```text
refused: at version 9, 1 violator(s) and 0 exception(s) in force
```

The path is the one of this chapter: fill the company in (or decide the field stays optional), then promote.

</details>

Next: [7. History](07-history.md)
