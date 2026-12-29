# 7. History

A source of truth that only knows the present cannot settle the questions that matter most after the fact: what
did the board report of March say, and was it right *then*? The obvious answers are both copies. An archived
spreadsheet keeps the numbers and loses the means to check them; rerunning the report today reads old questions
through today's data and today's rules, and gets a different answer that is no more right. A model that is the
source of truth must also be the source of its own past.

Every commit is a version of the whole database, and old versions stay readable (chapter 6 of the
[complete tutorial](../06-time.md)). For a semantic database, a version holds more than data: it holds the
catalog and the module list of its moment. A semantic session over an old version reads that version's
entities **through that version's model**, so an [as-of read](glossary.md#as-of-read) is never old data read
through today's declarations. (Code written in Python, a method or a computed attribute given as a function, runs
as it is today: "What this does not do" says so.)

## A history with a model change in it

```python
from decimal import Decimal

from proto_db import MemoryStorage, ObjectSpace, ProtoUserError
from proto_db.semantic import semantic

space = ObjectSpace(MemoryStorage())
db = space.new_database("erp")
db.run(lambda tr: tr.install_module("erp_model"))

def load(tr):
    s = semantic(tr)
    ann = s.create("erp.User", login="ann", name="Ann Lee")
    pat = s.create("erp.Person", name="Pat Doe", company="Globex")
    deal = s.create("erp.Opportunity", number=1, title="ERP licences", amount=Decimal("12000"), owner=ann, contact=pat)
    return ann, deal

ann, deal = db.run(load)
db.run(lambda tr: semantic(tr).invoke(deal, "move_to", stage="qualified"))
db.run(lambda tr: tr.install_module("erp_labels"))                  # behaviour arrives
db.run(lambda tr: semantic(tr).invoke(deal, "move_to", stage="proposal"))
db.run(lambda tr: tr.install_module("erp_crm"))                     # and is refined
db.run(lambda tr: semantic(tr).update(deal, probability=Decimal("0.5")))

for entry in reversed(db.history()):                                # oldest first
    if entry.version < 2:                                           # the empty database, the bare install
        continue
    s = semantic(db.snapshot_at(entry))
    print(entry.version, s.get(deal).stage, s.catalog()["module_set"])
```

Output:

```text
2 lead ['base', 'erp_model']
3 qualified ['base', 'erp_model']
4 qualified ['base', 'erp_labels', 'erp_model']
5 proposal ['base', 'erp_labels', 'erp_model']
6 proposal ['base', 'erp_crm', 'erp_labels', 'erp_model']
7 proposal ['base', 'erp_crm', 'erp_labels', 'erp_model']
```

Each version records its module set (the catalog's `module_set`, sorted): `erp_labels` arrived at version 4,
`erp_crm` at version 6, and each version's entity reads as it was then.

## The model of the time

```python
def as_of(version):
    return db.snapshot_at(next(entry for entry in db.history() if entry.version == version))

for version in (5, 7):
    s = semantic(as_of(version))
    print(version, s.get(deal).stage, "|", s.get(deal).label())
tr = db.new_transaction()
print("now", semantic(tr).get(deal).label())
tr.abort()
```

Output:

```text
5 proposal | #1 ERP licences (proposal)
7 proposal | #1 ERP licences (proposal), expected 6000.0 USD
now #1 ERP licences (proposal), expected 6000.0 USD
```

At version 5 only `erp_labels` was installed, so the label is its plain form; from version 7 `erp_crm`'s
refinement applies, with that version's probability (0.5). The session over a snapshot resolves the methods with
the registry of the snapshot's version, as it resolves the fields with its catalog.

A record read from a snapshot without the semantic session resolves with the database's **current** modules,
unless the read happens inside `with snapshot:`. The block is explicit so that one as-of report never switches
the rest of the process to old behaviour:

```python
old = as_of(5)
record = old.get_mutable(deal.name)
print("today's modules: ", record.label())
with old:
    print("the modules of then:", old.get_mutable(deal.name).label())
```

Output:

```text
today's modules:  #1 ERP licences (proposal), expected 1200.0 USD
the modules of then: #1 ERP licences (proposal)
```

## The catalog of the time

`describe` over a snapshot describes that version's model. A report generator that asks the catalog which
fields exist gets the fields that existed then:

```python
db.run(lambda tr: tr.install_module("erp_forecast"))              # version 8: a new field
for version in (7, 8):
    attributes = [a["name"] for a in semantic(as_of(version)).describe("erp.Opportunity")["attributes"]]
    print(version, attributes[-3:])
print("close_date at version 7:", semantic(as_of(7)).get(deal).close_date)
```

Output:

```text
7 ['owner', 'contact', 'quotes']
8 ['contact', 'quotes', 'close_date']
close_date at version 7: None
```

`erp_forecast` (chapter 5) added `close_date` at version 8; version 7 does not describe it. One caution, shown
on the last line: a version reads an attribute its model does not declare as `None`, not as an error, so ask
`describe` before relying on an attribute in an as-of report.

## Ask the model: since when does it know a term?

An auditor finds `close_date` in a report and asks how long the model has had it. The obvious place to look is
the repository's commit log, which says when the *code* changed, not when the *database* learned the field. The
database's own history answers the right question, version by version:

```python
def declares(entry, name):
    if entry.version == 0:                                    # the empty database has no model at all
        return False
    return any(a["name"] == name for a in semantic(db.snapshot_at(entry)).describe("erp.Opportunity")["attributes"])

first = next(entry for entry in reversed(db.history()) if declares(entry, "close_date"))
print("close_date is in the model since version", first.version, "| installed:",
      semantic(db.snapshot_at(first)).catalog()["module_set"])
```

Output:

```text
close_date is in the model since version 8 | installed: ['base', 'erp_crm', 'erp_forecast', 'erp_labels', 'erp_model']
```

Every version before 8 describes an opportunity without `close_date`, so any report that read one of them could not
have meant it.

## Reading a version again later

`version()` names the version a session read, as a number and a reference (text) that `Database.snapshot_at` takes as
it is. Stored with a report, it lets anyone reread exactly what the report read. A session over a snapshot is
read-only:

```python
tr = db.new_transaction()
read = semantic(tr).version()
tr.abort()
db.run(lambda tr: semantic(tr).update(deal, probability=Decimal("0.9")))

again = semantic(db.snapshot_at(read["ref"]))
print("version", read["number"], "probability then:", again.get(deal).probability)
try:
    again.update(deal, probability=Decimal("0.1"))
except ProtoUserError:
    print("writing through a snapshot: ProtoUserError")
```

Output:

```text
version 8 probability then: 0.5
writing through a snapshot: ProtoUserError
```

## History in the data, and history of the data

Two different things answer "what was it then?":

* **As-of reads** (this chapter) answer what the database said at a moment: any entity, any version, the model
  of that moment. They need nothing in the model.
* **Version binding** (chapter 2) records, *in* the data, which version of an entity a fact referred to: a
  quote keeps the contact as it was when it was sent, and a query of today reads it. Use it when the
  reference to the past is part of the meaning of the fact.

The topic tutorials go further: [extensible models](../../source/tutorials/extensible-models.rst), section 9,
on as-of reads with the registry; [modelling data](../../source/tutorials/modelling-data.rst) on versioned
values; and [the history-links page](../../source/design-guide/history-links.rst) of the design guide on why a
long history does not slow the current queries down.
> **The copy that drifts.** The tempting way to keep a report is to export its numbers: a spreadsheet saying
> "deal 1, probability 0.5". A month later the database says 0.9, and the export is a second truth with no date on
> it; a dashboard that reads the export shows a stale number as current. Keep the version the report read with it
> instead (`version()` above), and the copy stops being a rival: it is a claim about one named version, which
> anyone can check against the database at any time.

```python
exported = {"probability": "0.5"}                                      # the export: a number, no version
kept = {"probability": "0.5", "version": read["ref"]}                  # the report with the version it read
tr = db.new_transaction()
print("now:", semantic(tr).get(deal).probability, "| the export says:", exported["probability"])
tr.abort()
then = semantic(db.snapshot_at(kept["version"]))
print("the kept report checks:", str(then.get(deal).probability) == kept["probability"])
```

Output:

```text
now: 0.9 | the export says: 0.5
the kept report checks: True
```

<!-- glossary-ok: definition -->
## A series across a change of definition

As-of reads answer each point of a trend on its own terms: the forecast of January under January's model, the
forecast of March under March's. That is exactly right for one point, and it is the trap of a series. When the way a
figure is computed changes between two points, the chart jumps with no change in the business, and nothing in either
answer says so: each one is true of its own version. The obvious defence is to compare the model's declarations by
hand before plotting, which every consumer has to remember, and none does on the day it matters.

A query can say which version its series started at. The tree takes `since`, the `ref` an earlier answer gave (or a
version number from the history), no later than the version it reads. The answer then carries one
`definition_changed` caveat for every element the query reads whose declaration differs between the catalog at
`since` and the catalog it reads: every field the catalog states about it (what it is, its expression, meaning, unit,
values, default, target and cardinality, the meanings stated for one business scope...) but its presentation (label,
help, synonyms, examples, form layout), its governance (who may read it, whether writes are checked) and its names.
"Reads" means what the answer depends on, not only the names in the tree: a sum of a computed attribute also reads
the attributes inside its expression, as rule caveats do (chapter 10), and a `via` origin reads its roles. The caveat
lists the fields that changed and the recorded changes behind them, with their author and reason (chapter 9 teaches
those records; here one person states how the forecast is computed and later changes it). Pass the first point's
version to every point, and the point after the change says why it is not comparable with the ones before it.

The sales team keeps its forecast as a [defined concept](glossary.md#defined_concept): the open deals of each user.
In March the sales director decides that a won deal stays in the forecast, so that it does not drop on the day a deal
closes, and Carla changes the forecast's formula:

```python
from proto_db.semantic.statements import in_force

FORECAST = {"from": ["extent", "erp.User"], "aggregate": ["sum", ["attr", "forecast"]]}
OPEN = ["in", ["attr", "stage"], ["const", ["lead", "qualified", "proposal"]]]

def define_forecast(tr):
    s = semantic(tr)
    s.accept(s.propose("defined_concept", "erp.User.forecast", ["sum", "opportunities", ["attr", "amount"], OPEN]),
             reason="the sales team's forecast: the open deals")

def close_a_deal(tr):
    s = semantic(tr)
    lin = s.create("erp.Person", name="Lin Wu", company="Initech")
    s.create("erp.Opportunity", number=2, title="Support", amount=Decimal("8000"), stage="won", owner=ann, contact=lin)

def won_stays_in(tr):
    s = semantic(tr)
    [current] = in_force(s.statements(subject="erp.User.forecast", kind="defined_concept"))
    s.replace(current["id"], ["sum", "opportunities", ["attr", "amount"], ["!=", ["attr", "stage"], ["const", "lost"]]],
              reason="the sales director: a won deal stays in the forecast, so it does not drop when a deal closes")

def new_lead(tr):
    s = semantic(tr)
    s.create("erp.Opportunity", number=3, title="Training", amount=Decimal("2000"), owner=ann,
             contact=s.get(deal).contact)

months = {}
for month, change in (("January", define_forecast), ("February", close_a_deal), ("March", won_stays_in),
                      ("April", new_lead)):
    db.run(change, attribution={"agent": "carla"})
    months[month] = db.history()[0].version                    # the version of the month's report

first = months["January"]
for month, number in months.items():
    answer = semantic(as_of(number)).query({**FORECAST, "since": first})
    changed = [c for c in answer.get("caveats", ()) if c["kind"] == "definition_changed"]
    print(f"{month:9} {answer['rows'][0]['sum']:>6}", *(f"| {c['element']} changed: {c['changed']}" for c in changed))
```

Output:

```text
January    12000
February   12000
March      20000 | erp.User.forecast changed: ['expression']
April      22000 | erp.User.forecast changed: ['expression']
```

March jumps by 8000 while the business did nothing: the deal won in February was already in the company's books. The
caveat is on the point, so the chart can say so. Its `statements` say who changed the formula, at which version and
why:

```python
march = semantic(as_of(months["March"])).query({**FORECAST, "since": first})
[caveat] = [c for c in march["caveats"] if c["kind"] == "definition_changed"]
print("since version", caveat["since"]["number"], "read at version", caveat["version"]["number"],
      "| paths", caveat["paths"])
for statement in caveat["statements"]:
    print(f"  v{statement['version']['number']} {statement['status']} by {statement['attribution']['agent']}:",
          statement["reason"])
```

Output:

```text
since version 10 read at version 12 | paths ['/aggregate/1']
  v12 replaced by carla: the sales director: a won deal stays in the forecast, so it does not drop when a deal closes
```

The caveat comes from the model, not from the numbers: a formula that changed and left a point unchanged is still
flagged, and a jump with no change of formula (a large deal) carries none. A declaration changed by installing a
module is caught the same way (a new expression, meaning, unit or default; for a computed attribute written in
Python, whose code the catalog does not hold, the change of the modules that contributed it), with an empty
`statements` list, because no recorded change explains it. The meaning of a single value (`value_meaning`, chapter 9)
is not part of the element's declaration, and is not compared. The agent interface takes the same key and gives the
same caveat, screened like a rule caveat (chapter 15), and `since` must be a version in the history of the version
read: a later one, or one of another database, is refused with `ProtoValidationError`. To restate the whole series
under one formula instead, query every point at the current version.

## What this does not do

<!-- glossary-ok: credential -->
- **A version says when the database learned a fact, not when it happened.** A history entry's `committed_at`
  is the time of the commit, in UTC. A deal recorded a week late is a week late in the history; a fact that holds in
  the world from a date of its own is declared on the type, and chapter 13a shows how. There is no read by date
  either: "the database at the end of March" is the newest entry of `history()` whose `committed_at` is at or before
  that moment (chapter 6 of the complete tutorial).
- **The modules of then run today's code.** A version records its module names and its catalog, not the code. An
  as-of read resolves with the modules that were installed then, as imported by this process: if the code of
  `erp_crm` changes later, version 7's label is computed by the new code. The database does not version a
  module's code: a report that must reproduce an old behaviour needs the code of its time. Keep a formula a
  report must reproduce in the expression language, which the catalog stores, and record the code's release with
  the report.
- **A version fixes the data, not the date a relation follows.** A role that follows the record in force at a
  date (chapter 13a) reads, when no date is given, at the current date of the process's clock (UTC). Reread on
  another day, the same version can answer differently. A report that must be reread gives its date.
- **The past is not corrected.** A session over a snapshot is read-only. A wrong value at version 5 stays at
  version 5; the correction is a new commit, and both remain readable.
- **When the model learned a term is found by reading every version.** An installation is not a recorded change
  of meaning with an author and a reason (that record is chapter 9's), so "since when" in this chapter opens the
  catalog of each version in turn, and its cost grows with the history.
- **A version's `ref` is a name, not a credential or a signature.** Any process of the space that holds one opens
  that version, and the reference carries no proof of who stored it with a report. `Database.snapshot_at` checks
  that it names a version of this database, as a guard against mistakes: never hand one to a party that must not
  read every version of the database. Give such a party the report's rows and its version number instead.
- **History is kept whole, and it grows.** Every version stays, and nothing prunes or erases one, so the space grows
  with every commit (by what changed; chapter 2 of the complete tutorial measures it). Backups and their restore
  are chapter 7 of the complete tutorial.

## Exercises

**1.** At which version did each module arrive? Answer from the history, not from the chapter's code.

<details>
<summary>Solution</summary>

Each version records its module set, so a module arrived at the first version whose set contains it:

```python
seen = set()
for entry in reversed(db.history()):
    modules = set(semantic(db.snapshot_at(entry)).catalog()["module_set"]) if entry.version else set()
    for name in sorted(modules - seen):
        print(f"{name:12} version {entry.version}")
    seen |= modules
```

Output:

```text
base         version 1
erp_model    version 1
erp_labels   version 4
erp_crm      version 6
erp_forecast version 8
```

</details>

**2.** List the stage of deal 1 at each version where it changed.

<details>
<summary>Solution</summary>

An as-of read per version, keeping the versions where the value differs from the one before:

```python
previous = None
for entry in reversed(db.history()):
    if entry.version < 2:                           # before the deal existed
        continue
    stage = semantic(db.snapshot_at(entry)).get(deal).stage
    if stage != previous:
        print(entry.version, stage)
        previous = stage
```

Output:

```text
2 lead
3 qualified
5 proposal
```

</details>

**3.** An edge case: write an as-of read that refuses an attribute the model of that version does not declare,
instead of returning `None`.

<details>
<summary>Solution</summary>

A version reads an undeclared attribute as `None`, so the safe as-of read is the checked read of chapter 1a ([a
checked read](01a-your-first-model.md#a-checked-read-a-name-the-model-does-not-declare)), given a session over that
version: its `describe` is the model of that version. The helper is repeated word for word so that this chapter runs
on its own:

```python
from proto_db import ProtoValidationError

def read(session, version, name):
    """The value of name on version, or a refusal when the model declares no such attribute."""
    type_name = type(version.record).__type_name__
    if name not in {attribute["name"] for attribute in session.describe(type_name)["attributes"]}:
        raise ProtoValidationError(f"{type_name} declares no attribute {name!r}")
    return version[name]

def as_of_value(version, entity, name):
    s = semantic(as_of(version))
    try:
        return read(s, s.get(entity), name)
    except ProtoValidationError:
        return f"not in the model at version {version}"

print(as_of_value(7, deal, "close_date"), "|", as_of_value(8, deal, "close_date"), "|", as_of_value(7, deal, "stage"))
```

Output:

```text
not in the model at version 7 | None | proposal
```

At version 8 the field exists and this deal has no value for it (`None`, absent); at version 7 the question has no
meaning, and the function says so rather than answering `None`.

</details>

**4.** A second dashboard starts its forecast series in February. Which of its points carry the caveat? Give
`since` as a version number this time, read what the forecast counted at February with `describe` over that
version, and check that a series cannot start after the point it reads.

<details>
<summary>Solution</summary>

`since` takes a version number as well as a `ref`; the point at `since` itself carries no caveat, and a `since` later
than the version read is refused:

```python
start = months["February"]
for month in ("February", "March", "April"):
    answer = semantic(as_of(months[month])).query({**FORECAST, "since": start})
    print(month, [c["element"] for c in answer.get("caveats", ()) if c["kind"] == "definition_changed"])
forecast = next(a for a in semantic(as_of(start)).describe("erp.User")["attributes"] if a["name"] == "forecast")
print("at February the forecast counted a deal when:", forecast["expression"]["ast"][3])
try:
    semantic(as_of(months["February"])).query({**FORECAST, "since": months["April"]})
except ProtoValidationError as error:
    print("refused:", str(error).split(":")[0])
space.close()
```

Output:

```text
February []
March ['erp.User.forecast']
April ['erp.User.forecast']
at February the forecast counted a deal when: ['in', ['attr', 'stage'], ['const', ['lead', 'qualified', 'proposal']]]
refused: A query's 'since' names version 13, later than the version the query reads (11)
```

</details>

Next: [8. One question, one tree](08-one-question-one-tree.md)
