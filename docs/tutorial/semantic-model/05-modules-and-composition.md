# 5. Modules and composition

A model is rarely one module. A sales module declares opportunities; a forecasting module, written later and
perhaps by another team, adds a close date to them; a customer-care module adds a kind of contact. The obvious way
for the second team to get what it needs is to copy the first team's model and edit the copy, or to keep its own
list of "our fields" beside it. Both produce two models of one business, and the source of truth splits in two
the day they are made: which one says what an opportunity *is*?

The semantic model keeps one model and lets many modules contribute to it. None of them edits the others. Each is
a registry module that **depends** on the ones it builds on, and what the database describes is the
**[composition](glossary.md#composition)** of the modules installed in it, with each element's
**[provenance](glossary.md#provenance)**: which modules declared it. There is still one answer to "what is an
opportunity?", and it says which team contributed which part.

This chapter installs `examples/tutorial/erp_forecast.py` on top of `erp_model`:

```text
forecast = module("erp_forecast", depends=("erp_model",))

class OpportunityForecast(Extension):
    __extends__ = "erp.Opportunity"
    close_date = Field(date, meaning="The date the sale is expected to close")
    title = Field(str, required=True, label="Subject")        # the same field, a new label

class KeyContact(Person):                                     # a subtype of erp.Person
    __type_name__ = "erp.KeyContact"
    __meaning__ = "A contact at a customer with whom the company agreed a service level"
    tier = Field(Enum("gold", "silver"), default="silver")
```

## Before and after

```python
from datetime import date
from decimal import Decimal

from proto_db import MemoryStorage, ObjectSpace
from proto_db.semantic import semantic

space = ObjectSpace(MemoryStorage())
db = space.new_database("erp")
db.run(lambda tr: tr.install_module("erp_model"))

def load(tr):
    s = semantic(tr)
    ann = s.create("erp.User", login="ann", name="Ann Lee")
    pat = s.create("erp.Person", name="Pat Doe", company="Globex")
    deal = s.create("erp.Opportunity", number=1, title="ERP licences", amount=Decimal("12000"), owner=ann, contact=pat)
    return ann, pat, deal

ann, pat, deal = db.run(load)

def opportunity_attributes():
    tr = db.new_transaction()
    described = semantic(tr).describe("erp.Opportunity")
    tr.abort()
    return {a["name"]: (a.get("label", {}).get("und"), a["provenance"]) for a in described["attributes"]}

before = opportunity_attributes()
db.run(lambda tr: tr.install_module("erp_forecast"))
after = opportunity_attributes()

tr = db.new_transaction()
print(tr.installed_modules())
tr.abort()
for name in ("title", "close_date"):
    print(f"{name:11} before {str(before.get(name)):34} after {after[name]}")
```

Output:

```text
('base', 'erp_model', 'erp_forecast')
title       before ('Title', ['erp_model'])           after ('Subject', ['erp_model', 'erp_forecast'])
close_date  before None                               after (None, ['erp_forecast'])
```

The installation wrote a new catalog into the database, composed from both modules. `title` keeps the type and the
requirement `erp_model` declared, takes the label `erp_forecast` gives it, and lists both modules in its provenance;
`close_date` is new. A module later in the load order (normally one that names the other in `depends=`) may change an
element's presentation and meaning, and add elements; it may not change what an element *is* (its kind, its value
type, a relation's target or cardinality): a module that redeclares `title` as an `int` is refused at installation
with `ProtoValidationError`, whose message says that such a change needs a declared change of shape (chapters 6 and
11).

The entities created before the installation are not rewritten. Reading the new field on one of them gives its
default:

```python
def plan(tr):
    s = semantic(tr)
    print("before setting it:", s.get(deal).close_date)
    s.update(deal, close_date=date(2026, 12, 15))
    print("after:", s.get(deal).close_date)

db.run(plan)
```

Output:

```text
before setting it: None
after: 2026-12-15
```

## A subtype from another module

`erp.KeyContact` declares `erp.Person` as its supertype. It inherits every element of the person, including the
relation to opportunities, and an opportunity's `contact`, declared as a person, takes one:

```python
def key_contact(tr):
    s = semantic(tr)
    acme = s.create("erp.KeyContact", name="Lee Wong", company="Acme", tier="gold")
    s.create("erp.Opportunity", number=2, title="Support contract", amount=Decimal("40000"), owner=ann, contact=acme)
    return acme

acme = db.run(key_contact)
tr = db.new_transaction()
s = semantic(tr)
described = s.describe("erp.KeyContact")
print("supertypes:", described["supertypes"])
for attribute in described["attributes"]:
    print(f"  {attribute['name']:14} inherited from {str(attribute.get('inherited_from')):11} provenance {attribute['provenance']}")
print("the key contact's deals:", [(o.number, o.contact.tier) for o in s.get(acme).opportunities])
tr.abort()
```

Output:

```text
supertypes: ['erp.Person']
  name           inherited from erp.Person  provenance ['erp_model']
  company        inherited from erp.Person  provenance ['erp_model']
  opportunities  inherited from erp.Person  provenance ['erp_model']
  quotes         inherited from erp.Person  provenance ['erp_model']
  tier           inherited from None        provenance ['erp_forecast']
the key contact's deals: [(2, 'gold')]
```

A subtype's elements are the composition of its supertypes' and its own, in the C3 order of its supertypes
(the same linearization Python uses for classes); an element a supertype defined says so in `inherited_from`.
A subtype may add elements and change presentation, never the structure of an inherited element, and it may
not redefine the supertype's `__key__`.

## Behaviour from a module

An `Extension` adds declarations. A plain registry module adds **behaviour** to the same type name: methods
and data defaults, resolved through the registry, as chapter 8 of the complete tutorial shows with
`erp_labels` and `erp_crm`. The versions a semantic session returns resolve them too:

```python
db.run(lambda tr: tr.install_module("erp_labels"))
tr = db.new_transaction()
s = semantic(tr)
print([s.get(deal).label(), s.get(deal).currency])
tr.abort()
```

Output:

```text
['#1 ERP licences (lead)', 'ARS']
```

Notice what `currency` is, and what it is not. It is a *data default of the behaviour module*, a plain class
attribute that the registry resolves; it is not a field of the model: `describe` does not list it, no rule checks it,
and what the model itself says about money is the unit of `amount`, `currency:company` (chapter 1). The two can
disagree, and below they do: `erp_crm` overrides the default with `USD`. A value that matters to the meaning of the
data belongs in the model, as a declared field (the sales module's payments have one, chapter 13); a default in a
behaviour module is code, with the same standing as a constant in a report.

> **The copy that drifts.** Behaviour can be copied too. A report that formats a deal's label itself, with
> `f"#{number} {title} ({stage})"`, matches `label()` today. Then the CRM team installs `erp_crm`, which refines
> the label to show the expected value and the currency, and the report keeps printing the old form. Code that
> calls the model's behaviour follows the change; code that copied it does not:

```python
def report_label(deal):                              # the report's copy of the label
    return f"#{deal.number} {deal.title} ({deal.stage})"

db.run(lambda tr: tr.install_module("erp_crm"))
tr = db.new_transaction()
s = semantic(tr)
print("the copy: ", report_label(s.get(deal)))
print("the model:", s.get(deal).label())
tr.abort()
```

Output:

```text
the copy:  #1 ERP licences (lead)
the model: #1 ERP licences (lead), expected 1200.0 USD
```

## Ask the model: who contributed what?

A question reaches the forecasting team: "who owns `close_date`, and what else did you change?". The answer is
in the catalog, not in a team wiki: every element lists its provenance, so the contribution of each module is a
question to the model.

```python
tr = db.new_transaction()
s = semantic(tr)
for entity in s.list_entities():
    described = s.describe(entity["type_name"])
    contributed = [a["name"] for a in described["attributes"] if "erp_forecast" in a["provenance"]]
    if contributed:
        print(f"{entity['type_name']:16} type from {described['provenance']}, erp_forecast elements: {contributed}")
tr.abort()
```

Output:

```text
erp.KeyContact   type from ['erp_forecast'], erp_forecast elements: ['tier']
erp.Opportunity  type from ['erp_model', 'erp_forecast'], erp_forecast elements: ['title', 'close_date']
```

`erp_forecast` declared the key contact and its tier, added `close_date`, and touched `title` (its label, as the
"before and after" showed). Everything else in the model is `erp_model`'s.

## The rules of composition

* A module names the modules it builds on (`depends=`), and installing it installs those first when they are not
  installed yet. The database stores the module names in installation order; the code lives in the Python modules.
* The composed catalog depends on the set of modules, not on the order they were installed in
  (`tests/unit/test_semantic_compose.py` checks it). When two modules both set a free field of one element (its
  label, its meaning), the module later in the **load order** wins, and the load order comes from the modules
  themselves: a module comes after the modules it depends on, and two modules that do not depend on each other are
  ordered by name. That is how `erp_forecast`'s label of `title` wins over `erp_model`'s. Two *unrelated* modules
  that label one field differently are therefore not reported as a disagreement, as two disagreeing records of
  meaning are in chapter 9: the name order decides, which is rarely what anyone meant. Avoid it: let one module
  depend on the other, or let only one of them state the label.
* Every process that opens the database must be able to import the modules it lists, and their code must match the
  stored catalog: a process whose code declares an element differently is refused with `ProtoValidationError`, naming
  the module and the element (chapter 6 explains what follows for a deployment). "Differently" means the *shape*:
  names, kinds, value types, targets, expressions. How *strongly* the model holds an element (required or optional, a
  rule's level, a bound) is stored state that changes only after the stored data is checked against it; after such a
  change, the unchanged file still opens, and the stored catalog is the source of truth for the level (chapter 6
  shows the module file and a restart after one).
* The parents of a registry name, their C3 linearization, `_super()` and the errors the registry raises are the
  subject of [extensible models](../../source/tutorials/extensible-models.rst), sections 5 to 8; the design and its
  trade-offs are in [the registry chapter of the design guide](../../source/design-guide/registry.rst).

## What this does not do

- **A module is never uninstalled.** Installing is permanent, and composition deletes nothing: a module cannot remove
  an element another module declared; decision D70 ([`decisions.md`](../../decisions.md)) gives the reason (the
  database is perennial, and its past versions would name a module that no longer exists).
- **An installed module's declarations cannot change.** A model evolves through a module that extends it, a change of
  meaning stated in the database (chapter 9) or a declared change of shape (chapter 11). A new version of an
  installed module's declarations is designed, not built: a process whose code declares it differently from the
  stored catalog, even by one meaning or one added field, is refused with `ProtoValidationError` when it opens the
  database ("module evolution is designed, not built", ruling R263 in [`decisions.md`](../../decisions.md)). Its
  behaviour (a method's body) is not stored, so it is not compared.
- **Provenance names modules, not people.** It says which modules declared an element, in load order. It does not say
  who wrote the module, when it was installed or why; the version that installed it is among the database's past
  versions (chapter 7), and a change of meaning that carries its author and reason is chapter 9's subject.
- **A later module may change what a computed attribute computes, with no reason recorded.** A computed attribute's
  expression is free to redefine, like a label: an extension that declares `expected` as `Computed("amount *
  probability * 2")` installs, and the only trace is a second module in the element's provenance. A maintained
  aggregate's expression is structural and refused. Two unrelated modules that set the same free field are not
  reported either: the load order picks one, as the rules above say. To find such a change after an install, query
  the attribute with `since` set to the version before it: the answer then names what differs, in a
  `definition_changed` entry of its `caveats` ([2a](02a-query-reference.md), "A series across versions"). A formula
  the business owns and changes belongs in a change of meaning with an author and a reason (chapter 9), not in a
  later module.
- **The database does not hold the code.** It stores module names and the composed catalog. Every process imports the
  modules itself. In a process that cannot import a listed module, the first semantic read or write raises
  `ProtoNotSupportedError` naming it; one whose code declares an element differently is refused with
  `ProtoValidationError` (chapter 6).
- **Behaviour is not part of the model.** A method or a data default from a plain registry module, like `erp_labels`'
  `label()` or its `currency`, is not documented, typed or checked by the model. It can disagree with the model, as
  `currency` disagrees with the unit of `amount`, and nothing reports it. A value the model must know is a declared
  field.

## Exercises

**1.** In a new database with only `erp_model`, install `erp_crm`. Which modules does the database list, and why?

<details>
<summary>Solution</summary>

`erp_crm` depends on `erp_labels`, which depends on `erp_model`; installing a module installs what it depends on
first:

```python
other = space.new_database("erp-2")
other.run(lambda tr: tr.install_module("erp_model"))
other.run(lambda tr: tr.install_module("erp_crm"))
tr = other.new_transaction()
print(tr.installed_modules())
tr.abort()
```

Output:

```text
('base', 'erp_model', 'erp_labels', 'erp_crm')
```

</details>

**2.** An edge case: list the tier of the contact of each of Ann's deals. Deal 1's contact is a plain person, who
has no tier. What does the query do with it?

<details>
<summary>Solution</summary>

`tier` is declared on the subtype, and a `contact` may hold one, so the path is a term of the model and the query
takes it. A contact that is not a key contact has no tier, and its row simply has no value for that term:

```python
tr = db.new_transaction()
s = semantic(tr)
rows = s.query({"from": ["via", ["cell", ann.name], "opportunities"], "select": ["number", "contact.tier"]})["rows"]
print(sorted(rows, key=lambda row: row["number"]))
tr.abort()
```

Output:

```text
[{'number': 1}, {'number': 2, 'contact.tier': 'gold'}]
```

A program that must tell "not a key contact" from "a key contact with no tier" asks the contact's type, which the
model also knows (`type(version.record).__type_name__`).

</details>

**3.** Find, from the model, which label a form should show for `title` today, and which module gave it.

<details>
<summary>Solution</summary>

The label is a declaration with a provenance; the module later in the load order wins (`erp_forecast` depends on
`erp_model`), and both are listed:

```python
tr = db.new_transaction()
title = next(a for a in semantic(tr).describe("erp.Opportunity")["attributes"] if a["name"] == "title")
print(title["label"], title["provenance"])
tr.abort()
space.close()
```

Output:

```text
{'und': 'Subject'} ['erp_model', 'erp_forecast']
```

A form that reads the label from the model shows "Subject"; a form that hard-coded "Title" is the copy that drifts
of chapter 1.

</details>

Next: [6. Schema evolution](06-schema-evolution.md)
