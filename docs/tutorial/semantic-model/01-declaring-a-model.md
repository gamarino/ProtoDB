# 1. Declaring a model

[Chapter 0](00-why-a-model.md) argued that the truth about a business must live in one place that every consumer
reads. This chapter builds that place. The obvious way to describe a database is documentation beside it: a data
dictionary, a wiki page, comments in the schema. It fails for the reason chapter 0 showed, it is a copy, and
nothing ties it to the data or to the code that writes the data. A description that is to be the source of truth
has to be stored *with* the data, read by the same programs that read the data, and changed only by an act the
database records.

In `proto_db` that description is a **[registry module](glossary.md#module-registry-module)**: a Python module that
calls `proto_db.registry.module(name)` and declares classes whose attributes are *descriptors*.
**[Installing](glossary.md#install)** the module into a database writes its description, the
**[catalog](glossary.md#catalog)**, into that database. From then on the database can say what each entity (each
thing the business tracks, such as a user or a deal) is, which fields it has, how it is connected to others, what is
computed and what is checked, to any program that opens it, including one in another language that has never seen the
Python code.

The Python module is how a model is *written*; the catalog is what the database *knows*. Every question this
tutorial asks of the model goes to the catalog, through [`describe`](glossary.md#describe) and its siblings, never
to the Python source. This tutorial uses one model throughout: `examples/tutorial/erp_model.py`, the ERP of the
[complete tutorial](../README.md) (users, groups, persons, opportunities), declared semantically.

## The module

The first lines of `erp_model.py`, and one of its classes:

```text
from proto_db import DBObject
from proto_db.registry import module
from proto_db.semantic import Aggregate, Computed, Enum, Field, Invariant, Relation, RelationTo, Relationship, Role, intent

erp = module("erp_model")


class Person(DBObject):
    __type_name__ = "erp.Person"
    __meaning__ = "A contact at a customer company"
    __label__ = "Person"
    name = Field(str, required=True, label="Name", sensitivity="personal")
    company = Field(str, label="Company")
    opportunities = Relation("erp.Opportunity", cardinality="one-to-many", inverse="contact")
    quotes = RelationTo("erp.Quote", role="recipient")
```

* `module("erp_model")` declares the registry module. Its name is the Python import path (the tutorials put
  `examples/tutorial` on `sys.path`), because a database stores only the name and another process must be able to
  import the code from it. One name, one Python module, per process.
* `__type_name__` is the **registry name** of the **entity type** the class declares, the name the database stores.
  It is required: a class with semantic elements and no type name is refused when it is defined.
* `__meaning__`, `__label__`, `__synonyms__` and `__key__` describe the type: what it is, what to call it, other
  words for it (an opportunity is also a "deal"), and the fields that identify one.
* The class attributes are descriptors. They leave the Python class when it is defined and become the type's
  declaration in the registry; the class keeps its plain methods.

## The descriptors

| Descriptor | Declares | Chapter |
|---|---|---|
| `Field(type, required=, default=, unit=, label=, meaning=, sensitivity=)` | stored data | this one |
| `Enum("a", "b", ..., name=, enforced=)` as a field's type | a string field with listed values, a rule when `enforced=True` | this one |
| `Relation(target, cardinality=, inverse=)` | a connection between two entities, navigable from both sides | 2 |
| `Relationship` with `Role`s, seen from the other side as `RelationTo` | a relation that carries data | 2 |
| `Computed(expression)` | a value computed from the entity's own data | 3 |
| `Aggregate(over=, sum= or count=, where=, maintained=)` | a sum or a count over a relation | 3 |
| `Invariant(expression)` in `__constraints__` | a rule every write through the session must satisfy | 4 |
| `@intent(meaning=, requires=)` on a method | a named operation with a condition that must hold before it runs | 4 |
| `Extension` with `__extends__` | additions to a type declared by another module | 5 |

## Installing

Installing is a write, and commits like any other:

```python
from proto_db import MemoryStorage, ObjectSpace
from proto_db.semantic import semantic

space = ObjectSpace(MemoryStorage())
db = space.new_database("erp")
db.run(lambda tr: tr.install_module("erp_model"))

tr = db.new_transaction()
print(tr.installed_modules())
s = semantic(tr)
for entity in s.list_entities():
    print(f"{entity['type_name']:16} {entity['meaning']}")
```

Output:

```text
('base', 'erp_model')
erp.Group        A group of users that share permissions
erp.Membership   A user belongs to a group, in a role
erp.Opportunity  A possible sale to a customer, owned by a user, moving through stages
erp.Person       A contact at a customer company
erp.Quote        An offer sent to a contact for an opportunity, with the terms of that moment
erp.User         A person who signs in to the ERP and owns opportunities
```

`semantic(tr)` opens the **semantic session** of a transaction (or of a snapshot): the operations of this
tutorial go through it. `list_entities(text)` finds types by name, label, synonym or meaning:

```python
print([entity["type_name"] for entity in s.list_entities("deal")], [entity["type_name"] for entity in s.list_entities("sale")])
```

Output:

```text
['erp.Opportunity'] ['erp.Opportunity']
```

## What the catalog says

`describe(type_name)` returns the composed declaration of a type as plain data: its fields with their types,
defaults, units and meanings, its relations with their inverses and how many entities each end holds, its computed
attributes as expression trees, its named operations and constraints, and for every element the modules that defined
it (its *provenance*):

```python
described = s.describe("erp.Opportunity")
print(described["meaning"], "| also called:", described["synonyms"])
for attribute in described["attributes"]:
    kind = attribute.get("kind") or f"relation to {attribute['target']} ({attribute['cardinality']})"
    details = {k: attribute[k] for k in ("value_type", "required", "default", "values", "unit") if k in attribute}
    print(f"  {attribute['name']:12} {kind:36} {details}")
print("intents:", [i["name"] for i in described["intents"]], "| constraints:", [c["name"] for c in described["constraints"]])
```

Output:

```text
A possible sale to a customer, owned by a user, moving through stages | also called: ['deal']
  number       field                                {'value_type': 'int', 'required': True}
  title        field                                {'value_type': 'str', 'required': True}
  stage        field                                {'value_type': 'str', 'default': 'lead', 'values': ['lead', 'qualified', 'proposal', 'won', 'lost']}
  amount       field                                {'value_type': 'decimal', 'required': True, 'unit': 'currency:company'}
  probability  field                                {'value_type': 'decimal', 'default': Decimal('0.1')}
  expected     computed                             {'unit': 'currency:company'}
  owner        relation to erp.User (one)           {}
  contact      relation to erp.Person (one)         {}
  quotes       relation to erp.Quote (many)         {}
intents: ['move_to'] | constraints: ['probability_range', 'number.required', 'title.required', 'amount.required']
```

A **unit** is text, written `<dimension>:<source>` when the unit varies: `currency:company` reads "a currency amount,
in the currency of the company". The source is a path from the entity when the entity has one: a payment of the sales
module (chapter 13), whose `amount` has the unit `currency:currency`, is in the currency its own `currency` field
names, and chapter 8's `check_query` uses that path to refuse a sum that adds two currencies. An opportunity has no
`company` field, so here the source names the company that runs the ERP: one currency for every deal, which the model
states in words and does not store. Because no stored value says which currency a deal is in, `check_query` cannot
check this unit, and it says so in its result ("unit not checked", chapter 8) rather than passing a sum as checked.
(Chapter 5 meets a `currency` value that a behaviour module adds without declaring it, and says why that one is not
the model's.)

The catalog is data in the database, under the root `__semanticCatalog`, and its format is specified ([format
spec](../../source/format-spec.rst), "Semantic catalog (format 6)"). A tool, an agent or a runtime in another
language can read it without the Python module; the [semantic-model kit](../../kit/semantic/README.md) shows
an agent doing so over MCP.

## Ask the model: what is personal, and what does an agent see?

A data-protection officer asks which data about people the ERP holds, and whether the AI assistant can read it.
The answer is not in a policy document or in the assistant's prompt; it is a declaration of the model,
`sensitivity="personal"`, and the model is asked:

```python
for entity in s.list_entities():
    described = s.describe(entity["type_name"])
    personal = [a["name"] for a in described["attributes"] if a.get("sensitivity") == "personal"]
    if personal:
        print(f"{entity['type_name']:12} personal: {personal}")
```

Output:

```text
erp.Person   personal: ['name']
erp.User     personal: ['name']
```

The declaration is not only description. The agent interface (`proto_db.agent.operations`, the operations an AI
agent is given) reads the same catalog and withholds the values of personal fields, while a program holding a
session reads them:

```python
from proto_db.agent import operations

def load_group(tr):
    s = semantic(tr)
    ann = s.create("erp.User", login="ann", name="Ann Lee")
    sales = s.create("erp.Group", name="sales")
    s.relate("erp.Membership", user=ann, group=sales)
    return ann, sales

ann, sales = db.run(load_group)
members = {"from": ["via", ["cell", sales.name], "memberships"], "select": ["user.login", "user.name"]}   # a query tree
print("agent:  ", [row["values"] for row in operations.query(db, members)["rows"]])
tr.abort()
tr = db.new_transaction()
s = semantic(tr)
print("program:", s.query(members)["rows"])
```

Output:

```text
agent:   [{'user.login': 'ann'}]
program: [{'user.login': 'ann', 'user.name': 'Ann Lee'}]
```

One declaration, two consumers, and neither holds a copy of the rule: change the sensitivity in the model and both
follow. (`relate` creates a membership, a relation that carries data, and `members` is a query, written as a
dictionary: start at the sales group, follow its memberships, return two values of each. `sales.name` is the name
under which the database stores the group, its identity, not the group's `name` field. Chapter 2 teaches all three;
here they only set the stage.)

## What a declaration does not enforce

Not every part of a field declaration is a rule, so it pays to know which parts are. A field's value type is one: a
deal whose number is a word is refused, and the refusal names the kind of the value and the rule, never the value:

```python
from decimal import Decimal
from proto_db.errors import ProtoConstraintError

def load(number, stage):
    def write(tr):
        s = semantic(tr)
        pat = s.create("erp.Person", name="Pat Doe", company="Globex")
        return s.create("erp.Opportunity", number=number, title="ERP licences", stage=stage,
                        amount=Decimal("12000"), owner=ann, contact=pat)
    return write

try:
    db.run(load("seven", "lead"))
except ProtoConstraintError as refused:
    print(refused.constraint)
    print(str(refused).split(": ", 1)[1])
```

Output:

```text
erp.Opportunity.number.value_type
a value of the kind 'str' is not a value of the kind 'int' that erp.Opportunity.number declares; its value type is enforced (the structural rule erp.Opportunity.number.value_type)
```

A list of values is a rule only when it says so. The edge case shows both kinds. A deal's stage is declared
`Enum("lead", "qualified", "proposal", "won", "lost", name="erp.Stage", enforced=True)`: the list is enforced, so a
sixth stage is refused. (Its name lets every field that uses the list share the one rule; chapter 13 teaches named
lists.) A membership's `role` is declared `Enum("member", "manager")`, with no name and no `enforced`: that list is
description only, and a role outside it is stored:

```python
try:
    db.run(load(7, "maybe"))
except ProtoConstraintError as refused:
    print("refused:", refused.constraint)
odd = db.run(load(7, "lead"))
db.run(lambda tr: semantic(tr).relate("erp.Membership", user=semantic(tr).create("erp.User", login="bob", name="Bob"),
                                      group=sales, role="owner"))
tr.abort()
tr = db.new_transaction()
s = semantic(tr)
print(sorted((row["user.login"], row["role"]) for row in
             s.query({"from": ["via", ["cell", sales.name], "memberships"], "select": ["user.login", "role"]})["rows"]))
for type_name, name in (("erp.Opportunity", "stage"), ("erp.Membership", "role")):
    field = next(a for a in s.describe(type_name)["attributes"] if a["name"] == name)
    print(f"{type_name}.{name}: values enforced {field['values_enforced']}")
print(next(a["value_type_enforced"] for a in s.describe("erp.Opportunity")["attributes"] if a["name"] == "number"))
```

Output:

```text
refused: erp.Opportunity.stage.enumeration
[('ann', 'member'), ('bob', 'owner')]
erp.Opportunity.stage: values enforced True
erp.Membership.role: values enforced False
True
```

An unnamed `Enum` lists the values, but they are not checked when a value is stored; `describe` says, per field,
whether its list is enforced. What the declarations of this chapter check: a required field has a value, a name is
one the type declares, a value is of its field's type (`describe` says, per field, whether that is enforced), and a
list declared `enforced`, such as the stage's, holds. An optional field may hold `None` or never be set. Later
chapters add the rules that check more, and chapter 4 lists what is still not checked. A type's `__key__` is not
checked either: it names the fields that identify a record, and nothing makes them unique (chapter 1a shows the
duplicate it lets in, and how to keep one out). One change of type is made for you, because it loses nothing: an
`int` written to a `decimal` field (or to a `float` field, when the float holds it exactly) is stored as the wider
value. Nothing else converts: `True` is not an `int`, `2.5` is not a `decimal`, and a decimal never narrows into an
`int`:

```python
db.run(lambda tr: semantic(tr).update(odd, amount=15000))
tr.abort()
tr = db.new_transaction()
amount = semantic(tr).get(odd).amount
print(type(amount).__name__, amount)
try:
    db.run(lambda tr: semantic(tr).update(odd, amount=15000.5))
except ProtoConstraintError as refused:
    print("refused:", refused.constraint)
```

Output:

```text
Decimal 15000
refused: erp.Opportunity.amount.value_type
```

A database whose catalog was stored before value types were enforced keeps its value types unchecked
(`value_type_enforced` false) until a later step checks the stored values and makes the types strict (chapters 11 and
13), because an upgrade never makes stored data stricter. A rule that matters is written as a rule. This is the model
being honest, not lax: it never claims a guarantee it does not give, and chapter 0's habit applies, ask the model
which of its declarations are rules before relying on them.

> **The copy that drifts.** The tempting way to document the model is a data dictionary kept by hand: a page, a
> spreadsheet, or a constant in a reporting script that lists each type's fields. It is right the day it is
> written. Then another team installs a module that adds a field, and the dictionary keeps describing the old
> model, with nothing to say it is stale. The catalog cannot drift that way, because the install that changes the
> model is the act that rewrites it:

```python
DATA_DICTIONARY = {"erp.Opportunity": ["number", "title", "stage", "amount", "probability", "expected",
                                       "owner", "contact", "quotes"]}           # written by hand, once

tr.abort()
db.run(lambda tr: tr.install_module("erp_forecast"))                           # another team's module
tr = db.new_transaction()
s = semantic(tr)
catalog = [a["name"] for a in s.describe("erp.Opportunity")["attributes"]]
print("the dictionary misses:", sorted(set(catalog) - set(DATA_DICTIONARY["erp.Opportunity"])))
print("the catalog's label of title:", next(a["label"] for a in s.describe("erp.Opportunity")["attributes"]
                                            if a["name"] == "title"))
```

Output:

```text
the dictionary misses: ['close_date']
the catalog's label of title: {'und': 'Subject'}
```

The dictionary misses the new field and still calls `title` "Title". A program that reads `describe` instead of a
dictionary sees both changes, and a dictionary that must exist (for a printed manual, say) is generated from the
catalog rather than written beside it.

## Exercises

**1.** Which types does the word "contact" find, and why more than one? Which one does a question about "the
contact of a deal" mean?

<details>
<summary>Solution</summary>

`list_entities(text)` matches names, labels, synonyms and meanings, so it finds every type whose meaning uses the
word:

```python
for entity in s.list_entities("contact"):
    print(f"{entity['type_name']:14} {entity['meaning']}")
contact = next(a for a in s.describe("erp.Opportunity")["attributes"] if a["name"] == "contact")
print("an opportunity's contact:", contact["target"])
```

Output:

```text
erp.KeyContact A contact at a customer with whom the company agreed a service level
erp.Person     A contact at a customer company
erp.Quote      An offer sent to a contact for an opportunity, with the terms of that moment
an opportunity's contact: erp.Person
```

A quote mentions a contact; a person *is* one, and so is a key contact, the special kind of person that
`erp_forecast` added in the box above (chapter 5). The relation settles it: an opportunity's `contact` is an
`erp.Person`, which a key contact also is. Reading the meanings, then the relation, is asking the model; guessing
from the type's name is not.

</details>

**2.** A report generator must print the amount of each deal with its currency. Where does it find the currency,
and what does the model say the amount *is*?

<details>
<summary>Solution</summary>

Both are declarations of the field, so the generator reads them instead of hard-coding them:

```python
amount = next(a for a in s.describe("erp.Opportunity")["attributes"] if a["name"] == "amount")
print(amount["unit"], "|", amount["meaning"])
```

Output:

```text
currency:company | The amount of the sale if it is won
```

The unit says the amount is in the company's currency (the notation of "What the catalog says" above), and the
meaning says it is the amount *if the deal is won*, not an amount already earned: a report that sums it as revenue
misreads the model.

</details>

**3.** Can a program write `expected`? Answer from the catalog before trying.

<details>
<summary>Solution</summary>

The catalog says what kind of element it is:

```python
expected = next(a for a in s.describe("erp.Opportunity")["attributes"] if a["name"] == "expected")
print(expected["kind"], expected["expression"]["ast"])
tr.abort()
space.close()
```

Output:

```text
computed ['*', ['attr', 'amount'], ['attr', 'probability']]
```

It is computed from `amount * probability` on every read, so it is never written; chapter 4 shows the refusal a
write gets, with the rest of what an operation refuses.

</details>

Next: [1a. Your first model](01a-your-first-model.md), where you write a complete module of your own, then
[2. Entities and relations](02-entities-and-relations.md)
