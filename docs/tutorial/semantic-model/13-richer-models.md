# 13. Richer models

> **Draft.** The samples of this chapter are marked `python-pending`: they show the API as designed, they are
> not run yet, and the outputs under `Output (pending):` are what the design says they print. Each sample names
> the task of the [implementation plan](../../superpowers/plans/2026-11-30-semantic-model-evolution.md) that
> makes it run (`# pending: Task N`). The prose is complete.

The models of chapters 1 to 7 say what an entity has and how entities relate, in four cardinalities. Anyone
who has drawn an entity-relationship or UML diagram will miss things the diagram says and the catalog does not.
This chapter adds the ones the ERP uses, and, as important, names the ones it does not add and why.

The rule for what is in scope is a discipline, not a taste: **an addition is made only if the example uses
it.** A modelling feature nobody uses is a declaration nothing reads, and principle S2 (meaning is operational)
says the catalog must not carry those as if they were a contract. The design is the
[evolving semantic model](../../superpowers/specs/2026-11-30-semantic-model-evolution-design.md), section 11.

```python-pending
# pending: Task 20
from decimal import Decimal

from proto_db import MemoryStorage, ObjectSpace, ProtoValidationError
from proto_db.semantic import semantic

space = ObjectSpace(MemoryStorage())
db = space.new_database("erp")
db.run(lambda tr: tr.install_module("erp_model"))
```

## Multiplicity bounds

The four cardinalities of chapter 2 (`one`, `optional`, `many`, `some`) are the four cases of two bounds, a
minimum of 0 or 1 and a maximum of 1 or many. Real models have others: a quote has at most five lines, a group
at least two members. The obvious extension is a validator on the collection, `len(lines) <= 5`, and it fails
for the reason every undeclared rule fails: it is invisible to the planner, to `describe` and to an agent, and
a second program can write a sixth line.

So `cardinality` gains the form `n..m` (`2..5`, `1..*`), and the four existing values stay valid and mean what
they meant. A bound is checked where the relation is written and at commit, as the four values are.

```python-pending
# pending: Task 20
def six_lines(tr):
    s = semantic(tr)
    quote = s.create("erp.Quote", number=1)
    for n in range(6):
        s.create("erp.QuoteLine", quote=quote, position=n)

try:
    db.run(six_lines)
except ProtoValidationError as error:
    print("refused:", str(error).split(": ", 1)[-1])
```

Output (pending):

```text
refused: erp.Quote.lines allows 0..5 lines, got 6
```

## Named enumerations

An opportunity's stage is one of `lead`, `proposal`, `won`, `lost`. The MVP catalogued the set of values and
did not enforce it, and said so (S2). The obvious improvement is to make every stage field enforce its own
list, which spreads one fact over every field that uses it, and lets two fields drift to different spellings of
one stage.

An **`Enumeration`** is a named record: its values, and a `value_meaning` statement (chapter 9) for each. Fields
refer to it by name. Validation is a *structural* rule (chapter 10) when the enumeration is declared so, and
operational otherwise; the choice is made once, in one place, and a change to it is a `tighten` or `relax`
migration (chapter 11).

```python-pending
# pending: Task 20
from proto_db.semantic.catalog import Enumeration

print(db.run(lambda tr: semantic(tr).describe_enumeration("erp.Stage")))
```

Output (pending):

```text
{'name': 'erp.Stage', 'values': ['lead', 'proposal', 'won', 'lost'], 'enforced': True}
```

## Abstract types and generalization

A `Party` is a `Person` or a `Company` and is never created by itself. The model of chapter 5 let a base type
be instantiated, because nothing said otherwise. Entity fields now say it: `abstract` forbids instances of the
type, `disjoint_with` names siblings no entity may belong to at once, and `complete` says the subtypes listed
are all there are.

The two generalization properties are the standard ones of the UML: *disjoint* (an entity is at most one of the
subtypes) and *complete* (it is at least one). The design does not invent a new vocabulary for them.

```python-pending
# pending: Task 21
def party(tr):
    semantic(tr).create("erp.Party", name="Acme")

try:
    db.run(party)
except ProtoValidationError as error:
    print("refused:", str(error).split(": ", 1)[-1])
```

Output (pending):

```text
refused: 'erp.Party' is abstract
```

This is also where chapter 11's reclassification earns its keep: an entity whose type changes keeps its
identity, so a `Person` that becomes a `Customer` keeps the quotes that point at it, and the generalization
rules are checked on the entity in its new type.

## Relationship keys

Relationships that carry data (chapter 2) are atoms with no identity of their own: they are found by their
ends. Two quote lines for the same product on the same quote are two atoms, and the model, as it was, could not
call that wrong. The obvious fix, give every relationship an identity and a key, would be a format change of its
own and a new kind of object.

The design is smaller. A relationship **may declare a key**: a set of its fields that must be unique among the
relationships of one entity. The relationship atom stays identity-less, and the key is *enforced at commit*,
as a structural rule, by the check that already reads the relationships it is about to write.

## Lifecycles

A quote moves from `draft` to `sent` to `accepted` or `rejected`, and never from `accepted` back to `draft`.
The obvious place for that is an intent (chapter 4): `send` checks that the quote is a draft. It protects the
way in that the programmer remembered and not the way in that someone else took, an `update` that sets the
stage directly.

A **lifecycle** declares the states and the transitions of one field, and enforces them as a structural rule
on writes: whichever path makes the write, the transition is checked against the declared ones.

```python-pending
# pending: Task 21
def reopen(tr):
    s = semantic(tr)
    quote = s.create("erp.Quote", number=1, stage="accepted")
    s.update(quote, stage="draft")

try:
    db.run(reopen)
except ProtoValidationError as error:
    print("refused:", str(error).split(": ", 1)[-1])
space.close()
```

Output (pending):

```text
refused: erp.Quote.stage cannot move from 'accepted' to 'draft'
```

## What is deferred, and why

Two things the diagrams draw are recorded as **deferred**, not forgotten.

* **Relationships that play roles in other relationships.** A relationship that is itself related to things
  needs an identity, so that something can point at it. That is a format change (a new kind of stored object)
  and a design of its own, and the ERP has no case that needs it.
* **Weak entities**, whose identity depends on another entity's. In this model entities already have identities
  of their own, and the dependent case is a relationship with a key (above) and a cardinality, which the ERP
  uses.

OCL beyond the expression language, behaviour diagrams and code generation are out of scope, and the choice
between attributes-and-relations and an underlying fact model is kept as it is: attributes and relations, with
`attribute_to_role` as the declared migration (chapter 11) between them.
