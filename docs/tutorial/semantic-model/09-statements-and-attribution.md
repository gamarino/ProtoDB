# 9. Statements and attribution

> **Draft.** Every sample of this chapter runs, and is generated into the chapter's script.

A model that describes itself is read by people who were not there when it was written. Chapter 6 showed how
the *structure* of a model changes: a module installed into a database that already holds data. Most of what
changes in a living model is not structure. It is what the words mean: that "amount" is the contract value for
one business unit and the list price for another; that a rule has an exception for one customer; that a
question an analyst got right last quarter should be asked again the same way. This chapter is about those
changes, and about the question every one of them eventually raises: *who said so, and when?*

The design is the [evolving semantic model](../../superpowers/specs/2026-11-30-semantic-model-evolution-design.md),
sections 4 and 5.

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

licences = db.run(load, attribution={"agent": "loader", "activity": "crm-import", "source": "crm:lead/4411"})
```

## Who changed this?

The first need is provenance: a figure in a report is wrong, and someone must find where it came from.

The obvious solution is an author column. Every entity gets `created_by` and `updated_by` fields, and the
writer fills them in. It is easy, and it fails in three ways. It stores the answer per *entity*, but the
question is per *value*: the amount was loaded by an import and the stage was changed by a salesperson, and
one `updated_by` keeps only the last. Storing it per *field* answers that and multiplies the data by the number
of fields, for an answer that is almost always "the same as the rest of the commit". And whichever form it
takes, it is a **claim by the writer about the writer**: nothing ties `created_by="ann"` to the transaction
that wrote it, so a mistaken or careless program can put anyone's name there, and the field would look as
authoritative as a correct one.

The database already has the structure that answers it. Every version of every entity belongs to exactly one
commit, and a commit is the unit of "who, when, why". So the design puts attribution **on the commit**, not on
the data: a small record of four fields, `agent`, `on_behalf_of`, `activity` and `source`, after the W3C PROV
vocabulary, attached to the version the commit produces. The origin of any value is then found from the version
history, with no per-field storage and no way for a field to disagree with its commit.

```python
db.run(lambda tr: semantic(tr).update(licences, stage="proposal"),
       attribution={"agent": "ann", "activity": "intent:move_to"})
db.run(lambda tr: semantic(tr).update(licences, amount=Decimal("12500")))        # no attribution given

for entry in db.history()[:3]:
    print(entry.version, entry.attribution)
```

Output:

```text
4 None
3 {'agent': 'ann', 'activity': 'intent:move_to'}
2 {'agent': 'loader', 'activity': 'crm-import', 'source': 'crm:lead/4411'}
```

Three properties are worth stating, because each one is a decision.

**Absent means unknown, and old versions read as unknown.** A database written before this feature has commits
with no attribution; they are not rewritten, and a commit made without the argument is stored byte for byte as
it always was. A format that required attribution would have forced a migration of history, which the design
refuses to do to the one thing it promises never to change.

**It is declared, not authenticated.** The engine records what the transaction says. It does not know whether
`agent="ann"` is Ann. That is a limit to state plainly: attribution is an audit trail for honest mistakes and
for reconstruction, and it becomes evidence against an adversary only when something outside the database (an
access-control layer, a signed request) vouches for the declaration. This chapter returns to it at the policy
hook.

**It records who acted for whom.** `on_behalf_of` exists for the case this feature was written for: an AI
agent writing a proposal for a person. The two names are different facts, and a trail that kept one would lose
the one a reviewer needs.

## Six mechanisms or one

Meaning needs its own history. Consider what a growing model wants to record, and what the obvious design
builds for each:

| What is recorded | The obvious mechanism |
|---|---|
| a refinement of what a term means (a scope note, an example, a synonym) | a text field on the element, edited in place |
| one customer is exempt from a rule | an `exceptions` list on the rule |
| a field was renamed, a value moved | a migration script |
| a team adds a field without a code release | a data-defined module |
| an agent suggests a better definition | a proposal queue |
| a question that was checked and is worth reusing | a saved-query table |

Six features, six storage shapes, six sets of tools to read and audit them, and six places to forget to record
who did what. Worse, they share a need none of them meets alone: each is a statement *somebody made about the
model at some time*, that other people may later accept, correct or withdraw.

The design says they are one thing. A **statement** is an attributed record about an element of the model:

| Field | Meaning |
|---|---|
| `kind` | what sort of statement it is (`definition`, `alt_label`, `rule_exception`, `migration`, `verified_query`, ...) |
| `subject` | the element it is about (`erp.Opportunity`, `erp.Opportunity.amount`, `erp.Opportunity.stage=won`) |
| `value` | what is stated; its shape depends on the kind |
| `qualifiers` | the scope in which it holds (`{"business_unit": "retail"}`), possibly none |
| `status` | `proposed`, `accepted`, `superseded` or `retracted` |
| `supersedes`, `reason`, `evidence` | what it replaces, why, and what supports it |

Each kind adds a *behaviour*, not a mechanism: a `definition` composes into the element's `meaning`, an
`alt_label` into its synonyms, a `rule_exception` exempts one entity, a `verified_query` is offered to agents.
A kind with no reader is not added; a statement nothing reads is a comment, and comments already exist.

The one **invariant** that makes this safe is the same one the rest of the database rests on: **a statement is
written once and never edited or deleted.** A change is a new statement that *supersedes* the old one, or a
statement that *retracts* it, with a reason; retracting a replacement brings back the statement it replaced. Nothing is lost, so any version of the model can be reconstructed;
nothing is ambiguous, because a statement's meaning never changes after anyone has read it. The author is not a
field of the statement. It comes from the attribution of the commit that wrote it, so a statement cannot claim
an author its commit does not carry.

```python
MEANING = "A possible sale: from the first qualified contact until it is won or lost"

def propose(tr):
    return semantic(tr).propose("definition", "erp.Opportunity", {"en": MEANING},
                                evidence=("crm:glossary/opportunity",))

proposal = db.run(propose, attribution={"agent": "ann"})
tr = db.new_transaction()
print(semantic(tr).describe("erp.Opportunity")["meaning"])
tr.abort()
db.run(lambda tr: semantic(tr).accept(proposal, reason="agreed with sales"), attribution={"agent": "carla"})
tr = db.new_transaction()
s = semantic(tr)
print(s.describe("erp.Opportunity")["meaning"])
print([(item["status"], item["supersedes"] == proposal) for item in s.statements(subject="erp.Opportunity")])
tr.abort()
```

Output:

```text
A possible sale to a customer, owned by a user, moving through stages
A possible sale: from the first qualified contact until it is won or lost
[('proposed', False), ('accepted', True)]
```

A proposal changes nothing that anyone reads: the composed model is the same until an acceptance, which is
itself a statement. The distinction has a consequence for concurrency, and it is deliberate. Data writes are
checked against the catalog they were made under, so a statement that changes the model must conflict a data
write in flight, which retries against the new meaning. A *proposal* changes no meaning, so it must not: if it
did, every suggestion an agent made would abort every concurrent write to the database.

## Commit order

Statements compose in an order, because a statement may replace another about the same subject, and a
replacement composes after what it replaces. (Two unrelated statements that disagree are not ordered at all:
they are a conflict, as the Qualifiers section below shows.) The question is what "after" means across
processes that never talk to each other.

The obvious order is the key order: statements live in a dictionary keyed by identifier, so iterate it. It
fails the moment identifiers are random. A statement written second can have an identifier that sorts first,
and two processes, one that read the dictionary before and one after, would compose different models from
the same database. The same objection rules out wall-clock time (clocks disagree) and arrival order at a
process (it differs per process).

The one order every process and every language can agree on is the one the database already has: **commit
order**. Each statement records the version its commit produced (`transaction`) and its position in that
commit (`sequence`); the composed catalog is a fold of the accepted statements sorted by those two numbers. The
order is a fact stored in the data, not something a reader computes, so it is the same everywhere by
construction. The composition order has three layers, always the same: code modules in the registry's load
order, then data-defined extensions, then the other accepted statements.

```python
from proto_db.semantic.statements import in_force

def define_then_replace(tr):
    s = semantic(tr)
    draft = s.propose("definition", "erp.Person", {"en": "A contact"})
    accepted_draft = s.accept(draft)
    return s.replace(accepted_draft, {"en": "A contact at a customer company"}, reason="name the company")

db.run(define_then_replace, attribution={"agent": "carla"})
tr = db.new_transaction()
s = semantic(tr)
print(s.describe("erp.Person")["meaning"])
print([(item["status"], item["sequence"]) for item in in_force(s.statements(subject="erp.Person"))])
tr.abort()
```

Output:

```text
A contact at a customer company
[('accepted', 2)]
```

The proposal, its acceptance and the replacement were written in one commit, at positions 0 to 2 of it, and
the replacement supersedes the acceptance, so one statement is in force and the model says "A contact at a
customer company". If the replacement had been written first in key order, the result would be the same:
supersession is a fact stored in the data, and the order of application is the commit order, which every
process that opens this version reads alike. That is a property of the design, and it is tested by
forcing identifiers that sort in the opposite order of their commits.

## Qualifiers

Sometimes a word has two correct meanings. "Revenue" of a retail unit is invoiced sales; of a projects unit it
is recognised revenue. The obvious fixes are both wrong. Choosing one meaning makes the model false for half
the company. Storing both in a free-text note lets a program, or an agent, pick whichever it reads first.

A statement may carry **qualifiers**, a map that scopes where it holds. A read may pass the qualifiers that
apply to it: the statements whose qualifiers are a subset of those given compose after the unqualified ones,
the most specific last. A read without qualifiers sees the unqualified statements only, as before.

```python
def accepted(kind, subject, value, **qualifiers):
    proposal = db.run(lambda tr: semantic(tr).propose(kind, subject, value, qualifiers=qualifiers or None),
                      attribution={"agent": "ann"})
    return db.run(lambda tr: semantic(tr).accept(proposal), attribution={"agent": "carla"})

retail = {"en": "The invoiced amount of the sale, taxes excluded"}
projects = {"en": "The contract value of the sale, over its whole term"}
accepted("definition", "erp.Opportunity.amount", retail, business_unit="retail")
accepted("definition", "erp.Opportunity.amount", projects, business_unit="projects")

tr = db.new_transaction()
s = semantic(tr)
def amount_meaning(**qualifiers):
    described = s.describe("erp.Opportunity", qualifiers=qualifiers or None)
    return next(a["meaning"] for a in described["attributes"] if a["name"] == "amount"), described.get("conflicts")

print(amount_meaning())
print(amount_meaning(business_unit="retail"))
print(amount_meaning(business_unit="projects"))
tr.abort()
```

Output:

```text
('The amount of the sale if it is won', None)
('The invoiced amount of the sale, taxes excluded', None)
('The contract value of the sale, over its whole term', None)
```

What if two statements say different things in the same scope? The tempting rule is "last write wins", and it
is the wrong one for meaning: it would let a later, careless statement silently overturn an earlier, careful
one with no one noticing. Two accepted statements in force with the same subject, the same kind, the same
specificity and different values are a **conflict**, whether they share a scope (two unqualified definitions, say)
or hold in different scopes of equal specificity. `describe` reports it under `conflicts`, names both statements,
and applies neither. A disagreement about what a word means is information the model's users need; resolving it
is a human act (a replacement with a reason, a retraction, or a more specific statement for the combined scope),
never a side effect of ordering. Whoever wants a new value says so with `replace`: the statement it supersedes
leaves the composition, and the history keeps both.

```python
accepted("definition", "erp.Opportunity.amount", {"en": "The amount booked in Argentina"}, country="AR")
tr = db.new_transaction()
described = semantic(tr).describe("erp.Opportunity", qualifiers={"business_unit": "retail", "country": "AR"})
print([(conflict["kind"], len(conflict["statements"])) for conflict in described["conflicts"]])
print(next(a["meaning"] for a in described["attributes"] if a["name"] == "amount"))
tr.abort()
```

Output:

```text
[('definition', 2)]
The amount of the sale if it is won
```

Each kind adds its own reading. `alt_label` and `pref_label` compose into the element's synonyms and label;
`hidden_label` matches a term in `check_answerable` and is never shown; `scope_note`, `example`, `value_meaning`
(the meaning of one value of an enumeration, `erp.Opportunity.stage=won`), `mapping`, `origin` and the others are
returned by `describe` under `notes`; a `defined_concept` adds a read-only attribute evaluated from its
expression, which a query can filter on like any computed attribute.

## Agents propose, people accept

An AI agent reading the model will find definitions that are wrong, missing or unclear, and it is useful for it
to say so. The obvious design lets it write. The danger is not malice, it is scale: an agent that can change
what "revenue" means can change the answer to every question asked after, and the person who asks does not see
the change.

So the agent interface has exactly one write, `propose`, which writes a statement with `status: proposed` under
the agent's own attribution. Acceptance is outside its reach: the server always writes the attribution it was
started with (`agent`, `on_behalf_of`), so an agent using it cannot present itself as a person. A proposal
changes nothing anyone reads until a person accepts it.

```python
from proto_db.agent import operations

operations.propose(db, {"kind": "alt_label", "subject": "erp.Opportunity", "value": {"en": "deal"},
                        "reason": "the sales team says 'deal'; found in 14 titles"},
                   attribution={"agent": "claude", "on_behalf_of": "ann", "activity": "propose"})
tr = db.new_transaction(attribution={"agent": "claude", "on_behalf_of": "ann"})
s = semantic(tr)
[proposed] = s.statements(kind="alt_label", status="proposed")
print(proposed["status"], proposed["subject"])
try:
    s.accept(proposed["id"])
except ProtoValidationError as error:
    print("refused:", str(error).split(": ", 1)[-1])
tr.abort()
space.close()
```

Output:

```text
proposed erp.Opportunity
refused: the acceptance policy refuses this statement
```

The same interface lets the agent reuse what people already verified. A `verified_query` statement in force holds a
question and the query tree that answers it; the agent lists them with `verified_queries(type)` and runs one by
reference, `query({"verified": id})`, under the same screening as any query it writes itself: a verified query
that reads a personal or secret attribute is not offered and is not run. `describe` also says in plain sentences
what the roles and rules of a type state ("Each Order has exactly one customer: a Customer."). Those sentences are
derived from the catalog every time and never stored, so a label a statement adds shows in the next one.

Who may accept is a **policy**, not a format question, so the engine provides a hook, `accept_policy(statement,
attribution) -> bool`, evaluated when an acceptance, a replacement or a retraction is made. The default accepts
only when the attribution has no `on_behalf_of`, that is, when a person acts for themselves. An organisation
with a review board replaces it with one that reads its own roster.

The honest limit, stated where it is relevant: attribution is declared and not authenticated, so this policy
**guards against mistakes, not adversaries**. A program that writes `{"agent": "carla"}` into its own
transaction is believed. The policy keeps an agent that follows the interface from accepting its own proposal,
which is the failure that actually happens. It becomes a security boundary only when something outside the
database proves who is writing, and the design lists access control as a separate question rather than
pretending this hook is it.

Next: [10. Rules and reports](10-rules-and-reports.md)
