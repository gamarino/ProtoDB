# 9. Statements and attribution

A source of truth is only as trustworthy as its history. Chapters 1 to 7 changed the model by installing code
modules, and chapter 7 showed that every earlier version stays readable. But most of what changes in a living model
is not structure. It is what the words mean: that "amount" is the contract value for one business unit and the
list price for another; that a rule has an exception for one customer; that a question an analyst got right last
quarter should be asked again the same way. If those changes are made in a wiki, a code comment or an agent's
prompt, the model stops being where the meaning lives. If they are made in the model without a record of who made
them, the model becomes a source of truth nobody can audit. This chapter is about putting them in the model, and
about the question every one of them eventually raises: *who said so, when, and why?*

Two mechanisms answer it. **[Attribution](glossary.md#attribution)** is a small record on every commit: who acted,
on whose behalf, doing what, from what source. A **[statement](glossary.md#statement)** is an attributed record
about one element of the model (a definition, a synonym, an exception to a rule, a migration), which people
[propose](glossary.md#propose), [accept](glossary.md#accept), [replace](glossary.md#replace) or
[retract](glossary.md#retract), and which is never edited or deleted (principle [E1](glossary.md#e1-e6)). Every
change of meaning in the rest of this tutorial, chapter 14's included, is one of them. (An installed module is
not: it records only which module declared what, chapter 5.)

The design is the [evolving semantic model](../../superpowers/specs/2026-11-30-semantic-model-evolution-design.md),
sections 4 and 5. The data is one deal, loaded by an import that declares where it came from:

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
vocabulary, attached to the version the commit produces. (In PROV, the `agent` is whoever acted: a person, a
program or an AI agent. The tutorial's attributions name people, such as Carla and Ann, and programs, such as an
import or an AI assistant, with the same key; `on_behalf_of` says for whom an agent acted.) The origin of any value is then found from the version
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
hook, and chapter 16 adds the check to the database itself: a commit made with a key also records who presented it,
beside what was declared ([16. Who may see what, and who answers for it](16-who-may-see-what.md)).

**It records who acted for whom.** `on_behalf_of` exists for the case this feature was written for: an AI
agent writing a proposal for a person. The two names are different facts, and a trail that kept one would lose
the one a reviewer needs.

**Who wrote a statement: a field, not a lookup.** A statement records the version its commit produced (`transaction`)
and a copy of that commit's attribution (`attribution`), written by the engine at commit. So "who changed this
meaning?" is a field read, `statement["attribution"]`, and every later chapter reads it that way. The copy cannot
disagree with the commit: the writer declares the attribution once, for the commit, and the engine copies it into
each statement the commit writes. (Two cases read `None`: a statement still pending in an open transaction, which has
no commit yet, and a record written before the field existed, whose author is the attribution of its commit in
`db.history()`.) The agent interface answers the same question for a subject with its `history` operation,
`operations.history(db, subject)`, which chapter 15 shows from an AI agent's server; a Python program may call it
too.

## Six mechanisms or one

Meaning needs its own history. Consider what a growing model wants to record, and what the obvious design
builds for each:

| What is recorded | The obvious mechanism |
|---|---|
| a refinement of what a term means (its scope, an example, a synonym) | a text field on the element, edited in place |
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

Five acts write statements, and each is a new record, never an edit of an old one:

| Act | Writes | Effect on what readers see |
|---|---|---|
| `propose(kind, subject, value)` | a statement `proposed` | none, until accepted |
| `accept(id, reason=)` | a statement `accepted` that supersedes the proposal | the value is in force |
| `replace(id, value, reason=)` | a statement `accepted` that supersedes the one in force | the new value is in force |
| `retract(id, reason=)` | a statement `retracted` that supersedes the one in force | the composition is as if it had never been accepted |
| `withdraw(id, reason=)` | a statement `superseded` that supersedes an open proposal | none: the proposal is closed without being accepted |

`retract` and `withdraw` are easy to confuse, and the difference is what was in force: a retraction takes back an
accepted statement (it changes what readers see), a withdrawal closes a proposal nobody accepted (it changes
nothing anyone reads, so it needs no acceptance policy). In the list of statements a withdrawal is the row with the
status `superseded`, whose `supersedes` names the proposal:

```python
second = db.run(lambda tr: semantic(tr).propose("definition", "erp.Opportunity", {"en": "Any deal, signed or not"}),
                attribution={"agent": "ann"})
db.run(lambda tr: semantic(tr).withdraw(second, reason="too vague; the accepted meaning stands"),
       attribution={"agent": "ann"})
tr = db.new_transaction()
for item in semantic(tr).statements(subject="erp.Opportunity"):
    print(f"{item['status']:10} supersedes the second proposal: {item['supersedes'] == second}")
print(semantic(tr).describe("erp.Opportunity")["meaning"])
tr.abort()
```

Output:

```text
proposed   supersedes the second proposal: False
accepted   supersedes the second proposal: False
proposed   supersedes the second proposal: False
superseded supersedes the second proposal: True
A possible sale: from the first qualified contact until it is won or lost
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

replacement = db.run(define_then_replace, attribution={"agent": "carla"})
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

The edge case is undoing a change. The obvious undo is to edit the statement back, or delete the replacement;
either would make the model's history say something that was never true ("the meaning was always 'A contact'").
A **retraction** is a new statement, with a reason, that supersedes the one it retracts; retracting a replacement
brings back the statement it replaced, and the history keeps all of them:

```python
db.run(lambda tr: semantic(tr).retract(replacement, reason="'customer company' excludes suppliers' contacts"),
       attribution={"agent": "carla"})
tr = db.new_transaction()
s = semantic(tr)
print(s.describe("erp.Person")["meaning"])
print([item["status"] for item in s.statements(subject="erp.Person")])
tr.abort()
```

Output:

```text
A contact
['proposed', 'accepted', 'accepted', 'retracted']
```

Four statements, none edited: each still carries the status it was written with, and what closed it is the
statement that supersedes it (the acceptance closes the proposal, the replacement the acceptance, the retraction
the replacement). The meaning in force is the accepted one again, and anyone who asks "why did the meaning go
back?" finds the retraction's reason.

## Qualifiers

Sometimes a word has two correct meanings. "Revenue" of a retail unit is invoiced sales; of a projects unit it is
recognised revenue. The obvious fixes are both wrong. Choosing one meaning makes the model false for half the
company. Storing both in a free-text comment lets a program, or an agent, pick whichever it reads first.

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

<!-- glossary-ok: note -->
**What a qualifier scopes, and what it does not.** A qualifier scopes *words*: definitions, labels, notes, what
`describe` and the verbalization say to a reader of that scope. It never changes what is stored or computed. A
query has no qualified view: it reads the stored `amount` and evaluates every expression as the unqualified model
states it, whoever asks. So the two meanings above are correct only as descriptions of *what each unit stores*: the
retail unit's deals hold the invoiced amount, the projects unit's deals hold the contract value, each written by
that unit's own process. They are not two computations over one number, and a sum across both units adds two kinds
of figure. The model should then say which kind each deal holds, as a stored field a query can filter or group by
(chapter 13's `BusinessUnit.sales_basis` is one), not leave it to the reader's scope. A metric whose *computation*
differs per unit is two defined concepts, with two names (`invoiced_revenue`, `contract_revenue`), each with its own
expression and meaning. A `defined_concept` with qualifiers is therefore refused: no query would ever compute it,
since queries read the unqualified model, and `describe` in that scope would show it as if it were in force. The
refusal says why and what to write instead:

```python
tr = db.new_transaction()
try:
    semantic(tr).propose("defined_concept", "erp.Opportunity.retail_revenue", ["attr", "amount"],
                         qualifiers={"business_unit": "retail"})
except ProtoValidationError as error:
    print(error)
tr.abort()
```

Output:

```text
Invalid statement: a defined concept takes no qualifiers: queries read the model without qualifiers, so no query would ever compute a definition scoped by them, while describe would show it as if it were in force. State the concept without qualifiers; when the computation differs by case, state one concept per case, each under its own name (for example amount_ar and amount_us); to scope what a concept means rather than how it is computed, write a definition or a scope note about it, which take qualifiers. A qualified defined concept already stored is retracted, then stated again without qualifiers.
```

A qualified `definition` or `scope_note` about a concept is fine: it scopes what the concept *means* to a reader,
which `describe` applies; only *how it is computed* takes no qualifiers.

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

**Who "the agent" is in these chapters.** From here to chapter 14 the samples write attributions such as `{"agent":
"claude", "on_behalf_of": "ann"}`. That names an AI assistant, but the code that writes it is a Python program
holding a transaction, which may do anything the API allows: propose, and also store values an entity's type does not
declare (chapter 12) or declare migrations (chapter 11). An agent behind the server of [chapter
15](15-agent-over-the-model.md) has much less: its tools read, check and propose, and nothing else, whatever name its
attribution carries. The boundary is the **tool surface**, not the name in the attribution. When these chapters say
"an agent proposes", it is the proposal that matters; when they show "claude" doing more, it is a program acting in
the assistant's name, and the acceptance policy below is what still stops it from accepting.

```python
from proto_db.agent import operations

operations.propose(db, {"kind": "alt_label", "subject": "erp.Opportunity", "value": {"en": "prospect"},
                        "reason": "the sales team says 'prospect'; found in 14 titles"},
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
```

Output:

```text
proposed erp.Opportunity
refused: the acceptance policy refuses this statement
```

The same interface lets the agent reuse what people already verified. A
**[verified_query](glossary.md#verified_query)** statement in force holds a question and the query tree that
answers it; the agent lists them with `verified_queries(type)` and runs one by reference, `query({"verified":
id})`, under the same screening as any query it writes itself: a verified query that reads a personal or secret
attribute is not offered and is not run. Carla records the question the sales team asks every Monday, and the
agent runs it without writing a tree of its own:

```python
MONDAY = {"question": "What is the amount of the ERP licences deal?",
          "tree": {"from": ["extent", "erp.Opportunity"], "where": ["==", ["attr", "number"], ["const", 1]],
                   "aggregate": ["sum", ["attr", "amount"]]}}
monday = db.run(lambda tr: semantic(tr).accept(semantic(tr).propose("verified_query", "erp.Opportunity", MONDAY)),
                attribution={"agent": "carla"})
[offered] = operations.verified_queries(db, "erp.Opportunity")
print(offered["question"])
print(operations.query(db, {"verified": offered["id"]})["rows"])
```

Output:

```text
What is the amount of the ERP licences deal?
[{'sum': '12500'}]
```

Monday's question names its deal by a constant. A question about *any* deal declares a parameter instead: a name
and a value kind (one of the kinds a field's `value_type` takes), which the tree reads as `["param", name]` and a
reference binds with `"parameters"`. The person who verifies the question decides its parameters, so what runs is
still exactly the tree they checked:

```python
import re

BY_NUMBER = {"question": "What is the amount of a deal, by its number?", "parameters": {"number": "int"},
             "tree": {"from": ["extent", "erp.Opportunity"], "where": ["==", ["attr", "number"], ["param", "number"]],
                      "aggregate": ["sum", ["attr", "amount"]]}}
by_number = db.run(lambda tr: semantic(tr).accept(semantic(tr).propose("verified_query", "erp.Opportunity",
                                                                        BY_NUMBER)),
                   attribution={"agent": "carla"})
print(operations.query(db, {"verified": by_number, "parameters": {"number": 1}})["rows"])
for parameters in ({}, {"number": "one"}):
    try:
        operations.query(db, {"verified": by_number, "parameters": parameters})
    except ProtoValidationError as error:
        print("refused:", re.sub(r"stmt#\w+", "<id>", str(error)))
```

Output:

```text
[{'sum': '12500'}]
refused: The verified query <id> needs the parameters ['number']; it declares {'number': 'int'}
refused: The parameter 'number' takes a value of the kind 'int'; the value given is not one
```

[Chapter 15](15-agent-over-the-model.md) shows an agent listing the parameters and binding them over its server, and
how it finds the verified question that matches the one it was asked.

`describe` also says in plain sentences what the roles and rules of a type state ("Each Opportunity has exactly
one owner: a User."): the [verbalization](glossary.md#verbalization). Those sentences are derived from the catalog
every time and never stored, so a label a statement adds shows in the next one.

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

## Ask the model: what does "amount" mean here, and who decided?

A retail analyst is about to sum amounts, and asks the question every analyst should ask first: what does this
attribute mean *for my unit*, who said so, and when? The obvious answer is to ask a colleague, who remembers a
meeting. The model answers from its statements, each of which carries the attribution of its commit, without anyone's
memory:

```python
tr = db.new_transaction()
s = semantic(tr)
described = s.describe("erp.Opportunity", qualifiers={"business_unit": "retail"})
print("meaning:", next(a["meaning"] for a in described["attributes"] if a["name"] == "amount"))
[retail_rule] = [st for st in in_force(s.statements(subject="erp.Opportunity.amount", kind="definition"))
                 if st["qualifiers"] == {"business_unit": "retail"}]
proposal = next(st for st in s.statements(subject="erp.Opportunity.amount")
                if st["id"] == retail_rule["supersedes"])
print("proposed by", proposal["attribution"]["agent"], "at version", proposal["transaction"])
print("accepted by", retail_rule["attribution"]["agent"], "at version", retail_rule["transaction"])
tr.abort()
```

Output:

```text
meaning: The invoiced amount of the sale, taxes excluded
proposed by ann at version 11
accepted by carla at version 12
```

Three facts, each read from the database: the meaning in force for the scope, the person who proposed it, and the
person who accepted it, with the versions that pin both moments. The analyst who reads this knows that the figure
is "invoiced, taxes excluded", and whom to ask if that is wrong.

> **The copy that drifts.** The tempting home for a definition is a wiki page, or the paragraph of an agent's
> prompt that quotes it: "amount: the amount of the sale". It is one meaning for a word that has three, it has no
> scope, and it says nothing about who wrote it or when. A report written from it sums the projects unit's
> contract values as if they were the retail unit's invoices. In the model, the same lookup for the same word
> gives the meaning *of the reader's scope*, and the wiki's copy can be checked against it:

```python
WIKI = {"erp.Opportunity.amount": "The amount of the sale if it is won"}       # copied once, never updated

tr = db.new_transaction()
s = semantic(tr)
for unit in ("retail", "projects"):
    described = s.describe("erp.Opportunity", qualifiers={"business_unit": unit})
    model = next(a["meaning"] for a in described["attributes"] if a["name"] == "amount")
    print(f"{unit:9} the wiki agrees: {WIKI['erp.Opportunity.amount'] == model} | the model: {model}")
tr.abort()
```

Output:

```text
retail    the wiki agrees: False | the model: The invoiced amount of the sale, taxes excluded
projects  the wiki agrees: False | the model: The contract value of the sale, over its whole term
```

> The wiki was right on the day it was written, for a reader with no scope. It cannot say that it is now wrong
> for both units, and it never will; the model says so the moment someone asks.

## What this does not do

- **The attribution it teaches is not authenticated.** An attribution is what the writer declares: four text
  fields (`agent`, `on_behalf_of`, `activity`, `source`), of which `agent` is required in any attribution given.
  The engine believes it, and so does the acceptance policy ([D75](../../decisions.md), [semantic
  evolution](../../source/semantic-evolution.rst)). Authentication is a separate step: a commit made with a key
  records, beside the declared fields, who was authenticated, who answers for them and with which key; no caller
  can set those fields, and a declared `agent` that differs is kept and shown, not refused (W5,
  [D117](../../decisions.md); [16. Who may see what, and who answers for it](16-who-may-see-what.md)).
- **It does not require attribution.** A commit without one is stored, and reads `None` in the history. Nothing
  in the database refuses an unattributed write; an application that needs one on every commit checks it itself,
  for example by opening every transaction through one function that refuses to start without an attribution.
- **It attributes a commit, not a value.** Every value a commit writes has the commit's one author. Two authors
  for two values of one entity take two commits.
- **The acceptance policy is the process's, not the database's.** It is the `accept_policy` an `ObjectSpace` is
  opened with, and another process may open the same database with another one. So a stricter policy is advisory: a
  process opened with a permissive one accepts anything, a change of the model made as data included (chapter 12),
  and no process can tell. Keep acceptances in the processes that hold the policy. It sees acceptances, replacements
  and retractions only: `propose` and `withdraw` never reach it, so any writer may withdraw an open proposal. A
  withdrawal is itself a statement with its writer's attribution, so `statements` lists who withdrew what; a regular
  review of that list is the only check.
- **A conflict is reported, not prevented.** Accepting a statement that disagrees with one in force at the same
  specificity is not refused. `describe` names both under `conflicts` and applies neither, until a person resolves
  it. For a `defined_concept` that means the attribute is gone: `describe` omits it, and a query that names it is
  refused. The refusal says why: it names the conflicting statements and the two ways out, a replacement with a
  reason or a retraction (decision D130), and `check_query` reports the same as a `not_computed` error. Read
  `conflicts` after an acceptance, so that the first to learn of a conflict is not a query. Two acceptances at the same moment collide at commit, so one runs again and becomes the second
  statement of a reported conflict, never a silent overwrite.
- **A statement is not an RDF statement.** In RDF a statement is a triple. Here it is an attributed, versioned
  record about one element of the model, with qualifiers, closer to a Wikidata statement or a nanopublication.
- **A qualifier scopes words, never computation.** Queries read the unqualified model whoever asks, so a qualified
  definition describes what a unit stores; it does not change any figure a query computes.

## Exercises

**1.** Ann's agent proposed the synonym "prospect" above. Is "prospect" a synonym of the opportunity now? Answer
from the model, then accept the proposal as a person and ask again.

<details>
<summary>Solution</summary>

A proposal changes nothing anyone reads, so the synonym is not in `describe` until a person accepts it. Carla,
acting for herself, satisfies the default acceptance policy:

```python
def synonyms():
    tr = db.new_transaction()
    found = semantic(tr).describe("erp.Opportunity")["synonyms"]
    tr.abort()
    return found

print("before:", synonyms())
db.run(lambda tr: semantic(tr).accept(proposed["id"], reason="the sales team's word"), attribution={"agent": "carla"})
print("after: ", synonyms())
```

Output:

```text
before: ['deal']
after:  ['deal', 'prospect']
```

"deal" was declared by the code module (`erp_model`); "prospect" joins it only with the acceptance, and the
type's `provenance` now lists the accepting statement after the modules, so "who made 'prospect' a synonym?" has
an answer.

</details>

**2.** Resolve the conflict that the scope `{"business_unit": "retail", "country": "AR"}` showed above, so that a
reader with both qualifiers gets one meaning. Which statement do you write, and why not "last write wins"?

<details>
<summary>Solution</summary>

The two statements disagree at equal specificity, so neither applies. A statement *more* specific than both, for
the combined scope, composes after them and settles the question for that scope without changing either unit's
meaning anywhere else:

```python
accepted("definition", "erp.Opportunity.amount", {"en": "The invoiced amount of a retail sale in Argentina"},
         business_unit="retail", country="AR")
tr = db.new_transaction()
described = semantic(tr).describe("erp.Opportunity", qualifiers={"business_unit": "retail", "country": "AR"})
print(described.get("conflicts"), "|", next(a["meaning"] for a in described["attributes"] if a["name"] == "amount"))
tr.abort()
```

Output:

```text
None | The invoiced amount of a retail sale in Argentina
```

"Last write wins" would have resolved it too, silently, in favour of whichever statement happened to commit
second; the resolution above is a decision someone made, with an author and a version.

</details>

**3.** A commit with no attribution changed the deal's amount (version 4, at the start of the chapter). What does
the model say about who made that change, and what does it *not* say?

<details>
<summary>Solution</summary>

```python
print(next(entry.attribution for entry in db.history() if entry.version == 4))
space.close()
```

Output:

```text
None
```

`None`: the commit declared nothing, and the database does not invent an author. It does not say that nobody
changed the deal, only that the change is unattributed. And for an attributed commit, it says what the writer
declared, not who the writer was: attribution is declared, not authenticated.

</details>

Next: [10. Rules and reports](10-rules-and-reports.md)
