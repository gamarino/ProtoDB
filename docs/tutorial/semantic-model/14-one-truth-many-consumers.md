# 14. One truth, many consumers

Chapter 0 opened with three programs that gave three different "pipelines", each correct by its own copy of the
definition. Every chapter since has built one piece of the alternative: definitions stated once in the model
(chapters 1 to 3), rules with a stated strength (4 and 10), changes of meaning that carry their author (9), answers
computed as one query with the version they read (8), history that never forgets (7). This chapter puts the pieces
together on the question chapter 0 left open, **what is revenue?**, and runs the experiment that tells a source of
truth from a collection of copies: **change one business definition once, and watch every consumer follow**.

The [consumers](glossary.md#consumer) are the ones a real company has: a program's query, an attribute every program reads, an AI agent
working through the [agent interface](glossary.md#agent-interface), a [verified query](glossary.md#verified_query)
the sales team runs every week, the [verbalization](glossary.md#verbalization) a person reads, an
[audit](glossary.md#audit) finance runs, and the [commit report](glossary.md#commit-report) of every write. None of
them is told about the change. Then the chapter asks history what the definition was before, who changed it and
why, and ends with a checklist for your own model: is it the source of truth, or one more copy?

## Revenue enters the model

Two users own five deals; deal 2 is won and has a close date, deal 3 is won without one, deal 5 is lost. The
`erp_forecast` module (chapter 5) adds the close date:

```python
from datetime import date
from decimal import Decimal

from proto_db import MemoryStorage, ObjectSpace, ProtoValidationError
from proto_db.agent import operations
from proto_db.semantic import semantic

space = ObjectSpace(MemoryStorage())
db = space.new_database("erp")
db.run(lambda tr: tr.install_module("erp_model"), attribution={"agent": "carla"})
db.run(lambda tr: tr.install_module("erp_forecast"), attribution={"agent": "carla"})

def load(tr):
    s = semantic(tr)
    ann = s.create("erp.User", login="ann", name="Ann Lee")
    bob = s.create("erp.User", login="bob", name="Bob Ruiz")
    pat = s.create("erp.Person", name="Pat Doe", company="Globex")
    sales = s.create("erp.Group", name="sales")
    for user in (ann, bob):
        s.relate("erp.Membership", user=user, group=sales)
    deals = []
    for number, owner, amount, stage, closed in ((1, ann, "12000", "proposal", None),
                                                 (2, ann, "3000", "won", date(2026, 10, 2)),
                                                 (3, bob, "8000", "won", None), (4, bob, "5000", "lead", None),
                                                 (5, bob, "4000", "lost", None)):
        dated = {"close_date": closed} if closed else {}
        deals.append(s.create("erp.Opportunity", number=number, title=f"deal {number}", amount=Decimal(amount),
                              stage=stage, owner=owner, contact=pat, **dated))
    return ann, bob, sales, deals

ann, bob, sales, deals = db.run(load, attribution={"agent": "loader", "source": "crm-import"})
print(operations.check_answerable(db, ["deal", "revenue"])["unmatched"])
```

Output:

```text
['revenue']
```

As in chapter 0, the model does not know "revenue", and that is the finding. The fix is not a formula in a report;
it is a definition in the model. The sales team's understanding is "a deal counts as revenue unless it is lost".
Carla records it as two [defined concepts](glossary.md#defined_concept) (chapter 9): `booked`, on the opportunity,
says which deals count; `revenue`, on the user, sums their amounts and has a meaning in words. The finance team
adds, as a [data module](glossary.md#data-module) (chapter 12), an audited rule over the concept, and Carla records
the weekly question as a verified query:

```python
SALES_SAYS = ["!=", ["attr", "stage"], ["const", "lost"]]

def define_revenue(tr):
    s = semantic(tr)
    def agree(kind, subject, value):
        return s.accept(s.propose(kind, subject, value), reason="the sales team's definition")
    concept = agree("defined_concept", "erp.Opportunity.booked", SALES_SAYS)
    agree("defined_concept", "erp.User.revenue", ["sum", "opportunities", ["attr", "amount"], ["attr", "booked"]])
    agree("definition", "erp.User.revenue", {"en": "The total amount of the user's booked deals"})
    return concept

booked_definition = db.run(define_revenue, attribution={"agent": "carla"})

DATED = {"name": "booked_dated", "scope": "entity", "enforced": False, "level": "audited",
         "meaning": "A booked deal has a close date",
         "expression": {"ast": ["or", ["not", ["attr", "booked"]], ["not", ["is_missing", ["attr", "close_date"]]]]}}
finance = db.run(lambda tr: semantic(tr).extend("erp.Opportunity", module="finance", elements=[DATED]),
                 attribution={"agent": "dana"})
db.run(lambda tr: semantic(tr).accept(finance), attribution={"agent": "carla"})

WEEKLY = {"question": "What is the revenue of each member of the sales group?",
          "tree": {"from": ["via", ["cell", sales.name], "memberships", "user"], "select": ["login", "revenue"],
                   "order_by": [[["attr", "login"], "asc"]]}}
db.run(lambda tr: semantic(tr).accept(semantic(tr).propose("verified_query", "erp.User", WEEKLY)),
       attribution={"agent": "carla"})
print(operations.check_answerable(db, ["deal", "revenue"])["unmatched"])
```

Output:

```text
[]
```

Now the model knows the word. Notice what was *not* written: no program has the condition `stage != 'lost'` in
it. The concept is stated once, `revenue` is built on `booked` rather than repeating its condition, and the finance
rule names `booked` too.

## Every consumer, read the same way

`consumers()` asks each consumer the question it exists for, and prints one line per consumer. Each line reads
the model; none holds a copy of the definition:

```python
DEALS = ["via", ["cell", sales.name], "memberships", "user", "opportunities"]
BY_OWNER = {"from": DEALS, "where": ["attr", "booked"], "aggregate": ["sum", ["attr", "amount"]],
            "group_by": [["attr", "owner", "login"]], "order_by": [["aggregate", "desc"]]}

def consumers():
    lines = {}
    tr = db.new_transaction()
    s = semantic(tr)
    lines["program query"] = [tuple(row["group"]) + (row["sum"],) for row in s.query(BY_OWNER)["rows"]]
    lines["user attribute"] = {"ann": s.get(ann).revenue, "bob": s.get(bob).revenue}
    lines["verbalization"] = [line for line in s.verbalization("erp.Opportunity") if "booked" in line]
    tr.abort()
    answer = operations.query(db, {"from": DEALS, "where": ["attr", "booked"],
                                   "aggregate": ["sum", ["attr", "amount"]]}, checked=True)
    lines["agent query"] = (answer["rows"], [caveat["rule"] for caveat in answer.get("caveats", ())])
    [weekly] = operations.verified_queries(db, "erp.User")
    weekly_rows = operations.query(db, {"verified": weekly["id"]})["rows"]
    lines["verified query"] = [tuple(row["values"].values()) for row in weekly_rows]
    described = operations.describe(db, "erp.Opportunity")
    lines["agent describe"] = next(a["expression"]["ast"] for a in described["attributes"] if a["name"] == "booked")
    report = db.run(lambda tr: semantic(tr).audit("erp.Opportunity.booked_dated"), attribution={"agent": "dana"})
    lines["finance audit"] = f"{report['checked']} checked, {len(report['violators'])} violate"
    db.run(lambda tr: semantic(tr).update(deals[0], title="deal 1, follow-up"), attribution={"agent": "ann"})
    tr = db.new_transaction()
    lines["commit report"] = [(r["rule"], len(r["violators"])) for r in semantic(tr).commit_report()]
    tr.abort()
    return lines

before = consumers()
for consumer, line in before.items():
    print(f"{consumer:15} {line}")
```

Output:

```text
program query   [('ann', Decimal('15000')), ('bob', Decimal('13000'))]
user attribute  {'ann': Decimal('15000'), 'bob': Decimal('13000')}
verbalization   ['Rule booked_dated (audited): A booked deal has a close date.']
agent query     ([{'sum': '28000'}], ['erp.Opportunity.booked_dated'])
verified query  [('ann', '15000'), ('bob', '13000')]
agent describe  ['!=', ['attr', 'stage'], ['const', 'lost']]
finance audit   5 checked, 3 violate
commit report   [('erp.Opportunity.booked_dated', 1)]
```

Read the lines as a manager would. Ann's revenue is 15000 (deal 1, still a proposal, and deal 2); Bob's is 13000
(deals 3 and 4); the lost deal counts nowhere. The agent's query returns the same total with a caveat naming the
finance rule, because the rule reads `booked`, which the query filters on. The finance audit finds three booked
deals without a close date, and the write to deal 1 (a title change) is reported, because deal 1 counts as booked
and has no date.

## A proposal changes nothing

Finance disagrees with sales: revenue is recognised when a deal is won, not while it is open. Dana asks the
company's agent to raise it. The agent can only [propose](glossary.md#propose): the interface writes a statement
`proposed` under the agent's own attribution, on behalf of Dana:

```python
FINANCE_SAYS = ["==", ["attr", "stage"], ["const", "won"]]
proposal = operations.propose(db, {"kind": "defined_concept", "subject": "erp.Opportunity.booked",
                                   "value": FINANCE_SAYS,
                                   "reason": "finance: revenue is recognised when a deal is won"},
                              attribution={"agent": "claude", "on_behalf_of": "dana"})
after_proposal = consumers()
print("every consumer unchanged:", all(after_proposal[name] == before[name] for name in before))
```

Output:

```text
every consumer unchanged: True
```

The proposal is in the database, attributed and visible to anyone who lists the statements, and it changes nothing
anyone reads. That is the safety of chapter 9 at work: an agent's suggestion, however reasonable, does not move a
single figure until a person accepts responsibility for it.

## The change, once

Carla reviews the proposal with finance and makes the change: one [replacement](glossary.md#replace) of the
statement in force, with the reason, and the withdrawal of the agent's proposal, which the replacement settles. One
commit, by one person, about one definition:

```python
def change(tr):
    s = semantic(tr)
    new = s.replace(booked_definition, FINANCE_SAYS,
                    reason="finance: revenue is recognised when a deal is won, not while it is open")
    s.withdraw(proposal["id"], reason="applied by the replacement of the definition of booked")
    return new

changed_at = db.history()[0]
db.run(change, attribution={"agent": "carla"})
after = consumers()
for consumer, line in after.items():
    print(f"{consumer:15} {'(same)' if line == before[consumer] else line}")
```

Output:

```text
program query   [('bob', Decimal('8000')), ('ann', Decimal('3000'))]
user attribute  {'ann': Decimal('3000'), 'bob': Decimal('8000')}
verbalization   (same)
agent query     ([{'sum': '11000'}], ['erp.Opportunity.booked_dated'])
verified query  [('ann', '3000'), ('bob', '8000')]
agent describe  ['==', ['attr', 'stage'], ['const', 'won']]
finance audit   5 checked, 1 violate
commit report   []
```

Every consumer that depends on what revenue *is* moved, and none was edited, redeployed or told. The program's
query and the user attribute now give Ann 3000 and Bob 8000. The agent's answer and the sales team's verified query
follow, because they run the same engine over the same model. The agent's `describe` shows the new condition, so
the next question an agent writes is written against it. The finance audit finds one violator (deal 3, won with no
date) instead of three, and the same title change to deal 1 no longer breaks the rule, because deal 1 no longer
counts as booked.

One consumer printed `(same)`, and that is correct: the verbalization says "A booked deal has a close date", and
that sentence is as true after the change as before, because it *names* the concept instead of restating its
condition. A sentence that had copied the condition ("a deal that is not lost has a close date") would now be false.
The same discipline made the change cheap: `revenue` and the finance rule refer to `booked`, so replacing one
statement moved all of them.

## What did not change: the past

A source of truth that rewrote its past would be a worse one. The data did not change (no deal was rewritten), and
every earlier answer can be reproduced exactly. Last month's report kept the version reference its answer carried
(chapter 8); re-running it gives last month's figure, not today's:

```python
today = operations.query(db, BY_OWNER)
old = db.snapshot_at(changed_at)                # the version the last report read, before the change
as_reported = operations.query(db, {**BY_OWNER, "as_of": semantic(old).version()["ref"]})
print("today:       ", today["rows"])
print("as reported: ", as_reported["rows"], "at version", as_reported["version"]["number"])
```

Output:

```text
today:        [{'group': ['bob'], 'sum': '8000'}, {'group': ['ann'], 'sum': '3000'}]
as reported:  [{'group': ['ann'], 'sum': '15000'}, {'group': ['bob'], 'sum': '13000'}] at version 12
```

The report of last month still says 28000 in total, and is still right: it answered "what is revenue?" as the model
defined it then. The difference between the two lines is not an error to reconcile; it is a change of definition,
and the next section finds it.

## Ask the model: what was revenue, who changed it, and why?

A board member asks why revenue fell from 28000 to 11000 between two reports, with no deal lost in between. The
obvious investigation is to compare the two reports' SQL, or to ask around. The model answers it directly: what
`booked` meant at each version, and every statement about it, with its author, on whose behalf, and the reason:

```python
def booked_at(session):
    return next(a["expression"]["ast"] for a in session.describe("erp.Opportunity")["attributes"]
                if a["name"] == "booked")

tr = db.new_transaction()
s = semantic(tr)
print("before:", booked_at(semantic(old)))
print("now:   ", booked_at(s))
authors = {entry.version: entry.attribution for entry in db.history()}
for item in s.statements(subject="erp.Opportunity.booked"):
    who = authors[item["transaction"]]
    print(f"  v{item['transaction']} {item['status']:10} by {who['agent']:6} for {who.get('on_behalf_of') or '-':5}",
          "|", item["reason"])
tr.abort()
```

Output:

```text
before: ['!=', ['attr', 'stage'], ['const', 'lost']]
now:    ['==', ['attr', 'stage'], ['const', 'won']]
  v4 proposed   by carla  for -     | None
  v4 accepted   by carla  for -     | the sales team's definition
  v10 proposed   by claude for dana  | finance: revenue is recognised when a deal is won
  v13 accepted   by carla  for -     | finance: revenue is recognised when a deal is won, not while it is open
  v13 superseded by carla  for -     | applied by the replacement of the definition of booked
```

The answer has everything the board member needs and nothing anyone had to remember: the old and the new
definition, the sales team's definition as Carla first recorded it, the agent's proposal on Dana's behalf with
finance's reason, Carla's replacement with the reason that justifies the drop, and the withdrawal that closed the
proposal. "Revenue fell" was a change of definition at a known version,
made by a named person for a stated reason.

> **The copy that drifts.** Somewhere in every company there is a copy of a definition that nobody remembers
> making: a formula in a board deck's spreadsheet, a line in an agent's prompt ("revenue is the sum of the deals that
> are not lost"), a filter in a dashboard. It was right the day it was written. After this chapter's change it is
> wrong, it still runs, and it cannot tell. Checked against the model, it is caught at once:

```python
def board_deck(session):                       # the deck's formula, copied from the sales team in March
    return sum(o.amount for user in (ann, bob) for o in session.get(user).opportunities if o.stage != "lost")

tr = db.new_transaction()
s = semantic(tr)
model = s.get(ann).revenue + s.get(bob).revenue
print("the deck:", board_deck(s), "| the model:", model, "| the deck is stale:", board_deck(s) != model)
tr.abort()
```

Output:

```text
the deck: 28000 | the model: 11000 | the deck is stale: True
```

> The cure is not to update the deck's formula, which would make it a correct copy until the next change. It is to
> have the deck ask the model (`revenue`, or the verified query), so that there is no formula to update.

## What this release does not do yet

Two gaps found while writing this chapter are stated here rather than hidden; both are reported for repair.

**A concept that another statement describes cannot be replaced.** Above, `booked` has no meaning of its own in
words: its condition is its definition, and the meaning is stated on `revenue`. That is deliberate. In this release,
once a statement describes a defined concept (a `definition`, for instance), the concept can no longer be replaced: the
replacement is refused, because the composition meets the describing statement before the replaced concept exists
again. A second concept, described in words, shows it:

```python
import re

def describe_then_replace(tr):
    s = semantic(tr)
    concept = s.accept(s.propose("defined_concept", "erp.Opportunity.large",
                                 [">=", ["attr", "amount"], ["const", 10000]]))
    s.accept(s.propose("definition", "erp.Opportunity.large", {"en": "A deal worth at least 10000"}))
    return concept

large = db.run(describe_then_replace, attribution={"agent": "carla"})
try:
    db.run(lambda tr: semantic(tr).replace(large, [">=", ["attr", "amount"], ["const", 20000]], reason="raised"),
           attribution={"agent": "carla"})
except ProtoValidationError as error:
    print("refused:", re.sub(r"#[0-9a-f]{32}", "#...", str(error)))
```

Output:

```text
refused: The statement stmt#... is about 'erp.Opportunity.large', which is not an element of the model
```

Until it is repaired, the change of such a concept is made in one commit that retracts the describing statement,
replaces the concept and states the meaning again.

**A structural rule should not read a concept.** The finance rule above is `audited`: it reports and refuses
nothing. Had it been promoted to structural, a later replacement of `booked` would make the rule stricter on the
stored deals without the audit every other stricter change needs (chapters 4, 6 and 13): the replacement is not
audited against the structural rules that read the concept. Until that is repaired, keep a rule that reads a defined
concept operational, and promote only rules over stored fields.

And the three limits of chapter 0 hold here as everywhere: the attribution above is what each writer declared, not
a proof of who they are; the audited rule reports deals without a date and stores them anyway; and a stage typed
wrong is a fact no rule covers.

## Checklist: is my model the source of truth?

Each question can be answered by asking the model, which is the point.

1. **Is every term people use in the model?** `check_answerable` with the words of real questions finds no unknown
   term, or every unknown term is a known gap with a proposal (chapters 0 and 9).
2. **Is every definition stated once?** Computed values and concepts are declared in the model, and consumers read
   them by name; no query, report, prompt or form restates a condition (chapters 3, 9 and this one).
3. **Is every number one query with a version?** Reports and agents compute in the engine, not in the caller, and
   keep the version reference their answer carried (chapters 7 and 8).
4. **Does every consumer read instead of copy?** Forms read `describe_enumeration`, agents read `describe` and the
   verbalization, the weekly questions are verified queries (chapters 9 and 13).
5. **Does every rule say how strongly it holds?** Each rule has a level; nothing is believed structural that is
   not; a stricter rule took effect only after an audit (chapters 4, 6, 10 and 13).
6. **Is every change of meaning attributed, with a reason?** Statements, never edits; renames are migrations that
   keep the old names as aliases (chapters 9 and 11).
7. **Do agents propose and people accept?** The acceptance policy is in force, and no agent's attribution is
   accepted as a person's (chapter 9).
8. **Do values without a home have one?** Undeclared values are notes or a data module, not a side spreadsheet
   (chapter 12).
9. **Do you know what the model is not authoritative for?** Declared attribution, operational rules that report,
   facts no rule covers (chapter 0), and the gaps of the release you run (this chapter).

If a question gets "no", the fix is the same each time: put that truth into the model, once, and make the copy
read it.

## Exercises

**1.** Finance refines the definition again: a deal is booked when it is won *and* dated. Make the change and
predict Ann's and Bob's revenue and the finance audit before reading them.

<details>
<summary>Solution</summary>

The statement in force is Carla's replacement; it is replaced in turn. Deal 2 is won and dated (Ann, 3000); deal 3
is won without a date, so it stops counting (Bob, 0: a sum over no deal). The audit can no longer find a booked deal
without a date: the rule now follows from the definition itself.

```python
from proto_db.semantic.statements import in_force

tr = db.new_transaction()
[current] = in_force(semantic(tr).statements(subject="erp.Opportunity.booked"))
tr.abort()
WON_AND_DATED = ["and", FINANCE_SAYS, ["not", ["is_missing", ["attr", "close_date"]]]]
db.run(lambda tr: semantic(tr).replace(current["id"], WON_AND_DATED, reason="finance: dated wins only"),
       attribution={"agent": "carla"})
now = consumers()
print(now["user attribute"], "|", now["finance audit"])
```

Output:

```text
{'ann': Decimal('3000'), 'bob': 0} | 5 checked, 0 violate
```

</details>

**2.** An agent is asked "what is revenue?" by someone who has never heard of the model. What does the agent
interface give it to answer with, without reading any code?

<details>
<summary>Solution</summary>

`check_answerable` finds the term and where it lives; `describe` gives its meaning in words and the expression the
engine evaluates, and the expression names `booked`, whose own definition `describe` gives too:

```python
[match] = operations.check_answerable(db, ["revenue"])["matches"]["revenue"]
user = operations.describe(db, match["type_name"])
revenue = next(a for a in user["attributes"] if a["name"] == "revenue")
print(match["type_name"], "|", revenue["meaning"], "|", revenue["expression"]["ast"])
deal = operations.describe(db, "erp.Opportunity")
print("booked:", next(a["expression"]["ast"] for a in deal["attributes"] if a["name"] == "booked"))
```

Output:

```text
erp.User | The total amount of the user's booked deals | ['sum', 'opportunities', ['attr', 'amount'], ['attr', 'booked']]
booked: ['and', ['==', ['attr', 'stage'], ['const', 'won']], ['not', ['is_missing', ['attr', 'close_date']]]]
```

</details>

**3.** Deal 3's close date arrives: 2026-11-28. Which consumers move, and which do not? Decide before running it.

<details>
<summary>Solution</summary>

This is a change of *data*, not of meaning. Under the definition of exercise 1, deal 3 now counts, so Bob's revenue
moves from 0 to 8000; the audit stays at no violator, since a booked deal is dated by definition; and the definition
and its history do not move at all: no statement is written.

```python
statements_before = len(semantic(db.new_transaction()).statements())
db.run(lambda tr: semantic(tr).update(deals[2], close_date=date(2026, 11, 28)), attribution={"agent": "bob"})
now = consumers()
print(now["user attribute"], "|", now["finance audit"])
print("new statements:", len(semantic(db.new_transaction()).statements()) - statements_before)
space.close()
```

Output:

```text
{'ann': Decimal('3000'), 'bob': Decimal('8000')} | 5 checked, 0 violate
new statements: 0
```

</details>

This is the end of the tutorial. The [glossary](glossary.md) collects every term it used, and the
[README](README.md) lists the chapters again.
