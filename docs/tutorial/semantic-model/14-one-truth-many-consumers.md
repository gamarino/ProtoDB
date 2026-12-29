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
Carla records it as two [defined concepts](glossary.md#defined_concept) (chapter 9), each with a meaning in words:
`booked`, on the opportunity, says which deals count; `revenue`, on the user, sums their amounts. The finance team
adds, as a [data module](glossary.md#data-module) (chapter 12), an audited rule over the concept, and Carla records
the weekly question as a verified query. (Revenue is not chapter 0's pipeline: the pipeline is a forecast, the
amount of every deal not lost, kept by `erp_model`'s code; revenue is what the company counts as earned, and which
deals it counts is the decision this chapter changes. Two words, two definitions, and the model keeps both.)

```python
SALES_SAYS = ["!=", ["attr", "stage"], ["const", "lost"]]

def define_revenue(tr):
    s = semantic(tr)
    def agree(kind, subject, value):
        return s.accept(s.propose(kind, subject, value), reason="the sales team's definition")
    concept = agree("defined_concept", "erp.Opportunity.booked", SALES_SAYS)
    agree("definition", "erp.Opportunity.booked", {"en": "A deal that counts as revenue"})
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
the model; none holds a copy of the definition. (The finance audit is the one consumer that writes: an audit
stores its report.) The last consumer is a writer: whoever edits a deal reads the [commit
report](glossary.md#commit-report) of the edit, so `routine_write` makes one ordinary edit, in the open, and returns
its own commit's report. Every query starts from the [extent](glossary.md#extent) of opportunities:

```python
DEALS = ["extent", "erp.Opportunity"]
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
    booked = next(a for a in described["attributes"] if a["name"] == "booked")
    lines["agent describe"] = (booked["meaning"], booked["expression"]["ast"])
    rule = next(c for c in described["constraints"] if c["name"] == "booked_dated")
    if rule["level"] == "structural":           # nothing to audit: the commit refuses a violation
        lines["finance rule"] = "structural"
    else:
        report = db.run(lambda tr: semantic(tr).audit("erp.Opportunity.booked_dated"), attribution={"agent": "dana"})
        lines["finance rule"] = f"{rule['level']}: {report['checked']} checked, {len(report['violators'])} violate"
    return lines

def routine_write():
    """Ann's everyday edit of deal 1 (a new title), in her own commit; the report of that commit."""
    tr = db.new_transaction(attribution={"agent": "ann"})
    semantic(tr).update(deals[0], title=f"deal 1, follow-up {len(db.history())}")
    tr.commit()
    mine = next(entry for entry in db.history() if entry.version == tr.committed_version)
    return [(report["rule"], len(report["violators"])) for report in semantic(db.snapshot_at(mine)).commit_report()]

before = consumers()
for consumer, line in before.items():
    print(f"{consumer:15} {line}")
print("a routine write, its commit report:", routine_write())
```

Output:

```text
program query   [('ann', Decimal('15000')), ('bob', Decimal('13000'))]
user attribute  {'ann': Decimal('15000'), 'bob': Decimal('13000')}
verbalization   ['Rule booked_dated (audited): A booked deal has a close date.']
agent query     ([{'sum': '28000'}], ['erp.Opportunity.booked_dated'])
verified query  [('ann', '15000'), ('bob', '13000')]
agent describe  ('A deal that counts as revenue', ['!=', ['attr', 'stage'], ['const', 'lost']])
finance rule    audited: 5 checked, 3 violate
a routine write, its commit report: [('erp.Opportunity.booked_dated', 1)]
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
finance_definition = db.run(change, attribution={"agent": "carla"})
after = consumers()
for consumer, line in after.items():
    print(f"{consumer:15} {'(same)' if line == before[consumer] else line}")
print("the same routine write, its commit report:", routine_write())
```

Output:

```text
program query   [('bob', Decimal('8000')), ('ann', Decimal('3000'))]
user attribute  {'ann': Decimal('3000'), 'bob': Decimal('8000')}
verbalization   (same)
agent query     ([{'sum': '11000'}], ['erp.Opportunity.booked_dated'])
verified query  [('ann', '3000'), ('bob', '8000')]
agent describe  ('A deal that counts as revenue', ['==', ['attr', 'stage'], ['const', 'won']])
finance rule    audited: 5 checked, 1 violate
the same routine write, its commit report: []
```

Every consumer that depends on what revenue *is* moved, and none was edited, redeployed or told. The program's
query and the user attribute now give Ann 3000 and Bob 8000. The agent's answer and the sales team's verified query
follow, because they run the same engine over the same model. The agent's `describe` shows the new condition, so
the next question an agent writes is written against it, and the meaning in words is still there: the `definition`
is a statement about the element `booked`, not about the statement that gave its condition, so it stays in force
across the replacement. The finance audit finds one violator (deal 3, won with no date) instead of three, and the
same title change to deal 1 no longer breaks the rule, because deal 1 no longer counts as booked.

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
as reported:  [{'group': ['ann'], 'sum': '15000'}, {'group': ['bob'], 'sum': '13000'}] at version 11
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
for item in s.statements(subject="erp.Opportunity.booked"):
    who = item["attribution"]
    print(f"  v{item['transaction']} {item['kind']:15} {item['status']:10} by {who['agent']:6}",
          f"for {who.get('on_behalf_of') or '-':5} | {item['reason']}")
tr.abort()
```

Output:

```text
before: ['!=', ['attr', 'stage'], ['const', 'lost']]
now:    ['==', ['attr', 'stage'], ['const', 'won']]
  v4 defined_concept proposed   by carla  for -     | None
  v4 defined_concept accepted   by carla  for -     | the sales team's definition
  v4 definition      proposed   by carla  for -     | None
  v4 definition      accepted   by carla  for -     | the sales team's definition
  v10 defined_concept proposed   by claude for dana  | finance: revenue is recognised when a deal is won
  v12 defined_concept accepted   by carla  for -     | finance: revenue is recognised when a deal is won, not while it is open
  v12 defined_concept superseded by carla  for -     | applied by the replacement of the definition of booked
```

The answer has everything the board member needs and nothing anyone had to remember: the old and the new
definition, the sales team's definition as Carla first recorded it with its meaning in words, the agent's proposal
on Dana's behalf with finance's reason, Carla's replacement with the reason that justifies the drop, and the
withdrawal that closed the proposal. The meaning in words was written once and never touched again. "Revenue fell"
was a change of definition at a known version, made by a named person for a stated reason.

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

## A rule that holds, over a definition that changes

Finance's rule has reported for a quarter, and finance now wants it to *hold*: a booked deal without a close date
should be refused, not reported. That is a [promotion](glossary.md#promote-promotion) (chapter 10), and it is
audited first:

```python
import re

from proto_db import ProtoConstraintError

RULE = "erp.Opportunity.booked_dated"
NUMBERS = {deal.name: f"deal {number}" for number, deal in enumerate(deals, 1)}

def named(error):                               # cell names are random: name the deals instead
    return re.sub(r"erp\.Opportunity#[0-9a-f]{32}", lambda found: NUMBERS[found.group(0)], str(error))

def promote(tr):
    return semantic(tr).promote(RULE, reason="finance: a booked deal is always dated")

try:
    db.run(promote, attribution={"agent": "carla"})
except ProtoValidationError as error:
    print("promotion refused:", str(error).split(";")[0])
db.run(lambda tr: semantic(tr).update(deals[2], close_date=date(2026, 11, 28)), attribution={"agent": "bob"})
db.run(promote, attribution={"agent": "carla"})
print("finance rule:", consumers()["finance rule"])
```

Output:

```text
promotion refused: The rule 'erp.Opportunity.booked_dated' cannot be promoted: at version 14, 1 violator(s) and 0 exception(s) in force
finance rule: structural
```

Deal 3 was won without a date, so the promotion is refused until Bob records the date; then the rule is
structural, and no stored deal breaks it.

A rule that reads a concept depends on the concept's definition: change `booked`, and the rule judges every deal
again. So a change of the definition is a change of what a structural rule requires, and it is audited exactly like
the promotion. Sales asks to count a proposal out for signature as booked too. Deal 1 is such a proposal, and it has
no close date:

```python
SIGNED_TOO = ["or", FINANCE_SAYS, ["==", ["attr", "stage"], ["const", "proposal"]]]

def count_proposals(tr):
    return semantic(tr).replace(finance_definition, SIGNED_TOO,
                                reason="sales: a proposal out for signature counts as booked")

try:
    db.run(count_proposals, attribution={"agent": "carla"})
except ProtoValidationError as error:
    print("replacement refused:", named(error).split(": nothing")[0])
```

Output:

```text
replacement refused: The statements this transaction changes alter what the structural rule 'erp.Opportunity.booked_dated' (A booked deal has a close date) evaluates, which 1 stored entity does not satisfy under the new composition (deal 1)
```

The replacement is refused, and the refusal names the rule and the deal that would break it. Nothing changed: the
definition in force is still finance's, and every consumer reads it. The fix is the same as for the promotion,
the data first: Ann records the date she expects deal 1 to close, and the same replacement is accepted:

```python
db.run(lambda tr: semantic(tr).update(deals[0], close_date=date(2026, 12, 15)), attribution={"agent": "ann"})
db.run(count_proposals, attribution={"agent": "carla"})
signed = consumers()
for consumer, line in signed.items():
    print(f"{consumer:15} {'(same)' if line == after[consumer] else line}")
try:
    db.run(lambda tr: semantic(tr).update(deals[3], stage="proposal"), attribution={"agent": "bob"})
except ProtoConstraintError as error:
    print("write refused:", error.constraint)
```

Output:

```text
program query   [('ann', Decimal('15000')), ('bob', Decimal('8000'))]
user attribute  {'ann': Decimal('15000'), 'bob': Decimal('8000')}
verbalization   ['Rule booked_dated (structural): A booked deal has a close date.']
agent query     ([{'sum': '23000'}], [])
verified query  [('ann', '15000'), ('bob', '8000')]
agent describe  ('A deal that counts as revenue', ['or', ['==', ['attr', 'stage'], ['const', 'won']], ['==', ['attr', 'stage'], ['const', 'proposal']]])
finance rule    structural
write refused: booked_dated
```

Every consumer follows again, from one replacement. The verbalization now says the rule is structural, and the
agent's answer no longer carries a caveat: a structural rule holds for every stored deal, so there is nothing to
warn about. And the rule holds under the new definition: Bob moving deal 4 to proposal without a date is refused,
because a proposal is booked now, and a booked deal has a close date.

A definition can change as often as the business needs, and a rule over it can still be structural: what the rule
says about the stored data stays true, because no change, of the rule or of a concept it reads, takes effect over
the data without an audit.

## What the model does not decide

The three limits of chapter 0 hold here as everywhere: the attribution above is what each writer declared, not a
proof of who they are; an operational rule reports what breaks it and stores it anyway; and a stage typed wrong is
a fact no rule covers. The capstone has limits of its own:

- **A defined concept costs a read.** It is evaluated at each read, as the table below says; a figure read
  constantly is cheaper as a maintained aggregate.
- **A replacement changes every consumer at once.** There is no deprecation window and no versioned name: the old
  definition is read as of a version before the change, and a verified query that uses the concept gives the new
  figure from that commit on.
- **The words of a code-declared figure can change while its condition cannot.** A statement may replace
  `pipeline`'s meaning, not its expression (the table below), so whoever accepts new words keeps them true to the
  expression; an agent reads the words.
- **Consumers outside the database are not reached.** A dashboard that cached last week's figure, an export already
  sent, a BI tool that reads no model: none follows the change. Each such copy is checked as chapter 0 checks one,
  or not at all.

## Where should a metric live?

The tutorial has declared figures in three ways, and a reader building a model will ask which to use. Each is
the model's, so every consumer reads it the same way; they differ in who can change them and what a read costs:

| Form | Example | Who changes it, how | A read costs | Use it for |
|---|---|---|---|---|
| maintained `Aggregate` in a code module | `pipeline` (chapters 0, 3) | a developer, with a module release; its words (meaning) also by statement, not its condition | nothing: stored, kept up to date at every write | a figure read constantly, whose definition is settled |
| `Computed` / unmaintained `Aggregate` in a code module | `expected` (chapter 3) | a developer, with a module release | evaluated at each read | a formula over one entity, or a figure read rarely |
| [defined concept](glossary.md#defined_concept) (statement) | `booked`, `revenue` (this chapter) | a person, by a statement with a reason: `replace`, audited against structural rules that read it | evaluated at each read, like a computed attribute | a definition the business owns and will change |

A statement does not change the condition of a code-declared aggregate (a `defined_concept` statement is refused
for a name the code declares): chapter 0's sharper `pipeline` changed only its words. A definition the business expects to change is declared as a concept from the start, as revenue was
here; a code aggregate whose definition starts to move is a candidate to become one, by a migration (chapter 11).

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
5. **Does every rule say how strongly it holds?** Each rule has a level; nothing is believed structural that is not;
   a stricter rule, or a changed concept a structural rule reads, took effect only after an audit (chapters 4, 6, 10,
   13 and this one).
6. **Is every change of meaning attributed, with a reason?** Statements, never edits; renames are migrations that
   keep the old names as aliases (chapters 9 and 11).
7. **Do agents propose and people accept?** The acceptance policy is in force, and no agent's attribution is accepted
   as a person's (chapter 9).
8. **Do values without a home have one?** Undeclared values are notes or a data module, not a side spreadsheet
   (chapter 12).
9. **Do you know what the model is not authoritative for?** Declared attribution, operational rules that report,
   facts no rule covers (chapter 0).
10. **Do the words agree with the expressions?** A meaning is words for people, and nothing checks them against what
    is computed; whoever accepts a definition reads both (chapter 0).
11. **Does every program read and ask only what the model declares?** A query refuses an unknown name; a read of a
    version answers `None`, the evolution signal ("no previous value"), so code takes its names from `describe` or
    reads names that come from outside through the checked read of [1a](01a-your-first-model.md), `read`. A query is
    asked of the model before it runs (`diagnose`, as `checked_query` of 1a does), so a value the model does not list
    is a finding, not an empty answer.
12. **Do consumers outside your process reach the model?** Everything in this chapter ran in one Python process. An
    AI agent or a service in another language reaches the same model through the server of [chapter
    15](15-agent-over-the-model.md), which speaks JSON over stdio. There is no SQL endpoint and no BI connector: a BI
    tool reads exports or a service built on the agent interface, and that copy is then one more consumer to check
    against the model. If the system of record is another database, [14a](14a-a-legacy-system-of-record.md) says what
    a sync into `proto_db` keeps and what it loses.

If a question gets "no", the fix is the same each time: put that truth into the model, once, and make the copy
read it.

## Exercises

**1.** Finance refines the definition again: a deal is booked when it is won *and* dated. Make the change and
predict Ann's and Bob's revenue, and whether the audit of the structural rule lets it through, before reading them.

<details>
<summary>Solution</summary>

The statement in force is Carla's last replacement; it is replaced in turn. Deal 1 is a proposal, so it stops
counting (Ann, 3000: deal 2); deal 3 is won and dated (Bob, 8000). The audit cannot find a booked deal without a date,
since the rule now follows from the definition itself, so the replacement is accepted.

```python
from proto_db.semantic.statements import in_force

tr = db.new_transaction()
[current] = in_force(semantic(tr).statements(subject="erp.Opportunity.booked", kind="defined_concept"))
tr.abort()
WON_AND_DATED = ["and", FINANCE_SAYS, ["not", ["is_missing", ["attr", "close_date"]]]]
db.run(lambda tr: semantic(tr).replace(current["id"], WON_AND_DATED, reason="finance: dated wins only"),
       attribution={"agent": "carla"})
now = consumers()
print(now["user attribute"], "|", now["finance rule"])
```

Output:

```text
{'ann': Decimal('3000'), 'bob': Decimal('8000')} | structural
```

</details>

**2.** An agent is asked "what is revenue?" by someone who has never heard of the model. What does the agent
interface give it to answer with, without reading any code?

<details>
<summary>Solution</summary>

`check_answerable` finds the term and where it lives; `describe` gives its meaning in words and the expression the
engine evaluates, and the expression names `booked`, whose own meaning and expression `describe` gives too:

```python
[match] = operations.check_answerable(db, ["revenue"])["matches"]["revenue"]
user = operations.describe(db, match["type_name"])
revenue = next(a for a in user["attributes"] if a["name"] == "revenue")
print(match["type_name"], "|", revenue["meaning"], "|", revenue["expression"]["ast"])
deal = operations.describe(db, "erp.Opportunity")
booked = next(a for a in deal["attributes"] if a["name"] == "booked")
print("booked |", booked["meaning"], "|", booked["expression"]["ast"])
```

Output:

```text
erp.User | The total amount of the user's booked deals | ['sum', 'opportunities', ['attr', 'amount'], ['attr', 'booked']]
booked | A deal that counts as revenue | ['and', ['==', ['attr', 'stage'], ['const', 'won']], ['not', ['is_missing', ['attr', 'close_date']]]]
```

</details>

**3.** Bob wins deal 4 on 2026-11-30. Which consumers move, and which do not? Decide before running it.

<details>
<summary>Solution</summary>

This is a change of *data*, not of meaning. Under the definition of exercise 1, deal 4 now counts, so Bob's revenue
moves from 8000 to 13000; the rule holds, since the deal is dated; and the definition and its history do not move
at all: no statement is written.

```python
statements_before = len(semantic(db.new_transaction()).statements())
db.run(lambda tr: semantic(tr).update(deals[3], stage="won", close_date=date(2026, 11, 30)),
       attribution={"agent": "bob"})
now = consumers()
print(now["user attribute"], "|", now["finance rule"])
print("new statements:", len(semantic(db.new_transaction()).statements()) - statements_before)
space.close()
```

Output:

```text
{'ann': Decimal('3000'), 'bob': Decimal('13000')} | structural
new statements: 0
```

</details>

Next: [15. An agent over the model](15-agent-over-the-model.md), the same model seen from outside the process,
through the real server an AI agent uses; or, if your facts live in another database, [14a. A model over a legacy
system of record](14a-a-legacy-system-of-record.md).
