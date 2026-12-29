# 17. An agent that acts

[Chapter 16](16-who-may-see-what.md) gave Ann's assistant a slice of the ERP to read, and a history that says who
answered for what it proposed. It still cannot do anything: a session opened with a principal never writes, and the
only write of the agent interface is a proposal that a person accepts.

The next step lets an agent change business data, under three conditions:

* it can **try first, without effect**, and see what the write would do;
* it goes only through a declared intent it was granted;
* the person who accepts a change of the model can see what that change would do before accepting it.

This chapter covers the first condition, the one the other two build on: a
[dry run of a write](glossary.md#dry-run-of-a-write). The intents an agent may apply will be added to this chapter
when they exist. You will see a simple example (a deal over its cap), a realistic one (what only the commit can say),
an agent's proposal tried first, and the edges where a dry run's answer is easy to misread. The page is
self-contained: it builds its database from scratch.

## The problem

Ann asks her assistant to raise deal 1 to 60,000. Before it writes, the assistant wants to know what will happen. Is
the write refused? Does a rule warn about it? Who would have to look at it afterwards?

The ERP of chapter 10, with its two operational rules (`amount_cap`, warned above 50,000, and `positive_amount`,
audited):

```python
from decimal import Decimal

from proto_db import MemoryStorage, ObjectSpace
from proto_db.semantic import semantic

space = ObjectSpace(MemoryStorage())
db = space.new_database("erp")
for name in ("erp_model", "erp_rules"):
    db.run(lambda tr, name=name: tr.install_module(name))

def load(tr):
    s = semantic(tr)
    ann = s.create("erp.User", login="ann", name="Ann Lee")
    pat = s.create("erp.Person", name="Pat Doe", company="Globex")
    deals = [s.create("erp.Opportunity", number=n, title=f"deal {n}", amount=Decimal(amount), owner=ann, contact=pat)
             for n, amount in ((1, "12000"), (2, "3000"), (3, "8000"))]
    return {"ann": ann, "pat": pat, "deals": deals}

erp = db.run(load, attribution={"agent": "loader"})
print(db.history()[0].version)
```

Output:

```text
3
```

The obvious way to try a write is a transaction that is never committed: write, look, abort. It tells you nothing
about the commit, because the commit is where most checks run:

```python
tr = db.new_transaction()
s = semantic(tr)
s.update(erp["deals"][0], amount=Decimal("60000"))
print(s.get(erp["deals"][0]).amount, s.commit_report())
tr.abort()
```

Output:

```text
60000 []
```

The write was accepted by the operation, and the commit report is empty, because it is computed when the
transaction commits. The warned rule, the cardinality of what was written, the audit of a rule made stricter and the
principal the commit is made as are all checked there. Aborting skips all of them.

The second obvious way is to commit and see. Then a warned write is already history, and a refused one only tells
you its first refusal. The third is to copy the rules into the agent's prompt, which is the copy that drifts of
chapter 0: the day `amount_cap` changes, the prompt is wrong and nobody can tell.

**The idea, in plain words.** Run the write exactly as the commit would, every check included, and stop just before
anything is saved. Answer what the commit would have said.

**Its name.** A dry run of a write: `db.dry_run(fn)`.

## The idea, in plain words

`db.dry_run(fn, attribution=..., principal=...)` takes the same function as `db.run`. It runs `fn` in a transaction,
then runs the commit's own checks, in the commit's own order:

* what `fn`'s operations check as they run: invariants, required fields, enumerations, lifecycles, keys, an intent's
  precondition, the scope rule of a session opened with a principal;
* what the commit checks: cardinality and relationship keys, the warned and audited rules (the commit report), the
  audit of a rule or a model made stricter (chapters 6 and 11, the acceptance of a migration included), the scope
  index (chapter 16), and the principal the commit is made as;
* what the commit builds: the module list, the catalog and the statements, in memory.

It answers a `DryRun`:

* `result`: what `fn` returned;
* `commits`, `refused`, `error` and `refusal`: whether the real commit would publish a version, and if not, its
  refusal, in the shape of chapter 15's refusals (a code, a hint, when to retry);
* `reports` and `audits`: the commit report and the audit reports the commit would store;
* `warnings`: what the commit would log as a warning;
* `version` and `ref`: the version it read.

Four promises go with it:

1. **Same answer.** On the same version, with no other commit in between, the real commit says exactly what the dry
   run said.
2. **Nothing written.** No version is published and no byte is added to the storage.
3. **Nothing consumed.** No cell, statement or history entry exists afterwards, and nothing is counted, so the next
   real commit leaves no gap.
4. **Never in the way.** A dry run takes no lock that a real commit needs, so it never delays one.

## A simple example: a deal over its cap

```python
answer = db.dry_run(lambda tr: semantic(tr).update(erp["deals"][0], amount=Decimal("60000")),
                    attribution={"agent": "ann-assistant"})
print(answer.commits, answer.version, db.history()[0].version)
for report in answer.reports:
    print(report["rule"], report["version"], report["checked"], report["violators"] == [erp["deals"][0].name])
```

Output:

```text
True 3 3
erp.Opportunity.amount_cap 4 1 True
```

The commit would publish version 4, and its report would name deal 1 under `amount_cap`. The database is still at
version 3. The real commit says the same:

```python
db.run(lambda tr: semantic(tr).update(erp["deals"][0], amount=Decimal("60000")),
       attribution={"agent": "ann-assistant"})
tr = db.new_transaction()
print([(report["rule"], report["version"]) for report in semantic(tr).commit_report()])
tr.abort()
```

Output:

```text
[('erp.Opportunity.amount_cap', 4)]
```

To see a value as the write would leave it, read it inside `fn` and return it. Ann's pipeline is a maintained
aggregate (chapter 3), moved by the write:

```python
def lower(tr):
    s = semantic(tr)
    s.update(erp["deals"][0], amount=Decimal("100"))
    return s.get(erp["ann"]).pipeline

print(db.dry_run(lower).result)
tr = db.new_transaction()
print(semantic(tr).get(erp["ann"]).pipeline)
tr.abort()
```

Output:

```text
11100
71000
```

## A realistic example: what only the commit can say

A deal without an owner is accepted by `create`, and refused by the commit: `owner` is a role of cardinality one,
checked when the transaction commits.

```python
def ownerless(tr):
    semantic(tr).create("erp.Opportunity", number=9, title="walk-in", amount=Decimal("900"), contact=erp["pat"])

answer = db.dry_run(ownerless)
print(answer.refused, answer.refusal["code"], answer.refusal["field"], answer.refusal["retry"])
print(answer.refusal["hint"])
```

Output:

```text
True rule.cardinality owner after_change
Give the role (in 'field') the number of targets its cardinality states; describe states it.
```

The promotion of chapter 4 audits every stored deal when it commits. The rule `positive_amount` is audited here;
promoting it to structural is refused while one deal violates it, and a dry run says so before anyone tries:

```python
db.run(lambda tr: semantic(tr).update(erp["deals"][2], amount=Decimal("0")), attribution={"agent": "loader"})

def promote(tr):
    return semantic(tr).promote("erp.Opportunity.positive_amount", reason="every deal has an amount")

answer = db.dry_run(promote, attribution={"agent": "carla"})
print(answer.refused, answer.refusal["code"])
print(answer.refusal["message"].split(";")[0])
```

Output:

```text
True validation.refused
The rule 'erp.Opportunity.positive_amount' cannot be promoted: at version 5, 1 violator(s) and 0 exception(s) in force
```

Once the deal is repaired, the dry run says the promotion commits, and which audit report it would store:

```python
db.run(lambda tr: semantic(tr).update(erp["deals"][2], amount=Decimal("8000")), attribution={"agent": "loader"})
answer = db.dry_run(promote, attribution={"agent": "carla"})
audit = answer.audits["erp.Opportunity.positive_amount"]
print(answer.commits, audit["kind"], audit["checked"], audit["conforming"], audit["version"] == answer.version)
```

Output:

```text
True audit 3 3 True
```

Nothing of it was kept: the rule is still audited, and no statement records a promotion.

```python
tr = db.new_transaction()
rule = next(c for c in semantic(tr).describe("erp.Opportunity")["constraints"] if c["name"] == "positive_amount")
print(rule["level"], db.history()[0].version == answer.version)
tr.abort()
```

Output:

```text
audited True
```

## An agent's proposal, tried first

The agent interface's one write, `propose`, takes `dry_run=True` (the MCP tool's argument `dry_run`). Every check of
the real call is made, the open proposals of its attribution are counted, and the proposal's commit is dry-run. The
answer names the version it read and the refusal the real call would meet, or `None`:

```python
from proto_db.agent import operations

agent = {"agent": "ann-assistant", "on_behalf_of": "ann", "activity": "propose"}
definition = {"kind": "definition", "subject": "erp.Opportunity", "value": {"en": "A possible sale"}}
answer = operations.propose(db, definition, attribution=agent, dry_run=True)
print(answer["dry_run"], answer["version"]["number"] == db.history()[0].version, answer["refusal"])

wrong = {"kind": "definition", "subject": "erp.Deal", "value": {"en": "A possible sale"}}
refusal = operations.propose(db, wrong, attribution=agent, dry_run=True)["refusal"]
print(refusal["code"], refusal["retry"])
```

Output:

```text
True True None
proposal.invalid after_change
```

The agent corrects its proposal before it makes it, and nothing it tried is in the history. A refusal is served as
every refusal of chapter 16 is: to a caller with a principal, inside its slice.

## An edge example: the answer is as of its version

A dry run answers for the version it read. A commit that lands between the dry run and the real commit can change the
answer. Deal 2 is set to zero after the dry run said the promotion would commit:

```python
answer = db.dry_run(promote, attribution={"agent": "carla"})
db.run(lambda tr: semantic(tr).update(erp["deals"][1], amount=Decimal("0")), attribution={"agent": "loader"})
try:
    db.run(promote, attribution={"agent": "carla"})
except Exception as error:
    print(answer.commits, "at version", answer.version, "then refused at version", db.history()[0].version)
```

Output:

```text
True at version 6 then refused at version 7
```

That is why the answer names its version: "it would commit" means "it would have committed on version 6". A dry run
is not a reservation. Two smaller edges:

```python
def commits_itself(tr):
    semantic(tr).update(erp["deals"][0], title="renamed")
    tr.commit()

print(db.dry_run(commits_itself).refusal["message"].split(":")[0])
print(db.dry_run(lambda tr: semantic(tr).get(erp["deals"][0]).title).commits)
```

Output:

```text
A dry run's transaction is never committed
False
```

The transaction `fn` receives refuses to be committed, and a function that writes nothing would commit nothing (the
answer's `result` is still what it read).

## What this does not do

* **It is not a reservation.** The answer holds on the version it read. After another commit the real one may merge,
  conflict or be refused (the edge above); the dry run never holds anything for it.
* **It does not encode what you wrote.** The checks are the model's and the commit's. What only saving finds, such as
  a Python class with no `__type_name__` (complete tutorial, chapter 3), is still refused by the real commit alone.
* **It does not make other transactions dry.** Only the transaction `fn` receives is. A function that calls `db.run`
  inside commits that work for real.
* **It does not retry.** A conflict `fn` raises is the answer, with `retry: later`.
* **It is not the migration preview.** `migrations.dry_run` of chapter 11 converts every stored record and shows a
  sample of the conversions. `db.dry_run` of an acceptance answers whether the commit would be refused, and why.
* **It does not let a scoped session write.** A session opened with a principal still refuses every write, in a dry
  run too: the answer is that refusal. Writes by agents come with intents.
* **A read-only server offers no `propose`**, dry or not (chapter 16a), although a dry run writes nothing.

Decisions D134 to D137 in [the decision log](../../decisions.md) give the full rules.

## Exercises

1. Dry-run the acceptance of a `change_type` of `erp.Opportunity.amount` to `int` whose conversion keeps the value
   (chapter 11). What does it answer, and is the proposal still open afterwards?
2. With `max_open=1`, dry-run a proposal after the agent already holds one open proposal. What is the code, and when
   may the agent retry?
3. Dry-run a deal created without a number. Is it refused by the operation or by the commit, and does the answer say
   which field?

### Solutions

```python
def retype(tr):
    return semantic(tr).declare_migration("change_type", "erp.Opportunity.amount", to={"value_type": "int"},
                                          conversion=["attr", "amount"])

proposal = db.run(retype, attribution={"agent": "ann-assistant", "on_behalf_of": "ann"})
answer = db.dry_run(lambda tr: semantic(tr).accept(proposal), attribution={"agent": "carla"})
tr = db.new_transaction()
status = next(item["status"] for item in semantic(tr)._statement_items()[0] if item["id"] == proposal)
tr.abort()
print(answer.refusal["code"], status)

operations.propose(db, definition, attribution=agent, max_open=1)
refusal = operations.propose(db, definition, attribution=agent, max_open=1, dry_run=True)["refusal"]
print(refusal["code"], refusal["retry"])

answer = db.dry_run(lambda tr: semantic(tr).create("erp.Opportunity", title="no number", amount=Decimal("5"),
                                                   owner=erp["ann"], contact=erp["pat"]))
print(answer.refusal["code"], answer.refusal["field"])
```

Output:

```text
migration.conversion_failed proposed
proposal.limit later
rule.required number
```

1. It is refused with `migration.conversion_failed`, the audit of the conversion that the acceptance's commit runs
   (decision D106), and the proposal stays `proposed`: nothing was accepted.
2. `proposal.limit`, retry `later`: after a person accepts or withdraws one of the agent's open proposals.
3. By the operation: `create` checks a required field at once, and the refusal names `number`. A dry run answers both
   kinds the same way.

## What to take away

* `db.dry_run(fn)` runs `fn` and everything its commit would check, in the commit's order, and stops before anything
  is saved. It answers the result, the commit and audit reports, the warnings and the refusal, with the version it
  read.
* On the same version, the real commit answers the same. After another commit it may not: the answer names its
  version, and it reserves nothing.
* Nothing is written, nothing is consumed and nothing waits: no version, no byte, no cell, no statement, no history
  entry, and no lock a real commit needs.
* An abort is not a dry run: the commit's checks never ran.
* The agent's `propose` takes `dry_run=True`, and answers the refusal the real proposal would meet, inside the
  caller's slice.

Next: back to the [index](README.md), or to the [glossary](glossary.md).
