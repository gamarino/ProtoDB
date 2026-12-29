# 17. An agent that acts

[Chapter 16](16-who-may-see-what.md) gave Ann's assistant a slice of the ERP to read, and a history that says who
answered for what it proposed. It still cannot do anything: a session opened with a principal never writes, and the
only write of the agent interface is a proposal that a person accepts.

The next step lets an agent change business data, under three conditions:

* it can **try first, without effect**, and see what the write would do;
* it goes only through a declared intent it was granted;
* the person who accepts a change of the model can see what that change would do before accepting it.

This chapter covers the three in two parts. The first is the one the others build on: a
[dry run of a write](glossary.md#dry-run-of-a-write), which also answers the third condition in part, since the
acceptance of a change of the model is a write like any other: it says whether the acceptance would be refused.
[Page 17a](17a-reviewing-a-proposal.md) completes it with what the acceptance would change. You will see a simple example (a deal over its cap), a realistic
one (what only the commit can say), an agent's proposal tried first, and the edges where a dry run's answer is easy
to misread.

The second part gives the agent its one write: the intents its roles open, each declaring whether an agent may apply
it, only ask a person for it, or neither. You will see Ann's assistant change a deal's chance of winning, ask Ann to
mark a deal won, retry a call without applying it twice, and learn nothing about the deals it does not read. A later
section asks whose eyes an intent reads with when the assistant applies it, and why the answer is the assistant's
unless the intent says otherwise. The page is self-contained: it builds its database from scratch.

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

The second obvious way is to commit and see. Then a warned write is already history before anyone has read the
warning. The third is to copy the rules into the agent's prompt, which is the copy that drifts of chapter 0: the day
`amount_cap` changes, the prompt is wrong and nobody can tell.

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
True rule.promotion_refused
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

## The second problem: an agent that may not write

Ann wants her assistant to keep her pipeline current. When a customer goes quiet, it should lower the deal's chance of
winning; when a deal is signed, it should mark it won. Chapter 16's assistant cannot do either:

```python
from proto_db.semantic import scopes

db.run(lambda tr: tr.install_module("erp_actions"))

def people(tr):
    s = semantic(tr)
    bob = s.create("erp.User", login="bob", name="Bob Ruiz")
    bobs_deal = s.create("erp.Opportunity", number=4, title="deal 4", amount=Decimal("5000"), owner=bob,
                         contact=erp["pat"])
    sales = scopes.create_role(s, "sales", ["erp.Opportunity", "erp.User", "erp.Person"],
                               intents=["erp.Opportunity.reassess", "erp.Opportunity.win",
                                        "erp.Opportunity.move_to"])
    ann = scopes.create_principal(s, "ann", kind="person", roles=[sales], bindings={"owner": [erp["ann"]]})
    assistant = scopes.create_principal(s, "ann-assistant", kind="agent", roles=[sales],
                                        bindings={"owner": [erp["ann"]]}, answerable=ann)
    return {"bob": bob, "bobs_deal": bobs_deal, "sales": sales, "ann_principal": ann, "assistant": assistant}

erp.update(db.run(people, attribution={"agent": "loader"}))
deal = erp["deals"][2]

tr = db.new_transaction()
try:
    semantic(tr, principal=erp["assistant"]).update(deal, probability=Decimal("0.6"))
except Exception as error:
    print(type(error).__name__, operations.refusal(error)["code"])
tr.abort()
```

Output:

```text
ProtoValidationError scope.read_only
```

A session opened with a principal reads only. The two ways around it are both wrong. An unscoped session would let
the assistant write any field of any record, Bob's deals included, with nothing in the model saying which changes an
agent may make. A proposal (chapter 15) changes the model, not the data: there is no statement for "deal 3 is
won".

**The idea, in plain words.** Let the model say which operations an agent may apply, the role say which agent may
apply them, and the scope say on which records. Everything else stays refused.

**Its name.** Intents applied as a principal: `apply_intent`, with each intent's
[agent mode](glossary.md#agent-mode).

## The idea, in plain words: intents an agent may apply

An intent (chapter 4) is already the model's statement of how an entity should change: a name, a meaning, a
precondition (`requires`) and code. Three things are added:

* **The intent says what an agent may do with it**, with `@intent(..., agent=...)`: `"never"` (the default: only a
  person or a trusted application applies it), `"propose"` (an agent asks, and a person decides) or `"allowed"` (an
  agent applies it). The registry module `erp_actions` adds two intents to `erp.Opportunity`: `reassess(probability)`
  is `allowed`, and `win()` is `propose`, since a won deal is closed for good. `move_to` states no mode, so it is
  `never`.
* **A role lists the intents it opens**, as `Type.intent` (`scopes.create_role(..., intents=[...])`). The role `sales`
  above opens all three.
* **The scope says on which records**: the assistant reads Ann's deals only, so it applies intents to Ann's deals only.

The agent interface offers three operations (and the MCP server three tools of the same names):

* `intents(entity)` lists the intents of the entity's type and, for each, whether the caller may apply it there now,
  and the refusal it would meet if not;
* `apply_intent(entity, intent, arguments, dry_run=False, idempotency_key=None)` applies it, or records a request for a
  person when the intent is `propose`;
* `intent_requests()` lists the caller's own requests and what was decided.

Every check is made before the intent runs, in this order: the target is a record the caller reads, its type declares
the intent, a role of the caller opens it, its mode lets an agent apply it, the arguments name only records the
caller reads, and the intent's `requires` holds on the target. A target that does not exist, one out of the caller's
slice and an intent no role opens get one refusal, `intent.unavailable`, so an answer never says that a record of
another slice exists.

Once authorized, the intent runs. What its code reads, it reads as the caller: the assistant's intents see Ann's
deals only (a later section of this page says why, and how an intent asks for more). What it writes, the maintained
aggregates it moves and every rule the commit checks read all the data, whoever applies it. What reaches the caller
stays in its slice. The commit is made as the caller's principal, as in chapter 16.

## A simple example: Ann's assistant reassesses a deal

The assistant first asks what it may do with deal 3:

```python
listed = operations.intents(db, deal.name, principal=erp["assistant"])
for entry in listed["intents"]:
    refusal = entry["refusal"]
    print(entry["name"], entry["agent"], entry["applicable"], refusal and refusal["code"])
```

Output:

```text
move_to never False intent.reserved_to_people
reassess allowed True None
win propose False rule.requires
```

`reassess` applies. `win` is for a person to decide, and only on a deal at the stage `proposal`: its `requires` fails
on deal 3, and the refusal says so before the assistant tries. `move_to` is never applied by an agent. The assistant
applies `reassess`:

```python
answer = operations.apply_intent(db, deal.name, "reassess", {"probability": Decimal("0.6")},
                                 principal=erp["assistant"], attribution={"agent": "ann-assistant"})
print(answer["applied"], answer["intent"], answer["version"]["number"] == db.history()[0].version)
entry = db.history()[0]
print(entry.authenticated["principal"] == erp["assistant"].name,
      entry.authenticated["answerable"] == erp["ann_principal"].name)
tr = db.new_transaction()
print(semantic(tr).get(deal).probability)
tr.abort()
```

Output:

```text
True erp.Opportunity.reassess True
True True
0.6
```

The answer names the version that holds the change, and the history records who made it and who answers for it. Only
the intent's effect was written: the assistant could not have set any other field, nor touched Bob's deal.

## A realistic example: a deal won is a person's decision

Ann moves deal 3 to the stage `proposal`. She is a person, so she applies `move_to` herself, through a session opened
with her principal (a trusted application would do the same for her):

```python
db.run(lambda tr: semantic(tr, principal=erp["ann_principal"]).invoke(deal, "move_to", stage="proposal"))
answer = operations.apply_intent(db, deal.name, "win", principal=erp["assistant"],
                                 attribution={"agent": "ann-assistant"})
print(answer["applied"], answer["requested"])
request = answer["request"]["cell"]
mine = operations.intent_requests(db, principal=erp["assistant"])["requests"]
print([(item["intent"], item["status"]) for item in mine])
tr = db.new_transaction()
print(semantic(tr).get(deal).stage)
tr.abort()
```

Output:

```text
False True
[('erp.Opportunity.win', 'open')]
proposal
```

The assistant asked; nothing changed. The request is a record of its own (an
[intent request](glossary.md#intent-request)): the target, the intent, the arguments, who asked and with what
attribution. Ann reviews her queue and accepts it. The intent is applied with the request's arguments, under her own
roles and scope, as her own commit, and its `requires` is checked again, since the deal may have changed since the
assistant asked:

```python
from proto_db.semantic import intents

tr = db.new_transaction()
print([(item["intent"], item["principal"] == erp["assistant"]) for item in intents.requests(tr, status="open")])
tr.abort()

won = db.run(lambda tr: intents.accept_request(tr, request, principal=erp["ann_principal"],
                                               reason="signed today").stage)
print(won, db.history()[0].authenticated["principal"] == erp["ann_principal"].name)
decided = operations.intent_requests(db, principal=erp["assistant"])["requests"][0]
print(decided["status"], decided["decided"]["reason"])
```

Output:

```text
[('erp.Opportunity.win', True)]
won True
accepted signed today
```

A request is decided once. The decision is a record beside the request, which is never rewritten, so a second
decision is refused:

```python
try:
    db.run(lambda tr: intents.refuse_request(tr, request, principal=erp["ann_principal"], reason="changed my mind"))
except Exception as error:
    print(operations.refusal(error)["code"])
```

Output:

```text
intent.request_closed
```

## Retrying without doing it twice

The assistant's call times out. Did the change commit? Calling again would apply it twice, which for `reassess` is
harmless and for many intents is not. An [idempotency key](glossary.md#idempotency-key) makes the retry safe: the
first answer is recorded with the version that committed it, and a call with the same key answers it again and
applies nothing.

```python
second = erp["deals"][1]
before = db.history()[0].version
first = operations.apply_intent(db, second.name, "reassess", {"probability": Decimal("0.3")},
                                principal=erp["assistant"], idempotency_key="ann-assistant/0042")
again = operations.apply_intent(db, second.name, "reassess", {"probability": Decimal("0.3")},
                                principal=erp["assistant"], idempotency_key="ann-assistant/0042")
print(first["replayed"], again["replayed"], again["version"] == first["version"],
      db.history()[0].version - before)
```

Output:

```text
False True True 1
```

One commit, two identical answers. The key names one call: reused for another one, it is refused before anything
runs. A dry run reads a key already used and answers its first answer, and never records a new one:

```python
try:
    operations.apply_intent(db, second.name, "reassess", {"probability": Decimal("0.9")},
                            principal=erp["assistant"], idempotency_key="ann-assistant/0042")
except Exception as error:
    print(operations.refusal(error, db=db, principal=erp["assistant"])["code"])
dry = operations.apply_intent(db, second.name, "reassess", {"probability": Decimal("0.9")},
                              principal=erp["assistant"], idempotency_key="ann-assistant/0043", dry_run=True)
print(dry["dry_run"], dry["applied"], dry["refusal"])
tr = db.new_transaction()
print(intents.read_key(tr, erp["assistant"].name, "ann-assistant/0043"))
tr.abort()
```

Output:

```text
intent.idempotency_mismatch
True True None
None
```

Two retries that arrive at the same time, even on two nodes of a cluster, collide: the key is a cell named by the
principal and the key, both create it, and the second commit conflicts as any two writes of one cell do. Its retry
finds the key and answers the first answer.

## An edge example: what an agent learns about another slice

Bob's deal exists, and the assistant does not read it. A deal that does not exist at all gets the same answer, word
for word, from `intents` and from `apply_intent`, dry or not:

```python
missing = "erp.Opportunity#" + "0" * 32
for target in (erp["bobs_deal"].name, missing):
    try:
        operations.apply_intent(db, target, "reassess", {"probability": Decimal("0.5")}, principal=erp["assistant"])
    except Exception as error:
        shape = operations.refusal(error, db=db, principal=erp["assistant"])
        print(shape["code"], shape["message"].replace(target, "<deal>"))
```

Output:

```text
intent.unavailable No intent 'reassess' is open to this caller on the entity '<deal>': the entity does not exist, this caller does not read it, or its roles do not open the intent
intent.unavailable No intent 'reassess' is open to this caller on the entity '<deal>': the entity does not exist, this caller does not read it, or its roles do not open the intent
```

The intent never ran, and nothing in the answer tells one case from the other. An argument that names a record of
another slice reads as absent in the same way. When a rule refuses a write while the intent runs (a rule reads every
record, whoever applies the intent), the caller is told the rule's code and hint, never the values the rule read,
which may come from records it does not read:

```python
try:
    operations.apply_intent(db, second.name, "reassess", {"probability": Decimal("1.5")}, principal=erp["assistant"])
except Exception as error:
    shape = operations.refusal(error, db=db, principal=erp["assistant"])
    print(shape["code"], "|", shape["message"])
```

Output:

```text
rule.invariant | The intent 'reassess' was refused while it ran; what it read is not shown to this caller
```

## The third problem: an intent that reads for the agent

The assistant cannot read Bob's deal. An intent can, if it is written to: its code is Python, and it reads whatever
it asks for. Bob's deal is with Pat Doe too, the same contact as Ann's deals, and Bob rates it a 0.9 chance. A module
adds an intent that looks like a harmless convenience:

```python
db.run(lambda tr: tr.install_module("erp_rights"))

def bobs_side(tr):
    s = semantic(tr)
    s.update(erp["bobs_deal"], probability=Decimal("0.9"))
    s.update(erp["sales"], intents=[*s.get(erp["sales"]).intents, "erp.Opportunity.match_contact",
                                    "erp.Opportunity.check_contested"])

db.run(bobs_side, attribution={"agent": "loader"})
```

Bob's deal now stands at 0.9, and the role `sales` opens the two intents `erp_rights` adds (a role's intents are
data, so opening one more is an update of the role). `match_contact` (in `erp_rights.py`) raises a deal's chance of winning to the best chance among the open deals of the
same contact:

```text
deal = intent_context().get(self)
chances = [other.probability for other in deal.contact.opportunities if other.stage not in ("won", "lost")]
return self.with_(probability=max(chances, default=deal.probability))
```

If the intent read every deal, Ann's assistant could apply it to deal 1 and then read deal 1's chance: 0.9, Bob's
figure, copied into a deal the assistant reads. The assistant never read Bob's deal, and it learnt what Bob thinks of
it all the same. The intent did the reading for it, with an authority the assistant does not have. This has a name
in security, the [confused deputy](glossary.md#confused-deputy): a program with more rights than its caller is used
by the caller to reach what the caller may not.

**The idea, in plain words.** An intent applied by a principal reads with that principal's eyes. Its `get`, its
navigation and the aggregates it reads see only the caller's slice, so it cannot read what the caller may not, and
cannot copy it into what the caller may. What it writes is still checked against every record: a rule over the whole
of the data still holds. An intent that must read more says so in its declaration, where whoever installs it and
whoever reviews it sees it.

**Its name.** [`runs_as`](glossary.md#runs_as): `"caller"` (the default) or `"definer"`.

## A simple example: the intent sees Ann's deals only

The assistant applies `match_contact` to deal 1. For comparison, a dry run first applies it as a trusted application
does, through an unscoped session, which reads every deal:

```python
first = erp["deals"][0]
print(db.dry_run(lambda tr: semantic(tr).invoke(first, "match_contact").probability).result)
operations.apply_intent(db, first.name, "match_contact", principal=erp["assistant"],
                        attribution={"agent": "ann-assistant"})
tr = db.new_transaction()
print(semantic(tr).get(first).probability)
tr.abort()
```

Output:

```text
0.9
0.3
```

Unscoped, the intent finds Bob's 0.9. Applied by the assistant, it found the best of Ann's open deals, deal 2's 0.3
(deal 3 is won, so it does not count): `deal.contact.opportunities` held only the deals the assistant reads, as the
same navigation does in the assistant's own session. Nothing of Bob's deal reached deal 1. A `get` of Bob's deal by
its cell, inside the intent, would have found nothing, as a `get` of a missing record does, and been refused like the
argument of the edge example above: told as a refusal while the intent ran, with nothing of what it read.

`intents` says how each intent runs, before the assistant applies it:

```python
for entry in operations.intents(db, first.name, principal=erp["assistant"])["intents"]:
    print(entry["name"], entry["agent"], entry["runs_as"])
```

Output:

```text
move_to never caller
reassess allowed caller
win propose caller
match_contact allowed caller
check_contested allowed definer
```

## A realistic example: an intent that must read every deal, declared so

Some questions cannot be answered from one slice. Ann wants to know whether another salesperson is also chasing Pat
for an open deal, so that the two of them talk before they both send a quote. No slice of Ann's holds the answer: it
is in Bob's deals. `check_contested` reads every open deal of the contact and writes one bit on Ann's deal,
`contested`. It is declared so:

```text
@intent(meaning="Flag the deal when another salesperson has an open deal with the same contact",
        agent="allowed", requires="stage != 'won' and stage != 'lost'", runs_as="definer")
def check_contested(self):
```

```python
operations.apply_intent(db, first.name, "check_contested", principal=erp["assistant"],
                        attribution={"agent": "ann-assistant"})
tr = db.new_transaction()
print(semantic(tr, principal=erp["assistant"]).get(first).contested)
tr.abort()
print(operations.whoami(db, principal=erp["assistant"])["roles"][0]["runs_as"]["erp.Opportunity.check_contested"])
```

Output:

```text
True
definer
```

The assistant now knows that someone else has an open deal with Pat, and nothing else: not whose, not its amount,
not its chance. That one bit is a disclosure the module makes on purpose, and `runs_as="definer"` is how it says so.
The declaration is in the catalog (`describe` lists it on the intent), in `intents` and in `whoami`, so the person who
installs the module, and the person who gives a role the intent, can see that this intent reads beyond its caller's
slice, and read its code with that in mind. A `"caller"` intent needs no such review: whatever its code does, it reads
no more than the caller could.

Two things stay the same in both modes. The checks of what an intent writes read every record: a rule over a
customer's deals in two slices still refuses a write that breaks it, and the caller is told the rule, never what it
read. And a trusted application with no principal reads everything, as before: the modes differ only when a
principal applies the intent.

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

And of the intents an agent applies:

* **It does not open any other write.** `create`, `update`, `link` and every other write of a session opened with a
  principal stay refused (`scope.read_only`). An agent changes data only through an intent its roles open.
* **It does not check the arguments in `intents`.** `intents` judges the target; an argument that names a record the
  caller does not read is refused by `apply_intent` alone.
* **It does not check an intent's writes in the caller's slice.** The intent's code reads in the caller's slice
  (unless it is declared `runs_as="definer"`), and what it writes is checked against every record, so that no rule is
  checked over part of the data. The role is the grant: a module that opens an intent to agents answers for what its
  code writes.
* **It does not hide a record's stored references from the intent.** An intent that reads `self.contact` gets the
  stored handle, whichever slice the contact is in; a handle names a record and reads nothing of it, and reading the
  record through it (`get`, navigation) is in the caller's slice.
* **It does not take back `runs_as="definer"` in a later module.** `"caller"` is the absence of a declaration, as
  `agent="never"` is.
* **It does not show what a rule read while the intent ran.** Such a refusal carries the rule's code and hint, not
  its values, even when they come from the caller's own slice. The `requires`, checked before the intent runs and in
  the caller's slice, keeps its values.
* **It does not let an agent decide a request.** Accepting and refusing take a principal of kind `person`, in Python
  (`intents.accept_request`, `intents.refuse_request`); the agent interface lists requests and never decides them.
* **It does not close an intent with `agent="never"` in a later module.** `never` is the absence of a mode, so a later
  module can open an intent or change its mode, and cannot close it again.
* **It does not expire keys.** An idempotency key is kept forever, so a late retry still finds its answer.

Decisions D134 to D142 and D149 in [the decision log](../../decisions.md) give the full rules.

## Exercises

1. Dry-run the acceptance of a `change_type` of `erp.Opportunity.amount` to `int` whose conversion keeps the value
   (chapter 11). What does it answer, and is the proposal still open afterwards?
2. With `max_open=1`, dry-run a proposal after the agent already holds one open proposal. What is the code, and when
   may the agent retry?
3. Dry-run a deal created without a number. Is it refused by the operation or by the commit, and does the answer say
   which field?
4. Through `apply_intent`, the assistant tries `move_to` on deal 2. What is the code, and should it retry?
5. Bob gets an assistant of his own, with the role `sales`, bound to Bob's deals. It uses the key
   `ann-assistant/0042` on Bob's deal. Is it refused as a reused key?
6. What does `intents` say about deal 3 now that it is won?
7. Bob loses his deal. The assistant applies `check_contested` to deal 1 again. What does deal 1's `contested` say,
   and why could `check_contested` not answer it if it ran as its caller?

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

try:
    operations.apply_intent(db, second.name, "move_to", {"stage": "qualified"}, principal=erp["assistant"])
except Exception as error:
    refusal = operations.refusal(error, db=db, principal=erp["assistant"])
    print(refusal["code"], refusal["retry"])

bob_assistant = db.run(lambda tr: scopes.create_principal(semantic(tr), "bob-assistant", kind="agent",
                                                          roles=[erp["sales"]], bindings={"owner": [erp["bob"]]}),
                       attribution={"agent": "loader"})
answer = operations.apply_intent(db, erp["bobs_deal"].name, "reassess", {"probability": Decimal("0.2")},
                                 principal=bob_assistant, idempotency_key="ann-assistant/0042")
print(answer["applied"], answer["replayed"])

listed = operations.intents(db, deal.name, principal=erp["assistant"])["intents"]
print([(entry["name"], entry["refusal"]["code"]) for entry in listed])

db.run(lambda tr: semantic(tr).update(erp["bobs_deal"], stage="lost"), attribution={"agent": "loader"})
operations.apply_intent(db, first.name, "check_contested", principal=erp["assistant"])
tr = db.new_transaction()
print(semantic(tr, principal=erp["assistant"]).get(first).contested)
tr.abort()
```

Output:

```text
migration.conversion_failed proposed
proposal.limit later
rule.required number
intent.reserved_to_people never
True False
[('move_to', 'intent.reserved_to_people'), ('reassess', 'rule.requires'), ('win', 'rule.requires'), ('match_contact', 'rule.requires'), ('check_contested', 'rule.requires')]
False
```

1. It is refused with `migration.conversion_failed`, the audit of the conversion that the acceptance's commit runs
   (decision D106), and the proposal stays `proposed`: nothing was accepted.
2. `proposal.limit`, retry `later`: after a person accepts or withdraws one of the agent's open proposals.
3. By the operation: `create` checks a required field at once, and the refusal names `number`. A dry run answers both
   kinds the same way.
4. `intent.reserved_to_people`, retry `never`: `move_to` declares no mode, so no agent applies it, through any call.
   The assistant tells Ann instead.
5. No: a key is the principal's. Bob's assistant's key `ann-assistant/0042` is another key, so the call applies.
6. None applies: `reassess`, `win`, `match_contact` and `check_contested` fail their `requires` (a won deal is closed),
   and `move_to` is for people.
7. `False`: the only other deal with Pat is closed. Running as its caller, the intent would read Ann's deals only,
   so it would answer `False` whatever Bob's deal said: the question is about deals the assistant does not read.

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
* An intent says what an agent may do with it: `never` (the default), `propose` or `allowed`. A role lists the
  intents it opens; the scope says on which records.
* `intents` says, before the agent tries, which intents apply and why the others do not; `apply_intent` applies one,
  or records a request a person accepts or refuses, under their own authority, with its `requires` checked again.
* A missing record, a record of another slice and an intent no role opens are one refusal. What the intent writes is
  checked against every record, so every rule holds whoever applies it.
* An intent reads with its caller's eyes (`runs_as="caller"`, the default), so it cannot be the confused deputy that
  reads for an agent what the agent may not. One that must read more declares `runs_as="definer"`, where a reviewer
  sees it.
* An idempotency key makes a retry safe: one commit, and the first answer for every retry, on any node.

Next: back to the [index](README.md), or to the [glossary](glossary.md).
