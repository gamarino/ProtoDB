# 14a. A model over a legacy system of record

`proto_db` aims to *derive the data from the ontology* ([chapter 0](00-why-a-model.md)): the model is the schema of
record, the facts are stored as instances of it, and every write is checked by it. That is the main objective, and
the rest of this tutorial follows it. This page is the other path, the one a reader with an existing database asks
about first: the facts stay in a legacy **system of record** (an old CRM on PostgreSQL, a warehouse, a SaaS
application), and an ontology in `proto_db` sits over a copy of them, loaded or synced by a job. It is possible, it
is useful, and it is secondary. The page works it through with code, and ends with an honest list of what the copy
keeps and what it loses.

The legacy system here is a small CRM in SQLite (the standard library's `sqlite3`, in memory), with two tables and
no rules beyond its column types. One deal has a probability of 1.5, which the ERP's model forbids, and one has an
amount of 0:

```python
import sqlite3
from decimal import Decimal

from proto_db import MemoryStorage, ObjectSpace, ProtoConstraintError
from proto_db.agent import operations
from proto_db.semantic import semantic

legacy = sqlite3.connect(":memory:")
legacy.executescript("""
CREATE TABLE users (login TEXT PRIMARY KEY, name TEXT NOT NULL);
CREATE TABLE deals (number INTEGER PRIMARY KEY, title TEXT NOT NULL, amount TEXT NOT NULL, stage TEXT NOT NULL,
                    probability TEXT NOT NULL, owner TEXT NOT NULL REFERENCES users, contact TEXT NOT NULL);
INSERT INTO users VALUES ('ann', 'Ann Lee'), ('bob', 'Bob Ruiz');
INSERT INTO deals VALUES (1, 'ERP licences', '12000', 'proposal', '0.4', 'ann', 'Pat Doe'),
                         (2, 'Support plan', '3000', 'won', '1', 'ann', 'Pat Doe'),
                         (3, 'Data migration', '0', 'lead', '0.1', 'bob', 'Lou Kim'),
                         (4, 'Training', '2500', 'proposal', '1.5', 'bob', 'Lou Kim');
""")
```

## The model, and a sync job

The ontology is the ERP of the earlier chapters (`erp_model`) with its operational rules (`erp_rules`, chapter 10).
Nothing in it knows about SQLite: the model describes deals, and the job maps the legacy rows onto it.

The job is the whole integration, so it is worth reading line by line. Each legacy row becomes one commit, so that a
row the model refuses is refused alone and the others are still copied. Every commit declares the same
[attribution](glossary.md#attribution): the agent is the sync job and the source is the legacy system, because that
is all the copy knows about who wrote the fact. A row that changed nothing writes nothing:

```python
space = ObjectSpace(MemoryStorage())
db = space.new_database("erp")
db.run(lambda tr: tr.install_module("erp_model"))
db.run(lambda tr: tr.install_module("erp_rules"))

SYNC = {"agent": "legacy-sync", "source": "sqlite:crm"}
ROWS = "SELECT number, title, amount, stage, probability, owner, contact FROM deals ORDER BY number"

def find(s, type_name, name, value):
    """The handle of the entity of type_name whose name equals value, or None."""
    tree = {"from": ["extent", type_name], "where": ["==", ["attr", name], ["const", value]]}
    members = s.query(tree, members=True)["members"]
    return members[0].entity if members else None

def copy_row(row):
    number, title, amount, stage, probability, owner, contact = row

    def write(tr):
        s = semantic(tr)
        user = find(s, "erp.User", "login", owner)
        if user is None:
            [name] = legacy.execute("SELECT name FROM users WHERE login = ?", (owner,)).fetchone()
            user = s.create("erp.User", login=owner, name=name)
        person = find(s, "erp.Person", "name", contact) or s.create("erp.Person", name=contact)
        fields = {"title": title, "amount": Decimal(amount), "stage": stage, "probability": Decimal(probability)}
        deal = find(s, "erp.Opportunity", "number", number)
        if deal is None:
            s.create("erp.Opportunity", number=number, owner=user, contact=person, **fields)
            return
        stored = s.get(deal)
        changed = {name: value for name, value in fields.items() if stored[name] != value}
        if changed:
            s.update(deal, **changed)
    db.run(write, attribution=SYNC)

def sync():
    """Copy every legacy deal; return the rows the model refused, with the rule that refused each."""
    refused = []
    for row in legacy.execute(ROWS).fetchall():
        try:
            copy_row(row)
        except ProtoConstraintError as error:
            refused.append((row[0], error.constraint))
    return refused

print("refused:", sync())
first_sync = db.history()[0]
tr = db.new_transaction()
copied = semantic(tr).query({"from": ["extent", "erp.Opportunity"], "select": ["number", "amount", "probability"],
                             "order_by": [[["attr", "number"], "asc"]]})["rows"]
print("copied: ", [(row["number"], str(row["amount"]), str(row["probability"])) for row in copied])
tr.abort()
```

Output:

```text
refused: [(4, 'probability_range')]
copied:  [(1, '12000', '0.4'), (2, '3000', '1'), (3, '0', '0.1')]
```

Deal 4 is not in `proto_db`: its probability of 1.5 breaks `probability_range`, a structural rule, so its commit was
refused, and the job knows which rule refused it. The legacy CRM accepted that row years ago, because nothing there
checks it; the copy is where the model's rules first meet the data.

## What the copy keeps

Everything this tutorial taught applies to the copy, as to any data stored in `proto_db`.

**Rules at write.** The structural rule refused deal 4, above. The operational rules did not refuse deal 3, whose
amount is 0, but the commit that copied it found `positive_amount` violated, and the finding stays with the rule
([write report](glossary.md#write-report), chapter 10), however many commits came after it:

```python
tr = db.new_transaction()
found = semantic(tr).write_reports()["erp.Opportunity.positive_amount"]
tr.abort()
print("positive_amount: a write found", len(found["violators"]), "violator(s) at version", found["version"])
```

Output:

```text
positive_amount: a write found 1 violator(s) at version 5
```

**Audits and caveats.** An audit checks every copied deal at one version, and an agent's answer over the copy carries
what the model knows about its figures, with its version and a `trust` that says how the answer was produced (chapter
15):

```python
db.run(lambda tr: semantic(tr).audit("erp.Opportunity.positive_amount"), attribution={"agent": "dana"})
answer = operations.query(db, {"from": ["extent", "erp.Opportunity"], "aggregate": ["sum", ["attr", "amount"]]},
                          checked=True)
print(answer["rows"], "at version", answer["version"]["number"], "| trust:", answer["trust"]["basis"])
for caveat in answer["caveats"]:
    report = caveat["report"]
    print(" ", caveat["rule"], caveat["level"], "| audit:",
          f"version {report['version']}, {len(report['violators'])} violator(s)" if report else "none")
```

Output:

```text
[{'sum': '15000'}] at version 6 | trust: checked
  erp.Opportunity.amount_cap warned | audit: none
  erp.Opportunity.positive_amount audited | audit: version 5, 1 violator(s)
```

**History and reads as of a version.** The sync is a sequence of commits, so the copy has a history, and any earlier
state of it can be read with the model of its time. Between two syncs the legacy CRM re-prices deal 1 twice and
fixes deal 4's probability; the next sync copies what it finds:

```python
legacy.execute("UPDATE deals SET amount = '14000' WHERE number = 1")
legacy.execute("UPDATE deals SET amount = '15000' WHERE number = 1")
legacy.execute("UPDATE deals SET probability = '0.5' WHERE number = 4")
print("refused:", sync())

def amount_of_deal_1(snapshot):
    s = semantic(snapshot)
    return s.get(find(s, "erp.Opportunity", "number", 1)).amount

print("deal 1 now:", amount_of_deal_1(db.snapshot_at(db.history()[0])),
      "| as of the first sync:", amount_of_deal_1(db.snapshot_at(first_sync)))
```

Output:

```text
refused: []
deal 1 now: 15000 | as of the first sync: 12000
```

**Checked reads, and agents held to the model.** Every query over the copy, a program's and an agent's alike, is
checked against the model for names and kinds before it reads anything: a name the model does not declare is
refused. A value the model does not list, or a unit that does not add up, is a finding the answer carries in its
`diagnostics`, not a silent result; a checked query (`checked_query` of chapter 1a, `checked=True` for an agent,
chapters 8 and 15) asks for all of it first and stops on an error. The agent never sees the legacy schema at all; it
sees the model.

## What the copy loses

The guarantees are about the copy. Three things stay outside them, and an honest design states them to every reader
of the copy:

```python
def amounts_of_deal_1():
    """Each amount deal 1 held in proto_db's history, oldest first, with the version that first held it."""
    held = []
    for entry in reversed(db.history()):
        if entry.attribution != SYNC:                       # only the sync writes deals
            continue
        s = semantic(db.snapshot_at(entry))
        deal = find(s, "erp.Opportunity", "number", 1)
        if deal is not None and (not held or held[-1][1] != s.get(deal).amount):
            held.append((entry, s.get(deal).amount))
    return held

print("deal 1's amounts in proto_db's history:", [str(amount) for _, amount in amounts_of_deal_1()])

tr = db.new_transaction()
sources = semantic(tr).coverage("erp.Opportunity")["attributes"]["amount"]["sources"]
tr.abort()
print("who wrote the copied amounts:", sources)

legacy.execute("UPDATE deals SET probability = '2' WHERE number = 2")      # the legacy application, directly
[legacy_value] = legacy.execute("SELECT probability FROM deals WHERE number = 2").fetchone()
tr = db.new_transaction()
s = semantic(tr)
print("deal 2's probability: legacy", legacy_value,
      "| proto_db", s.get(find(s, "erp.Opportunity", "number", 2)).probability)
tr.abort()
print("the next sync refuses it:", sync())
```

Output:

```text
deal 1's amounts in proto_db's history: ['12000', '15000']
who wrote the copied amounts: {'sqlite:crm': 4}
deal 2's probability: legacy 2 | proto_db 1
the next sync refuses it: [(2, 'probability_range')]
```

* **Writes that bypass `proto_db` are not checked.** The legacy application wrote a probability of 2 into deal 2,
  and nothing stopped it: the model's rules run at `proto_db`'s commits, and that write was not one. The next sync
  refuses to copy it, so from then on the two systems disagree, and the copy is the one that is *not* the system of
  record. Somebody must fix the legacy row; `proto_db` can only report it.
* **History only of what was synced.** The legacy CRM held 14000 for deal 1 for a while; `proto_db` never saw it, so
  its history goes from 12000 to 15000. A read as of a version reads the copy as it was after a sync, not the legacy
  database at that moment, and a sync every hour gives an hourly history at best.
* **The legacy system stays the system of record for its own writes.** Every copied value is attributed to the sync
  job and its source, `sqlite:crm`; who changed it in the CRM, and why, is in the CRM's own logs if anywhere. The
  copy cannot answer "who decided this amount?" for a fact it did not see written.

What it does not lose: the **model** itself. Meanings, statements and their history, verified queries, the
verbalization and the agent's boundary are about the model, which lives only in `proto_db`, so they are as complete
over a copy as over data written here.

## Which way to go

An ontology over a legacy copy is a reasonable first step: it gives every consumer one model to read, and it finds
the data the model's rules refuse (deal 4, deal 2 above), often for the first time. It is not where the model pays off
most. The model governs what is written through it, so the further a business moves its writes into `proto_db` (the
application writes deals through the semantic session, and the legacy table becomes an export, or is retired), the
more of the list above moves from "loses" to "keeps". That is the model-first direction chapter 0 describes: the data
derived from the ontology, not the ontology described over the data.

## What this does not do

The list above is about any copy. These limits are of this job, and of the approach:

- **`proto_db` ships no connector to the legacy database.** The job is your code: how often it runs, and what it does
  when the legacy system is down, is yours to decide.
- **A deleted legacy row stays in the copy.** The job creates and updates; a deal removed from the CRM is still in
  `proto_db`. No entity is deleted (chapter 2), so a job that compares both sides can only mark it: unlink it, or
  set a state the model declares for it. It stays an entity, and every earlier version keeps it.
- **The mapping is a copy the model does not check.** The job matches a contact by name, so two people with one name
  become one `erp.Person`; it converts text to decimals and copies stages as the CRM spells them, so a stage outside the
  model's list is refused (exercise 1). The model checks what the job writes, not whether it was mapped right.
- **A sync is many commits, not one state.** Each row is its own commit, so a reader during a sync sees some rows
  new and others old. One commit for the whole sync would be atomic, and one refused row would then refuse all of it.
  A middle way is batches of rows, each a commit, with a refused batch retried row by row so that only the refused
  rows are left for a person; a reader who needs one state reads the version the last batch produced.
- **An answer from the copy names a `proto_db` version, not the legacy state.** Nothing in it says when the last
  sync ran or what the CRM held then, unless the job records it: the attribution of its commits (`activity`,
  `source`) and the history's `committed_at` say when each row was copied, which is also the only time the copy
  knows. "When the database learned it" (chapter 7) becomes "when the job copied it".
- **The copy is not written back.** A correction made in `proto_db` to a copied field is overwritten by the next
  sync, which writes every field that differs from the CRM's, so corrections belong in the CRM while it is the
  system of record.
- **A refused row is recorded only by the job.** The refused commit writes nothing, so `proto_db` keeps no trace of
  deal 4; the list `sync()` returns is the only record, and the job must keep it.

## Exercises

**1.** The sync job copies `stage` as the legacy CRM spells it. A new legacy row has the stage `"closed"`, which the
model does not list. Is it copied, and what does a program asking for the closed deals learn?

<details>
<summary>Solution</summary>

It is not copied. The stages are an enforced list (chapter 1), so the row's commit is refused, as deal 4's was, and
`sync()` names the rule that refused it:

```python
legacy.execute("UPDATE deals SET probability = '1' WHERE number = 2")            # the legacy row fixed first
legacy.execute("INSERT INTO deals VALUES (5, 'Audit', '900', 'closed', '1', 'bob', 'Lou Kim')")
print("refused:", sync())
tr = db.new_transaction()
answer = semantic(tr).query({"from": ["extent", "erp.Opportunity"],
                             "where": ["==", ["attr", "number"], ["const", 5]], "aggregate": ["count"]})
tr.abort()
print("deal 5 in the copy:", answer["rows"])
```

Output:

```text
refused: [(5, 'erp.Opportunity.stage.enumeration')]
deal 5 in the copy: [{'count': 0}]
```

The legacy word stopped at the copy, and the job knows which rule stopped it, so a program asking for the closed
deals never meets a stage the model does not have. The fix belongs to the mapping, in the sync job: what does the
CRM mean by "closed"? The model's intent `move_to` says it (a won or lost opportunity is closed), so the job maps
the row to one of the two. Had the list been only described (an `Enum` with no `enforced`, as a membership's `role`
is), the row would have been copied, and a query asking for "closed" would have carried the `undeclared_value`
warning instead.

</details>

**2.** Who should be able to answer "who set deal 1's amount to 15000?", and what does the copy say?

<details>
<summary>Solution</summary>

The legacy CRM, which saw the write. The copy says only which version copied it, and that the sync job did, from
`sqlite:crm`:

```python
[(copied_at, _)] = [(entry, amount) for entry, amount in amounts_of_deal_1() if amount == Decimal("15000")]
print("version", copied_at.version, "|", copied_at.attribution)
space.close()
legacy.close()
```

Output:

```text
version 7 | {'agent': 'legacy-sync', 'source': 'sqlite:crm'}
```

An attribution names who wrote the fact into `proto_db`. Over a copy, that is the job; the person is upstream.

</details>

Next: [15. An agent over the model](15-agent-over-the-model.md), or back to [14. One truth, many
consumers](14-one-truth-many-consumers.md)
