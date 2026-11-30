# 10. Rules and reports

> **Draft.** The prose is complete, and every sample of this chapter runs: they are generated into the chapter's
> script, `examples/tutorial/semantic/10_rules_and_reports.py`, with their outputs. The modules `erp_rules` and
> `erp_unknown` are in `examples/tutorial/`.

Chapter 4 made rules the thing a commit can refuse: an `Invariant` that every committed version satisfies.
That is the right tool for "a probability is between 0 and 1". It is the wrong tool for "a deal above 50000
needs a second approval", and the difference is the subject of this chapter: some rules are about what *can be
stored*, and some are about what *ought to be true*, and a database that treats both alike either refuses
legitimate work or stops being trusted. The design is the [evolving semantic
model](../../superpowers/specs/2026-11-30-semantic-model-evolution-design.md), sections 6 and 12.

The rules of this chapter come from `examples/tutorial/erp_rules.py`, a module that depends on `erp_model`:

```text
rules = module("erp_rules", depends=("erp_model",))

class OpportunityRules(Extension):
    __extends__ = "erp.Opportunity"
    __constraints__ = (
        Invariant("amount <= 50000", name="amount_cap", enforced=False, level="warned",
                  meaning="A deal above 50000 needs a second approval"),
        Invariant("amount > 0", name="positive_amount", enforced=False, level="audited",
                  meaning="An opportunity has a positive amount"),
    )
```

```python
from decimal import Decimal

from proto_db import MemoryStorage, ObjectSpace, ProtoValidationError
from proto_db.semantic import semantic

space = ObjectSpace(MemoryStorage())
db = space.new_database("erp")
db.run(lambda tr: tr.install_module("erp_model"))
db.run(lambda tr: tr.install_module("erp_rules"))

def load(tr):
    s = semantic(tr)
    ann = s.create("erp.User", login="ann", name="Ann Lee")
    pat = s.create("erp.Person", name="Pat Doe", company="Globex")
    return [s.create("erp.Opportunity", number=n, title=f"deal {n}", amount=Decimal(amount), owner=ann, contact=pat)
            for n, amount in ((1, "12000"), (2, "0"), (3, "0"), (4, "30000"))]

deals = db.run(load, attribution={"agent": "loader", "activity": "crm-import"})
```

## A rule that refuses is structural

The obvious design has one kind of rule with a switch: a constraint carries `enforced`, and when it is off
the rule is advisory. It looks flexible. It breaks the one promise the commit makes. If a rule can refuse a
write today and be switched off tomorrow, then "the stored entities satisfy the rule" is a statement about
*when you looked*, and so is every conclusion that relied on it: an index built because the field is never
empty, a report that divides by a field that is never zero, an agent that skips a check.

Add exceptions and it gets worse. A rule with `enforced=True` and a list of entities it does not apply to
would make "every stored entity satisfies this" false by construction, in a way no query can see without
reading the list.

The design draws one line, and draws it by what the commit can honestly guarantee:

* A **structural** rule is enforced at commit. A stored entity *always* satisfies it, with no exceptions,
  because a write that violates it is refused. Anything may depend on it.
* An **operational** rule never refuses a commit. It describes, warns or is audited, and what it tells you is
  about a moment, not a guarantee.

"A rule that refuses is structural by definition." A rule that has legitimate exceptions was never structural;
it is an operational rule that someone wrote with the wrong strength. For the same reason `enforced` is not a
free field: a module or a statement that could flip it would turn a structural rule operational with no one
told, or an operational rule structural with no check that the stored data meets it. It changes only through a
migration (the `tighten` of the promotion described below, or its converse `relax`: the two declared migrations that move a rule across the line).

## Levels: described, warned, audited

An operational rule has a level, and each one costs something different:

| Level | What it does | What it costs |
|---|---|---|
| `described` | catalogued, and spoken in the verbalization of the model | nothing at write time |
| `warned` | checked on each write of an entity it concerns; a violation is recorded in that commit's report; the commit proceeds | one evaluation per touched entity |
| `audited` | as `warned`, and also checked over *all* stored entities when an audit is run | a scan, when someone asks |

The level `warned` is checked in the commit that makes the write, on the entities that commit touched. A
violation cannot refuse the commit, so it is recorded where the next reader will see it: a commit report,
stored with the version, replaced by the next commit.

```python
db.run(lambda tr: semantic(tr).update(deals[3], amount=Decimal("60000")), attribution={"agent": "ann"})

tr = db.new_transaction()
s = semantic(tr)
print(s.get(deals[3]).amount)                     # committed: a warned rule never refuses
for report in s.commit_report():
    print(report["rule"], report["kind"], report["checked"], report["conforming"], len(report["violators"]))
tr.abort()
```

Output:

```text
60000
erp.Opportunity.amount_cap commit 1 0 1
```

The three levels exist because the cost of knowing differs. `warned` costs a little per write and says nothing
about entities nobody touched. `audited` says something about everything and costs a scan, which is why it runs
when asked and not on every commit.

**Promotion is the only road to structural, and it is paid for.** Making a rule structural means every stored
entity must already satisfy it, or the promise is false the moment it is made. So promoting is a migration that
runs an audit in the same transaction and is accepted only when the audit finds no violation and no exception.
The audit reads the whole of what it checks, so a write that lands between the audit and the commit conflicts
the acceptance, which reruns the audit. The cost of the guarantee is that it is checked, once, at the moment it
begins to be given.

## Exceptions

A legitimate exception to an operational rule is a statement, like the others of chapter 9: it names the rule,
the one entity exempted and the reason, and it has an author and a date because it is a commit.

```python
def accepted(kind, subject, value):
    proposal = db.run(lambda tr: semantic(tr).propose(kind, subject, value), attribution={"agent": "ann"})
    return db.run(lambda tr: semantic(tr).accept(proposal), attribution={"agent": "carla"})

accepted("rule_exception", "erp.Opportunity.amount_cap", (deals[3].name, "approved by the board, 2026-11-20"))
db.run(lambda tr: semantic(tr).update(deals[3], title="deal 4, board approved"), attribution={"agent": "ann"})

tr = db.new_transaction()
s = semantic(tr)
print(s.get(deals[3]).amount, s.commit_report())
exceptions = s.describe("erp.Opportunity")["notes"]["erp.Opportunity.amount_cap"]["rule_exception"]
print([(cell == deals[3].name, reason) for cell, reason in exceptions])
tr.abort()
```

Output:

```text
60000 []
[(True, 'approved by the board, 2026-11-20')]
```

The deal still holds 60000, and the commit that touched it reports nothing: the rule skips an exempted entity,
and a commit report lists only the rules that something in the commit violated. When one commit touches an
exempted deal and another deal that breaks the cap, the report of `amount_cap` counts the first under `exempted`
and names the second among its violators. The exception itself is a note of the rule, so `describe` shows it,
with its reason, to whoever reads the model.

An exemption names an *entity*, not a pattern, on purpose. A pattern ("deals over 50000 from Globex") is a
rule of its own, and it should be written and reviewed as one. A structural rule admits no exception at all;
asking for one is the signal that the rule is operational.

## A report describes one version forever

An audit runs the rule over everything stored and writes a **validation report**: the rule, the version it
checked, how many entities it checked, how many conform, how many are exempted, and a bounded sample of the
violators.

```python
def audit(tr):
    return semantic(tr).audit("erp.Opportunity.positive_amount")

report = db.run(audit, attribution={"agent": "ann", "activity": "audit"})
print(report["rule"], "at version", report["version"], "|", report["checked"], "checked,",
      report["conforming"], "conform,", len(report["violators"]), "violate")
```

Output:

```text
erp.Opportunity.positive_amount at version 7 | 4 checked, 2 conform, 2 violate
```

The tempting way to present this is "the rule's compliance": a percentage that `describe` shows beside the
rule. It would be wrong the day after, and no one would know when it stopped being true. A report is
instead **about one version and never becomes stale**: it states that at version 7 the rule had two
violators, and that sentence is as true in a year as today. `describe` shows the latest report of each rule
*with the version it refers to*, so a reader sees both the finding and how old the world it describes is.

This is what makes reports reproducible. Because every version of the database can be read as it was (chapter
7), the same audit over the same version gives the same report, from any process and at any later date. A
report that is a function of a named version can be re-derived and argued with; a "current compliance score"
cannot.

```python
tr = db.new_transaction()
s = semantic(tr)
latest = s.describe("erp.Opportunity")["reports"]["positive_amount"]
print("describe shows the report of version", latest["version"], "| the same one:", latest["version"] == report["version"])
tr.abort()
```

Output:

```text
describe shows the report of version 7 | the same one: True
```

## Caveats with the rows

A report is no use if the reader who needs it never opens it. The reader who needs it most is an agent that
just summed an attribute governed by a rule that is known to be violated.

The obvious fix is to put the warning in the attribute's meaning. A meaning is read once, when the model is
learned, and the sum is asked later, in another context. The design instead attaches the warning **to the
answer**. When a query's `where`, `aggregate`, `group_by` or `order_by` reads an attribute that an operational
rule's expression reads, the answer carries a `caveats` list: the rule, its level, its latest report and the
paths in the tree of the terms that read the attribute. The agent receives the caveat in the same message as the rows, so it
cannot answer without having been told.

```python
tr = db.new_transaction()
answer = semantic(tr).query({"from": ["via", ["cell", deals[0].name], "owner", "opportunities"],
                             "aggregate": ["sum", ["attr", "amount"]]})
print(answer["rows"])
for caveat in answer["caveats"]:
    report = caveat["report"]
    print(caveat["rule"], caveat["level"], caveat["paths"], "violators:", len(report["violators"]) if report else "no audit yet")
tr.abort()
```

Output:

```text
[{'sum': Decimal('72000')}]
erp.Opportunity.amount_cap warned ['/aggregate/1'] violators: no audit yet
erp.Opportunity.positive_amount audited ['/aggregate/1'] violators: 2
```

The number is returned, because it is a correct sum of what is stored; it is returned *with* the sentence that
says two of the rows it summed break a rule the model states. Whether that matters is for the reader to
judge, and the engine does not judge on their behalf: the same reasoning as chapter 8's warnings, for the same
reason.

## Unknown and no value, opt-in

A last distinction the model cannot yet express: a field that is empty because nobody knows the value, and a
field that is empty because there is none. A deal's expected close date is *unknown* until the customer says;
a deal that was lost has *no* close date to know. `None` says neither. A report, an agent or a person reading
`None` cannot tell "ask someone" from "there is nothing to ask", and a careful system wants to know.

The obvious fix is to make that distinction everywhere, so that every absent value is either one or the other.
It fails on the rule that this model has held since its first chapter: **`None` is the evolution signal.**
When a module adds a field, every entity written before it reads `None` for it; programs are written to treat
that as "not there yet", chapter 6 relies on it, and a migration is how it is resolved. If absence suddenly
read as one of two new values, every program that tests `is None` would change behaviour on data it never
touched.

So the distinction is **opt-in, per attribute**: a field declared with `unknown_allowed=True` may store the
two values `UNKNOWN` and `NO_VALUE`, and reading it returns exactly what was stored. A field that does not
declare it behaves as it always did, and a database that never uses it is byte for byte the database of today.
The expression language gains `is_unknown` and `has_no_value`, arithmetic with `UNKNOWN` is `UNKNOWN`, and
every comparison with either value is false, as it is with a missing one: `expected_close == "2026-12-01"` and
its `!=` are both false for an unknown date, so a question that must tell the unknown deals apart asks
`is_unknown`. Aggregates skip both and report how many unknown values they skipped, as a caveat with the rows
(a skipped `NO_VALUE` is exact, so it needs no caveat). A rule compared against an unknown value does not hold:
nobody can say it is met, so a warned rule reports it, unless the rule itself admits it with `is_unknown`.
The two values are stored in format 8: a reader that predates them refuses the space rather than reading them
as `None`.

```python
from proto_db import NO_VALUE, UNKNOWN

db.run(lambda tr: tr.install_module("erp_unknown"))     # adds expected_close = Field(str, unknown_allowed=True)
db.run(lambda tr: semantic(tr).update(deals[0], expected_close=UNKNOWN))
db.run(lambda tr: semantic(tr).update(deals[1], expected_close=NO_VALUE))

tr = db.new_transaction()
s = semantic(tr)
print([s.get(deal).expected_close for deal in deals[:3]])
answer = s.query({"from": ["via", ["cell", deals[0].name], "owner", "opportunities"],
                  "aggregate": ["count"], "where": ["is_unknown", ["attr", "expected_close"]]})
print(answer["rows"])
tr.abort()
space.close()
```

Output:

```text
[UNKNOWN, NO_VALUE, None]
[{'count': 1}]
```

The third deal, never touched, still reads `None`: absent. The first two say, in the stored data, which kind
of empty they are. The design keeps this cheap to adopt and cheap to ignore, and the experiment of chapter 8
decides whether it is worth adopting at all.

Next: [11. Migrations](11-migrations.md)
