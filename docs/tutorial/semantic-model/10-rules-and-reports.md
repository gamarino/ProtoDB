# 10. Rules and reports

A rule in the model is a sentence the business holds true: "a probability is between 0 and 1", "a deal above 50000
needs a second approval". For the model to be the source of truth about rules, two things must hold. Every rule must
be *in* the model, not in a form validator or a reviewer's checklist, so that every consumer sees it. And the model
must say, for each rule, **how strongly it holds**, because a reader who relies on a rule more than the database does
is as wrong as a reader who does not know it exists.

Chapter 4 made rules the thing a commit can refuse: an [invariant](glossary.md#invariant) that every committed
version satisfies. That is the right tool for "a probability is between 0 and 1". It is the wrong tool for "a deal
above 50000 needs a second approval", and the difference is the subject of this chapter: some rules are about what
*can be stored*, and some are about what *ought to be true*, and a database that treats both alike either refuses
legitimate work or stops being trusted. The chapter separates **[structural](glossary.md#structural-rule)** rules
from **[operational](glossary.md#operational-rule)** ones, gives the operational ones a
[level](glossary.md#rule-level), and shows where their findings go: a
**[commit report](glossary.md#commit-report)**, an **[audit](glossary.md#audit)** stored as a
**[validation report](glossary.md#validation-report)** of one version, and a **[caveat](glossary.md#caveat)**
attached to every answer that depends on the rule. The design is the [evolving semantic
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

Add exceptions and it gets worse. A rule with `enforced=True` and a list of entities it does not apply to would make
"every entity written through the model satisfies this" false by construction, in a way no query can see without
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
migration (the `tighten` of the promotion described below, or its converse `relax`: the two declared migrations
that move a rule across the line).

The line holds for rules that arrive later, too. A module that adds a *structural* invariant to a type that already
has stored entities is a claim about those entities, so the install evaluates the rule over them first and is
refused while one violates it (chapter 4 shows the refusal). The way there is the one this chapter builds: install
the rule as an operational one (`warned` or `audited`), which takes effect over any data because it refuses
nothing; fix the violators the audit names; then promote it. The same holds for a structural invariant of a
relationship (a positive quantity on an order line): it is checked on the relationship's records when they are
related, at commit and at install. A database written by an earlier release of `proto_db`, which did not check such
an invariant on those records, is never made stricter by an upgrade: the rule reads as described (`not_enforced`)
until a promotion audits the stored records (chapter 13).

## Levels: described, warned, audited

Two words of the declaration carry this line, and they are one idea, not two knobs:

* **`enforced=True`** (the default) **is structural**: the rule refuses, and it has no other level. Declaring a
  `level` on it is refused.
* **`enforced=False` is operational**, and `level` says how: `described` (the default when no level is given),
  `warned` or `audited`. Every operational rule spells `enforced=False`, in a module (`erp_rules` above) and in a
  rule declared as data alike (chapter 12), so that crossing the line is always written out where a reader sees it.

So `enforced=False` alone, as chapter 4 put it, is a rule at the level `described`: catalogued and spoken, never
evaluated on a write. A rule crosses the line only through the migrations named above: a `tighten` (a promotion)
makes it structural, a `relax` makes a structural rule operational at the level it names.

An operational rule has a **rule level**, and each one costs something different:

| Level | What it does | What it costs |
|---|---|---|
| `described` | catalogued, and spoken in the verbalization of the model | nothing at write time |
| `warned` | checked on each write of an entity it concerns; a violation is recorded in that commit's report; the commit proceeds | one check per touched entity |
| `audited` | as `warned`, and also checked over *all* stored entities when an audit is run | a scan, when someone asks |

The level `warned` is checked in the commit that makes the write, on the entities that commit touched. A
violation cannot refuse the commit, so it is recorded twice. The **commit report** is stored with the version and
describes that commit only, so the next commit replaces it. The finding also stays with the rule, as its **write
report**, until an audit of the rule or a later violating write replaces it; "Caveats with the rows", below, is
where a reader meets it.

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

"The last commit" is a moving target: in a busy database the next commit replaces the report before the writer
reads it. A writer that wants the report of **its own** commit asks for the version it committed: a transaction
knows it (`committed_version`), `history` has its entry, and a session over that version reads that commit's
report, however many commits came after:

```python
mine = db.new_transaction(attribution={"agent": "ann"})
semantic(mine).update(deals[3], title="deal 4, the large one")
mine.commit()
db.run(lambda tr: semantic(tr).update(deals[0], title="deal 1, renamed"), attribution={"agent": "bob"})  # next

entry = next(entry for entry in db.history() if entry.version == mine.committed_version)
print("my commit, version", entry.version, [r["rule"] for r in semantic(db.snapshot_at(entry)).commit_report()])
tr = db.new_transaction()
print("the last commit:   ", [r["rule"] for r in semantic(tr).commit_report()])
tr.abort()
```

Output:

```text
my commit, version 5 ['erp.Opportunity.amount_cap']
the last commit:    []
```

Ann's title change touched deal 4, which still breaks the cap, so her commit's report names the rule; Bob's commit,
which came after, broke nothing.

The level is part of the model, so it can change the way every meaning changes: by a statement. A `rule_level`
statement sets the level of an operational rule (never across the structural line, which only a migration crosses).
Making `amount_cap` audited, so that someone can ask for its compliance over every deal, is a proposal and an
acceptance, and the verbalization says the new level at once:

```python
level = db.run(lambda tr: semantic(tr).propose("rule_level", "erp.Opportunity.amount_cap", "audited",
                                               reason="finance reviews large deals monthly"),
               attribution={"agent": "ann"})
db.run(lambda tr: semantic(tr).accept(level), attribution={"agent": "carla"})
tr = db.new_transaction()
print([line for line in semantic(tr).verbalization("erp.Opportunity") if line.startswith("Rule")])
tr.abort()
```

Output:

```text
['Rule probability_range (structural): A probability is between 0 and 1.', 'Rule amount_cap (audited): A deal above 50000 needs a second approval.', 'Rule positive_amount (audited): An opportunity has a positive amount.', 'Rule number.required (structural): Every erp.Opportunity has a value for number.', 'Rule title.required (structural): Every erp.Opportunity has a value for title.', 'Rule amount.required (structural): Every erp.Opportunity has a value for amount.']
```

The three levels exist because the cost of knowing differs. `warned` costs a little per write and says nothing
about entities nobody touched. `audited` says something about everything and costs a scan, which is why it runs
when asked and not on every commit.

**Promotion is the only road to structural, and it is paid for.** Making a rule structural means every stored
entity must already satisfy it, or the promise is false the moment it is made. So promoting is a migration that
runs an audit in the same transaction and is accepted only when the audit finds no violation and no exception.
The audit reads the whole of what it checks, so a write that lands between the audit and the commit conflicts
the acceptance, which reruns the audit. The cost of the guarantee is that it is checked, once, at the moment it
begins to be given. Chapter 4's box ran the whole road on this very rule, `positive_amount` (installed `warned`
by `erp_positive_warned`, its violator fixed, then promoted); here `erp_rules` states it `audited`, which is the same
rule at another strength. Chapter 11 shows the promotion as the migration it is, and the exercises below take the
rule along the road again.

## Exceptions

A legitimate exception to an operational rule is a statement (`rule_exception`), like the others of chapter 9: it
names the rule, the one entity exempted and the reason, and it has an author and a date because it is a commit.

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

The deal still holds 60000, and the commit that touched it reports nothing: the rule skips an exempted entity, and a
commit report lists only the rules that something in the commit violated. When one commit touches an exempted deal
and another deal that breaks the cap, the report of `amount_cap` counts the first under `exempted` and names the
second among its violators. The exception itself is recorded with the rule, so `describe` shows it, with its reason,
to whoever reads the model.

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
erp.Opportunity.positive_amount at version 11 | 4 checked, 2 conform, 2 violate
```

The tempting way to present this is "the rule's compliance": a percentage that `describe` shows beside the
rule. It would be wrong the day after, and no one would know when it stopped being true. A report is
instead **about one version and never becomes stale**: it states that at version 11 the rule had two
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
describe shows the report of version 11 | the same one: True
```

## Caveats with the rows

A report is no use if the reader who needs it never opens it. The reader who needs it most is an agent that
just summed an attribute governed by a rule that is known to be violated.

The obvious fix is to put the warning in the attribute's meaning. A meaning is read once, when the model is learned,
and the sum is asked later, in another context. The design instead attaches the warning **to the answer**. When a
query's `where`, `aggregate`, `group_by` or `order_by` reads an attribute that an operational rule's expression
reads, the answer carries a `caveats` list: the rule, its level, its latest **audit** report (`report`, `None` when
the rule was never audited), the latest **write** that found it violated since that audit (`write_report`, absent
when none did), and the paths in the tree of the terms that read the attribute. The agent receives the caveat in the
same message as the rows, so it cannot answer without having been told.

```python
tr = db.new_transaction()
answer = semantic(tr).query({"from": ["extent", "erp.Opportunity"], "aggregate": ["sum", ["attr", "amount"]]})
print(answer["rows"])
for caveat in answer["caveats"]:
    report = caveat["report"]
    print(caveat["rule"], caveat["level"], caveat["paths"], "violators:", len(report["violators"]) if report else "no audit yet")
    if "write_report" in caveat:
        found = caveat["write_report"]
        print("   a write found it violated since: version", found["version"], "violators:", len(found["violators"]))
tr.abort()
```

Output:

```text
[{'sum': Decimal('72000')}]
erp.Opportunity.amount_cap audited ['/aggregate/1'] violators: no audit yet
   a write found it violated since: version 5 violators: 1
erp.Opportunity.positive_amount audited ['/aggregate/1'] violators: 2
```

The number is returned, because it is a correct sum of what is stored; it is returned *with* the sentence that
says two of the rows it summed break a rule the model states. The cap was never audited, but the commit of
version 5 found deal 4 above it, and that finding stays with the rule (`write_report`) after later commits replace
the commit report, until an audit or the next violating write replaces it. Whether that matters is for the reader to
judge, and the engine does not judge on their behalf: the same reasoning as chapter 8's warnings, for the same
reason.

A caveat follows what the answer depends on, not the words of the tree. The users' `pipeline` is a computed
attribute that adds up their deals' `amount`, so a sum of `pipeline` reads `amount` through the expression and
carries the same caveats, at the path of the term that reads `pipeline` (and `check_query` gives it the unit
warning of `amount`, by the same walk of the expression). Asking the question another way never drops what the
model knows about the figures:

```python
tr = db.new_transaction()
answer = semantic(tr).query({"from": ["extent", "erp.User"], "aggregate": ["sum", ["attr", "pipeline"]]})
print([(caveat["rule"], caveat["paths"]) for caveat in answer["caveats"]])
tr.abort()
```

Output:

```text
[('erp.Opportunity.amount_cap', ['/aggregate/1']), ('erp.Opportunity.positive_amount', ['/aggregate/1'])]
```

Two questions a builder of agents asks here. **Is a caveat on every sum over `amount` noise?** No more than the
unit warning that comes with it (chapter 8's table says when that one appears, and why every sum of this ERP's
`amount` carries it). A caveat names a rule the model states about the very attribute summed, with its level and
what is known of it. "No audit yet" is not filler; it is the honest answer to "is this rule known to hold?", and
the way to turn it into a better answer is to audit, after which the caveat carries a report with its version.
Read the two reports for what they are: "no audit" means nobody has checked every entity, not that no violation is
known (a write report says what writes found), and "no write report" means only that no write found a violation
since the last audit, over the entities those writes touched. So every rule that governs a figure an agent or a
report gives out deserves a **scheduled audit** (`audit(rule)`, run by an operator's job): it is the only report
that speaks for every stored entity at one version.
**What should an agent say?** The figure, the version it is true of, and each caveat in a plain sentence: "Total
72000, as of the version the answer names; two deals break 'an opportunity has a positive amount' at the audit of version 11; the
50000 cap has never been audited, and a write found a deal above it at version 5." [Chapter 15](15-agent-over-the-model.md) builds that sentence from the JSON an
agent receives.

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
A reader of an earlier release that cannot represent the two values refuses the space rather than reading them
as `None`.

```python
from proto_db import NO_VALUE, UNKNOWN

db.run(lambda tr: tr.install_module("erp_unknown"))     # adds expected_close = Field(str, unknown_allowed=True)
db.run(lambda tr: semantic(tr).update(deals[0], expected_close=UNKNOWN))
db.run(lambda tr: semantic(tr).update(deals[1], expected_close=NO_VALUE))

tr = db.new_transaction()
s = semantic(tr)
print([s.get(deal).expected_close for deal in deals[:3]])
answer = s.query({"from": ["extent", "erp.Opportunity"],
                  "aggregate": ["count"], "where": ["is_unknown", ["attr", "expected_close"]]})
print(answer["rows"])
tr.abort()
```

Output:

```text
[UNKNOWN, NO_VALUE, None]
[{'count': 1}]
```

The third deal, never touched, still reads `None`: absent. The first two say, in the stored data, which kind
of empty they are. The design keeps this cheap to adopt and cheap to ignore, which is why it is opt-in; whether it
helps an agent answer better is for the experiment of chapter 8 to measure, and has not been measured.

## Ask the model: which rules hold, how strongly, and when were they last checked?

A new analyst is told "deals are capped at 50000". Before repeating it in a report, the analyst asks the model
what it actually holds. The obvious place to look is the code that writes deals, which shows the rules one program
checks, not the rules the database holds. The model answers in three reads: the rules and their levels (the
verbalization), the latest report of each rule with its version (`describe`), and what the last commit broke
(the commit report):

```python
tr = db.new_transaction()
s = semantic(tr)
for line in s.verbalization("erp.Opportunity"):
    if line.startswith("Rule"):
        print(line)
for name, report in sorted(s.describe("erp.Opportunity")["reports"].items()):
    print(f"latest report of {name}: version {report['version']}, {len(report['violators'])} violator(s)")
print("the last commit broke:", [report["rule"] for report in s.commit_report()])
tr.abort()
```

Output:

```text
Rule probability_range (structural): A probability is between 0 and 1.
Rule amount_cap (audited): A deal above 50000 needs a second approval.
Rule positive_amount (audited): An opportunity has a positive amount.
Rule number.required (structural): Every erp.Opportunity has a value for number.
Rule title.required (structural): Every erp.Opportunity has a value for title.
Rule amount.required (structural): Every erp.Opportunity has a value for amount.
latest report of positive_amount: version 11, 2 violator(s)
the last commit broke: ['erp.Opportunity.positive_amount']
```

The answer to "are deals capped at 50000?" is now precise: the cap is a rule of the model, it is *audited*, it
refuses nothing, and whoever needs to know how many deals break it asks for an audit, whose report will name the
version it describes. "Capped" was the wrong word, and only the model could say so. (The last commit, which wrote
deal 2's close date, reports `positive_amount` because deal 2 still holds 0: a rule is checked on every entity a
commit touches, whatever field it changed.)

> **The copy that drifts.** The tempting home for "a deal above 50000 needs a second approval" is the form that
> creates deals: a validator that refuses the input. The import script, a correction made from a console and the
> intent written next year never pass through the form, so the rule holds for one door and is believed of the
> whole database. In the model, the rule is checked on every semantic write, and a write that breaks a warned or audited
> rule is let in *and reported*, so nothing breaks it silently:

```python
def form_validator(amount):                 # the copy: it guards one door
    if amount > 50000:
        raise ValueError("needs a second approval")

try:
    form_validator(Decimal("75000"))                                           # a person, through the form
except ValueError as error:
    print("the form:", error)
db.run(lambda tr: semantic(tr).update(deals[2], amount=Decimal("75000")),     # a script: no form involved
       attribution={"agent": "nightly-import"})
tr = db.new_transaction()
s = semantic(tr)
print("stored:", s.get(deals[2]).amount)
print("reported:", [(report["rule"], len(report["violators"])) for report in s.commit_report()])
tr.abort()
```

Output:

```text
the form: needs a second approval
stored: 75000
reported: [('erp.Opportunity.amount_cap', 1)]
```

> The form never saw the 75000; the model did. And because the rule is operational, the import was not blocked
> either: the model says exactly what it was told to say, at the strength it was told to hold it.

## What this does not do

- **An operational rule never blocks, and nothing audits on its own.** A `warned` rule looks only at the entities
  a commit touches; a violator nobody touches is found by an audit, and an audit runs when someone calls
  `audit(rule)`. The database schedules nothing: a regular audit is an operator's job, for example a scheduled
  job that opens the database and calls `audit` for each rule. "Audit" means this check of one rule over one
  version, and an install's check of a stricter declaration (chapter 6); the record of who changed what, which a
  governance reader may call an audit trail, is attribution and history (chapters 7 and 9).
- **A report names a sample, not every violator.** It lists at most 20 violators. The count is `checked` minus
  `conforming`, and `checked` leaves out the exempted entities. Every violator, exempted ones included, is found
  by a query whose `where` is the opposite of the rule's condition (chapter 4 shows one).
- **A caveat does not say which rows break the rule.** The answer still includes the violators: a sum over
  `amount` adds the zero deals in. The caveat names the rule, its level and its latest reports; filtering them out
  is a question the asker writes.
- **An exception names one entity and does not expire.** It holds whatever later happens to that entity, until a
  person retracts it. A pattern of exceptions is a rule of its own, and a structural rule takes none.
- **Unknown and no value are opt-in, per field.** A field without `unknown_allowed=True` cannot store them, and a
  stored `None` is never turned into either: absent stays absent
  ([D83](../../decisions.md), [semantic evolution](../../source/semantic-evolution.rst)).

## Exercises

**1.** Audit `amount_cap` now. Before running it, predict how many deals it checks, how many conform, how many are
exempted and how many violate.

<details>
<summary>Solution</summary>

Deal 4 (60000) is exempted by the board's exception, so the rule is not evaluated on it: three deals are checked.
Deal 1 (12000) and deal 2 (0) conform to the cap, and deal 3 (75000, the nightly import) violates it:

```python
report = db.run(lambda tr: semantic(tr).audit("erp.Opportunity.amount_cap"), attribution={"agent": "ann"})
print(report["checked"], "checked,", report["conforming"], "conform,", report["exempted"], "exempted,",
      len(report["violators"]), "violate")
```

Output:

```text
3 checked, 2 conform, 1 exempted, 1 violate
```

</details>

**2.** Finance wants `positive_amount` to be structural. Take it there, and show that it then refuses a zero.

<details>
<summary>Solution</summary>

The road of this chapter and of chapter 4: the promotion is refused while violators exist (deal 2 still holds 0),
the data is fixed by whoever knows the right value, and the promotion then audits again and succeeds:

```python
from proto_db import ProtoConstraintError

def promote(tr):
    semantic(tr).promote("erp.Opportunity.positive_amount", reason="every deal carries its value")

try:
    db.run(promote, attribution={"agent": "carla"})
except ProtoValidationError as error:
    print("refused:", str(error).split("promoted: ", 1)[1].split(";")[0])
db.run(lambda tr: semantic(tr).update(deals[1], amount=Decimal("800")), attribution={"agent": "ann"})
db.run(promote, attribution={"agent": "carla"})
tr = db.new_transaction()
print([line for line in semantic(tr).verbalization("erp.Opportunity") if "positive_amount" in line])
tr.abort()
try:
    db.run(lambda tr: semantic(tr).update(deals[1], amount=Decimal("0")))
except ProtoConstraintError as error:
    print("refused:", error.constraint)
```

Output:

```text
refused: at version 17, 1 violator(s) and 0 exception(s) in force
['Rule positive_amount (structural): An opportunity has a positive amount.']
refused: positive_amount
```

</details>

**3.** An edge case. How many deals have an expected close date *different from* "2026-12-01"? Compare the answer
of `!=` with what the stored values say, and explain the difference.

<details>
<summary>Solution</summary>

Deal 1's date is unknown, deal 2's does not exist, and deals 3 and 4 have none stored (absent). Every comparison
with an unknown, a no-value or an absent value is false, `!=` included, so the count is zero although no deal has
that date. A question that must count the unknown ones says so with `is_unknown`:

```python
OWNED = ["extent", "erp.Opportunity"]
tr = db.new_transaction()
s = semantic(tr)
for where in (["!=", ["attr", "expected_close"], ["const", "2026-12-01"]],
              ["is_unknown", ["attr", "expected_close"]],
              ["has_no_value", ["attr", "expected_close"]]):
    print(where[0], s.query({"from": OWNED, "where": where, "aggregate": ["count"]})["rows"])
tr.abort()
space.close()
```

Output:

```text
!= [{'count': 0}]
is_unknown [{'count': 1}]
has_no_value [{'count': 1}]
```

</details>

Next: [11. Migrations](11-migrations.md)
