# 0. Why a model: one truth, many readers

**Where `proto_db` stands, plainly.** `proto_db` aims to *derive the data from the ontology*: the ontology is the
schema of record. (An ontology here is a closed schema with meanings that the database checks, not an OWL ontology:
there is no open world and no inference; "Where this sits" below compares the two.) Facts are stored as instances of
the model and checked by it, not described by a layer over another schema. The model is the source of truth, and it
governs the facts `proto_db` stores: they are checked against the model's rules at commit, their history is kept, and
every change of meaning stated in the database is an attributed statement. Keeping a separate ontology over a system
of record that lives in a legacy database (PostgreSQL, Snowflake and the like) is possible, for example by loading or
syncing the facts into `proto_db`, but it is not the main objective, and it is not the only way to evaluate
`proto_db`. The honest consequence: the model's guarantees (rules at commit, history, reads as of a version) apply to
the facts stored in `proto_db`; data that stays in another system is governed by that system. [Chapter
14a](14a-a-legacy-system-of-record.md) works that path through, with a sync from a small legacy database, and says
what it keeps and what it loses.

This chapter has no API to learn. It states the problem the semantic model of `proto_db` exists to solve, says what
the model is in plain terms, and says precisely what "the model is the [source of truth](glossary.md#source-of-truth)"
means, including what it does *not* mean. It runs code, as every chapter does, because every claim in this
tutorial is shown, not asserted; but here the code is a **preview**: read each block's output, not its calls. Every
call is taught later, in the chapter the table in "The habit: ask the model first" names, and none of it is needed
to follow the argument. It ends with the one habit every later chapter trains: **to answer a
question about the business, ask the model first.** Words in bold the first time are defined in the
[glossary](glossary.md).

## The problem: the truth about a business lives in copies

Ask a company what its "pipeline" is and you will get an answer from wherever the asker happens to look. The sales
application computes it in code. The finance report has its own SQL, written from a wiki page. The AI assistant that
answers managers' questions was given a paragraph in its prompt. A senior salesperson knows "the real rule" from a
meeting two years ago. Each of those is a **[copy](glossary.md#copy-that-drifts)** of one piece of knowledge, and
each copy was correct on the day it was made.

Copies drift. Nobody decides that the finance report should disagree with the application; it simply was not
changed when the application was. The cost is not the disagreement itself but that nobody can tell, from any one
copy, that it has become wrong. The report runs, the number looks plausible, and it is presented to a board.

Here is that story on the ERP this tutorial uses throughout (users, persons, opportunities; chapter 1 declares
it). Ann owns four deals:

```python
from decimal import Decimal

from proto_db import MemoryStorage, ObjectSpace
from proto_db.semantic import semantic

space = ObjectSpace(MemoryStorage())
db = space.new_database("erp")
db.run(lambda tr: tr.install_module("erp_model"), attribution={"agent": "carla"})

def load(tr):
    s = semantic(tr)
    ann = s.create("erp.User", login="ann", name="Ann Lee")
    pat = s.create("erp.Person", name="Pat Doe", company="Globex")
    deals = [s.create("erp.Opportunity", number=n, title=f"deal {n}", amount=Decimal(amount), stage=stage,
                      probability=Decimal(p), owner=ann, contact=pat)
             for n, amount, stage, p in ((1, "12000", "proposal", "0.5"), (2, "3000", "won", "1"),
                                         (3, "8000", "lost", "0"), (4, "5000", "lead", "0.1"))]
    return ann, deals

ann, deals = db.run(load, attribution={"agent": "loader", "source": "crm-import"})
```

Suppose that last quarter the sales director decided that a won deal stays in the pipeline, so that the forecast
does not drop on the day a deal closes. The developer changed one line of the application.
Nobody changed the wiki ("the pipeline is the open deals"), the finance report written from it, or the
assistant's prompt ("the pipeline is the expected value of the open deals"). Three consumers now answer the
same question:

```python
OPEN = ("lead", "qualified", "proposal")

def finance_report(s, user):            # the report's SQL, transcribed from the wiki
    return sum(o.amount for o in s.get(user).opportunities if o.stage in OPEN)

def assistant(s, user):                 # what the prompt told the assistant to compute
    return sum(o.expected for o in s.get(user).opportunities if o.stage in OPEN)

tr = db.new_transaction()
s = semantic(tr)
print("finance report:", finance_report(s, ann))
print("assistant:     ", assistant(s, ann))
print("the model:     ", s.get(ann).pipeline)
tr.abort()
```

Output:

```text
finance report: 17000
assistant:      6500.0
the model:      20000
```

Three numbers, and every one of them is computed correctly from its own definition. Which one is "the
pipeline"? From inside any of the three programs there is no way to know. The question is not arithmetic; it is
*where the definition lives*. As long as each consumer holds its own copy, the answer is "wherever you happened
to look".

The obvious fixes do not remove the copies. A better wiki is one more copy, with no way to check that the code
agrees with it. A code review rule ("update the wiki when you change the pipeline") relies on memory, which is
exactly what failed. Putting the definition in a shared library helps Python programs and nobody else: not the
SQL, not the agent, not the person reading the report. What removes the drift is a single place that *states*
the definition, that every consumer *reads* instead of copying, and that the database itself *enforces or
reports against*. That place is the model.

## What a model is here

In `proto_db`, the **semantic model** (an ontology, in the vocabulary of knowledge representation) is a
description of the business that is stored *in the database*, next to the data it describes. It has six kinds
of content, and every one of them is readable by any program, in any language, without the code that declared
it (a Python program that opens the database also loads that code, to check that it agrees with what is stored,
chapter 5; the answers come from what is stored):

* **Concepts**: the kinds of things the business talks about, the **[entity types](glossary.md#entity-type)**
  (`erp.User`, `erp.Opportunity`), each with a **[meaning](glossary.md#meaning)** in words, a label and synonyms (an
  opportunity is also a "deal").
* **Relations**: how entities connect, declared once with both ends (an opportunity has exactly one owner, a
  user has any number of opportunities).
* **Attributes with meaning and units**: `amount` is "the amount of the sale if it is won", in the company's
  currency; `expected` is computed as `amount * probability`; `pipeline` is a sum with a stated condition.
* **Rules, with a level**: what must be true (`probability` is between 0 and 1), and how strongly the database
  holds it: refused at commit (**[structural](glossary.md#structural-rule)**), or warned and audited
  (**[operational](glossary.md#operational-rule)**).
* **Provenance**: which module declared each element, and for every change of meaning, who stated it, when, on
  whose behalf and why (**[attribution](glossary.md#attribution)** and **[statements](glossary.md#statement)**).
* **History**: every version of the model stays readable, so "what did 'pipeline' mean in March?" has an exact
  answer.

The model above is not a diagram on a wall. It is data, and the database answers questions about it:

```python
tr = db.new_transaction()
s = semantic(tr)
pipeline = next(a for a in s.describe("erp.User")["attributes"] if a["name"] == "pipeline")
print(pipeline["meaning"])
print(pipeline["expression"]["ast"])
for sentence in s.verbalization("erp.Opportunity"):
    print(sentence)
tr.abort()
```

Output:

```text
The total amount of the user's opportunities that are not lost
['sum', 'opportunities', ['attr', 'amount'], ['!=', ['attr', 'stage'], ['const', 'lost']]]
Each Opportunity has exactly one owner: a User.
Each Opportunity has exactly one contact: a Person.
Each Opportunity has any number of quotes: a Quote.
Rule probability_range (structural): A probability is between 0 and 1.
Rule number.required (structural): Every erp.Opportunity has a value for number.
Rule title.required (structural): Every erp.Opportunity has a value for title.
Rule amount.required (structural): Every erp.Opportunity has a value for amount.
```

The first line is the meaning a person reads. The second is the same definition as an expression tree, which a
program reads and evaluates: a won deal (`stage != 'lost'`) counts, so the model settles the argument of the
previous section, and it settles it the same way for a Python program, a report in another language and an agent.
The sentences are the **[verbalization](glossary.md#verbalization)**: plain English derived from the model every
time it is asked, never written by hand, so they cannot drift from it either.

## What "source of truth" means, precisely

"Source of truth" is easy to say and easy to overclaim. In `proto_db` it means four things, and each is
something the database does, not something it hopes for:

1. **Meaning and rules live in the model.** The definition of `pipeline`, the unit of `amount`, the rule on
   `probability` are stated once, in the catalog, and nowhere else is authoritative.
2. **Consumers derive from it and are checked against it.** A query names the model's terms, is refused when
   its condition, projection or aggregate names an attribute the model does not have, and can be checked
   against their meaning before it runs (chapter 8); an agent reads `describe` and the verbalization instead of a
   prompt; a report records the version of the model it read (chapter 7). When the model changes, they follow,
   because they read it rather than copy it (chapter 14 shows every consumer following one change).
3. **Data are facts, checked by the model's structural rules at commit.** A write that breaks a structural rule
   is refused, on every path that writes through the semantic session (a form, an import, a script, an agent),
   whoever wrote the program. A raw write of a stored record, beneath the semantic session, is not checked; chapter 4
   shows it and how to find what it left:

```python
from proto_db import ProtoConstraintError

try:
    db.run(lambda tr: semantic(tr).update(deals[0], probability=Decimal("2")))
except ProtoConstraintError as error:
    print("refused:", error)
```

Output:

```text
refused: The probability 2 is not between 0 and 1
```

4. **Changes of meaning are attributed and kept.** Who changed a definition, when and why is recorded with the
   change, and the old definition stays readable (chapters 7 and 9). This holds for a change stated in the
   database. A module installed with new code records only which module declared what (chapter 5), and a commit
   may carry no attribution at all (chapter 9).

Just as precisely, there are three things the model is **not** authoritative for, and a tutorial that hid them
would teach a false sense of safety:

* **Attribution is declared, not authenticated.** The database records the name a transaction gives. It does
  not check it. A program that writes `{"agent": "the-ceo"}` is recorded as the CEO. (`agent` is the word of the
  W3C PROV vocabulary for whoever acted: a person, a program or an AI agent alike.) A commit made with a key also
  records who presented it, beside the declaration (chapter 16); a commit made without one is the writer's word.
* **Operational rules report; they do not refuse.** A rule of level `warned` or `audited` lets the write in and
  records the violation where readers will see it. The rule is true of the model, not of every stored entity.
* **Facts no rule covers are only as good as whoever wrote them.** The model checks what it states. A deal
  marked won that was not, a company name typed wrong, an amount that is plausible and false: no rule covers
  them, and the database stores them.

All three, in one run. `erp_rules` (chapter 10) adds two operational rules: a `warned` one, "a deal above 50000
needs a second approval", and an `audited` one, `positive_amount`, "an opportunity has a positive amount"
(exercise 2 lists both among the rules):

```python
db.run(lambda tr: tr.install_module("erp_rules"))
db.run(lambda tr: semantic(tr).update(deals[3], stage="won"))
db.run(lambda tr: semantic(tr).update(deals[0], amount=Decimal("60000")), attribution={"agent": "the-ceo"})

tr = db.new_transaction()
s = semantic(tr)
print("stored:", s.get(deals[0]).amount, s.get(deals[3]).stage)
print("reported:", [(report["rule"], len(report["violators"])) for report in s.commit_report()])
print("recorded author:", db.history()[0].attribution)
tr.abort()
```

Output:

```text
stored: 60000 won
reported: [('erp.Opportunity.amount_cap', 1)]
recorded author: {'agent': 'the-ceo'}
```

Deal 4 marked won was committed, since no rule says when a deal is won, and so was the amount above the cap; the commit
report of that last commit names the rule it broke and one violator. The author is whatever the writer
declared. None of this is a defect: the model says, for each rule, how strongly it is held, and the reader who
asks gets that answer. What would be a defect is a tutorial that claimed more.

> **The copy that drifts.** The tempting way to keep a definition is next to the code that uses it: a
> constant in the report, a paragraph in the prompt, a comment above a function. It goes wrong silently: each
> copy keeps working after the definition changes, and no copy can tell that it is stale. The model prevents it
> by having no second copy to go stale: consumers read `describe`, the verbalization and the model's own
> attributes, so a change made once is seen by all of them. And a consumer that *did* copy can be checked
> against the model, in one line per copy:

```python
tr = db.new_transaction()
s = semantic(tr)
model = s.get(ann).pipeline
for name, copy in (("finance report", finance_report), ("assistant", assistant)):
    print(f"{name:14} agrees with the model: {copy(s, ann) == model} ({copy(s, ann)} against {model})")
tr.abort()
```

Output:

```text
finance report agrees with the model: False (60000 against 68000)
assistant      agrees with the model: False (30000.0 against 68000)
```

> (The figures have moved since the first sample, because the run above raised deal 1 to 60000 and marked deal 4
> won; the copies are wrong in a new way, and still cannot tell.) Neither copy can find this out on its own;
> the comparison is only possible because the model holds the one definition both should have read.

## The habit: ask the model first

Every chapter after this one trains one reflex. When you, a colleague or an agent has a question about the
business, the first place to ask is the model, not the code, not a colleague and not a copy. The model offers
five ways to ask:

| The question | Ask | Chapter |
|---|---|---|
| What does this term mean, and how is it computed? | `describe(type)` | 1, 3 |
| What must be true of this kind of thing? | `verbalization(type)` | 0, 9, 13 |
| Does the model know the words of my question at all? | `check_answerable(terms)` (agent interface) | 0, 9 |
| Where did these values come from, and how complete are they? | `coverage(type)` | 0, 9 |
| What did the model say at a given moment, and who changed it? | a session over `snapshot_at(version)`, `statements` | 7, 9 |

Two of them have not appeared yet. `check_answerable` takes the words of a question and says which ones the
model knows as terms, so that a question with an unknown word is not answered by guessing:

```python
from proto_db.agent import operations

answer = operations.check_answerable(db, ["deal", "pipeline", "revenue"])
print("answerable:", answer["answerable"], "| unknown:", answer["unmatched"])
for term, found in answer["matches"].items():
    print(f"  {term:9}", [(match["type_name"], match["name"], match["via"]) for match in found])
```

Output:

```text
answerable: False | unknown: ['revenue']
  deal      [('erp.Opportunity', None, 'synonym')]
  pipeline  [('erp.User', 'pipeline', 'name')]
  revenue   []
```

"Deal" is a synonym of opportunity, "pipeline" is an attribute of the user, and "revenue" is not in the model.
The right answer to "what is Ann's revenue?" is therefore not a number: it is "the model does not define
revenue", followed by a proposal to define it (chapter 9), not by a guess an agent invents and a report repeats.
An unmatched word is not always the end of a question, though: "won" is no term of this model, but it is one of
the values the model declares for a deal's `stage`, so `describe` settles it. The rule, which [chapter
15](15-agent-over-the-model.md) states for agents as an answer policy, is that an unmatched word is settled from
what the model states (a declared value, a meaning) or that part of the question is not answered, and the answer
says so. "Revenue" is stated nowhere, so nothing of that question is answered.

`coverage` says how many entities hold a value of each attribute, and where their current versions came from,
read from the attribution of the commits:

```python
tr = db.new_transaction()
covered = semantic(tr).coverage("erp.Opportunity")
print(covered["entities"], "opportunities")
for name in ("amount", "stage", "probability"):
    sources = sorted(covered["attributes"][name]["sources"].items(), key=str)
    print(f"  {name:12}", covered["attributes"][name]["with_value"], "with a value, from", sources)
tr.abort()
```

Output:

```text
4 opportunities
  amount       4 with a value, from [('crm-import', 2), ('the-ceo', 1), (None, 1)]
  stage        4 with a value, from [('crm-import', 2), ('the-ceo', 1), (None, 1)]
  probability  4 with a value, from [('crm-import', 2), ('the-ceo', 1), (None, 1)]
```

Two deals still hold the version the import wrote. Of the two changed since, one was last written by a commit that
declared the agent `the-ceo`, and the other by a commit that declared nothing (`None`: unknown). The **source** of a
version is read from its commit's attribution: its `source` when the commit declares one (the import's
`crm-import`), else its `agent` (`the-ceo`), else `None`. Coverage counts each entity once, by the source of its
newest version, so "where does this value come from?" has an answer without
reading the code that wrote it, and "unknown" is an answer too.

The fifth question is history. A definition changes through a [statement](glossary.md#statement): Ann proposes a
sharper meaning for `pipeline`, one that says in words what the expression already counts, and Carla accepts it with
a reason. Afterwards the model answers what the meaning is, what it was before, and who changed it:

```python
SHARPER = "The total amount of the user's opportunities that are not lost: open deals and won deals alike"
proposal = db.run(lambda tr: semantic(tr).propose("definition", "erp.User.pipeline", {"en": SHARPER}),
                  attribution={"agent": "ann"})
before = db.history()[0]
db.run(lambda tr: semantic(tr).accept(proposal, reason="sales review, March"), attribution={"agent": "carla"})

def meaning(session):
    return next(a["meaning"] for a in session.describe("erp.User")["attributes"] if a["name"] == "pipeline")

tr = db.new_transaction()
s = semantic(tr)
print("now:   ", meaning(s))
print("before:", meaning(semantic(db.snapshot_at(before))))
accepted = s.statements(subject="erp.User.pipeline", status="accepted")[-1]
print("changed by", accepted["attribution"]["agent"], "at version", accepted["transaction"], "because", repr(accepted["reason"]))
tr.abort()
```

Output:

```text
now:    The total amount of the user's opportunities that are not lost: open deals and won deals alike
before: The total amount of the user's opportunities that are not lost
changed by carla at version 7 because 'sales review, March'
```

No colleague was asked and no code was read. The model answered what the term means, what it meant, who
changed it, when and why.

One caution, because a meaning is two things here. The **meaning** is words for people; the **expression**
(`stage != 'lost'`) is what every consumer computes. The database does not check the words against the expression:
had Ann written "a won deal stays until it is invoiced", the model would hold words that promise something no
expression counts (nothing in it knows about invoices). So the rule of thumb is that the expression is
authoritative, and a change of *what is counted* is a change of the expression (chapter 14 makes one), with the
words kept in agreement by whoever accepts the change. A reviewer who accepts a definition reads both. That is the habit: when the model can answer, it is the first and the authoritative
place to ask; when it cannot ("revenue"), that absence is itself the finding, and the fix is to put the answer
into the model, once, rather than into one more copy.

## Where this sits: semantic layers, metrics stores and knowledge graphs

"One definition everyone uses" is not a new wish, and other tools serve it. A reader who already uses one should
know where `proto_db`'s model overlaps, where it differs, and where the other tool is the better choice.

| | What it is for | How `proto_db`'s model differs | Where the other is the better choice |
|---|---|---|---|
| **Semantic layer, metrics store** (dbt Semantic Layer/MetricFlow, Cube, LookML) | metrics and dimensions defined once in files, compiled to SQL over a warehouse, served to BI tools | the model lives in the database with the data it describes; rules are checked at commit over the stored facts, not only when a metric is read; every version of model and data stays readable together; a change of meaning is a statement stored with the data and read as of a version, not a commit to a repository. Its author is declared, not authenticated: a reviewed and signed commit to a repository is the stronger record of who made a change | a SQL warehouse already holds the data; BI tools and SQL clients must read it; analytical scale; metrics the query language here cannot state in one query: a ratio of two aggregates (a conversion rate, a margin, a share), a time grain (a sum per month or per quarter: the expression language has no date functions), a join on values ([2a](02a-query-reference.md#what-the-language-does-not-have)). `proto_db` has no SQL endpoint and no BI connector |
| **Knowledge graph, ontology** (RDF, OWL, SKOS) | sharing vocabularies and facts across systems and organisations, open-world reasoning, standard query (SPARQL) and publication | a closed, operational model of one database: a rule is a check that refuses or reports, not an inference; no reasoner, no RDF export, and no global identifiers (IRIs), so the model cannot be linked to an outside vocabulary. The closest standard is SHACL, closed-world validation of a graph against shapes, with severities and validation reports: structural and operational rules, levels and reports (chapter 10) play those parts. It borrows the vocabulary words (labels, synonyms, scope notes follow SKOS) and the provenance model (attribution follows W3C PROV) | linking data across organisations, inference over class hierarchies, standards-based publishing |
| **Data catalog** (governance tools) | documenting many datasets in many systems: owners, lineage, glossary | describes only its own data, and its structural rules are checked against that data at commit; most of a description (meanings, units, a list of values that is not a rule) is not checked | many systems to govern, none of which can hold its own model |
| **Semantic layers with an agent interface** (dbt MCP, Cube, AtScale, Looker, Snowflake Cortex Analyst, Databricks Genie) | governed metrics compiled to SQL; synonyms and sample values; verified or certified queries; row and column security as the authenticated user; evaluation sets and feedback in some products | checked units and typed diagnostics before a query runs; caveats from unaudited or broken rules, returned with the rows; answers that name the version they are true of, and reads of data as of an earlier version with the definitions of that time (those stated in the model's expression language; Python code runs as it is today, chapter 7); the attributed history of meaning; callers authenticated by a key and served only their slices (chapter 16) | built-in evaluation and answer feedback; search over stored values; SQL and BI access at warehouse scale; published accuracy figures, where `proto_db` has none |

What the model does that the others do not combine: **rules checked at commit over the stored facts**, a **history**
in which every version of the data is read with the model of its time, **attributed statements** of meaning (who said
what, on whose behalf, why), and **agents that propose** while people accept (chapter 15: the agent server offers no
tool to accept, but any program that opens the database can accept, under the name it declares). What it does not do:
serve SQL, scale as a warehouse, reason like an OWL engine, or compute a ratio of aggregates, a sum per month, or a
join on values in one query. A company can use both: the model as the source of truth of an operational database, a
semantic layer over the warehouse it feeds.

Three facts decide whether it fits, and they belong here, before fifteen chapters:

* **The model governs the data stored in `proto_db`.** Its rules are checked at the commits of this database, and
  its history is this database's history. The aim is that the facts are derived from the model and live here. If
  the system of record stays in PostgreSQL, a warehouse or a SaaS application, you can still use `proto_db` that
  way, by loading or syncing facts into it, but the guarantees then cover the copy held here, and the source system
  remains governed by its own rules ([14a](14a-a-legacy-system-of-record.md) works it through, with code). That is
  a supported use, not the main objective; a model over a dataset you
  only read is closer to a catalog, and the tools in the table do that well.
* **What an agent gets here, and what it does not.** Several semantic layers serve metrics to language models too,
  and that is the right comparison; the last row of the table lists both sides. What this design adds is stored
  with the data: checked units, caveats from unaudited or broken rules returned with the rows (chapter 10), reads
  of data as of an earlier version together with the definitions of that time, and the attributed history of
  meaning. It adds callers authenticated by a key, who see only their slices of the data (chapter 16), but no
  built-in evaluation or feedback loop, no stored-value search, and no metrics catalog for BI tools.
* **The gain for agents is argued, not yet measured.** Chapter 8 reports the one experiment run so far, in which
  the catalog did not measurably help on its question set, and says which measurement (the checked mode, the ERP
  question set) has not been made. Until it is, the case for the model rests on what these chapters show it does,
  not on an accuracy figure.

## How the tutorial is organised

* Chapters 1 to 7 build the model: declaring it, entities and relations, computed values, rules, modules,
  evolution of the structure, and history.
* Chapters 8 to 13 make it a model that evolves: one question as one query, attributed statements of meaning,
  rules with levels and reports, migrations, data modules, and richer structure.
* Chapter 14 is the capstone: one definition changed once, and every consumer following it. Chapter 15 runs the
  same model behind the real tool server an AI agent uses.
* Four companion pages: [1a](01a-your-first-model.md), where you write a model of your own and start it as an
  application does; [2a](02a-query-reference.md), the reference of the query language;
  [14a](14a-a-legacy-system-of-record.md), a model over a legacy system of record; and
  [15a](15a-evaluating-an-agent.md), evaluating an agent.

Each chapter has the same shape: the concept and why it belongs in the model; worked examples on the ERP (a
simple case, a realistic one, an edge case); an "ask the model" example; a box on the copy that drifts; and
exercises with worked solutions.

## What this does not do

The three limits of "What 'source of truth' means, precisely" hold in every chapter: attribution is declared, an
operational rule reports and stores, and a fact no rule covers is stored as written. The previews of this chapter
have limits of their own:

- **The database does not find the copies.** The check in "the copy that drifts" works because somebody wrote one
  line per copy. The database does not know that a report, a wiki page or a prompt exists; it can only answer the
  consumer that asks it. Keep a list of the copies and run such a check for each, as a scheduled job.
- **`check_answerable` matches whole terms, not language.** A term matches when it equals, ignoring case, a name, a
  label or a synonym of the model, or a value an attribute declares. "Deal" matches; "deals" and "sales pipeline" do
  not. Splitting a question into terms is the asker's work ([chapter 15](15-agent-over-the-model.md) shows an
  agent doing it).
- **`coverage` gives the source of an entity's newest version, not of each value.** A deal whose amount the import
  wrote and whose stage a later commit changed counts, for every attribute, under the later commit's source: that is
  why the three rows of the `coverage` sample above (amount, stage, probability) are equal. It walks the history of
  every entity, so it is a report to run on demand, not a check on a busy path. The source of one value is found
  in the history, version by version, as chapter 14a's `amounts_of_deal_1` reads it.
- **The verbalization says what the roles and rules state, nothing more.** It is derived from the catalog on every
  call. A rule kept only in application code, or a list of values with no rule over it (exercise 2), produces no
  sentence, and the database does not warn that one is missing.
- **The words of a meaning are not checked against its expression.** As the caution above says, whoever accepts a
  change of meaning keeps the two in agreement; the expression is what every consumer computes.

## Exercises

**1.** A manager asks the assistant: "does a won deal count in Ann's pipeline, and what is a deal's 'expected'
value?" Answer both from the model, without computing anything and without reading `erp_model.py`.

<details>
<summary>Solution</summary>

Both are declarations, so `describe` answers them: the pipeline's condition is part of its expression, and
`expected` has a meaning and an expression of its own:

```python
tr = db.new_transaction()
s = semantic(tr)
pipeline = next(a for a in s.describe("erp.User")["attributes"] if a["name"] == "pipeline")
expected = next(a for a in s.describe("erp.Opportunity")["attributes"] if a["name"] == "expected")
print("the pipeline counts a deal when:", pipeline["expression"]["ast"][3])
print("expected:", expected["meaning"], "=", expected["expression"]["ast"])
tr.abort()
```

Output:

```text
the pipeline counts a deal when: ['!=', ['attr', 'stage'], ['const', 'lost']]
expected: The amount weighted by the chance of winning = ['*', ['attr', 'amount'], ['attr', 'probability']]
```

A won deal has `stage == 'won'`, which is `!= 'lost'`: it counts. The expected value is the amount weighted by the
probability. Both answers came from the model, so they are the answers every consumer computes. (Chapter 2 asks the
data questions, such as Ann's weighted pipeline, as one query.)

</details>

**2.** A colleague insists that "every opportunity's stage is one of the five stages; the model guarantees
it". Settle it by asking the model, not the colleague.

<details>
<summary>Solution</summary>

`describe` states, for each field with a list of values, whether the list is enforced (`values_enforced`), and
the stored data and a write agree with it:

```python
tr = db.new_transaction()
s = semantic(tr)
stage = next(a for a in s.describe("erp.Opportunity")["attributes"] if a["name"] == "stage")
print("declared values:", stage["values"], "| enforced:", stage["values_enforced"])
print("stored stages:", sorted({s.get(deal).stage for deal in deals}))
tr.abort()
try:
    db.run(lambda tr: semantic(tr).update(deals[3], stage="maybe"))
except ProtoConstraintError as error:
    print("refused:", error.constraint)
```

Output:

```text
declared values: ['lead', 'qualified', 'proposal', 'won', 'lost'] | enforced: True
stored stages: ['lost', 'proposal', 'won']
refused: erp.Opportunity.stage.enumeration
```

The colleague is right, and the model, not the code, says so: the list is enforced, so every stored stage is one
of the five, and a write of a sixth is refused whoever makes it. Not every list is a rule: a list declared without
`enforced=True` is only described, and a stored value may lie outside it (chapter 1); chapter 13 shows how such a
list becomes enforced, after an audit proves the stored data keeps it.

</details>

**3.** Which of these claims can the model back, and how strongly? (a) "No stored opportunity has a probability
above 1." (b) "No stored opportunity is above 50000." (c) "The import wrote deal 2."

<details>
<summary>Solution</summary>

(a) Yes, for every write made through the semantic session: `probability_range` is structural, so such a write never
leaves a probability above 1. Only a raw write of a stored record could (chapter 4 shows how to find one). (b) No:
`amount_cap` is `warned`; it reports violations and refuses nothing, and deal 1 holds 60000. (c) Only as a
declaration: the commit that wrote deal 2 says its source was `crm-import`, and the database recorded that
without checking it. In code:

```python
tr = db.new_transaction()
s = semantic(tr)
print("(a)", all(s.get(deal).probability <= 1 for deal in deals))
print("(b)", all(s.get(deal).amount <= 50000 for deal in deals))
print("(c)", next(entry.attribution for entry in db.history() if entry.version == 2))
tr.abort()
space.close()
```

Output:

```text
(a) True
(b) False
(c) {'agent': 'loader', 'source': 'crm-import'}
```

</details>

Next: [1. Declaring a model](01-declaring-a-model.md)
