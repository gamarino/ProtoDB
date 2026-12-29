# 16. Who may see what, and who answers for it

[Chapter 15](15-agent-over-the-model.md) connected an AI agent to the ERP. That agent answered well, and it saw
**everything**: every deal of every salesperson, every order of every business unit. That was fine for a demo with
one company and one user. It is not fine on Monday morning, when the North and South business units share the
database, Ann asks her assistant about "my pipeline", and the assistant can read Bob's deals as easily as hers.

There is a second gap. When the assistant proposes a change, the history says it was `sales-assistant` acting for
`dana`, because that is what the server's command line said. Nobody checked. If someone starts a server with
`--agent-name ann`, the history believes it.

This chapter closes both gaps with three ideas:

* a type says **which stored value puts a record in a slice** of the data (a deal belongs to its owner, an order to
  its business unit): its [scope](glossary.md#scope);
* a [principal](glossary.md#principal) (a person, an agent or a service) says which slices it may read, and a session opened with it reads
  as if the other slices did not exist;
* a commit made through a principal records **who it was and who answers for it** (its [authenticated
  attribution](glossary.md#authenticated-attribution)), beside what the writer declared.

You will see a simple example (Ann's assistant), a realistic one (South's assistant through the agent interface,
with a key), and the edges where the rule is easy to misread. The page is self-contained: it builds its database
from scratch.

## The problem in the running ERP

Two business units, North and South. Two salespeople, Ann and Bob. Four deals, two orders, a customer they share:

```python
from decimal import Decimal

from proto_db import MemoryStorage, ObjectSpace
from proto_db.semantic import semantic

space = ObjectSpace(MemoryStorage())
db = space.new_database("erp")
for name in ("erp_model", "erp_sales", "erp_scopes"):
    db.run(lambda tr, name=name: tr.install_module(name))

def load(tr):
    s = semantic(tr)
    north = s.create("erp.BusinessUnit", name="North", sales_basis="orders")
    south = s.create("erp.BusinessUnit", name="South", sales_basis="orders")
    ann = s.create("erp.User", login="ann", name="Ann Lee")
    bob = s.create("erp.User", login="bob", name="Bob Ruiz")
    pat = s.create("erp.Person", name="Pat Doe", company="Globex")
    deals = {}
    for number, owner, amount, stage in ((1, ann, "12000", "proposal"), (2, ann, "3000", "won"),
                                         (3, bob, "8000", "won"), (4, bob, "500", "lead")):
        deals[number] = s.create("erp.Opportunity", number=number, title=f"deal {number}", amount=Decimal(amount),
                                 stage=stage, owner=owner, contact=pat)
    globex = s.create("erp.Company", name="Globex")
    pump = s.create("erp.Product", name="Pump")
    orders = {}
    for number, unit, deal, price in ((101, north, deals[2], "250"), (201, south, deals[3], "900")):
        order = s.create("erp.SalesOrder", number=number, customer=globex, contact=pat, opportunity=deal,
                         business_unit=unit)
        s.relate("erp.OrderLine", order=order, product=pump, quantity=Decimal(1), agreed_price=Decimal(price))
        orders[number] = order
    return {"north": north, "south": south, "ann": ann, "bob": bob, "deals": deals, "orders": orders}

erp = db.run(load, attribution={"agent": "loader"})

tr = db.new_transaction()
s = semantic(tr)
print(len(s.query({"from": ["extent", "erp.Opportunity"]})["rows"]), "deals,",
      len(s.query({"from": ["extent", "erp.SalesOrder"]})["rows"]), "orders")
tr.abort()
```

Output:

```text
4 deals, 2 orders
```

An ordinary session reads everything, as every earlier chapter did. That stays true: the code of your application,
the scripts of your operators and every session opened without a principal are **trusted**, and see everything. What
changes is what a session opened *with* a principal reads.

## The idea, in plain words

Think of the database as a filing room. Each drawer is labelled with an owner or a business unit. A principal is a
person with a badge, and the badge lists the labels it opens. The rule is one sentence:

> A record is visible when its type is one the principal's roles may read, and, for every label the badge restricts
> that the type uses, the record's own label is on the badge.

Three pieces make it work.

**1. The type says where the label is** (the module `erp_scopes`, `examples/tutorial/erp_scopes.py`):

```text
class OpportunityScope(Extension):
    __extends__ = "erp.Opportunity"
    __scope__ = Scope(owner="owner")                 # a deal's label is its owner (the dimension "owner")

class SalesOrderScope(Extension):
    __extends__ = "erp.SalesOrder"
    __scope__ = Scope(company="business_unit",       # an order's label is its business unit ("company")
                      unique_across_slices=("number",))

class QuoteScope(Extension):  ...  Scope(through="opportunity")   # a quote is in its deal's drawer
class OrderLineScope(Extension):  ...  Scope(through="order")     # a line is in its order's drawer
class UserScope(Extension):  ...  Scope(shared=True)              # every reader of users sees every user
```

A label is either a **key** (one element of the record, under a dimension name the whole model shares: `owner` or
`company`), **through** a parent (a line goes with its order), or **shared**. A type that says none of these is not
readable by a principal at all: business units and invoices here. That is *deny by default*, and it applies to
principals only.

The keys must be cheap to serve. A key that is a role (the deal's `owner`) needs an inverse (`erp.User.opportunities`),
because that inverse is the index the rule reads: "Ann's deals" is Ann's `opportunities`, never a scan of every deal.
A key that is a field must be declared `Field(indexed=True)`. Composition refuses anything else.

**2. A principal is data.** It lives in the system module `proto`, installed with `erp_scopes`: a `proto.Principal`
holds a name, a kind (person, agent or service), its roles and its bindings (per dimension, the labels on its badge);
a `proto.Role` lists the types it may read. Nothing is built in: the first principal is created by trusted code, like
any record.

**3. A session opened with a principal reads through the rule**: `semantic(tr, principal=...)`.

## A simple example: Ann's assistant

Ann's assistant may read the sales types, and only Ann's deals:

```python
from proto_db.semantic import scopes

def people(tr):
    s = semantic(tr)
    sales = scopes.create_role(s, "sales", ["erp.Opportunity", "erp.Quote", "erp.SalesOrder", "erp.OrderLine",
                                            "erp.User", "erp.Person", "erp.Company"])
    ann_person = scopes.create_principal(s, "ann", kind="person", roles=[sales], bindings={"owner": [erp["ann"]]})
    assistant = scopes.create_principal(s, "ann-assistant", kind="agent", roles=[sales],
                                        bindings={"owner": [erp["ann"]]}, answerable=ann_person)
    south = scopes.create_principal(s, "south-assistant", kind="agent", roles=[sales],
                                    bindings={"company": [erp["south"]]})
    return {"ann": ann_person, "assistant": assistant, "south": south, "sales": sales}

who = db.run(people, attribution={"agent": "dana"})

tr = db.new_transaction()
s = semantic(tr, principal=who["assistant"])
answer = s.query({"from": ["extent", "erp.Opportunity"], "select": ["number", "stage", "amount"],
                  "order_by": [[["attr", "number"], "asc"]]})
for row in answer["rows"]:
    print(row)
print(answer["explain"]["scope"])
tr.abort()
```

Output:

```text
{'number': 1, 'stage': 'proposal', 'amount': Decimal('12000')}
{'number': 2, 'stage': 'won', 'amount': Decimal('3000')}
[{'served_by': 'inverse', 'dimension': 'owner', 'key': 'owner', 'index': 'erp.User.opportunities'}]
```

The query has no `where`. The rule is an *implicit conjunct*, added at every step, and `explain` says how it was
served: from Ann's `opportunities`, the inverse of the key. The cost of this query grows with Ann's deals, not with
the database: a principal cannot time a query to learn how much it does not see.

A record out of scope is not refused; it **reads as absent**, the same answer as a record that never existed:

```python
tr = db.new_transaction()
s = semantic(tr, principal=who["assistant"])
try:
    s.get(erp["deals"][3])                       # Bob's deal
except Exception as error:
    print(str(error).replace(erp["deals"][3].name, "<Bob's deal>"))
bob = s.get(erp["bob"])                          # users are shared ...
print(bob.login, len(s.navigate(bob, "opportunities")), bob.pipeline)   # ... his deals are not Ann's to see
tr.abort()
```

Output:

```text
get: the cell '<Bob's deal>' does not exist
bob 0 0
```

Look at `bob.pipeline`. The stored figure is 8500 (a [maintained aggregate](glossary.md#maintained-aggregate)
summing Bob's deals that are not lost). A principal is never served the stored figure, which counts every slice: the
aggregate is computed in its scope, and in Ann's assistant's scope Bob has no deals.

## A realistic example: South's assistant behind a key

In production the principal is not a handle in a Python variable: an operator issues a [credential](glossary.md#credential) and gives the
key to the server. The model stores an identifier, an expiry and the SHA-256 of the secret, never the secret:

```python
import datetime

expires = datetime.datetime(2030, 1, 1, tzinfo=datetime.timezone.utc)
identifier, secret = db.run(lambda tr: scopes.issue_credential(semantic(tr), who["south"], expires=expires),
                            attribution={"agent": "dana"})
caller = scopes.authenticate(db, identifier, secret)
print(caller.principal == who["south"], caller.credential == identifier)
try:
    scopes.authenticate(db, identifier, "a guess")
except Exception as error:
    print(error)
```

Output:

```text
True True
The key presented does not authenticate a principal
```

An unknown identifier, a wrong secret and an expired key get the same answer, so a guesser learns nothing about which
part was wrong. The MCP server of chapter 15 reads the key from its environment (`PROTODB_AGENT_KEY=identifier:secret
python -m proto_db.agent ...`), authenticates it on every call, and passes the principal to every operation. Here we
call the operations directly, as the server does:

```python
from proto_db.agent import operations

me = operations.whoami(db, principal=caller)
print(me["name"], me["kind"], me["unbound"], me["withheld"])
print(len(me["readable"]), [name for name in sorted(me["readable"]) if name in ("erp.KeyAccount", "erp.Distributor")])

rows = operations.query(db, {"from": ["extent", "erp.SalesOrder"], "select": ["number", "total", "lines"]},
                        principal=caller)["rows"]
print([row["values"] for row in rows])
listed = operations.list_entities(db, "order", principal=caller)
print({entity["type_name"]: len(entity["cells"]) for entity in listed["entities"]})
```

Output:

```text
south-assistant agent ['owner'] ['personal', 'secret']
9 ['erp.Distributor', 'erp.KeyAccount']
[{'number': 201, 'total': '900', 'lines': {'collection': 'list', 'count': 1}}]
{'erp.Delivery': 0, 'erp.Invoice': 0, 'erp.OrderLine': 0, 'erp.SalesOrder': 1}
```

[`whoami`](glossary.md#whoami) is how an agent learns its own badge: its roles, the types they open, what it is bound on and what it is not
(`owner`: South's assistant reads every owner's deals, but only South's orders). The role named seven types; the
principal reads nine, because a role that opens `erp.Company` opens its subtypes, `erp.KeyAccount` and
`erp.Distributor`. The listing names South's order alone; invoices and deliveries match the word "order" too, but
the principal may not read them, so they are listed with no cells. An order line is a relationship atom, found by its
ends and kept with no cell of its own ([chapter 2](02-entities-and-relations.md)), so it is never listed, scoped or not. Raw mode, which reads the stored structure without the model, is refused to a principal:

```python
try:
    operations.query(db, {"from": ["root", "anything"]}, raw=True, principal=caller)
except Exception as error:
    print(operations.refusal(error)["code"])
```

Output:

```text
scope.raw_refused
```

Now the second gap. The assistant proposes a note through the agent interface, while the server's configuration
declares a different agent name. The commit records **both**: what was declared, and who was authenticated, with the
credential and the person who answers for the principal at that moment:

```python
statement = operations.propose(db, {"kind": "example", "subject": "erp.SalesOrder", "value": {"en": "order 201"}},
                               attribution={"agent": "sales-assistant", "on_behalf_of": "dana"},
                               principal=caller)["id"]
[entry] = operations.history(db, statement)["statements"]
print(entry["attribution"])
print({key: entry["authenticated"][key] for key in ("name", "agent_mismatch")},
      entry["authenticated"]["credential"] == identifier)
print(db.history()[0].authenticated["principal"] == who["south"].name)
```

Output:

```text
{'agent': 'sales-assistant', 'on_behalf_of': 'dana'}
{'name': 'south-assistant', 'agent_mismatch': True} True
True
```

The declared `agent` and the authenticated principal disagree, and nothing is refused: both are facts, and the
history shows the mismatch for a person to judge. No caller can set the authenticated fields:

```python
try:
    db.run(lambda tr: None, attribution={"agent": "ann", "principal": who["ann"].name})
except Exception as error:
    print(operations.refusal(error)["code"])
```

Output:

```text
attribution.authenticated_field
```

## An edge example: what the rule does at its borders

Three borders are worth seeing once.

**A session opened with a principal never writes.** Not even a note. An agent proposes through the agent interface;
a person, or trusted code, writes:

```python
tr = db.new_transaction()
s = semantic(tr, principal=who["ann"])
try:
    s.update(erp["deals"][1], stage="won")
except Exception as error:
    print(operations.refusal(error)["code"])
tr.abort()
```

Output:

```text
scope.read_only
```

A person's own write is made by trusted code that names who makes it. `db.run(write, principal=...)` records the
principal as the authenticated author of the commit, and the session inside `write` is an ordinary one:

```python
db.run(lambda tr: semantic(tr).update(erp["deals"][1], stage="won"), principal=who["ann"])
authenticated = db.history()[0].authenticated
print(authenticated["principal"] == who["ann"].name, authenticated["answerable"], authenticated["credential"])
```

Output:

```text
True None None
```

**A key that does not separate slices is a declared disclosure.** Order numbers are unique across every unit, on
purpose. So "number 201 already exists" says something about South to a North user. The model cannot hide that and
keep the rule, so it makes the scope say it, and `describe` states it as a [known disclosure](glossary.md#known-disclosure):

```python
tr = db.new_transaction()
print(semantic(tr).describe("erp.SalesOrder")["known_disclosures"])
tr.abort()
```

Output:

```text
[{'kind': 'unique_across_slices', 'key': ['number']}]
```

Without `unique_across_slices`, composition refuses the scope: a type whose key names no scope key must say so.

**A refusal is served inside the slice.** A declared rule that refuses a write names the record and the values it
read ([chapter 4](04-validation-and-intents.md)). When the agent interface serves that refusal to a principal, a
record out of its slice is not named, and neither are its values nor the message built from them. Two refusals of the
same rule, one over Ann's deal and one over Bob's, served to Ann's assistant:

```python
from proto_db.errors import ProtoConstraintError

def refusal_over(deal):
    try:
        db.run(lambda tr: semantic(tr).update(deal, probability=Decimal(2)))
    except ProtoConstraintError as error:
        return operations.refusal(error, db=db, principal=who["assistant"])

for number in (1, 3):
    shown = refusal_over(erp["deals"][number])
    print(number, shown["code"], shown["entity"] == erp["deals"][number].name, shown["values"])
    print("  ", shown["message"])
```

Output:

```text
1 rule.invariant True {'probability': '2'}
   The probability 2 is not between 0 and 1
3 rule.invariant False None
   A rule refused the call over a record this caller does not read
```

## Everything else an answer says

So far the rule decided which **rows** a principal reads. An answer says more than its rows. A count, the plan
`explain` shows, the statements of a history, the cursor of a listing, the words a question may use: each of them is
computed from stored data, and each could say something about a slice the principal cannot see. Picture Ann's
assistant asking "how many deals does Bob have?" and getting `0`, while `explain` says the collection it scanned
holds two. The rows kept the secret; the plan told it.

The idea is the one rule again, applied to everything an answer carries: **what a scoped answer says is computed
inside the slice, or not said**. Counts and aggregates are computed over the records in scope (you saw it with
`bob.pipeline`). A plan keeps its shape and loses its counts:

```python
tree = {"from": ["via", ["cell", erp["ann"].name], "opportunities"], "aggregate": ["count"]}
tr = db.new_transaction()
unscoped = semantic(tr).query(tree)
scoped = semantic(tr, principal=who["assistant"]).query(tree)
print(unscoped["rows"], unscoped["explain"]["plan"]["rows"])
print(scoped["rows"], scoped["explain"]["plan"])
tr.abort()
```

Output:

```text
[{'count': 2}] 2
[{'count': 2}] {'plan': 'CollectionScan', 'collection': 'Set', 'indexes': [], 'children': []}
```

The same question about Bob's deals reads nothing at all: every one of them is in Bob's slice (their owner is Bob),
so the assistant's share of the end is empty without looking at it, and its cost does not grow with Bob's deals.

**A figure over a slice says so.** Ann's assistant reads `bob.pipeline` as 0, and so it should: none of Bob's deals
is in its slice. But "Bob's pipeline is 0" is not what an agent should tell Ann, who may take it as a fact about the
company. The agent interface therefore marks every figure computed over a type the caller may not read in full (an
aggregate, a count, a maintained aggregate, a selected list of members, a verified query run by reference) with the
caveat `computed_in_slice`:

```python
pipeline = {"from": ["extent", "erp.User"], "where": ["==", ["attr", "login"], ["const", "bob"]],
            "select": ["pipeline"]}
mine = {"from": ["extent", "erp.User"], "where": ["==", ["attr", "login"], ["const", "ann"]],
        "select": ["pipeline"]}
for tree in (pipeline, mine):
    answer = operations.query(db, tree, principal=who["assistant"])
    print([row["values"] for row in answer["rows"]], [(c["kind"], c["types"]) for c in answer["caveats"]])
print("caveats" in operations.query(db, pipeline))
print(operations.SLICE_NOTE)
```

Output:

```text
[{'pipeline': '0'}] [('computed_in_slice', ['erp.Opportunity'])]
[{'pipeline': '15000'}] [('computed_in_slice', ['erp.Opportunity'])]
False
A figure over the records you may read, not over the whole database: a 0 or a low figure says nothing about records outside your slice, and is not a fact about everyone's.
```

The mark is decided by the query and the catalog, never by the data: Ann's own pipeline carries it as well, though
nothing of it is hidden. A mark that appeared only when something was left out would itself be the oracle the rule
forbids. An unscoped caller gets no mark, and its answer is byte for byte what it was before.

**History is served inside the slice too.** Most statements are about the model (a definition, a rule), and every
caller reads them. One kind names a record: a [rule exception](glossary.md#rule_exception) exempts one entity from an
operational rule. Install the rules of [chapter 10](10-rules-and-reports.md) and exempt one deal of each salesperson
from the cap on large deals:

```python
db.run(lambda tr: tr.install_module("erp_rules"))

def exempt(deal, reason):
    proposal = db.run(lambda tr: semantic(tr).propose("rule_exception", "erp.Opportunity.amount_cap",
                                                       (deal.name, reason)), attribution={"agent": "dana"})
    db.run(lambda tr: semantic(tr).accept(proposal), attribution={"agent": "dana"})

exempt(erp["deals"][1], "Ann's framework agreement")
exempt(erp["deals"][3], "Bob's framework agreement")
for reader in (None, who["assistant"]):
    entries = operations.history(db, "erp.Opportunity.amount_cap", principal=reader)["statements"]
    print([(entry["status"], entry["value"][1]) for entry in entries])
```

Output:

```text
[('proposed', "Ann's framework agreement"), ('accepted', "Ann's framework agreement"), ('proposed', "Bob's framework agreement"), ('accepted', "Bob's framework agreement")]
[('proposed', "Ann's framework agreement"), ('accepted', "Ann's framework agreement")]
```

Ann's assistant does not see a redacted entry for Bob's exception: it sees no entry at all, and none of the
statements of its chain (the proposal, the acceptance, a later replacement or retraction). A redacted entry would
still say "some deal you cannot see is exempted". For the same reason, a history entry made by another principal
shows that principal's cell but not its name: principals live in the system module, which a scoped session reads
only through `whoami`.

**A question is answerable only in the caller's vocabulary.** `check_answerable` ([chapter 15](15-agent-over-the-model.md))
matches the words of a question with the model. For a principal it matches the types the principal may read, so the
honest answer to "how much did we invoice on each order?" is *not answerable for this caller*:

```python
for reader in (None, caller):
    found = operations.check_answerable(db, ["order", "invoice"], principal=reader)
    print(found["answerable"], found["unmatched"])
```

Output:

```text
True []
False ['invoice']
```

**A listing pages inside the slice.** `list_entities` gives cell names a page at a time, with a cursor for the next
page. Each page is served the way a scoped extent is (from Ann's `opportunities` here), so a page never walks the
cells of another slice, and a cursor only ever points at a cell the principal was shown:

```python
numbers = {deal.name: number for number, deal in erp["deals"].items()}
token, pages = None, []
while True:
    page = operations.list_entities(db, "opportunity", limit=1, after=token, principal=who["assistant"])
    pages.append([numbers[name] for entity in page["entities"] for name in entity["cells"]])
    token = page["next"]
    if token is None:
        break
print(len(pages), sorted(number for page in pages for number in page))  # pages come in cell-name order
```

Output:

```text
2 [1, 2]
```

A [verified query](glossary.md#verified_query) follows the same rule. It stores a question and a query tree, never an
answer, so a principal that runs one by reference runs it in its own scope, like any query it wrote.

## The index keeps itself

Ann's deals were served from an inverse, `erp.User.opportunities`. A scope key that is a field has no inverse: it is
served by the [scope index](glossary.md#scope-index), one small marker cell per record and key, so that "the invoices
Ann collects" is a range of names, never a scan. An index is only as good as its upkeep, and two things threaten it:

* the scope may be declared **after** the records were stored, as every real migration does;
* a tool may write records **outside the semantic layer**, with `tr.set_mutable`, as an import script does.

The index takes care of both, so that nobody has to remember a step. Invoices get a collector first (`erp_collectors`,
a plain indexed field) and are billed:

```python
import logging

db.run(lambda tr: tr.install_module("erp_collectors"))

def bill(tr):
    s = semantic(tr)
    unit = {101: erp["north"], 201: erp["south"]}
    return {number: s.create("erp.Invoice", number=number, amount=Decimal(amount), order=erp["orders"][order],
                             business_unit=unit[order], **({"collector": collector} if collector else {}))
            for number, amount, order, collector in ((1, "250", 101, "ann"), (2, "900", 201, "bob"),
                                                     (3, "100", 101, None))}

invoices = db.run(bill, attribution={"agent": "loader"})
```

Then a later module makes the collector a scope key (`erp_collector_scope`: `Scope(owner="collector")`). Adding a key
to a stored type is a migration: its install audits every stored invoice, builds the index entries of those that have
a collector, and reports the ones that have none, which a principal bound on `owner` will not read:

```python
class Shown(logging.Handler):
    def emit(self, record):
        print(record.getMessage().replace(invoices[3].name, "<invoice 3>"))

logging.getLogger("proto_db.semantic.scopes").addHandler(Shown())
db.run(lambda tr: tr.install_module("erp_collector_scope"))
logging.getLogger("proto_db.semantic.scopes").handlers.clear()
```

Output:

```text
The scope key 'collector' of erp.Invoice (dimension 'owner'): 1 of 3 stored records have no value, so a caller bound on 'owner' does not read them (first: <invoice 3>); give them a value, or declare absent='shared'
```

It is a report, not a refusal: an invoice without a collector is hidden from a bound principal (fail closed), and the
install says so with the first one to look at. Ann's collections agent reads the invoice she collects at once, from
the index:

```python
def collections(tr):
    s = semantic(tr)
    role = scopes.create_role(s, "collections", ["erp.Invoice"])
    return scopes.create_principal(s, "ann-collections", kind="agent", roles=[role], bindings={"owner": ["ann"]})

collector = db.run(collections, attribution={"agent": "dana"})

def collected():
    tr = db.new_transaction()
    try:
        answer = semantic(tr, principal=collector).query({"from": ["extent", "erp.Invoice"], "select": ["number"]})
        return sorted(row["number"] for row in answer["rows"]), answer["explain"]["scope"][0]["served_by"]
    finally:
        tr.abort()

print(collected())
```

Output:

```text
([1], 'scope_index')
```

Now the import tool. It fills in invoice 3's collector by writing the record directly, bypassing the semantic layer.
The commit of any transaction that wrote cells that way brings their index entries in line with what it wrote:

```python
def import_tool(tr):
    record = tr.get_mutable(invoices[3].name)
    tr.set_mutable(invoices[3].name, record.with_(collector="ann"))

db.run(import_tool)
print(collected())
print(db.run(lambda tr: scopes.rebuild_scope_index(tr, semantic(tr).catalog())))
```

Output:

```text
([1, 3], 'scope_index')
0
```

`rebuild_scope_index` found nothing to do. It stays public for one case only: code that writes the storage without a
transaction, which nothing in the engine sees.

## What this does not do

* **It does not police trusted code.** The rule holds in a session opened with a principal and in the agent
  interface that opens one. Code that opens the storage, or an unscoped session, sees everything, and nothing is
  refused at commit. That is the [enforcement boundary](glossary.md#enforcement-boundary), and it is the same one your application already has.
* **It does not let a scoped session write.** Every write through it is refused. The next step opens writes through
  intents, each a role may apply.
* **It is not a row-level predicate language.** A scope is one stored value per dimension, tested for membership.
  There is no "deals over 10,000 of customers in Spain". That keeps every scoped read an index lookup and every
  check one test.
* **It has two dimensions**, `company` and `owner`. Others (`customer`, `team`) reuse the mechanism later.
* **It does not hide a value inside a record you may read.** That is [sensitivity](glossary.md#sensitivity)'s job,
  unchanged: a personal attribute is withheld from every agent, scoped or not.
* **It does not see writes that skip the transaction.** The scope index heals what a transaction writes, semantic or
  not, and what an install declares. Code that writes the storage directly is outside the engine; for it,
  `scopes.rebuild_scope_index(tr, model)` remains.
* **It does not make every read cost the slice.** An extent and a listing are served from an index, and so is a
  `via` over a `many` end that holds members of several slices (a shared customer's orders): the engine keeps, per
  end, the members of each key value in their own small collection (the per-end scope index), so a navigation reads
  only the caller's bucket, and `explain` says `end_index`. An end the engine cannot index that way (it has no
  inverse, or an ordered end read through more than one bucket) still tests each member, so its time grows with the
  hidden members of that one end.
* **It does not decompose a maintained aggregate.** A principal's aggregate is recomputed in its scope: always
  right, and as costly as the query that computes it.

## Exercises

1. Give Bob an assistant bound to Bob, and check that it reads deals 3 and 4 only.
2. Ann's assistant asks for the total amount of all deals. What does it get, and what does an unscoped session get?
3. South's assistant asks for the lines of North's order 101 by its cell. What does the library answer, and what does
   the agent interface answer?
4. Bob's assistant (exercise 1) reads the history of `erp.Opportunity.amount_cap`. Which reasons does it see?
5. The import tool removes invoice 1's cell directly. What does Ann's collections agent read now, and does any index
   entry for invoice 1 remain?

### Solutions

```python
def bob_assistant(tr):
    s = semantic(tr)
    return scopes.create_principal(s, "bob-assistant", kind="agent", roles=[who["sales"]],
                                   bindings={"owner": [erp["bob"]]})

bobs = db.run(bob_assistant, attribution={"agent": "dana"})
tr = db.new_transaction()
print(sorted(row["number"] for row in semantic(tr, principal=bobs).query(
    {"from": ["extent", "erp.Opportunity"], "select": ["number"]})["rows"]))
tr.abort()

total = {"from": ["extent", "erp.Opportunity"], "aggregate": ["sum", ["attr", "amount"]]}
tr = db.new_transaction()
print(semantic(tr, principal=who["assistant"]).query(total)["rows"], semantic(tr).query(total)["rows"])
tr.abort()

north_order = erp["orders"][101].name
tr = db.new_transaction()
print(semantic(tr, principal=who["south"]).query({"from": ["via", ["cell", north_order], "lines"]})["rows"])
tr.abort()
try:
    operations.query(db, {"from": ["via", ["cell", north_order], "lines"]}, principal=caller)
except Exception as error:
    print(operations.refusal(error)["code"])

entries = operations.history(db, "erp.Opportunity.amount_cap", principal=bobs)["statements"]
print(sorted({entry["value"][1] for entry in entries}))

db.run(lambda tr: tr.remove_mutable(invoices[1].name))
tr = db.new_transaction()
print(collected(), [name for name in tr.mutable_names()
                    if name.startswith(scopes.MARKER_PREFIX) and name.endswith(invoices[1].name)])
tr.abort()
```

Output:

```text
[3, 4]
[{'sum': Decimal('15000')}] [{'sum': Decimal('23500')}]
[]
query.unknown_origin
["Bob's framework agreement"]
([3], 'scope_index') []
```

The library reads an origin out of scope as empty, like any absent record. The agent interface goes one step
further: it refuses an absent origin (chapter 15), and it gives an origin out of scope the same refusal, so an agent
cannot learn that a cell exists by trying it.

## What to take away

* A type declares which stored value puts its records in a slice: a key (`Scope(owner="owner")`), a parent
  (`through=`) or `shared`. Composition refuses a key no index can serve. A type that declares none is closed to
  principals.
* A principal, its roles and its bindings are ordinary data in the system module `proto`. A session opened with one,
  `semantic(tr, principal=...)`, reads only what the one rule allows, at every step, from an index, and reads a
  record out of scope as absent. It never writes.
* A key that does not separate slices is a disclosure the model declares (`unique_across_slices`), and `describe`
  states it.
* A commit made through a principal records the authenticated principal, who answers for it and the credential,
  beside the declared attribution. A mismatch is kept and shown, never refused, and no caller can forge it.
* Everything a scoped answer says is computed inside the slice, or not said: counts, plans, history, listings and the
  vocabulary of `check_answerable`. A rule exception about a hidden record is absent, not redacted. A figure over a
  type the caller may not read in full carries the caveat `computed_in_slice`, whether or not anything was hidden.
* A `shared` type is read by every principal, with or without a role that lists it.
* The scope index keeps itself: an install that adds a field key indexes and audits the stored records, and a commit
  heals what was written outside the semantic layer.
* Trusted code sees everything. The boundary is the session and the agent interface, stated once.

Next: back to the [index](README.md), or to the [glossary](glossary.md).
