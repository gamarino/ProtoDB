# 8. Extensible models and the runtime registry

[Tutorial](README.md) · [Glossary](glossary.md) · previous: [7. Durability and operations](07-durability-and-operations.md) · next: [9. Vector search](09-vector-search.md)

Chapter 3 declared the ERP's model in a registry module, `erp_model`, and installed it into the database. An ERP
grows by modules: a CRM module adds behaviour to the opportunities the sales module declared, and a later module
changes a default both rely on. This chapter answers the question every growing system meets: **how can one team
add behaviour to another team's records, without editing its code and without rewriting the records already
stored, so that every program that reads the database agrees on what a record answers?**

## The problem

The sales team owns `erp_model`, which declares what an opportunity is: a number, a title, a stage, an amount, an
owner. The CRM team wants every opportunity to answer a label, "#1 ERP licences (lead)", and a currency for its
figures. Later, a second CRM module wants the label to show the expected value too, and the figures in US
dollars. 1,000 opportunities are already stored. The CRM team may not edit the sales team's module.

The obvious ways each fail somewhere:

* **Edit the class.** The CRM team adds `label` to the sales team's `Opportunity`. Now two teams change one
  file, every release of the sales module carries the CRM team's needs, and a customer without the CRM module
  gets its code anyway.
* **Subclass, and migrate every record.** The CRM team writes `CrmOpportunity(Opportunity)` and rewrites the
  1,000 stored opportunities to the new type. A second team writes `ForecastOpportunity(Opportunity)` for its
  own needs, and no record can be both. Every program that reads the database must know both subclasses, and
  the rewrite has to be done again for every new one.
* **Patch the class at import.** The CRM package runs `Opportunity.label = label` when it is imported. It works
  in every process that imported the package, in the order the imports happened to run. A report process that
  never imported it answers differently, nothing in the database says which additions apply to it, and a report
  on last year's data runs this year's code.

**The idea, in plain words.** Keep the decision in the database. The database lists, by name, the units of code
that apply to it. Each unit adds definitions (a method, or a plain value to answer when nothing more specific
does) under the name of a kind, such as `erp.Opportunity`, without replacing the kind and without touching a
stored record. Every program computes the same order from that list: it places the units one at a time, each
time taking, among the units whose dependencies are all placed already, the one whose name sorts first. To answer
an attribute, a record first looks at what it holds itself, then at the records it was told to fall back on,
then at the definitions of the kinds it falls back on, the unit last in the order first. A definition may call the one it replaces, so the second CRM
module's label is the first one's label plus a few words.

The same "look in the record, then where it falls back" works between records too: a person can fall back on
the company she works for, for the fields she does not hold herself.

**Its name.** A record that another record lists as a place to fall back on is its [**parent**](glossary.md);
when a record has several parents, and they have parents of their own, the rule that orders them into one list
is [**C3**](glossary.md), the one Python uses for the base classes of a class. The unit of code is a
[**registry module**](glossary.md) (chapter 3); the order computed from the list of installed modules is the
[**load order**](glossary.md), and the definitions the modules of one list form, in that order, are the
database's [**runtime registry**](glossary.md). One rule finds an attribute, whether it is data or behaviour:
the record itself, then its parents in C3 order, then the runtime registry.

**If you know SQL or an ORM.** A relational schema has no behaviour to extend; an ORM attaches it to classes,
and extends them by inheritance or mixins, which is the subclass way above. Frameworks that extend a model by
name from modules installed per database (Odoo's model inheritance is one) are the closest likeness: a module
extends a model it did not declare, after the modules it depends on, and calls the definition it overrides.
The likeness stops at four places. Here the stored record never changes when a module is installed: no column is
added, nothing is rewritten, and a module's default is never written into a record, so a query does not see it
([What this does not do](#what-this-does-not-do)). An Odoo worker reloads its registry by itself after an
install; here each process reloads when it is told to (example 3). C3 orders records when an attribute is looked
up, not classes when they are defined, so a hierarchy it cannot order is refused at the lookup (example 3). And
an old version of the database can be read with the module names it listed then, when the program asks for it
([As-of reads](#as-of-reads-and-the-modules-of-their-time)).

## Examples

### 1. Simple: a record and its parents

`tr.new_object(parents=(...), **attributes)` builds a record with the parents given, in order. An attribute the
record does not hold itself is looked up there; what it holds itself is its own:

```python
from proto_db import MemoryStorage, ObjectSpace

storage = MemoryStorage()
space = ObjectSpace(storage)
db = space.new_database("erp")

with db.new_transaction() as tr:
    globex = tr.new_object(company="Globex", city="Rosario", currency="ARS")
    pat = tr.new_object(parents=(globex,), name="Pat Doe", city="Funes")
    print(pat.name, pat.city, pat.company, pat.currency)         # own, own (shadows), inherited, inherited
    print(pat.has_defined_attr("city"), pat.has_defined_attr("company"), "company" in pat)
```

Output:

```text
Pat Doe Funes Globex ARS
True False True
```

Copying the company's fields into each person would work until the company is corrected: the copy cannot tell
its own fields from the copied ones. A parent keeps them apart. A miss returns `None`, as for any record, so
`None` does not tell a missing attribute from a stored `None`; `in` does, and searches the parents.
`has_defined_attr` sees only the record's own attributes, which is also all that an index or a query reads: a
query for `city == "Rosario"` does not find Pat through Globex ([What this does not do](#what-this-does-not-do)).

A record may have several parents, and a parent its own. Pat works for Globex and sells in the South region;
both fall back on the company's defaults. `proto_db.resolution.linearize(record)` answers the order in which
the record and its parents are searched:

```python
from proto_db.resolution import linearize

with db.new_transaction() as tr:
    defaults = tr.new_object(who="defaults", currency="ARS", city="Buenos Aires", country="AR")
    globex = tr.new_object(parents=(defaults,), who="Globex", company="Globex", city="Rosario")
    south = tr.new_object(parents=(defaults,), who="South", region="South", currency="USD")
    pat = tr.new_object(parents=(globex, south), who="Pat")
    print([node.who for node in linearize(pat)])
    print(pat.city, pat.currency, pat.country)
```

Output:

```text
['Pat', 'Globex', 'South', 'defaults']
Rosario USD AR
```

That is C3 at work. Each record comes before its parents, the parents keep the order Pat lists them in, and the
shared `defaults` comes once, after both records that fall back on it. So `city` is Globex's, `currency` the
region's (Globex holds none), and only `country` reaches the defaults. A depth-first search would have found the
defaults' `currency` through Globex before ever looking at the region.

### 2. Realistic: a module adds behaviour, and a later module refines it

Behaviour lives in registry modules: ordinary Python modules that declare themselves with
`proto_db.registry.module(name, depends=...)` and extend **registry names**, the names of kinds. The semantic
model of chapter 3 declares the name `erp.Opportunity`; the module `examples/tutorial/erp_labels.py` extends it:

```text
from proto_db.registry import module

labels = module("erp_labels", depends=("erp_model",))

@labels.extends("erp.Opportunity")
class Opportunity:
    currency = "ARS"                                  # a data default

    def label(self):                                  # a method
        return f"#{self.number} {self.title} ({self.stage})"
```

The class is a container for definitions; it is never instantiated. Opportunities created *before* the module
is installed get its behaviour as soon as it is. A parent may be a record or a registry name, and a record
created through the semantic model has the registry name of its kind, here `erp.Opportunity`, as an implicit last
parent, after any parents it lists. That parent is not stored: it comes from the record's type. A plain
`tr.new_object(...)` with no registry name among its parents never consults the registry. Registry names take
their place in the C3 order like records, so a parent record that holds a plain `label` hides the kind's `label`
method: unlike Python, where a class's methods come right after the instance, here every parent's data comes
first. `tr.install_module(name)` installs a module at commit, with
the modules it depends on that the database lacks, and `tr.installed_modules()` lists the installed names:

```python
from decimal import Decimal

from proto_db.semantic import semantic

db.run(lambda tr: tr.install_module("erp_model"))

def load(tr):
    s = semantic(tr)
    ann = s.create("erp.User", login="ann", name="Ann Lee")
    pat = s.create("erp.Person", name="Pat Doe", company="Globex")
    return s.create("erp.Opportunity", number=1, title="ERP licences", amount=Decimal("12000"),
                    probability=Decimal("0.5"), owner=ann, contact=pat)

deal = db.run(load)
with db.new_transaction() as tr:
    print(tr.installed_modules(), "| has a label:", semantic(tr).get(deal).label is not None)
    stored_before = tr.get_mutable(deal.name).oid     # the identity of the stored record

db.run(lambda tr: tr.install_module("erp_labels"))
with db.new_transaction() as tr:
    opportunity = semantic(tr).get(deal)
    print(tr.installed_modules(), "| same stored record:", tr.get_mutable(deal.name).oid == stored_before)
    print(opportunity.label(), "|", opportunity.currency)
```

Output:

```text
('base', 'erp_model') | has a label: False
('base', 'erp_model', 'erp_labels') | same stored record: True
#1 ERP licences (lead) | ARS
```

No record was rewritten: the opportunity's stored record is the one written before the install (a new version
of a record has a new identity). The database stores the module **names** and the data; the method exists only
in the processes that import the module. `base` is the module every list starts with; installing the first
module added it. A program in another language (protoBaseST, the Smalltalk implementation, reads the same
format) needs its own code for each module name, written by whoever ports the module; nothing checks that it
answers what the Python code answers.

`erp_crm` depends on `erp_labels`, overrides `label` and calls the definition it overrides with
`self._super()`; it also replaces the currency default:

```text
@crm.extends("erp.Opportunity")
class Opportunity:
    currency = "USD"

    def label(self):
        return f"{self._super().label()}, expected {self.expected} {self.currency}"
```

Before installing it, the block opens a second `ObjectSpace` over the same storage, which stands for another
process of the ERP, and keeps the version the database is at, for section "As-of reads" below.
`tr.registry.chain(name)` lists the extensions of a registry name, the module loaded last first:

```python
other = ObjectSpace(storage)                          # another process, opened before erp_crm is installed
other_db = other.open_database("erp")
with other_db.new_transaction() as tr:
    print("other process:", semantic(tr).get(deal).label())

with db.new_transaction() as tr:
    before_crm = tr.snapshot_ref     # the version this transaction started on, for the as-of read below

db.run(lambda tr: tr.install_module("erp_crm"))
with db.new_transaction() as tr:
    print("this process: ", semantic(tr).get(deal).label())
    print([extension.module for extension in tr.registry.chain("erp.Opportunity")])
```

Output:

```text
other process: #1 ERP licences (lead)
this process:  #1 ERP licences (lead), expected 6000.0 USD
['erp_crm', 'erp_labels', 'erp_model']
```

`self._super().label()` reached `erp_labels`' definition with the same `self`, and `self.currency`, looked up
from the start, found the newest default, `erp_crm`'s. Only `_super()` starts further down the chain; a name
asked of `self` is always searched from the top. When several registry names are parents of one another, the
order is the C3 linearization of example 1, and `_super()` follows it: first the older extensions of the same
name, then the next names in that order, as Python's `super()` follows the method resolution order.

### 3. At an edge: another process, and an explicit reload

The second `ObjectSpace` bound its runtime registry to the module list it found, before `erp_crm`. Now that the
database lists one more module, it refuses to resolve with a registry that no longer matches, and rebuilds only
when asked:

```python
from proto_db import ProtoValidationError

with other_db.new_transaction() as tr:
    record = tr.get_mutable(deal.name)                # the stored record of the entity's cell
    print("own data needs no registry:", record.title)
    try:
        semantic(tr).get(deal).label()
    except ProtoValidationError as error:
        print("ProtoValidationError:", str(error).split(";")[0])

other.reload_registry("erp")
with other_db.new_transaction() as tr:
    print("after the reload:", semantic(tr).get(deal).label())
```

Output:

```text
own data needs no registry: ERP licences
ProtoValidationError: Database 'erp': registry built for modules ['base', 'erp_model', 'erp_labels'] but the database lists ['base', 'erp_model', 'erp_labels', 'erp_crm']
after the reload: #1 ERP licences (lead), expected 6000.0 USD
```

A transaction that was already running in the other process when `erp_crm` was installed keeps the registry
it started with, and still commits: an install never conflicts with other transactions. A transaction started
after the install refuses every lookup that reaches the registry, a miss included: only the attributes a record
holds itself are answered. A rebuild never happens between two lines of a running program: a mismatch is an
error, and `ObjectSpace.reload_registry(database)` rebuilds when the process is ready. Nothing tells a process
that another one installed a module; the error is the signal. A fleet of processes, such as the workers of a web
server, is updated in three steps: deploy the module's code to every process, install the module from one, then
make every process reload (call `reload_registry`, or restart it). A worker that meets the error before its turn
can reload and retry the request. A process that cannot import a listed module still reads the attributes records
hold, and fails at the first lookup that reaches the registry, naming the module.

The second edge is a hierarchy C3 cannot order. One record lists Globex before the region, another lists them
the other way round, and a third falls back on both. No single order keeps both promises:

```python
with db.new_transaction() as tr:
    defaults = tr.new_object(currency="ARS")
    globex = tr.new_object(parents=(defaults,), company="Globex")
    south = tr.new_object(parents=(defaults,), region="South")
    first = tr.new_object(parents=(globex, south))
    second = tr.new_object(parents=(south, globex))
    both = tr.new_object(parents=(first, second))
    try:
        both.currency
    except ProtoValidationError as error:
        print("ProtoValidationError:", str(error).split(":")[0])
```

Output:

```text
ProtoValidationError: Inconsistent parent hierarchy
```

The record is built; the lookup is refused, naming the records it cannot order. An attribute is never looked up
in some arbitrary order. The same holds for registry names whose extensions declare parents of one another.

## As-of reads, and the modules of their time

A version of the database records the names of the modules installed then. Reading an old version through
today's modules would mix old data with new rules. By default a record read from a snapshot resolves with the
database's current modules. Inside a `with snapshot:` block, lookups resolve with the registry of the snapshot's
own version; a semantic session over a snapshot always does:

```python
old = db.snapshot_at(before_crm)
record = old.get_mutable(deal.name)                   # the opportunity as stored in that version
print("old data, today's modules:  ", record.label())
with old:
    print("old data, the modules of then:", old.get_mutable(deal.name).label())
print("a semantic session over the snapshot:", semantic(old).get(deal).label())
```

Output:

```text
old data, today's modules:   #1 ERP licences (lead), expected 6000.0 USD
old data, the modules of then: #1 ERP licences (lead)
a semantic session over the snapshot: #1 ERP licences (lead)
```

The block is explicit on purpose: an as-of read for one report never switches the rest of the process to old
behaviour. What counts is where the attribute is looked up, not where the record was read: a record read before
the block resolves with the old modules inside it. The block holds for the running thread or `asyncio` task
(Python's `contextvars`): another thread reading the same snapshot at the same moment resolves with today's
modules, unless it was started inside the block and inherited its context, as threads do by default on
free-threaded Python 3.14.

The modules of their time are **names**. The code that runs is the code the process imported: if a module's code
changed since that version was written (as in [The copy that drifts](#the-copy-that-drifts), below), the old
version runs the new code under its old list. To keep the old behaviour available, change it in a new module
that extends the old one, not in the old module's code.

## Ask the database

Which modules apply, in which order, and which one answers a name: a transaction answers all three.
`tr.installed_modules()` is the list as stored, in the order the modules were installed. `tr.registry` is the
runtime registry built from it: `registry.key` is the load order (read the attribute's name as "the module
names in load order"), `registry.depends_of(module)` the
dependencies a module's code declares, `registry.source_of(module)` the Python module that declared it, and
`registry.chain(name)` the extensions of a registry name, each with its `module` and its `definitions` (a
mapping from each name to its kind and its value; the kind is `"method"`, `"data"` for a data default, or
`"descriptor"` for a field the semantic model declares):

```python
with db.new_transaction() as tr:
    registry = tr.registry
    print("installed:", tr.installed_modules())
    print("load order:", registry.key)
    print("erp_crm depends on:", registry.depends_of("erp_crm"), "| declared in:", registry.source_of("erp_crm"))
    for extension in registry.chain("erp.Opportunity")[:2]:
        print(" ", extension.module, {name: kind for name, (kind, value) in extension.definitions.items()})
```

Output:

```text
installed: ('base', 'erp_model', 'erp_labels', 'erp_crm')
load order: ('base', 'erp_model', 'erp_labels', 'erp_crm')
erp_crm depends on: ('erp_labels',) | declared in: erp_crm
  erp_crm {'currency': 'data', 'label': 'method'}
  erp_labels {'currency': 'data', 'label': 'method'}
```

Here the two lists agree, because each module depends on the one before it: only one order is possible. They
differ when two modules do not depend on each other. Suppose a finance team wants figures in euros and an export
team in Brazilian reais, each in a module of its own that depends only on `erp_model`. The block writes those two
small modules into a temporary directory, puts it on `sys.path`, and installs them into two databases in
opposite orders. `tr.new_object(parents=("erp.Opportunity",))` is a record whose one parent is the registry name
itself, the shortest way to ask what the modules answer:

```python
import importlib
import sys
import tempfile
import textwrap

modules = tempfile.TemporaryDirectory(prefix="proto_db-tutorial-")
sys.path.insert(0, modules.name)

def write_module(name, source):
    """Write the Python module ``name`` into the chapter's module directory."""
    with open(f"{modules.name}/{name}.py", "w") as f:
        f.write(textwrap.dedent(source))
    importlib.invalidate_caches()

write_module("erp_finance", '''
    from proto_db.registry import module
    finance = module("erp_finance", depends=("erp_model",))
    @finance.extends("erp.Opportunity")
    class Opportunity:
        currency = "EUR"
''')
write_module("erp_export", '''
    from proto_db.registry import module
    export = module("erp_export", depends=("erp_model",))
    @export.extends("erp.Opportunity")
    class Opportunity:
        currency = "BRL"
''')

teams = ObjectSpace(MemoryStorage())
for name, order in (("finance-first", ("erp_finance", "erp_export")), ("export-first", ("erp_export", "erp_finance"))):
    team_db = teams.new_database(name)
    for module_name in order:
        team_db.run(lambda tr: tr.install_module(module_name))
    tr = team_db.new_transaction()
    print(name, "| installed:", tr.installed_modules()[2:], "| load order:", tr.registry.key[2:],
          "| currency:", tr.new_object(parents=("erp.Opportunity",)).currency)
    tr.abort()
```

Output:

```text
finance-first | installed: ('erp_finance', 'erp_export') | load order: ('erp_export', 'erp_finance') | currency: EUR
export-first | installed: ('erp_export', 'erp_finance') | load order: ('erp_export', 'erp_finance') | currency: EUR
```

The installed lists differ and the load order does not. The two modules waited for nothing but `erp_model`: once
it is placed both are ready, and the one whose name sorts first, `erp_export`, is placed first. `erp_finance`,
loaded last, answers first: euros in both databases. That is a **tie**, two modules that define the same name
and do not depend on each other, and no team chose its outcome. Names are compared in code-point order (an
upper-case letter sorts before a lower-case one).

It is not simply "the name that sorts last wins". A module waits for its dependencies, whatever its name. Add
`erp_audit`, whose name sorts before both, which depends on `erp_finance` and knows nothing of `erp_export`:

```python
write_module("erp_audit", '''
    from proto_db.registry import module
    audit = module("erp_audit", depends=("erp_finance",))
    @audit.extends("erp.Opportunity")
    class Opportunity:
        currency = "CHF"
''')
audit_db = teams.new_database("audit")
for module_name in ("erp_export", "erp_audit"):
    audit_db.run(lambda tr: tr.install_module(module_name))
tr = audit_db.new_transaction()
print("load order:", tr.registry.key[2:], "| currency:", tr.new_object(parents=("erp.Opportunity",)).currency)
tr.abort()
```

Output:

```text
load order: ('erp_export', 'erp_finance', 'erp_audit') | currency: CHF
```

`erp_audit` could not be placed before `erp_finance`, and by then `erp_export` was placed, so `erp_audit` is loaded
last and wins over `erp_export`, a module it never named. Who wins a tie depends on the names and on every
dependency of both modules. If one module's definition must win over another's, it must depend on the other, as
`erp_crm` depends on `erp_labels`.

## The copy that drifts

The tempting shortcut, once one module has a good method, is to copy its body into another module rather than
call it. Say the module `erp_card` gives each opportunity a short `card()`, "#7 Fleet renewal". The mail module
needs the same text as a subject line: one method copies the body of `card`, another calls it. Both answer the
same today:

```python
write_module("erp_card", '''
    from proto_db.registry import module
    card = module("erp_card", depends=("erp_model",))
    @card.extends("erp.Opportunity")
    class Opportunity:
        def card(self):
            return f"#{self.number} {self.title}"
''')
write_module("erp_mail", '''
    from proto_db.registry import module
    mail = module("erp_mail", depends=("erp_card",))
    @mail.extends("erp.Opportunity")
    class Opportunity:
        def subject(self):
            return f"#{self.number} {self.title}"     # copied from erp_card
        def heading(self):
            return self.card()                         # asks erp_card
''')
mail_db = teams.new_database("mail")
mail_db.run(lambda tr: tr.install_module("erp_mail"))

def show():
    tr = mail_db.new_transaction()
    deal_7 = tr.new_object(parents=("erp.Opportunity",), number=7, title="Fleet renewal", stage="won")
    print("card:", deal_7.card(), "| copied subject:", deal_7.subject(), "| heading:", deal_7.heading())
    tr.abort()

show()
```

Output:

```text
card: #7 Fleet renewal | copied subject: #7 Fleet renewal | heading: #7 Fleet renewal
```

Then the card's owners fix their method: the card must show the stage. They deploy the new code, and the process
reloads it (`importlib.reload`, then `reload_registry`, as in example 3):

```python
write_module("erp_card", '''
    from proto_db.registry import module
    card = module("erp_card", depends=("erp_model",))
    @card.extends("erp.Opportunity")
    class Opportunity:
        def card(self):
            return f"#{self.number} {self.title} ({self.stage})"
''')
import erp_card

importlib.reload(erp_card)
teams.reload_registry("mail")
show()
```

Output:

```text
card: #7 Fleet renewal (won) | copied subject: #7 Fleet renewal | heading: #7 Fleet renewal (won)
```

The heading follows the fix; the copied subject does not, and nothing reports it. Nothing could: to the
registry, `subject` is just another method. The registry keeps one definition of each name per module and lets
a module reach another's (`self.card()`, or `self._super()` for the definition it overrides), so there is never
a reason to copy one. What it cannot do is notice a copy; the chain of a name (ask the database, above) at
least shows every module that defines it.

## Exercises

**1.** For the opportunity `deal` of the main database, which holds neither `currency` nor `label` itself and has
no parent record, which module's definition answers `currency`, and which answers `label`? Answer from
`tr.registry.chain("erp.Opportunity")`: the first extension, in chain order, whose `definitions` hold the name.

Solution.

```python
def answering_module(registry, registry_name, attribute):
    """The module whose extension answers ``attribute`` of ``registry_name``, or ``None``."""
    return next((extension.module for extension in registry.chain(registry_name)
                 if attribute in extension.definitions), None)

with db.new_transaction() as tr:
    for attribute in ("currency", "label", "title"):
        print(attribute, "->", answering_module(tr.registry, "erp.Opportunity", attribute))
```

Output:

```text
currency -> erp_crm
label -> erp_crm
title -> erp_model
```

The helper reads the registry only, so it names the module whose definition applies when nothing comes before
it. `title` shows the difference: it is a field `erp_model` declares (a definition of kind `"descriptor"`), but a
deal's stored record holds its value, which answers before any module's definition (exercise 3). For a record
that holds the name, or has a parent record that does, the helper's answer is not the one the record gives.

**2.** Install only `erp_crm` into a new database of the `teams` space, and print what it installed.

Solution.

```python
crm_db = teams.new_database("crm-only")
crm_db.run(lambda tr: tr.install_module("erp_crm"))
tr = crm_db.new_transaction()
print(tr.installed_modules())
tr.abort()
```

Output:

```text
('base', 'erp_model', 'erp_labels', 'erp_crm')
```

Installing a module brings the modules it depends on that the database lacks, dependencies first, and `base`
before them all.

**3.** Can a module change what a record holds itself? Build, in the main database, a record whose parent is
`erp.Opportunity` and which holds its own `currency`, "CLP", and print its currency and its label's currency.
Then put it in a list with a record that holds no currency, and ask a query for the deals in US dollars.

Solution.

```python
from proto_db import F, from_collection

with db.new_transaction() as tr:
    chilean = tr.new_object(parents=("erp.Opportunity",), number=2, title="Mine", stage="lead",
                            expected=Decimal("10"), currency="CLP")
    print(chilean.currency, "|", chilean.label())
    plain = tr.new_object(parents=("erp.Opportunity",), number=3, title="Plain", stage="lead")
    both = tr.new_list().append_last(chilean).append_last(plain)
    print("plain.currency:", plain.currency, "| query currency == 'USD':",
          [d.number for d in from_collection(both).where(F.currency == "USD").to_list()])

space.close()
other.close()
teams.close()
sys.path.remove(modules.name)
modules.cleanup()                                     # removes only the directory this chapter created
```

Output:

```text
CLP | #2 Mine (lead), expected 10 CLP
plain.currency: USD | query currency == 'USD': []
```

A record's own attributes come first: `erp_crm`'s "USD" is a default for records that hold no currency, never a
change of one that does. A module adds behaviour and defaults; it never rewrites data. And a default is not
data: `plain` answers "USD", but the query, which reads only what records hold, finds no deal in US dollars.

## What this does not do

* **Queries and indexes see only what a record holds.** An attribute a record inherits from a parent, and a default
  a module adds, answer when the attribute is asked of the record, but an index and a query read only the record's
  own attributes (exercise 3; [decision D62](../decisions.md)). Store an attribute you need to query in the record
  itself, for instance by writing the default when the record is created.
* **A module cannot change structure.** A later module of the semantic model may add fields and relations, change
  labels, meanings and defaults, and add rules. It may not turn a field into a relation, change the type of a
  field's values, change which kind a relation points to or how many records it allows, or change which kind a role
  of a relationship refers to: that is refused at installation, and needs a new field and a migration ([what a
  module cannot change](semantic-model/06-schema-evolution.md), in the semantic model tutorial).
* **No uninstall.** Installing is additive and permanent: a module evolves through a new version of its behaviour
  (its methods, which are not stored) or through a module that extends it ([decisions](../decisions.md), D70). A
  change to the semantic declarations of an installed module is refused when a process opens the database ("module
  evolution is designed, not built", ruling R263; [semantic chapter
  5](semantic-model/05-modules-and-composition.md#what-this-does-not-do)).
* **The code is not in the database.** The database stores module names. Every process that reads it must be able to
  import every listed module; a process that cannot fails at the first lookup that reaches the registry. What the
  semantic model of chapter 3 declares is compared with the catalog stored at installation: a process whose module
  declares a field, a relation or a kind differently is refused with `ProtoValidationError`, naming the element.
  Methods and data defaults are not compared. Two processes that run different code under one module name answer
  differently, and nothing detects it ([The copy that drifts](#the-copy-that-drifts) changes a method in place).
  Deploy one version of a module's code everywhere before installing it, and keep track of which version each
  process runs. `importlib.reload`, used in this chapter to keep every step in one program, leaves objects made by
  the old code in use; restarting a process is the safer way to change its code.
* **Ties are decided by names and dependencies, not by a choice.** Two modules that do not depend on each other and
  define the same name have not agreed on anything: the load order decides, silently, and the winner is not always
  the one whose name sorts last ([Ask the database](#ask-the-database)). Make the order explicit with a dependency.
* **No automatic reload.** A process that started before an install keeps its registry until
  `ObjectSpace.reload_registry(database)` is called, and refuses to resolve in between; nothing notifies it (example
  3 gives the steps for a fleet of processes).
* **The cost of a lookup is not measured.** An attribute a record does not hold walks its parents and the chains of
  its kinds; the order is computed once per list of parents and cached, but no latency figure of this release is
  published ([decision D62](../decisions.md)).
* **Nothing detects a copied definition.** The registry orders definitions; it does not compare them.

## What to take away

* A record answers an attribute from itself first, then its parents in C3 order, then the runtime registry of
  the database's installed modules; queries and indexes read only what it holds itself.
* A module adds methods and defaults to a kind it did not declare, without editing that kind's module and
  without rewriting a stored record; `_super()` reaches the definition it overrides.
* The database stores the module names; the load order is computed from them and their dependencies, never from
  the order of installation. Between modules that do not depend on each other, the outcome is not chosen by
  anyone: make it explicit with a dependency.
* A process with an outdated list refuses to resolve until it reloads; an old version is read with the modules
  of its time when asked to.
* Call a definition from another module instead of copying it: a copy drifts and nothing reports it.

Depth: [extensible models](../source/tutorials/extensible-models.rst) (catalog objects, the one record the
database keeps for each kind, whose data overrides the modules' defaults; C3 shown on a diamond, every error the registry raises, what is
never persisted), [the registry in the design guide](../source/design-guide/registry.rst), and
[modules and composition in the semantic model tutorial](semantic-model/05-modules-and-composition.md).

Next: [9. Vector search](09-vector-search.md)
