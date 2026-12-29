# 1a. Your first model

[Chapter 1](01-declaring-a-model.md) read a model someone else wrote. This page is the hands-on companion: you
write a complete model of your own, for a small domain that has nothing to do with the ERP, install it, and ask it
the four questions every later chapter asks: what is this ([`describe`](glossary.md#describe)), what must be true
([verbalization](glossary.md#verbalization)), what is stored ([a query](glossary.md#query-tree)), and what is
refused (a [structural rule](glossary.md#structural-rule)). At the end you will see that all four answers came
from one place, the declaration you wrote, and that a second consumer (an AI agent's interface) gets the same
answers without reading your code. That is the whole idea of the tutorial at the size of one page.

## The domain

A small lending library. It has **members** (a card number and a name), **books** (one physical copy each, with a
barcode and a title) and **loans** (a book lent to a member for some days, out or returned). One rule matters: a
loan lasts from 1 to 28 days. A librarian also asks one number all the time: how many books a member has out.

Before writing code, say each of those in one sentence, because each sentence becomes one declaration:

| The business says | The model declares |
|---|---|
| A member is a person registered to borrow books; also called a reader or a patron | a type `library.Member` with a meaning and synonyms |
| A member is identified by the card number; the name is personal data | `card = Field(int, required=True)`, `name = Field(str, sensitivity="personal")`, `__key__ = ("card",)` |
| A loan is of one book, to one member; a member and a book have any number of loans | two `Relation`s, each declared once with its inverse |
| A loan lasts from 1 to 28 days | an `Invariant` with a meaning and a message |
| How many books a member has out | an `Aggregate` that counts the member's loans that are out |

## The module

A model is a Python module, called a [registry module](glossary.md#module-registry-module). In a project of your
own it is one file beside your code; the database will store only its name, `library_model`, which is why the name
must be the module's import path:

```text
my_library/
    library_model.py      # the model: the code below
    app.py                # your program: opens the database, installs the model, reads and writes
```

The complete file. Every line is either an import, the module's name, or one sentence of the table above:

```python
LIBRARY_MODEL = '''
from proto_db import DBObject
from proto_db.registry import module
from proto_db.semantic import Aggregate, Enum, Field, Invariant, Relation

library = module("library_model")


class Member(DBObject):
    __type_name__ = "library.Member"
    __meaning__ = "A person registered to borrow books"
    __label__ = "Member"
    __synonyms__ = ["reader", "patron"]
    __key__ = ("card",)
    card = Field(int, required=True, label="Card number")
    name = Field(str, required=True, label="Name", sensitivity="personal")
    loans = Relation("library.Loan", cardinality="one-to-many", inverse="member")
    on_loan = Aggregate(over="loans", count=True, where="state == 'out'", maintained=True,
                        meaning="How many books the member has borrowed and not returned")


class Book(DBObject):
    __type_name__ = "library.Book"
    __meaning__ = "One physical copy of a title on the library's shelves"
    __label__ = "Book"
    __key__ = ("barcode",)
    barcode = Field(str, required=True, label="Barcode")
    title = Field(str, required=True, label="Title")
    loans = Relation("library.Loan", cardinality="one-to-many", inverse="book")


class Loan(DBObject):
    __type_name__ = "library.Loan"
    __meaning__ = "A book lent to a member for a number of days"
    __label__ = "Loan"
    member = Relation("library.Member", cardinality="many-to-one", inverse="loans")
    book = Relation("library.Book", cardinality="many-to-one", inverse="loans")
    days = Field(int, required=True, unit="day", meaning="How long the member may keep the book")
    state = Field(Enum("out", "returned"), default="out", meaning="Whether the book is still with the member")

    __constraints__ = [
        Invariant("days >= 1 and days <= 28", name="loan_length", meaning="A loan lasts from 1 to 28 days",
                  message="A loan of {days} days is not between 1 and 28"),
    ]
'''
```

So that this page runs anywhere, it writes that text into a temporary folder and puts the folder on `sys.path`. In
your project you save it as `library_model.py` and skip this step:

```python
import pathlib
import sys
import tempfile

project = tempfile.TemporaryDirectory(prefix="my-library-")
pathlib.Path(project.name, "library_model.py").write_text(LIBRARY_MODEL, encoding="utf-8")
sys.path.insert(0, project.name)
```

Three things in the file are worth a second look, because they are where a first model usually goes wrong:

* **`__type_name__` is the name the database stores** (`library.Member`), not the Python class name. Choose it as
  you would choose a table name: it is perennial (chapter 11), so it never changes meaning.
* **A relation is declared on both types, once each, naming each other as `inverse`.** `Member.loans` and
  `Loan.member` are the two ends of one relation. On `A.r`, pointing at `B`, the cardinality `X-to-Y` says
  "X of A for each B, and Y of B for each A" (the table after this list reads both ends; chapter 2 explains the four
  end values, `one`, `optional`, `many` and `some`).
* **The rule has a meaning and a message.** The meaning is the sentence a person reads; the message is what a
  refused write says. Both are stored in the catalog, so neither lives in your program.

| End | Points at | Cardinality | Reads |
|---|---|---|---|
| `Loan.member` | `library.Member` | `many-to-one` | **many** loans for each member; **one** member for each loan |
| `Member.loans` | `library.Loan` | `one-to-many` | **one** member for each loan; **many** loans for each member |

## Install it and ask it

Installing writes the description, the [catalog](glossary.md#catalog), into the database. From then on the
database answers questions about the model without your file being read again for them:

```python
from proto_db import MemoryStorage, ObjectSpace
from proto_db.semantic import semantic

space = ObjectSpace(MemoryStorage())
db = space.new_database("library")
db.run(lambda tr: tr.install_module("library_model"))

tr = db.new_transaction()
s = semantic(tr)
loan = s.describe("library.Loan")
print(loan["meaning"])
for attribute in loan["attributes"]:
    print(f"  {attribute['name']:7} {attribute.get('kind') or 'relation to ' + attribute['target']:28}",
          attribute.get("meaning", ""))
for sentence in s.verbalization("library.Loan"):
    print(sentence)
tr.abort()
```

Output:

```text
A book lent to a member for a number of days
  member  relation to library.Member
  book    relation to library.Book
  days    field                        How long the member may keep the book
  state   field                        Whether the book is still with the member
Each Loan has exactly one member: a Member.
Each Loan has exactly one book: a Book.
Rule loan_length (structural): A loan lasts from 1 to 28 days.
Rule days.required (structural): Every library.Loan has a value for days.
```

The first block is `describe`, the model as data: the meaning of the type and of each attribute. The sentences are
the verbalization, generated from the same catalog every time you ask: nobody wrote "Each Loan has exactly one
member: a Member.", and nobody can forget to update it.

## Store something and query it

The semantic session writes entities. `create` returns a *handle*, the identity of the new entity, and `get(handle)`
reads its *version*, the record the entity holds at the moment read (chapter 2 says more about handles and versions):

```python
def lend(tr):
    s = semantic(tr)
    ada = s.create("library.Member", card=1, name="Ada Byron")
    ben = s.create("library.Member", card=2, name="Ben Okri")
    books = [s.create("library.Book", barcode=code, title=title)
             for code, title in (("B-001", "Dune"), ("B-002", "Emma"), ("B-003", "Ulysses"))]
    s.create("library.Loan", member=ada, book=books[0], days=14)
    s.create("library.Loan", member=ada, book=books[1], days=7, state="returned")
    s.create("library.Loan", member=ben, book=books[2], days=21)
    return ada, ben, books

ada, ben, books = db.run(lend)
```

A question about the data is a **query tree**: a small JSON-shaped dictionary that says where to start, what to
keep and what to return. "Which books are out, and for how long?" starts from every loan (`["extent",
"library.Loan"]`, all the entities of a type), keeps those whose `state` is `out`, and returns two values per loan,
one of them read through the `book` relation. The [query reference](02a-query-reference.md) lists every part of a
tree, with an example of each.

### Ask the model about the query before you run it

A tree names attributes and values, and the model can say, before anything is read, whether they mean what you
think they mean. Two checks read only the catalog:

* `check_declared(tree)` refuses a name the model does not declare (an attribute, a relation, a type);
* `diagnose(session, tree)` returns **diagnostics**, each with the path of the node in the tree and a repair: a
  value the model does not list, units that do not add up, a relation followed the wrong way, two kinds compared.

Make that your first habit, before your first query. Suppose your first attempt at "which books are out" says
"lent", the word the librarian uses:

```python
from proto_db import ProtoValidationError
from proto_db.semantic.diagnostics import diagnose

LENT = {"from": ["extent", "library.Loan"],
        "where": ["==", ["attr", "state"], ["const", "lent"]],
        "select": ["book.title", "days"]}

tr = db.new_transaction()
s = semantic(tr)
s.check_declared(LENT)                                    # every name is declared: nothing to say
for finding in diagnose(s, LENT):
    print(finding["code"], finding["severity"], finding["path"], "|", finding["repair"])
tr.abort()
```

Output:

```text
undeclared_value warning /where | library.Loan.state takes only 'out', 'returned'; 'lent' is not one of them, but the values are described, not enforced, so a stored value may still be 'lent': the query runs; check the spelling, or compare with one of them
```

Every name is right, so `check_declared` says nothing. The value is wrong: the model lists the states `out` and
`returned`, and "lent" is neither. The repair says what to write instead, and why this is a warning and not an
error: `Enum("out", "returned")` describes the values without enforcing them (chapter 1), so a stored loan *could*
hold "lent", and a query that asks for it can still run.

The fix comes from the repair, and the helper below, `checked_query`, makes the two checks a habit: a **checked
query** runs a tree only when the model has nothing to say against it. It is strict on purpose (a warning refuses
too), which suits a first model; chapter 8 shows a model in which some warnings are expected, and how a program reads
them from the answer instead:

```python
def checked_query(session, tree):
    """Run tree only when the model has nothing to say against it: every name declared, and no diagnostic."""
    session.check_declared(tree)
    findings = diagnose(session, tree)
    if findings:
        raise ProtoValidationError("; ".join(f"{f['code']} at {f['path']}: {f['repair']}" for f in findings))
    return session.query(tree)

OUT = {"from": ["extent", "library.Loan"],
       "where": ["==", ["attr", "state"], ["const", "out"]],
       "select": ["book.title", "days"],
       "order_by": [[["attr", "days"], "asc"]]}

tr = db.new_transaction()
s = semantic(tr)
print(checked_query(s, OUT)["rows"])
print("Ada has", s.get(ada).on_loan, "book(s) out; Ben has", s.get(ben).on_loan)
tr.abort()
```

Output:

```text
[{'book.title': 'Dune', 'days': 14}, {'book.title': 'Ulysses', 'days': 21}]
Ada has 1 book(s) out; Ben has 1
```

`on_loan` was never written by the program: it is the `Aggregate` you declared, kept up to date by the database on
every loan that is created or changes state.

What the check spared you: a plain `query` of the first attempt runs, because nothing forbids it, and answers no
rows. It is not silent (its answer carries the same finding under `diagnostics`), but a program that reads only
`rows` sees an empty list and concludes that no book is out. A misspelt *name* is different: the model cannot
answer a question about an attribute it does not have, so every query refuses it before reading anything:

```python
tr = db.new_transaction()
s = semantic(tr)
plain = s.query(LENT)
print("plain query:", plain["rows"], "| its diagnostics:", [d["code"] for d in plain["diagnostics"]])
try:
    checked_query(s, {**OUT, "where": ["==", ["attr", "stat"], ["const", "out"]]})
except ProtoValidationError as error:
    print("refused:", error)
tr.abort()
```

Output:

```text
plain query: [] | its diagnostics: ['undeclared_value']
refused: the query's 'where': the type 'library.Loan' declares no attribute or role 'stat'
```

An AI agent gets the same two checks from the agent interface (`check_query`, and `query` with `checked=True`;
chapters 8 and 15), so a program and an agent are held to the same model.

### A checked read: a name the model does not declare

One behaviour surprises every Python developer once, so meet it on your own model. A query refuses a name the model
does not declare, and so do `create` and `update`; a **read** of a version does not. `s.get(ada).on_laon` (a typo)
answers `None`, exactly as a declared field that was never written does. That is a feature, and the one that lets
a model evolve: a version written before a module added a field has no value for it, a program written against a
newer model reads older versions, and `None` is the answer "there is no value here" (chapter 2 explains it, and
chapter 10 calls it the evolution signal). A read cannot refuse an absent name without breaking that.

The other half of the feature is that the model knows which names it declares, so a program that reads names it did
not take from the model checks them against `describe`. The helper below is the whole recipe; put it in your project
beside the model, and read with it wherever a name comes from outside your code (a form, a configuration, a report
template, an agent). It finds the entity's type through public API: `version.record` is the stored record, and its
class's `__type_name__` is the type the model declares. Chapters 2, 7 and 14 use this same helper:

```python
def read(session, version, name):
    """The value of name on version, or a refusal when the model declares no such attribute."""
    type_name = type(version.record).__type_name__
    if name not in {attribute["name"] for attribute in session.describe(type_name)["attributes"]}:
        raise ProtoValidationError(f"{type_name} declares no attribute {name!r}")
    return version[name]

tr = db.new_transaction()
s = semantic(tr)
print("plain read of a typo:", s.get(ada).on_laon)
print("read():              ", read(s, s.get(ada), "on_loan"))
try:
    read(s, s.get(ada), "on_laon")
except ProtoValidationError as error:
    print("read() of the typo:  ", error)
tr.abort()
```

Output:

```text
plain read of a typo: None
read():               1
read() of the typo:   library.Member declares no attribute 'on_laon'
```

This is a known gap, stated plainly. The plain read stays as it is, by design (above); what `proto_db` lacks is a
separate strict reader that a program could choose, so `version.some_name` never checks the name, and `read` is the
recipe until one exists. Asking `describe` once per type (not once per read, as this short
version does) keeps it cheap.

## A write the model refuses

A librarian, or a script, tries to lend a book for 60 days:

```python
from proto_db import ProtoConstraintError

def long_loan(tr):
    s = semantic(tr)
    book = s.create("library.Book", barcode="B-004", title="Middlemarch")
    s.create("library.Loan", member=ben, book=book, days=60)

try:
    db.run(long_loan)
except ProtoConstraintError as error:
    print("refused:", error.constraint, "|", error)
```

Output:

```text
refused: loan_length | A loan of 60 days is not between 1 and 28
```

The commit is refused, so nothing of it is stored, not even the new book. The program that wrote it never checked
the rule. It did not need to: the rule is in the model, and the database applies it to every write made through the
semantic session, whoever wrote the program.

## Your application, for real

This page keeps its database in memory, so that it runs anywhere. Your `app.py` keeps it in files, and it starts
many times. Four facts are all it needs on day one:

* **`FileStorage(directory, create=True)`** keeps the database in a directory, and starts a new space there the
  first time; without `create=True` a directory that holds no space is refused, so a program that only reads a
  space made elsewhere leaves it out (chapter 7 of the [complete tutorial](../07-durability-and-operations.md) covers
  durability and operations).
* **`new_database` on the first run, `open_database` afterwards.** `new_database` refuses a name that exists, and
  `open_database` refuses one that does not; `list_databases()` says which case you are in.
* **`install_module` on every start is safe.** Installing a module that is installed, unchanged, adds nothing and
  writes no version, so the same start-up code serves the first run and every restart.
* **Every process that opens the database must be able to import the model.** The database stores the module's name,
  `library_model`, and each process that opens it imports that module and checks it against the stored model (chapter
  5 gives the rules by which installed modules combine; chapter 12 calls this check the loading rule). Put the
  module's folder on `sys.path` (running `app.py` from its own folder does that), or install your project as a
  package. A server that offers the model to an AI agent (chapter 15) is such a process too.

```python
import tempfile

from proto_db import FileStorage

data = tempfile.TemporaryDirectory(prefix="library-data-")  # in production, a fixed directory of your application

def start(path):
    """What app.py does at every start: open the database (create it the first time) and install the model."""
    app_space = ObjectSpace(FileStorage(path, create=True))  # the application's own directory: start it if new
    if "library" in app_space.list_databases():
        app_db = app_space.open_database("library")
    else:
        app_db = app_space.new_database("library")
    app_db.run(lambda tr: tr.install_module("library_model"))        # a no-op once installed
    return app_space, app_db

MEMBERS = {"from": ["extent", "library.Member"], "aggregate": ["count"]}
for run in ("first run", "restart"):
    app_space, app_db = start(data.name)
    if run == "first run":
        app_db.run(lambda tr: semantic(tr).create("library.Member", card=7, name="Cy Twombly"))
    tr = app_db.new_transaction()
    print(f"{run:9}", "| members:", checked_query(semantic(tr), MEMBERS)["rows"],
          "| versions written:", len(app_db.history()) - 1)
    tr.abort()
    app_space.close()
data.cleanup()
```

Output:

```text
first run | members: [{'count': 1}] | versions written: 2
restart   | members: [{'count': 1}] | versions written: 2
```

The restart found the member the first run wrote, and its `install_module` wrote nothing: two versions in all, the
installation and the member.

## The same answers, from the model

Every answer on this page came from your declaration, through the catalog:

* the meanings and the sentences came from `__meaning__`, `meaning=` and the relations' declarations;
* the query was checked against the declared attributes (`book.title`, `days`, `state`) before it ran;
* `on_loan` came from the `Aggregate`;
* the refusal's sentence and its name are the rule's `message` and name.

A second consumer proves it. The **agent interface** (`proto_db.agent.operations`, the operations an AI agent is
given, [chapter 15](15-agent-over-the-model.md)) never imports `library_model.py`'s classes to answer; it reads the
catalog. Asked the same questions, it gives the same answers, and it withholds the member's name, because the model
says that name is personal:

```python
from proto_db.agent import operations

known = operations.check_answerable(db, ["patron", "loan", "fine"])
print("knows:", sorted(term for term, found in known["matches"].items() if found), "| unknown:", known["unmatched"])
print("rule:", [c["meaning"] for c in operations.describe(db, "library.Loan")["constraints"]])
print("out: ", [row["values"] for row in operations.query(db, OUT)["rows"]])
members = operations.query(db, {"from": ["extent", "library.Member"], "select": ["card", "name", "on_loan"],
                                "order_by": [[["attr", "card"], "asc"]]})
print("members:", [row["values"] for row in members["rows"]])
```

Output:

```text
knows: ['loan', 'patron'] | unknown: ['fine']
rule: ['A loan lasts from 1 to 28 days', 'Every library.Loan has a value for days']
out:  [{'book.title': 'Dune', 'days': 14}, {'book.title': 'Ulysses', 'days': 21}]
members: [{'card': 1, 'on_loan': 1}, {'card': 2, 'on_loan': 1}]
```

"Patron" is found (a synonym you declared), "fine" is not (your model has no fines, so the honest answer to "what
is Ada's fine?" is that the model does not say). The rows are the program's rows in JSON form, and `name` is missing
from the members' rows because `sensitivity="personal"` told every agent-facing consumer to withhold it. You wrote
each of these facts once.

> **The copy that drifts.** The tempting next step is to repeat the rule where it is convenient: a check in the
> lending form (`if days > 28: ...`), a line in the help page, a sentence in an assistant's prompt. Each is a copy of
> the rule, and when the library moves to 21-day loans each one must be found and changed. The copies are not
> needed: a form that wants a friendly message reads the rule's meaning from the model (`describe`), and the database
> refuses the write anyway. Compare a hard-coded copy with the model:

```python
FORM_LIMIT_TEXT = "Loans last up to 30 days."            # typed into the form's help text, once

tr = db.new_transaction()
rule = next(c for c in semantic(tr).describe("library.Loan")["constraints"] if c["name"] == "loan_length")
tr.abort()
print("the form says: ", FORM_LIMIT_TEXT)
print("the model says:", rule["meaning"], "| the form agrees:", "28" in FORM_LIMIT_TEXT)
```

Output:

```text
the form says:  Loans last up to 30 days.
the model says: A loan lasts from 1 to 28 days | the form agrees: False
```

> The help text was wrong on the day it was typed, and nothing would have told anyone. Read from the model, it
> cannot be.

## What this does not do

- **`__key__` does not make the card number unique, and nothing else in the model does.** On an entity type the key
  says which fields identify an entity, and messages use it to name one; it is not checked, and `describe` lists it
  with no flag that would say so. Two members with card 1 are both stored. The model has no rule that makes a field
  unique across all the entities of a type (SQL's `UNIQUE`). What works today is a convention: create members through
  one function that first queries the members for that card and creates only when none holds it, in the same
  transaction. A query over all the members records the set of entities it read, so a concurrent creation makes this
  commit fail and `db.run` runs the function again, which then finds the first member. The price: that query collides
  with every concurrent creation in the database, and a writer that calls `create` directly is not checked. Chapter
  13 shows a key that the commit does enforce, among the records one entity holds.
- **Nothing stops a book from being lent twice.** The model states one rule about a loan, its length, and no rule
  across loans. A book whose two loans are both out is stored. The rule could be declared, as a count of the book's
  loans that are out and a rule over that count (chapters 3 and 4); until it is, the database does not know it. That
  rule reads only the book's own count, so it is not the kind of rule over another entity that chapter 4 refuses.
- **`sensitivity="personal"` withholds the name from the agent interface only.** There it is thorough: an agent's
  query that filters, groups, sorts, sums or counts by the name is refused, so the name cannot be inferred through a
  condition, and a selected name is left out of the rows. A program holding a session reads the member's name
  (chapter 1 shows both side by side). The sensitivity is not access control: who may open the database is decided
  outside the model, no rule restricts which members an agent sees, and what leaves through other channels (the
  queries the agent server's usage log keeps when it is started with `--log-trees`, chapter 15a) is not screened.
- **A personal value is never erased.** Nothing old is deleted (chapter 7), so a member's name, once committed, stays
  readable in the database's past even after an update changes it. There is no purge. Data that must be erasable on
  request (a data-protection law's right to erasure) needs another mechanism: keep it outside `proto_db` and store a
  reference, or store it encrypted with a key kept outside, which can be destroyed.
- **The loan's states are listed, not enforced.** `Enum("out", "returned")` lists them, and `diagnose` warns about
  another value, but a write of `"lent"` is stored. Chapter 13 shows a named enumeration that is a rule.
- **A plain read does not check the name.** As "A checked read" says, `version.some_name` answers `None` for a typo;
  the `read` helper is the recipe. The plain read cannot refuse by design; an opt-in strict reader is what is
  missing.

## Exercises

**1.** Before trying it, ask the model: may a loan's `days` be written as the text `"14"`? Which of the loan's
fields does the model enforce the type of?

<details>
<summary>Solution</summary>

`describe` states, per stored field, whether its value type is enforced; then the write confirms it:

```python
tr = db.new_transaction()
for attribute in semantic(tr).describe("library.Loan")["attributes"]:
    if "value_type" in attribute:
        print(f"{attribute['name']:6} {attribute['value_type']:4} enforced: {attribute['value_type_enforced']}")
tr.abort()
try:
    db.run(lambda tr: semantic(tr).create("library.Loan", member=ada, book=books[2], days="14"))
except ProtoConstraintError as error:
    print("refused:", error.constraint)
```

Output:

```text
days   int  enforced: True
state  str  enforced: True
refused: library.Loan.days.value_type
```

Every field declared with a type is enforced: the text `"14"` is refused for its kind, before the rule on its value
is even evaluated. Chapter 1 shows the one change of type the model makes for you (an `int` into a `decimal` field).

</details>

**2.** Ada returns *Dune*. Predict `on_loan` for Ada, and the rows of the `OUT` query, then check.

<details>
<summary>Solution</summary>

The loan's `state` becomes `returned`, so the `where` of the aggregate no longer counts it (Ada: 0), and the query
keeps only Ben's loan:

```python
def give_back(tr):
    s = semantic(tr)
    [loan] = [loan for loan in s.get(ada).loans if loan.state == "out"]
    s.update(loan.entity, state="returned")

db.run(give_back)
tr = db.new_transaction()
s = semantic(tr)
print("Ada:", s.get(ada).on_loan, "| out:", checked_query(s, OUT)["rows"])
tr.abort()
```

Output:

```text
Ada: 0 | out: [{'book.title': 'Ulysses', 'days': 21}]
```

`loan.entity` is the handle of the loan whose version the loop read: `update` changes an entity through its handle.

</details>

**3.** Your library's model has no fines. Where would the rule "a loan returned late costs 10 cents a day" go, and
what should a program that needs fines do until it is there?

<details>
<summary>Solution</summary>

Into the model, as a declaration (a field for the return date, a `Computed` fine over it, perhaps a rule), so that
every consumer reads the same declaration. Until then, `check_answerable` keeps saying "fine" is unknown, which is
the honest answer: a program that computes fines on its own is the copy that drifts of the box above, before it has
even been written down once. The rest of the tutorial shows how a model grows (chapters 5, 6 and 9) without rewriting
what is stored.

```python
print(operations.check_answerable(db, ["fine"])["unmatched"])
space.close()
sys.path.remove(project.name)
project.cleanup()
```

Output:

```text
['fine']
```

</details>

Next: [2. Entities and relations](02-entities-and-relations.md), or back to [1. Declaring a
model](01-declaring-a-model.md)
