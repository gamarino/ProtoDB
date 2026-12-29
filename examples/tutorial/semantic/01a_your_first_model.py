#!/usr/bin/env python3
"""1a. Your first model

Generated from docs/tutorial/semantic-model/01a-your-first-model.md by ``python tests/docs/test_markdown_tutorials.py --write-scripts``:
the code below is the chapter's code blocks, verbatim and in order. After the blocks of each output the chapter
shows, ``_expect`` compares what they printed with it, so the script checks every figure the chapter shows,
exits with status 1 on the first difference, and prints "01a_your_first_model: OK" at the end. Edit the chapter, not this file.

Run it from anywhere: python examples/tutorial/semantic/01a_your_first_model.py
"""
import os as _os
import sys as _sys

_HERE = _os.path.dirname(_os.path.abspath(__file__))
_REPO = _os.path.normpath(_os.path.join(_HERE, *[_os.pardir] * 3))
_sys.path[:0] = [_REPO, _os.path.join(_REPO, "examples", "tutorial")]


class _Tee:
    """Standard output that also keeps what was printed since the last check."""

    def __init__(self, stream):
        self.stream, self.kept = stream, []

    def write(self, text):
        self.kept.append(text)
        return self.stream.write(text)

    def flush(self):
        self.stream.flush()


_sys.stdout = _Tee(_sys.stdout)


def _expect(shown):
    """Exit with status 1 unless the code since the last check printed ``shown`` (the chapter's Output)."""
    printed = "".join(_sys.stdout.kept)
    _sys.stdout.kept.clear()
    def normal(text):
        return "\n".join(line.rstrip() for line in text.strip().splitlines())
    if normal(printed) != normal(shown):
        _sys.stderr.write(f"--- the chapter shows ---\n{normal(shown)}\n--- the code printed ---\n{normal(printed)}\n")
        _sys.exit(1)


def _sample():
    """The chapter shows what the code since the last check printed as a sample of one run: not compared."""
    _sys.stdout.kept.clear()


# -- 01a-your-first-model.md, line 41 ----------------------------------------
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

# -- 01a-your-first-model.md, line 92 ----------------------------------------
import pathlib
import sys
import tempfile

project = tempfile.TemporaryDirectory(prefix="my-library-")
pathlib.Path(project.name, "library_model.py").write_text(LIBRARY_MODEL, encoding="utf-8")
sys.path.insert(0, project.name)

# -- 01a-your-first-model.md, line 123 ----------------------------------------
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
_expect("""
A book lent to a member for a number of days
  member  relation to library.Member
  book    relation to library.Book
  days    field                        How long the member may keep the book
  state   field                        Whether the book is still with the member
Each Loan has exactly one member: a Member.
Each Loan has exactly one book: a Book.
Rule loan_length (structural): A loan lasts from 1 to 28 days.
Rule days.required (structural): Every library.Loan has a value for days.
""")

# -- 01a-your-first-model.md, line 166 ----------------------------------------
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

# -- 01a-your-first-model.md, line 199 ----------------------------------------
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
_expect("""
undeclared_value warning /where | library.Loan.state takes only 'out', 'returned'; 'lent' is not one of them, but the values are described, not enforced, so a stored value may still be 'lent': the query runs; check the spelling, or compare with one of them
""")

# -- 01a-your-first-model.md, line 231 ----------------------------------------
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
_expect("""
[{'book.title': 'Dune', 'days': 14}, {'book.title': 'Ulysses', 'days': 21}]
Ada has 1 book(s) out; Ben has 1
""")

# -- 01a-your-first-model.md, line 267 ----------------------------------------
tr = db.new_transaction()
s = semantic(tr)
plain = s.query(LENT)
print("plain query:", plain["rows"], "| its diagnostics:", [d["code"] for d in plain["diagnostics"]])
try:
    checked_query(s, {**OUT, "where": ["==", ["attr", "stat"], ["const", "out"]]})
except ProtoValidationError as error:
    print("refused:", error)
tr.abort()
_expect("""
plain query: [] | its diagnostics: ['undeclared_value']
refused: the query's 'where': the type 'library.Loan' declares no attribute or role 'stat'
""")

# -- 01a-your-first-model.md, line 304 ----------------------------------------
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
_expect("""
plain read of a typo: None
read():               1
read() of the typo:   library.Member declares no attribute 'on_laon'
""")

# -- 01a-your-first-model.md, line 340 ----------------------------------------
from proto_db import ProtoConstraintError

def long_loan(tr):
    s = semantic(tr)
    book = s.create("library.Book", barcode="B-004", title="Middlemarch")
    s.create("library.Loan", member=ben, book=book, days=60)

try:
    db.run(long_loan)
except ProtoConstraintError as error:
    print("refused:", error.constraint, "|", error)
_expect("""
refused: loan_length | A loan of 60 days is not between 1 and 28
""")

# -- 01a-your-first-model.md, line 383 ----------------------------------------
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
_expect("""
first run | members: [{'count': 1}] | versions written: 2
restart   | members: [{'count': 1}] | versions written: 2
""")

# -- 01a-your-first-model.md, line 437 ----------------------------------------
from proto_db.agent import operations

known = operations.check_answerable(db, ["patron", "loan", "fine"])
print("knows:", sorted(term for term, found in known["matches"].items() if found), "| unknown:", known["unmatched"])
print("rule:", [c["meaning"] for c in operations.describe(db, "library.Loan")["constraints"]])
print("out: ", [row["values"] for row in operations.query(db, OUT)["rows"]])
members = operations.query(db, {"from": ["extent", "library.Member"], "select": ["card", "name", "on_loan"],
                                "order_by": [[["attr", "card"], "asc"]]})
print("members:", [row["values"] for row in members["rows"]])
_expect("""
knows: ['loan', 'patron'] | unknown: ['fine']
rule: ['A loan lasts from 1 to 28 days', 'Every library.Loan has a value for days']
out:  [{'book.title': 'Dune', 'days': 14}, {'book.title': 'Ulysses', 'days': 21}]
members: [{'card': 1, 'on_loan': 1}, {'card': 2, 'on_loan': 1}]
""")

# -- 01a-your-first-model.md, line 469 ----------------------------------------
FORM_LIMIT_TEXT = "Loans last up to 30 days."            # typed into the form's help text, once

tr = db.new_transaction()
rule = next(c for c in semantic(tr).describe("library.Loan")["constraints"] if c["name"] == "loan_length")
tr.abort()
print("the form says: ", FORM_LIMIT_TEXT)
print("the model says:", rule["meaning"], "| the form agrees:", "28" in FORM_LIMIT_TEXT)
_expect("""
the form says:  Loans last up to 30 days.
the model says: A loan lasts from 1 to 28 days | the form agrees: False
""")

# -- 01a-your-first-model.md, line 530 ----------------------------------------
tr = db.new_transaction()
for attribute in semantic(tr).describe("library.Loan")["attributes"]:
    if "value_type" in attribute:
        print(f"{attribute['name']:6} {attribute['value_type']:4} enforced: {attribute['value_type_enforced']}")
tr.abort()
try:
    db.run(lambda tr: semantic(tr).create("library.Loan", member=ada, book=books[2], days="14"))
except ProtoConstraintError as error:
    print("refused:", error.constraint)
_expect("""
days   int  enforced: True
state  str  enforced: True
refused: library.Loan.days.value_type
""")

# -- 01a-your-first-model.md, line 563 ----------------------------------------
def give_back(tr):
    s = semantic(tr)
    [loan] = [loan for loan in s.get(ada).loans if loan.state == "out"]
    s.update(loan.entity, state="returned")

db.run(give_back)
tr = db.new_transaction()
s = semantic(tr)
print("Ada:", s.get(ada).on_loan, "| out:", checked_query(s, OUT)["rows"])
tr.abort()
_expect("""
Ada: 0 | out: [{'book.title': 'Ulysses', 'days': 21}]
""")

# -- 01a-your-first-model.md, line 598 ----------------------------------------
print(operations.check_answerable(db, ["fine"])["unmatched"])
space.close()
sys.path.remove(project.name)
project.cleanup()
_expect("""
['fine']
""")

print("01a_your_first_model: OK")
