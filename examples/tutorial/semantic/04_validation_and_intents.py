#!/usr/bin/env python3
"""4. Validation and intents

Generated from docs/tutorial/semantic-model/04-validation-and-intents.md by ``python tests/docs/test_markdown_tutorials.py --write-scripts``:
the code below is the chapter's code blocks, verbatim and in order. After the blocks of each output the chapter
shows, ``_expect`` compares what they printed with it, so the script checks every figure the chapter shows,
exits with status 1 on the first difference, and prints "04_validation_and_intents: OK" at the end. Edit the chapter, not this file.

Run it from anywhere: python examples/tutorial/semantic/04_validation_and_intents.py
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


# -- 04-validation-and-intents.md, line 23 ----------------------------------------
import re
from decimal import Decimal

from proto_db import MemoryStorage, ObjectSpace, ProtoConstraintError, ProtoValidationError
from proto_db.semantic import semantic

space = ObjectSpace(MemoryStorage())
db = space.new_database("erp")
db.run(lambda tr: tr.install_module("erp_model"))

def load(tr):
    s = semantic(tr)
    ann = s.create("erp.User", login="ann", name="Ann Lee")
    pat = s.create("erp.Person", name="Pat Doe", company="Globex")
    deal = s.create("erp.Opportunity", number=1, title="ERP licences", amount=Decimal("12000"), owner=ann, contact=pat)
    return ann, pat, deal

ann, pat, deal = db.run(load)

def refused(action):
    """Run ``action`` on a session of a new transaction; the refusal, with the random part of cell names hidden."""
    tr = db.new_transaction()
    try:
        action(semantic(tr))
        tr.commit()
        return "accepted"
    except (ProtoValidationError, ProtoConstraintError) as error:
        if tr.is_active:                                      # a refused operation; a refused commit ended it
            tr.abort()
        return f"{type(error).__name__}: " + re.sub(r"#[0-9a-f]{32}", "#...", str(error))

# -- 04-validation-and-intents.md, line 58 ----------------------------------------
cases = {
    "a required field missing": lambda s: s.create("erp.Opportunity", number=2, amount=Decimal(1), owner=ann, contact=pat),
    "a name the type does not declare": lambda s: s.update(deal, colour="red"),
    "a computed attribute written": lambda s: s.update(deal, expected=Decimal(5)),
    "a probability of 2": lambda s: s.update(deal, probability=Decimal(2)),
    "a required field cleared": lambda s: s.update(deal, title=None),
}
for label, action in cases.items():
    print(f"{label:34}", refused(action))
_expect("""
a required field missing           ProtoConstraintError: create('erp.Opportunity'): 'erp.Opportunity' has the required fields ['title'] with no value; required fields are given at creation
a name the type does not declare   ProtoValidationError: update('erp.Opportunity#...'): 'erp.Opportunity' has no attribute or role 'colour'
a computed attribute written       ProtoValidationError: update('erp.Opportunity#...'): 'expected' of 'erp.Opportunity' is computed; it is never written
a probability of 2                 ProtoConstraintError: The probability 2 is not between 0 and 1
a required field cleared           ProtoConstraintError: update('erp.Opportunity#...'): ['title'] of 'erp.Opportunity' are required; a write cannot leave them without a value
""")

# -- 04-validation-and-intents.md, line 104 ----------------------------------------
def linked_later(s):
    second = s.create("erp.Opportunity", number=2, title="CRM", amount=Decimal("3000"))
    s.link(second, "owner", ann)
    s.link(second, "contact", pat)

print("linked in the same transaction:", refused(linked_later))
print("an owner removed:              ", refused(lambda s: s.unlink(deal, "owner", ann)))
_expect("""
linked in the same transaction: accepted
an owner removed:               ProtoConstraintError: The opportunity erp.Opportunity#... has no owner (cardinality one)
""")

# -- 04-validation-and-intents.md, line 145 ----------------------------------------
try:
    db.run(lambda tr: cases["a required field missing"](semantic(tr)))
except ProtoConstraintError as error:
    print(error.constraint, error.describe()["missing"])
_expect("""
erp.Opportunity.title.required ['title']
""")

# -- 04-validation-and-intents.md, line 175 ----------------------------------------
def advance(tr):
    s = semantic(tr)
    s.get(deal).move_to("proposal")                           # a call on a version
    return s.invoke(deal, "move_to", stage="won").stage       # the same, by name

print("now:", db.run(advance))
print("once won:", refused(lambda s: s.invoke(deal, "move_to", stage="lead")))
print("no such intent:", refused(lambda s: s.invoke(deal, "close")))
_expect("""
now: won
once won: ProtoConstraintError: The intent 'move_to' does not apply to 'erp.Opportunity#...': erp.Opportunity.move_to.requires is false on its current version (Move the opportunity to another stage; a won or lost opportunity is closed)
no such intent: ProtoValidationError: The intent 'close' of 'erp.Opportunity#...': 'erp.Opportunity' has no intent named 'close'
""")

# -- 04-validation-and-intents.md, line 202 ----------------------------------------
print("a direct update:", refused(lambda s: s.update(deal, stage="lead")))
_expect("""
a direct update: accepted
""")

# -- 04-validation-and-intents.md, line 221 ----------------------------------------
def load_more(tr):
    s = semantic(tr)
    return [s.create("erp.Opportunity", number=n, title=f"deal {n}", amount=Decimal(amount), stage=stage,
                     owner=ann, contact=pat)
            for n, amount, stage in ((3, "4000", "proposal"), (4, "2500", "lost"))]

db.run(load_more)
tr = db.new_transaction()
s = semantic(tr)
move_to = next(i for i in s.describe("erp.Opportunity")["intents"] if i["name"] == "move_to")
print(move_to["meaning"])
print("requires:", move_to["requires"]["ast"])
movable = s.query({"from": ["via", ["cell", ann.name], "opportunities"], "where": move_to["requires"]["ast"],
                   "select": ["number", "stage"]})
print("movable:", sorted((row["number"], row["stage"]) for row in movable["rows"]))
tr.abort()
_expect("""
Move the opportunity to another stage; a won or lost opportunity is closed
requires: ['and', ['!=', ['attr', 'stage'], ['const', 'won']], ['!=', ['attr', 'stage'], ['const', 'lost']]]
movable: [(1, 'lead'), (2, 'lead'), (3, 'proposal')]
""")

# -- 04-validation-and-intents.md, line 257 ----------------------------------------
def form_save(s, deal, probability):                 # the form's copy of the rule
    if not 0 <= probability <= 1:
        return "the form refuses it"
    s.update(deal, probability=probability)
    return "saved"

def script(s, deal, probability):                    # a correction script: no form on its path
    s.update(deal, probability=probability)
    return "saved"

def attempt(writer):
    tr = db.new_transaction()
    try:
        said = writer(semantic(tr), deal, Decimal("1.5"))
        tr.commit()
        return said
    except ProtoConstraintError as error:
        if tr.is_active:
            tr.abort()
        return f"the model refuses it: {error}"

for writer in (form_save, script):
    print(f"{writer.__name__:10}", attempt(writer))
_expect("""
form_save  the form refuses it
script     the model refuses it: The probability 1.5 is not between 0 and 1
""")

# -- 04-validation-and-intents.md, line 302 ----------------------------------------
zero = db.run(lambda tr: semantic(tr).create("erp.Opportunity", number=5, title="free pilot",
                                              amount=Decimal("0"), owner=ann, contact=pat))
try:
    db.run(lambda tr: tr.install_module("erp_positive"))
except ProtoValidationError as error:
    print(re.sub(r"#[0-9a-f]{32}", "#...", str(error)).split(": nothing stricter")[0])
print("installed:", "erp_positive" in db.new_transaction().installed_modules())
_expect("""
The install adds to the stored type 'erp.Opportunity' the structural invariant 'positive_amount' (An opportunity has a positive amount), which 1 stored entity does not satisfy (first: erp.Opportunity#...)
installed: False
""")

# -- 04-validation-and-intents.md, line 334 ----------------------------------------
db.run(lambda tr: tr.install_module("erp_positive_warned"))
report = db.run(lambda tr: semantic(tr).audit("erp.Opportunity.positive_amount"))
print("audit:", report["checked"], "checked,", len(report["violators"]), "violate")

def promote(s):
    s.promote("erp.Opportunity.positive_amount", reason="Every deal has a positive amount")

try:
    db.run(lambda tr: promote(semantic(tr)), attribution={"agent": "carla"})
except ProtoValidationError as error:
    print("promote before the fix:", str(error).split(";")[0])
db.run(lambda tr: semantic(tr).update(zero, amount=Decimal("1500")), attribution={"agent": "ann"})
db.run(lambda tr: promote(semantic(tr)), attribution={"agent": "carla"})

tr = db.new_transaction()
print([line for line in semantic(tr).verbalization("erp.Opportunity") if "positive_amount" in line])
tr.abort()
print("a new zero:", refused(lambda s: s.update(zero, amount=Decimal("0"))))
_expect("""
audit: 5 checked, 1 violate
promote before the fix: The rule 'erp.Opportunity.positive_amount' cannot be promoted: at version 9, 1 violator(s) and 0 exception(s) in force
['Rule positive_amount (structural): An opportunity has a positive amount.']
a new zero: ProtoConstraintError: The amount 0 is not positive
""")

# -- 04-validation-and-intents.md, line 399 ----------------------------------------
print("a word:", refused(lambda s: s.update(zero, probability="high")))
print("a decimal:", refused(lambda s: s.update(zero, probability=Decimal("0.5"))))
_expect("""
a word: ProtoConstraintError: update('erp.Opportunity#...'): a value of the kind 'str' is not a value of the kind 'decimal' that erp.Opportunity.probability declares; its value type is enforced (the structural rule erp.Opportunity.probability.value_type)
a decimal: accepted
""")

# -- 04-validation-and-intents.md, line 420 ----------------------------------------
def raw_write(tr):                       # beneath the semantic session: the stored record
    record = tr.get_mutable(deal.name)
    tr.set_mutable(deal.name, record.with_(probability=Decimal("2")))

OUT_OF_RANGE = ["not", ["and", [">=", ["attr", "probability"], ["const", 0]],
                        ["<=", ["attr", "probability"], ["const", 1]]]]

tr = db.new_transaction()
before = semantic(tr).get(deal).probability
tr.abort()
db.run(raw_write)
tr = db.new_transaction()
s = semantic(tr)
print("stored:", s.get(deal).probability)
print("found:", [row["number"] for row in s.query({"from": ["extent", "erp.Opportunity"], "where": OUT_OF_RANGE,
                                                    "select": ["number"]})["rows"]])
tr.abort()
print("audit:", refused(lambda s: s.audit("erp.Opportunity.probability_range")))
print("repair:", refused(lambda s: s.update(deal, probability=before)))
_expect("""
stored: 2
found: [1]
audit: ProtoValidationError: 'erp.Opportunity.probability_range' is a structural rule: the commit refuses what violates it, so there is nothing to audit
repair: accepted
""")

# -- 04-validation-and-intents.md, line 462 ----------------------------------------
def detour(s):
    s.update(deal, probability=Decimal("1.5"))
    s.update(deal, probability=Decimal("0.5"))

print(refused(detour))
_expect("""
ProtoConstraintError: The probability 1.5 is not between 0 and 1
""")

# -- 04-validation-and-intents.md, line 489 ----------------------------------------
tr = db.new_transaction()
s = semantic(tr)
fourth = {"from": ["via", ["cell", ann.name], "opportunities"],
          "where": ["and", ["==", ["attr", "number"], ["const", 4]], move_to["requires"]["ast"]], "select": ["number"]}
print("move_to applies to deal 4:", bool(s.query(fourth)["rows"]))
tr.abort()
_expect("""
move_to applies to deal 4: False
""")

# -- 04-validation-and-intents.md, line 518 ----------------------------------------
attempts = []
def overconfident(tr):
    attempts.append(1)
    semantic(tr).update(deal, probability=Decimal("2"))

try:
    db.run(overconfident)
except ProtoConstraintError as error:
    print("refused after", len(attempts), "attempt:", error)
space.close()
_expect("""
refused after 1 attempt: The probability 2 is not between 0 and 1
""")

print("04_validation_and_intents: OK")
