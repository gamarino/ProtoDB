#!/usr/bin/env python3
"""9. Statements and attribution

Generated from docs/tutorial/semantic-model/09-statements-and-attribution.md by ``python tests/docs/test_markdown_tutorials.py --write-scripts``:
the code below is the chapter's code blocks, verbatim and in order. After the blocks of each output the chapter
shows, ``_expect`` compares what they printed with it, so the script checks every figure the chapter shows,
exits with status 1 on the first difference, and prints "09_statements_and_attribution: OK" at the end. Edit the chapter, not this file.

Run it from anywhere: python examples/tutorial/semantic/09_statements_and_attribution.py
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


# -- 09-statements-and-attribution.md, line 22 ----------------------------------------
from decimal import Decimal

from proto_db import MemoryStorage, ObjectSpace, ProtoValidationError
from proto_db.semantic import semantic

space = ObjectSpace(MemoryStorage())
db = space.new_database("erp")
db.run(lambda tr: tr.install_module("erp_model"))

def load(tr):
    s = semantic(tr)
    ann = s.create("erp.User", login="ann", name="Ann Lee")
    pat = s.create("erp.Person", name="Pat Doe", company="Globex")
    return s.create("erp.Opportunity", number=1, title="ERP licences", amount=Decimal("12000"),
                    owner=ann, contact=pat)

licences = db.run(load, attribution={"agent": "loader", "activity": "crm-import", "source": "crm:lead/4411"})

# -- 09-statements-and-attribution.md, line 63 ----------------------------------------
db.run(lambda tr: semantic(tr).update(licences, stage="proposal"),
       attribution={"agent": "ann", "activity": "intent:move_to"})
db.run(lambda tr: semantic(tr).update(licences, amount=Decimal("12500")))        # no attribution given

for entry in db.history()[:3]:
    print(entry.version, entry.attribution)
_expect("""
4 None
3 {'agent': 'ann', 'activity': 'intent:move_to'}
2 {'agent': 'loader', 'activity': 'crm-import', 'source': 'crm:lead/4411'}
""")

# -- 09-statements-and-attribution.md, line 146 ----------------------------------------
MEANING = "A possible sale: from the first qualified contact until it is won or lost"

def propose(tr):
    return semantic(tr).propose("definition", "erp.Opportunity", {"en": MEANING},
                                evidence=("crm:glossary/opportunity",))

proposal = db.run(propose, attribution={"agent": "ann"})
tr = db.new_transaction()
print(semantic(tr).describe("erp.Opportunity")["meaning"])
tr.abort()
db.run(lambda tr: semantic(tr).accept(proposal, reason="agreed with sales"), attribution={"agent": "carla"})
tr = db.new_transaction()
s = semantic(tr)
print(s.describe("erp.Opportunity")["meaning"])
print([(item["status"], item["supersedes"] == proposal) for item in s.statements(subject="erp.Opportunity")])
tr.abort()
_expect("""
A possible sale to a customer, owned by a user, moving through stages
A possible sale: from the first qualified contact until it is won or lost
[('proposed', False), ('accepted', True)]
""")

# -- 09-statements-and-attribution.md, line 188 ----------------------------------------
second = db.run(lambda tr: semantic(tr).propose("definition", "erp.Opportunity", {"en": "Any deal, signed or not"}),
                attribution={"agent": "ann"})
db.run(lambda tr: semantic(tr).withdraw(second, reason="too vague; the accepted meaning stands"),
       attribution={"agent": "ann"})
tr = db.new_transaction()
for item in semantic(tr).statements(subject="erp.Opportunity"):
    print(f"{item['status']:10} supersedes the second proposal: {item['supersedes'] == second}")
print(semantic(tr).describe("erp.Opportunity")["meaning"])
tr.abort()
_expect("""
proposed   supersedes the second proposal: False
accepted   supersedes the second proposal: False
proposed   supersedes the second proposal: False
superseded supersedes the second proposal: True
A possible sale: from the first qualified contact until it is won or lost
""")

# -- 09-statements-and-attribution.md, line 236 ----------------------------------------
from proto_db.semantic.statements import in_force

def define_then_replace(tr):
    s = semantic(tr)
    draft = s.propose("definition", "erp.Person", {"en": "A contact"})
    accepted_draft = s.accept(draft)
    return s.replace(accepted_draft, {"en": "A contact at a customer company"}, reason="name the company")

replacement = db.run(define_then_replace, attribution={"agent": "carla"})
tr = db.new_transaction()
s = semantic(tr)
print(s.describe("erp.Person")["meaning"])
print([(item["status"], item["sequence"]) for item in in_force(s.statements(subject="erp.Person"))])
tr.abort()
_expect("""
A contact at a customer company
[('accepted', 2)]
""")

# -- 09-statements-and-attribution.md, line 272 ----------------------------------------
db.run(lambda tr: semantic(tr).retract(replacement, reason="'customer company' excludes suppliers' contacts"),
       attribution={"agent": "carla"})
tr = db.new_transaction()
s = semantic(tr)
print(s.describe("erp.Person")["meaning"])
print([item["status"] for item in s.statements(subject="erp.Person")])
tr.abort()
_expect("""
A contact
['proposed', 'accepted', 'accepted', 'retracted']
""")

# -- 09-statements-and-attribution.md, line 304 ----------------------------------------
def accepted(kind, subject, value, **qualifiers):
    proposal = db.run(lambda tr: semantic(tr).propose(kind, subject, value, qualifiers=qualifiers or None),
                      attribution={"agent": "ann"})
    return db.run(lambda tr: semantic(tr).accept(proposal), attribution={"agent": "carla"})

retail = {"en": "The invoiced amount of the sale, taxes excluded"}
projects = {"en": "The contract value of the sale, over its whole term"}
accepted("definition", "erp.Opportunity.amount", retail, business_unit="retail")
accepted("definition", "erp.Opportunity.amount", projects, business_unit="projects")

tr = db.new_transaction()
s = semantic(tr)
def amount_meaning(**qualifiers):
    described = s.describe("erp.Opportunity", qualifiers=qualifiers or None)
    return next(a["meaning"] for a in described["attributes"] if a["name"] == "amount"), described.get("conflicts")

print(amount_meaning())
print(amount_meaning(business_unit="retail"))
print(amount_meaning(business_unit="projects"))
tr.abort()
_expect("""
('The amount of the sale if it is won', None)
('The invoiced amount of the sale, taxes excluded', None)
('The contract value of the sale, over its whole term', None)
""")

# -- 09-statements-and-attribution.md, line 348 ----------------------------------------
tr = db.new_transaction()
try:
    semantic(tr).propose("defined_concept", "erp.Opportunity.retail_revenue", ["attr", "amount"],
                         qualifiers={"business_unit": "retail"})
except ProtoValidationError as error:
    print(error)
tr.abort()
_expect("""
Invalid statement: a defined concept takes no qualifiers: queries read the model without qualifiers, so no query would ever compute a definition scoped by them, while describe would show it as if it were in force. State the concept without qualifiers; when the computation differs by case, state one concept per case, each under its own name (for example amount_ar and amount_us); to scope what a concept means rather than how it is computed, write a definition or a scope note about it, which take qualifiers. A qualified defined concept already stored is retracted, then stated again without qualifiers.
""")

# -- 09-statements-and-attribution.md, line 377 ----------------------------------------
accepted("definition", "erp.Opportunity.amount", {"en": "The amount booked in Argentina"}, country="AR")
tr = db.new_transaction()
described = semantic(tr).describe("erp.Opportunity", qualifiers={"business_unit": "retail", "country": "AR"})
print([(conflict["kind"], len(conflict["statements"])) for conflict in described["conflicts"]])
print(next(a["meaning"] for a in described["attributes"] if a["name"] == "amount"))
tr.abort()
_expect("""
[('definition', 2)]
The amount of the sale if it is won
""")

# -- 09-statements-and-attribution.md, line 420 ----------------------------------------
from proto_db.agent import operations

operations.propose(db, {"kind": "alt_label", "subject": "erp.Opportunity", "value": {"en": "prospect"},
                        "reason": "the sales team says 'prospect'; found in 14 titles"},
                   attribution={"agent": "claude", "on_behalf_of": "ann", "activity": "propose"})
tr = db.new_transaction(attribution={"agent": "claude", "on_behalf_of": "ann"})
s = semantic(tr)
[proposed] = s.statements(kind="alt_label", status="proposed")
print(proposed["status"], proposed["subject"])
try:
    s.accept(proposed["id"])
except ProtoValidationError as error:
    print("refused:", str(error).split(": ", 1)[-1])
tr.abort()
_expect("""
proposed erp.Opportunity
refused: the acceptance policy refuses this statement
""")

# -- 09-statements-and-attribution.md, line 451 ----------------------------------------
MONDAY = {"question": "What is the amount of the ERP licences deal?",
          "tree": {"from": ["extent", "erp.Opportunity"], "where": ["==", ["attr", "number"], ["const", 1]],
                   "aggregate": ["sum", ["attr", "amount"]]}}
monday = db.run(lambda tr: semantic(tr).accept(semantic(tr).propose("verified_query", "erp.Opportunity", MONDAY)),
                attribution={"agent": "carla"})
[offered] = operations.verified_queries(db, "erp.Opportunity")
print(offered["question"])
print(operations.query(db, {"verified": offered["id"]})["rows"])
_expect("""
What is the amount of the ERP licences deal?
[{'sum': '12500'}]
""")

# -- 09-statements-and-attribution.md, line 474 ----------------------------------------
import re

BY_NUMBER = {"question": "What is the amount of a deal, by its number?", "parameters": {"number": "int"},
             "tree": {"from": ["extent", "erp.Opportunity"], "where": ["==", ["attr", "number"], ["param", "number"]],
                      "aggregate": ["sum", ["attr", "amount"]]}}
by_number = db.run(lambda tr: semantic(tr).accept(semantic(tr).propose("verified_query", "erp.Opportunity",
                                                                        BY_NUMBER)),
                   attribution={"agent": "carla"})
print(operations.query(db, {"verified": by_number, "parameters": {"number": 1}})["rows"])
for parameters in ({}, {"number": "one"}):
    try:
        operations.query(db, {"verified": by_number, "parameters": parameters})
    except ProtoValidationError as error:
        print("refused:", re.sub(r"stmt#\w+", "<id>", str(error)))
_expect("""
[{'sum': '12500'}]
refused: The verified query <id> needs the parameters ['number']; it declares {'number': 'int'}
refused: The parameter 'number' takes a value of the kind 'int'; the value given is not one
""")

# -- 09-statements-and-attribution.md, line 525 ----------------------------------------
tr = db.new_transaction()
s = semantic(tr)
described = s.describe("erp.Opportunity", qualifiers={"business_unit": "retail"})
print("meaning:", next(a["meaning"] for a in described["attributes"] if a["name"] == "amount"))
[retail_rule] = [st for st in in_force(s.statements(subject="erp.Opportunity.amount", kind="definition"))
                 if st["qualifiers"] == {"business_unit": "retail"}]
proposal = next(st for st in s.statements(subject="erp.Opportunity.amount")
                if st["id"] == retail_rule["supersedes"])
print("proposed by", proposal["attribution"]["agent"], "at version", proposal["transaction"])
print("accepted by", retail_rule["attribution"]["agent"], "at version", retail_rule["transaction"])
tr.abort()
_expect("""
meaning: The invoiced amount of the sale, taxes excluded
proposed by ann at version 11
accepted by carla at version 12
""")

# -- 09-statements-and-attribution.md, line 557 ----------------------------------------
WIKI = {"erp.Opportunity.amount": "The amount of the sale if it is won"}       # copied once, never updated

tr = db.new_transaction()
s = semantic(tr)
for unit in ("retail", "projects"):
    described = s.describe("erp.Opportunity", qualifiers={"business_unit": unit})
    model = next(a["meaning"] for a in described["attributes"] if a["name"] == "amount")
    print(f"{unit:9} the wiki agrees: {WIKI['erp.Opportunity.amount'] == model} | the model: {model}")
tr.abort()
_expect("""
retail    the wiki agrees: False | the model: The invoiced amount of the sale, taxes excluded
projects  the wiki agrees: False | the model: The contract value of the sale, over its whole term
""")

# -- 09-statements-and-attribution.md, line 590 ----------------------------------------
def synonyms():
    tr = db.new_transaction()
    found = semantic(tr).describe("erp.Opportunity")["synonyms"]
    tr.abort()
    return found

print("before:", synonyms())
db.run(lambda tr: semantic(tr).accept(proposed["id"], reason="the sales team's word"), attribution={"agent": "carla"})
print("after: ", synonyms())
_expect("""
before: ['deal']
after:  ['deal', 'prospect']
""")

# -- 09-statements-and-attribution.md, line 625 ----------------------------------------
accepted("definition", "erp.Opportunity.amount", {"en": "The invoiced amount of a retail sale in Argentina"},
         business_unit="retail", country="AR")
tr = db.new_transaction()
described = semantic(tr).describe("erp.Opportunity", qualifiers={"business_unit": "retail", "country": "AR"})
print(described.get("conflicts"), "|", next(a["meaning"] for a in described["attributes"] if a["name"] == "amount"))
tr.abort()
_expect("""
None | The invoiced amount of a retail sale in Argentina
""")

# -- 09-statements-and-attribution.md, line 651 ----------------------------------------
print(next(entry.attribution for entry in db.history() if entry.version == 4))
space.close()
_expect("""
None
""")

print("09_statements_and_attribution: OK")
