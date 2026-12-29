#!/usr/bin/env python3
"""8. Extensible models and the runtime registry

Generated from docs/tutorial/08-extensible-models.md by ``python tests/docs/test_markdown_tutorials.py --write-scripts``:
the code below is the chapter's code blocks, verbatim and in order. After the blocks of each output the chapter
shows, ``_expect`` compares what they printed with it, so the script checks every figure the chapter shows,
exits with status 1 on the first difference, and prints "08_extensible_models: OK" at the end. Edit the chapter, not this file.

Run it from anywhere: python examples/tutorial/08_extensible_models.py
"""
import os as _os
import sys as _sys

_HERE = _os.path.dirname(_os.path.abspath(__file__))
_REPO = _os.path.normpath(_os.path.join(_HERE, *[_os.pardir] * 2))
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


# -- 08-extensible-models.md, line 71 ----------------------------------------
from proto_db import MemoryStorage, ObjectSpace

storage = MemoryStorage()
space = ObjectSpace(storage)
db = space.new_database("erp")

with db.new_transaction() as tr:
    globex = tr.new_object(company="Globex", city="Rosario", currency="ARS")
    pat = tr.new_object(parents=(globex,), name="Pat Doe", city="Funes")
    print(pat.name, pat.city, pat.company, pat.currency)         # own, own (shadows), inherited, inherited
    print(pat.has_defined_attr("city"), pat.has_defined_attr("company"), "company" in pat)
_expect("""
Pat Doe Funes Globex ARS
True False True
""")

# -- 08-extensible-models.md, line 102 ----------------------------------------
from proto_db.resolution import linearize

with db.new_transaction() as tr:
    defaults = tr.new_object(who="defaults", currency="ARS", city="Buenos Aires", country="AR")
    globex = tr.new_object(parents=(defaults,), who="Globex", company="Globex", city="Rosario")
    south = tr.new_object(parents=(defaults,), who="South", region="South", currency="USD")
    pat = tr.new_object(parents=(globex, south), who="Pat")
    print([node.who for node in linearize(pat)])
    print(pat.city, pat.currency, pat.country)
_expect("""
['Pat', 'Globex', 'South', 'defaults']
Rosario USD AR
""")

# -- 08-extensible-models.md, line 155 ----------------------------------------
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
_expect("""
('base', 'erp_model') | has a label: False
('base', 'erp_model', 'erp_labels') | same stored record: True
#1 ERP licences (lead) | ARS
""")

# -- 08-extensible-models.md, line 212 ----------------------------------------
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
_expect("""
other process: #1 ERP licences (lead)
this process:  #1 ERP licences (lead), expected 6000.0 USD
['erp_crm', 'erp_labels', 'erp_model']
""")

# -- 08-extensible-models.md, line 247 ----------------------------------------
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
_expect("""
own data needs no registry: ERP licences
ProtoValidationError: Database 'erp': registry built for modules ['base', 'erp_model', 'erp_labels'] but the database lists ['base', 'erp_model', 'erp_labels', 'erp_crm']
after the reload: #1 ERP licences (lead), expected 6000.0 USD
""")

# -- 08-extensible-models.md, line 285 ----------------------------------------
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
_expect("""
ProtoValidationError: Inconsistent parent hierarchy
""")

# -- 08-extensible-models.md, line 315 ----------------------------------------
old = db.snapshot_at(before_crm)
record = old.get_mutable(deal.name)                   # the opportunity as stored in that version
print("old data, today's modules:  ", record.label())
with old:
    print("old data, the modules of then:", old.get_mutable(deal.name).label())
print("a semantic session over the snapshot:", semantic(old).get(deal).label())
_expect("""
old data, today's modules:   #1 ERP licences (lead), expected 6000.0 USD
old data, the modules of then: #1 ERP licences (lead)
a semantic session over the snapshot: #1 ERP licences (lead)
""")

# -- 08-extensible-models.md, line 355 ----------------------------------------
with db.new_transaction() as tr:
    registry = tr.registry
    print("installed:", tr.installed_modules())
    print("load order:", registry.key)
    print("erp_crm depends on:", registry.depends_of("erp_crm"), "| declared in:", registry.source_of("erp_crm"))
    for extension in registry.chain("erp.Opportunity")[:2]:
        print(" ", extension.module, {name: kind for name, (kind, value) in extension.definitions.items()})
_expect("""
installed: ('base', 'erp_model', 'erp_labels', 'erp_crm')
load order: ('base', 'erp_model', 'erp_labels', 'erp_crm')
erp_crm depends on: ('erp_labels',) | declared in: erp_crm
  erp_crm {'currency': 'data', 'label': 'method'}
  erp_labels {'currency': 'data', 'label': 'method'}
""")

# -- 08-extensible-models.md, line 382 ----------------------------------------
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
_expect("""
finance-first | installed: ('erp_finance', 'erp_export') | load order: ('erp_export', 'erp_finance') | currency: EUR
export-first | installed: ('erp_export', 'erp_finance') | load order: ('erp_export', 'erp_finance') | currency: EUR
""")

# -- 08-extensible-models.md, line 439 ----------------------------------------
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
_expect("""
load order: ('erp_export', 'erp_finance', 'erp_audit') | currency: CHF
""")

# -- 08-extensible-models.md, line 473 ----------------------------------------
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
_expect("""
card: #7 Fleet renewal | copied subject: #7 Fleet renewal | heading: #7 Fleet renewal
""")

# -- 08-extensible-models.md, line 513 ----------------------------------------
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
_expect("""
card: #7 Fleet renewal (won) | copied subject: #7 Fleet renewal | heading: #7 Fleet renewal (won)
""")

# -- 08-extensible-models.md, line 549 ----------------------------------------
def answering_module(registry, registry_name, attribute):
    """The module whose extension answers ``attribute`` of ``registry_name``, or ``None``."""
    return next((extension.module for extension in registry.chain(registry_name)
                 if attribute in extension.definitions), None)

with db.new_transaction() as tr:
    for attribute in ("currency", "label", "title"):
        print(attribute, "->", answering_module(tr.registry, "erp.Opportunity", attribute))
_expect("""
currency -> erp_crm
label -> erp_crm
title -> erp_model
""")

# -- 08-extensible-models.md, line 577 ----------------------------------------
crm_db = teams.new_database("crm-only")
crm_db.run(lambda tr: tr.install_module("erp_crm"))
tr = crm_db.new_transaction()
print(tr.installed_modules())
tr.abort()
_expect("""
('base', 'erp_model', 'erp_labels', 'erp_crm')
""")

# -- 08-extensible-models.md, line 600 ----------------------------------------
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
_expect("""
CLP | #2 Mine (lead), expected 10 CLP
plain.currency: USD | query currency == 'USD': []
""")

print("08_extensible_models: OK")
