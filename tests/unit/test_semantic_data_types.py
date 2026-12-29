"""New entity types as data: the ``data_type`` statement and record classes built from the catalog (D110, amends D76).

Catches: a type declared by an accepted statement whose records cannot be created, read, updated, queried (by extent
and through a role), noted or reclassified through the semantic session like a code type's; a data type that cannot
take a code type, or another data type, as its supertype; a new type's own required field or enforced rule refused
as if it made stored data stricter (a new type has no stored records); a role from a new type to a code type whose
inverse is not added to the code type, or is added mandatory; an agent that cannot propose a type, or can accept
one; a name that is taken, perennial, or not a type name accepted as a new type; a relationship, an unknown or a
retired type accepted as a supertype; behaviour (an intent) declared as data; a database holding records of a data
type that a fresh process, with no code for the type, cannot read; code installed later that declares the same
type with another shape, accepted instead of refused (the stored catalog wins); a data type that a ``retire``
migration cannot retire.
"""
from __future__ import annotations

from datetime import date
from decimal import Decimal
from pathlib import Path

import pytest

from proto_db.agent import operations
from proto_db.errors import ProtoConstraintError, ProtoValidationError
from proto_db.semantic import semantic
from proto_db.storage.file import FileStorage
from proto_db.storage.memory import MemoryStorage
from proto_db.transactions import ObjectSpace
from tests.support.semantic_statements import ann
from tests.unit.semantic_modules import MAPPING
from tests.unit.test_agent_operations import _load
from tests.unit.test_semantic_compose import element
from tests.unit.test_semantic_data_modules import run_python

pytestmark = [pytest.mark.timeout(120)]

CUSTOMER = "acme.sales.Customer"
VISIT, EMERGENCY, KEY_CUSTOMER = "acme.service.Visit", "acme.service.EmergencyVisit", "acme.sales.KeyCustomer"
#: The elements of the data type ``acme.service.Visit``: a required date, a duration that an enforced rule keeps
#: positive, free notes, and an optional role to a customer whose inverse ``visits`` the customer gains.
VISIT_ELEMENTS = [
    {"name": "day", "kind": "field", "value_type": "date", "required": True, "meaning": "The day of the visit"},
    {"name": "minutes", "kind": "field", "value_type": "int"},
    {"name": "summary", "kind": "field", "value_type": "str"},
    {"name": "customer", "target": CUSTOMER, "cardinality": "0..1", "inverse": "visits",
     "inverse_cardinality": "many"},
    {"name": "long", "kind": "computed", "value_type": "bool", "expression": "minutes > 60"},
    {"name": "positive_minutes", "scope": "entity",
     "expression": {"ast": [">", ["attr", "minutes"], ["const", 0]]}},
]


@pytest.fixture
def space():
    space = ObjectSpace(MemoryStorage(), modules_mapping=MAPPING)
    try:
        yield space
    finally:
        space.close()


@pytest.fixture
def db(space):
    database = space.new_database("db")
    database.run(lambda tr: tr.install_module("acme_sales"))
    return database


@pytest.fixture
def cells(db):
    return _load(db)


def declared(db, type_name: str, *, supertypes=(), elements=(), entity=None, attribution=ann) -> str:
    """Propose the data type ``type_name`` in one commit and accept it in a second, both attributed with
    ``attribution``; return the id of the accepting statement."""
    proposal = db.run(lambda tr: semantic(tr).declare_type(type_name, supertypes=supertypes, elements=elements,
                                                           entity=entity), attribution=attribution)
    return db.run(lambda tr: semantic(tr).accept(proposal), attribution=attribution)


def visit_type(db) -> str:
    return declared(db, VISIT, elements=VISIT_ELEMENTS, entity={"meaning": "A visit to a customer"})


def described(db, type_name: str) -> dict:
    tr = db.new_transaction()
    try:
        return semantic(tr).describe(type_name)
    finally:
        tr.abort()


def read(db, body):
    tr = db.new_transaction()
    try:
        return body(semantic(tr))
    finally:
        tr.abort()


# -- declare, accept, use ----------------------------------------------------------------------------------------

def test_a_declared_type_composes_like_a_code_type(db):
    sid = visit_type(db)
    visit = described(db, VISIT)
    assert visit["meaning"] == "A visit to a customer"
    assert visit["provenance"] == ["data:data", sid]
    assert element(visit, "day")["provenance"] == ["data:data", sid]
    assert element(described(db, CUSTOMER), "visits")["target"] == VISIT
    assert VISIT in [e["type_name"] for e in read(db, lambda s: s.list_entities())]
    assert VISIT not in read(db, lambda s: s.catalog())["code_entities"]


def test_records_of_a_data_type_are_created_read_updated_and_queried(db, cells):
    visit_type(db)
    first = db.run(lambda tr: semantic(tr).create(VISIT, day=date(2026, 12, 1), minutes=90, customer=cells["bob"]))
    db.run(lambda tr: semantic(tr).create(VISIT, day=date(2026, 12, 2), minutes=30, customer=cells["bob"]))
    db.run(lambda tr: semantic(tr).update(first, summary="Pump replaced"))
    def fields(s):
        v = s.get(first)
        return v.day, v.minutes, v.summary, v.long
    assert read(db, fields) == (date(2026, 12, 1), 90, "Pump replaced", True)
    assert read(db, lambda s: s.get(first).customer.name) == "Bob"
    extent = read(db, lambda s: s.query({"from": ["extent", VISIT], "where": ["attr", "long"],
                                         "select": ["minutes"]}))["rows"]
    assert extent == [{"minutes": 90}]
    via = read(db, lambda s: s.query({"from": ["via", ["cell", cells["bob"].name], "visits"],
                                      "order_by": [[["attr", "minutes"], "asc"]], "select": ["minutes"]}))["rows"]
    assert via == [{"minutes": 30}, {"minutes": 90}]


def test_notes_attach_to_a_record_of_a_data_type(db, cells):
    visit_type(db)
    first = db.run(lambda tr: semantic(tr).create(VISIT, day=date(2026, 12, 1), minutes=10))
    db.run(lambda tr: semantic(tr).note(first, "weather", "rain"))
    assert read(db, lambda s: s.notes(first)) == {"weather": "rain"}


def test_a_record_is_reclassified_between_a_data_type_and_its_data_subtype(db):
    visit_type(db)
    declared(db, EMERGENCY, supertypes=[VISIT], elements=[{"name": "severity", "kind": "field", "value_type": "int"}])
    assert element(described(db, EMERGENCY), "day")["inherited_from"] == VISIT
    first = db.run(lambda tr: semantic(tr).create(VISIT, day=date(2026, 12, 1), minutes=10))
    db.run(lambda tr: semantic(tr).reclassify(first, EMERGENCY))
    db.run(lambda tr: semantic(tr).update(first, severity=3))
    assert read(db, lambda s: (type(s.get(first).record).__type_name__, s.get(first).severity)) == (EMERGENCY, 3)
    rows = read(db, lambda s: s.query({"from": ["extent", VISIT], "select": ["minutes"]}))["rows"]
    assert rows == [{"minutes": 10}]
    second = db.run(lambda tr: semantic(tr).create(VISIT, day=date(2026, 12, 2), minutes=20))
    db.run(lambda tr: semantic(tr).reclassify(second, EMERGENCY))
    db.run(lambda tr: semantic(tr).reclassify(second, VISIT))
    assert read(db, lambda s: type(s.get(second).record).__type_name__) == VISIT


def test_a_data_type_may_specialize_a_code_type(db, cells):
    declared(db, KEY_CUSTOMER, supertypes=[CUSTOMER], elements=[{"name": "manager", "kind": "field",
                                                                 "value_type": "str"}])
    zoe = db.run(lambda tr: semantic(tr).create(KEY_CUSTOMER, name="Zoe", credit_limit=Decimal("5"),
                                                company=cells["company"], manager="Ivy"))
    assert read(db, lambda s: (s.get(zoe).name, s.get(zoe).manager)) == ("Zoe", "Ivy")
    names = read(db, lambda s: s.query({"from": ["extent", CUSTOMER], "order_by": [[["attr", "name"], "asc"]],
                                        "select": ["name"]}))["rows"]
    assert [row["name"] for row in names] == ["Ann", "Bob", "Zoe"]
    assert element(described(db, KEY_CUSTOMER), "credit_limit")["inherited_from"] == CUSTOMER


def test_a_data_subtype_of_a_code_type_inherits_its_defaults_and_intents_and_requires_its_own_role(db, cells):
    declared(db, "acme.sales.WebOrder", supertypes=["acme.sales.Order"], elements=[
        {"name": "buyer", "target": CUSTOMER, "cardinality": "one", "inverse": "web_orders",
         "inverse_cardinality": "many"}])
    def order(tr, **roles):
        return semantic(tr).create("acme.sales.WebOrder", number=9, date=date(2026, 1, 1), company=cells["company"],
                                   customer=cells["bob"], **roles)
    with pytest.raises(ProtoConstraintError, match="buyer"):
        db.run(order)
    web = db.run(lambda tr: order(tr, buyer=cells["ann"]))
    assert read(db, lambda s: (s.get(web).state, s.get(web).buyer.name)) == ("open", "Ann")   # the code's default
    db.run(lambda tr: semantic(tr).invoke(web, "confirm"))                                      # the code's intent
    assert read(db, lambda s: s.get(web).state) == "confirmed"


def test_the_new_types_own_required_field_and_enforced_rule_hold(db):
    visit_type(db)
    with pytest.raises(ProtoConstraintError, match="day"):
        db.run(lambda tr: semantic(tr).create(VISIT, minutes=10))
    with pytest.raises(ProtoConstraintError, match="positive_minutes"):
        db.run(lambda tr: semantic(tr).create(VISIT, day=date(2026, 12, 1), minutes=0))


def test_a_later_data_extension_of_a_data_type_adds_no_required_field(db):
    visit_type(db)
    def extend(tr):
        return semantic(tr).extend(VISIT, elements=[{"name": "crew", "kind": "field", "value_type": "int",
                                                     "required": True}])
    with pytest.raises(ProtoValidationError, match="required"):
        db.run(extend, attribution=ann)
    sid = db.run(lambda tr: semantic(tr).extend(VISIT, elements=[{"name": "crew", "kind": "field",
                                                                  "value_type": "int"}]), attribution=ann)
    db.run(lambda tr: semantic(tr).accept(sid), attribution=ann)
    assert element(described(db, VISIT), "crew")["value_type"] == "int"


def test_the_inverse_on_a_code_type_is_optional(db):
    with pytest.raises(ProtoValidationError, match="optional"):
        declared(db, VISIT, elements=[{"name": "customer", "target": CUSTOMER, "cardinality": "0..1",
                                       "inverse": "visits", "inverse_cardinality": "1..*"}])


# -- agents ------------------------------------------------------------------------------------------------------

def test_an_agent_proposes_a_type_and_a_person_accepts_it(db):
    agent = {"agent": "claude", "on_behalf_of": "ann", "activity": "propose"}
    value = {"elements": [{"name": "day", "kind": "field", "value_type": "date"}],
             "entity": {"meaning": "A visit to a customer"}}
    proposal = operations.propose(db, {"kind": "data_type", "subject": VISIT, "value": value},
                                  attribution=agent)["id"]
    with pytest.raises(ProtoValidationError, match="acceptance policy"):
        db.run(lambda tr: semantic(tr).accept(proposal), attribution=agent)
    db.run(lambda tr: semantic(tr).accept(proposal), attribution=ann)
    found = operations.describe(db, VISIT)
    assert found["meaning"] == "A visit to a customer" and found["provenance"][0] == "data:data"
    assert VISIT in [e["type_name"] for e in operations.list_entities(db)["entities"]]
    history = operations.history(db, VISIT)["statements"]
    assert [entry["kind"] for entry in history] == ["data_type", "data_type"]
    assert "redacted" not in history[-1]


# -- refusals ----------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("type_name, supertypes, elements, match", [
    (CUSTOMER, (), [], "already"),                                           # a code type's name
    ("visit", (), [], "type name"),                                          # not a dotted type name
    (VISIT, ["acme.sales.OrderLine"], [], "relationship"),                   # a relationship as a supertype
    (VISIT, ["acme.service.Nothing"], [], "no such type"),                   # an unknown supertype
    (VISIT, (), [{"name": "schedule", "meaning": "Plan it"}], "intent"),      # behaviour is code
    (VISIT, (), [{"name": "n", "kind": "computed_stored",
                  "expression": {"ast": ["count", "x"]}}], "maintained"),
    (VISIT, (), [{"name": "n", "kind": "field", "value_type": "int", "default": 1}], "default"),
    (VISIT, (), [{"name": "n", "kind": "computed", "languages": ["python"]}], "expression"),
])
def test_what_a_data_type_may_not_declare(db, type_name, supertypes, elements, match):
    with pytest.raises(ProtoValidationError, match=match):
        declared(db, type_name, supertypes=supertypes, elements=elements)


def test_a_data_types_name_is_taken_once(db):
    visit_type(db)
    with pytest.raises(ProtoValidationError, match="already"):
        declared(db, VISIT, elements=[{"name": "day", "kind": "field", "value_type": "date"}])


def test_a_retired_type_name_is_perennial_and_no_supertype(db):
    sid = declared(db, VISIT, elements=[{"name": "day", "kind": "field", "value_type": "date"}])
    retire = db.run(lambda tr: semantic(tr).declare_migration("retire", VISIT), attribution=ann)
    db.run(lambda tr: semantic(tr).accept(retire), attribution=ann)
    assert read(db, lambda s: s.catalog()["entities"][VISIT]["retired"]) is True
    assert VISIT not in [e["type_name"] for e in read(db, lambda s: s.list_entities())]
    with pytest.raises(ProtoValidationError, match="perennial"):
        declared(db, VISIT, elements=[{"name": "day", "kind": "field", "value_type": "date"}])
    with pytest.raises(ProtoValidationError, match="retired"):
        declared(db, EMERGENCY, supertypes=[VISIT])
    with pytest.raises(ProtoValidationError, match="never retracted"):
        db.run(lambda tr: semantic(tr).retract(sid, reason="unused"), attribution=ann)


def test_a_data_type_states_no_validity_yet(db):
    with pytest.raises(ProtoValidationError, match="period"):
        declared(db, VISIT, elements=VISIT_ELEMENTS,
                 entity={"validity": {"start": "day", "end": "until", "kind": "date"}})


#: In a fresh process (the code of ``acme_service`` is imported only there, after the data type is accepted): declare
#: ``acme.service.Inspection`` as data, with ``site`` of the value type ``sys.argv[1]``, then install
#: ``acme_service``, whose code declares the type with ``site`` an int; print what the install did and, when it
#: agrees, read a record created through the code's class.
INSTALL_OVER_A_DATA_TYPE = """
import sys
from proto_db.errors import ProtoValidationError
from proto_db.semantic import semantic
from proto_db.storage.memory import MemoryStorage
from proto_db.transactions import ObjectSpace
from tests.support.semantic_statements import ann
from tests.unit.semantic_modules import MAPPING
space = ObjectSpace(MemoryStorage(), modules_mapping=MAPPING)
try:
    for name, value_type in [(sys.argv[1], sys.argv[1])]:
        db = space.new_database(name)
        db.run(lambda tr: tr.install_module("acme_sales"))
        site = {"name": "site", "kind": "field", "value_type": value_type, "required": True}
        proposal = db.run(lambda tr: semantic(tr).declare_type("acme.service.Inspection", elements=[site]),
                          attribution=ann)
        db.run(lambda tr: semantic(tr).accept(proposal), attribution=ann)
        try:
            db.run(lambda tr: tr.install_module("acme_service"))
        except ProtoValidationError as error:
            print(name, "refused:", error)
            continue
        cell = db.run(lambda tr: semantic(tr).create("acme.service.Inspection", site=7))
        tr = db.new_transaction()
        record = semantic(tr).get(cell).record
        print(name, "installed:", type(record).__module__, semantic(tr).get(cell).site)
        tr.abort()
finally:
    space.close()
"""


def test_code_installed_over_a_data_type_must_state_the_same_type():
    out = [run_python(["-c", INSTALL_OVER_A_DATA_TYPE, value_type]) for value_type in ("str", "int")]
    assert [o.returncode for o in out] == [0, 0], [o.stderr for o in out]
    refused, installed = (o.stdout.strip() for o in out)
    assert refused.startswith("str refused:") and "acme.service.Inspection" in refused and "'site'" in refused
    assert "the stored catalog wins" in refused
    assert installed == "int installed: tests.unit.semantic_modules.acme_service 7"


# -- a fresh process reads records of a data type with no code for it --------------------------------------------

#: Open the space at ``sys.argv[1]`` with the code modules only (``MAPPING``: no code declares the data type), read
#: the visit in the cell ``sys.argv[2]`` raw (before any semantic session) and through the session, create another
#: and query both.
OPEN_AND_READ_VISITS = """
import sys
from datetime import date
from proto_db.semantic import semantic
from proto_db.storage.file import FileStorage
from proto_db.transactions import ObjectSpace
from proto_db.values import MutableObject
from tests.unit.semantic_modules import MAPPING
space = ObjectSpace(FileStorage(sys.argv[1], create=True), modules_mapping=MAPPING)
try:
    db = space.open_database("db")
    tr = db.new_transaction()
    raw = tr.get_mutable(sys.argv[2])
    print(type(raw).__type_name__, raw.minutes)
    tr.abort()
    db.run(lambda tr: semantic(tr).create("acme.service.Visit", day=date(2026, 12, 3), minutes=45))
    tr = db.new_transaction()
    s = semantic(tr)
    v = s.get(MutableObject(sys.argv[2]))
    print(v.day.isoformat(), v.minutes, v.long)
    print(s.query({"from": ["extent", "acme.service.Visit"], "order_by": [[["attr", "minutes"], "asc"]],
               "select": ["minutes"]})["rows"])
    tr.abort()
finally:
    space.close()
"""


def test_a_fresh_process_reads_records_of_a_data_type_without_its_code(tmp_path):
    path = tmp_path / "s"
    space = ObjectSpace(FileStorage(str(path), create=True), modules_mapping=MAPPING)
    try:
        db = space.new_database("db")
        db.run(lambda tr: tr.install_module("acme_sales"))
        visit_type(db)
        first = db.run(lambda tr: semantic(tr).create(VISIT, day=date(2026, 12, 1), minutes=90))
    finally:
        space.close()
    out = run_python(["-c", OPEN_AND_READ_VISITS, str(Path(path)), first.name])
    assert out.returncode == 0, out.stderr
    assert out.stdout.splitlines() == [f"{VISIT} 90", "2026-12-01 90 True", "[{'minutes': 45}, {'minutes': 90}]"]
