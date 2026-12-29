"""Data modules: model elements declared as data, not code (phase 6; spec sections 4.3, 4.4 and 10.1; D76).

Catches: a data-declared field that cannot be written or read through the session like a code field; a
data-declared computed attribute that is never evaluated (no code declares it); a data module that changes a
structural field without a migration, declares behaviour (an intent), a maintained aggregate, a default, a new
required field or a new enforced rule (the last two are promotions, spec 6.4); a data module that reuses a name a
migration made perennial, or that names an element a migration in force moved (E3); data extensions composed in
commit order among the other statements instead of before them (layer 2 of spec 4.3); a data element's provenance
that does not name its data module and statements; a database extended by data that a process with the code
modules only cannot open (the loading rule of spec 4.4); a data extension retracted or replaced (a name would be
freed, E3); an install of code that disagrees with a data extension reported as a corrupt database instead of
refused; a data-declared computed attribute that reads a withheld attribute served to an agent.
"""
from __future__ import annotations

import os
import subprocess
import sys
from decimal import Decimal
from pathlib import Path

import pytest

from proto_db.agent import operations
from proto_db.errors import ProtoCorruptionError, ProtoValidationError
from proto_db.semantic import semantic
from proto_db.storage.file import FileStorage
from proto_db.storage.memory import MemoryStorage
from proto_db.transactions import ObjectSpace
from proto_db.values import MutableObject
from tests.support.semantic_statements import accepted, accepted_extension, ann, renamed
from tests.unit.semantic_modules import MAPPING
from tests.unit.test_agent_operations import _load
from tests.unit.test_semantic_compose import element

pytestmark = [pytest.mark.timeout(120)]

ROOT = Path(__file__).resolve().parents[2]
CUSTOMER, ORDER = "acme.sales.Customer", "acme.sales.Order"
SEGMENT = {"name": "segment", "kind": "field", "value_type": "str", "meaning": "The sales segment"}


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


def described(db, type_name: str = CUSTOMER) -> dict:
    tr = db.new_transaction()
    try:
        return semantic(tr).describe(type_name)
    finally:
        tr.abort()


# -- the brief's cases ------------------------------------------------------------------------------------------

def test_a_data_module_adds_a_field_and_a_computed(db, cells):
    accepted_extension(db, "acme.sales.Customer", elements=[
        {"name": "segment", "kind": "field", "value_type": "str", "meaning": "The sales segment"},
        {"name": "headroom", "kind": "computed", "value_type": "decimal",
         "expression": {"ast": ["-", ["attr", "credit_limit"], ["attr", "committed"]]}}])
    db.run(lambda tr: semantic(tr).update(cells["ann"], segment="retail"))
    v = semantic(db.new_transaction()).get(cells["ann"])
    assert (v.segment, v.headroom) == ("retail", Decimal("30"))


def test_a_data_module_cannot_change_a_structural_field(db):
    with pytest.raises(ProtoValidationError, match="value_type"):
        accepted_extension(db, "acme.sales.Customer", elements=[{"name": "credit_limit", "kind": "field",
                                                                  "value_type": "int"}])


def test_a_data_module_declares_no_behaviour(db):
    with pytest.raises(ProtoValidationError, match="intent"):
        accepted_extension(db, "acme.sales.Order", elements=[{"name": "ship", "meaning": "Ship it"}])


def test_data_extensions_compose_before_other_statements(db):
    segment = {"name": "segment", "kind": "field", "value_type": "str"}
    accepted_extension(db, "acme.sales.Customer", elements=[{**segment, "meaning": "first extension"}])
    accepted(db, "definition", "acme.sales.Customer.segment", {"en": "statement"})
    accepted_extension(db, "acme.sales.Customer", elements=[{**segment, "meaning": "later extension"}])  # layer 2 still
    assert element(semantic(db.new_transaction()).describe("acme.sales.Customer"), "segment")["meaning"] == "statement"


#: Open the space at ``sys.argv[1]`` with the code modules only (``MAPPING``), create a customer with the
#: data-declared ``segment`` in one transaction, commit, read it back in another and print it.
OPEN_AND_WRITE_SEGMENT = """
import sys
from decimal import Decimal
from proto_db.semantic import semantic
from proto_db.storage.file import FileStorage
from proto_db.transactions import ObjectSpace
from tests.unit.semantic_modules import MAPPING
space = ObjectSpace(FileStorage(sys.argv[1], create=True), modules_mapping=MAPPING)
try:
    db = space.open_database("db")
    def write(tr):
        s = semantic(tr)
        company = s.create("acme.core.Company", name="ACME")
        return s.create("acme.sales.Customer", name="Zoe", credit_limit=Decimal("10"), company=company,
                        segment="retail")
    zoe = db.run(write)
    tr = db.new_transaction()
    print(semantic(tr).get(zoe).segment)
    tr.abort()
finally:
    space.close()
"""


def build_file_db_with_data_extension(tmp_path) -> Path:
    """A FileStorage space at ``tmp_path / "s"`` holding a database ``db`` with ``acme_sales`` installed and one
    accepted data extension of ``acme.sales.Customer`` (the field ``segment``)."""
    path = tmp_path / "s"
    space = ObjectSpace(FileStorage(str(path), create=True), modules_mapping=MAPPING)
    try:
        db = space.new_database("db")
        db.run(lambda tr: tr.install_module("acme_sales"))
        accepted_extension(db, CUSTOMER, elements=[SEGMENT])
    finally:
        space.close()
    return path


def run_python(args: list) -> subprocess.CompletedProcess:
    """Run a fresh interpreter (the same GIL mode as this one) from the repository root."""
    flag = ["-X", f"gil={int(sys._is_gil_enabled())}"] if hasattr(sys, "_is_gil_enabled") else []
    return subprocess.run([sys.executable, *flag, *args], cwd=ROOT, capture_output=True, text=True, timeout=60,
                          env={**os.environ, "PYTHONPATH": str(ROOT)})


def test_a_database_extended_by_data_loads_with_the_code_modules_only(tmp_path):
    path = build_file_db_with_data_extension(tmp_path)         # FileStorage, acme_sales + one data_extension
    out = run_python(["-c", OPEN_AND_WRITE_SEGMENT, str(path)])  # fresh interpreter, MAPPING only
    assert out.returncode == 0 and out.stdout.strip() == "retail", out.stderr


# -- E3: names are perennial (the hook of Task 15, D78) --------------------------------------------------------

def test_a_data_module_never_reuses_an_alias(db):
    renamed(db, "acme.sales.Customer.credit_limit", "limit")
    with pytest.raises(ProtoValidationError, match="perennial"):
        accepted_extension(db, CUSTOMER, elements=[{"name": "credit_limit", "kind": "field", "value_type": "str"}])


def test_a_data_module_never_reuses_a_retired_name(db):
    proposal = db.run(lambda tr: semantic(tr).declare_migration("retire", "acme.catalog.Product.list_price"),
                      attribution=ann)
    db.run(lambda tr: semantic(tr).accept(proposal), attribution=ann)
    with pytest.raises(ProtoValidationError, match="perennial"):
        accepted_extension(db, "acme.catalog.Product", elements=[{"name": "list_price", "kind": "field",
                                                                   "value_type": "decimal"}])


def test_a_data_module_does_not_name_what_a_migration_renamed(db):
    renamed(db, "acme.sales.Customer.credit_limit", "limit")
    with pytest.raises(ProtoValidationError, match="migration"):
        accepted_extension(db, CUSTOMER, elements=[{"name": "limit", "kind": "field", "value_type": "decimal",
                                                    "meaning": "The limit"}])


def test_a_data_module_does_not_extend_a_retired_type(db):
    db.run(lambda tr: tr.install_module("acme_qty"))
    proposal = db.run(lambda tr: semantic(tr).declare_migration("retire", "acme.inv.Bin"), attribution=ann)
    db.run(lambda tr: semantic(tr).accept(proposal), attribution=ann)
    with pytest.raises(ProtoValidationError, match="retired"):
        accepted_extension(db, "acme.inv.Bin", elements=[SEGMENT])


def test_a_data_extension_is_never_retracted_or_replaced(db):
    sid = accepted_extension(db, CUSTOMER, elements=[SEGMENT])
    with pytest.raises(ProtoValidationError, match="never retracted"):
        db.run(lambda tr: semantic(tr).retract(sid, reason="unused"), attribution=ann)
    with pytest.raises(ProtoValidationError, match="never replaced"):
        db.run(lambda tr: semantic(tr).replace(sid, {"extends": CUSTOMER}, reason="other"), attribution=ann)


# -- what a data module may declare ---------------------------------------------------------------------------

@pytest.mark.parametrize("item, match", [
    ({"name": "lifetime", "kind": "computed_stored", "expression": {"ast": ["count", "orders"]}}, "maintained"),
    ({"name": "tier", "kind": "field", "value_type": "str", "default": "bronze"}, "default"),
    ({"name": "tier", "kind": "field", "value_type": "str", "required": True}, "required"),
    ({"name": "positive", "scope": "entity", "expression": {"ast": [">", ["attr", "credit_limit"], ["const", 0]]}},
     "enforced"),
    ({"name": "named", "kind": "computed", "languages": ["python"]}, "expression"),
    ({"name": "committed", "kind": "computed_stored", "meaning": "x"}, "maintained"),
    ({"name": "referrer", "target": CUSTOMER, "cardinality": "one"}, "cardinality"),
    ({"name": "segment", "kind": "field", "value_type": "str", "aliases": ["credit_limit"]}, "aliases"),
    ({"name": "credit_limit", "kind": "field", "value_type": "decimal", "retired": True}, "retired"),
    ({"name": "referrer", "target": CUSTOMER, "cardinality": "0..1", "inverse": "referred",
      "inverse_cardinality": "1..*"}, "cardinality"),
])
def test_a_data_module_declares_only_what_needs_no_code_and_no_audit(db, item, match):
    with pytest.raises(ProtoValidationError, match=match):
        accepted_extension(db, CUSTOMER, elements=[item])


def test_a_data_module_does_not_redefine_a_code_expression(db):
    with pytest.raises(ProtoValidationError, match="expression"):
        accepted_extension(db, "acme.sales.OrderLine", elements=[
            {"name": "amount", "kind": "computed", "expression": {"ast": ["attr", "price"]}}])


def test_a_data_module_extends_a_type_of_the_model(db):
    with pytest.raises(ProtoValidationError, match="declare_type"):    # a new type is a data_type statement (D110)
        accepted_extension(db, "acme.sales.Nothing", elements=[SEGMENT])


def test_a_data_module_states_free_entity_fields_only(db):
    def extend(tr):
        return semantic(tr).extend(CUSTOMER, elements=[SEGMENT], entity={"key": ["segment"]})
    with pytest.raises(ProtoValidationError, match="key"):
        db.run(extend, attribution=ann)
    sid = db.run(lambda tr: semantic(tr).extend(CUSTOMER, elements=[SEGMENT], entity={"meaning": "A buyer"}),
                 attribution=ann)
    db.run(lambda tr: semantic(tr).accept(sid), attribution=ann)
    assert described(db)["meaning"] == "A buyer"


def test_a_data_extension_is_written_with_extend_not_propose(db):
    with pytest.raises(ProtoValidationError, match="extend"):
        db.run(lambda tr: semantic(tr).propose("data_extension", CUSTOMER, {"extends": CUSTOMER}), attribution=ann)


def test_an_expression_may_be_given_as_text(db, cells):
    accepted_extension(db, ORDER, elements=[{"name": "big", "kind": "computed", "value_type": "bool",
                                             "expression": "total > 50"}])
    s = semantic(db.new_transaction())
    assert [s.get(order).big for order in cells["orders"]] == [False, False, True, False]
    rows = s.query({"from": ["via", ["cell", cells["company"].name], "orders"], "where": ["attr", "big"],
                    "select": ["number"]})["rows"]
    assert rows == [{"number": 3}]


# -- composition and provenance -------------------------------------------------------------------------------

def test_a_data_element_names_its_module_then_its_statements(db):
    first = accepted_extension(db, CUSTOMER, elements=[SEGMENT])
    definition = accepted(db, "definition", CUSTOMER + ".segment", {"en": "statement"})
    second = db.run(lambda tr: semantic(tr).extend(CUSTOMER, elements=[{**SEGMENT, "label": {"en": "Segment"}}],
                                                   module="crm"), attribution=ann)
    second = db.run(lambda tr: semantic(tr).accept(second), attribution=ann)
    segment = element(described(db), "segment")
    assert segment["provenance"] == ["data:data", first, "data:crm", second, definition]
    assert element(described(db), "credit_limit")["provenance"] == ["acme_sales"]
    stored = semantic(db.new_transaction()).statements(kind="data_extension", status="accepted")
    assert [s["value"]["module"] for s in stored] == ["data:data", "data:crm"]


def test_a_data_extension_of_a_supertype_reaches_its_subtypes(db, cells):
    db.run(lambda tr: tr.install_module("acme_rush"))
    accepted_extension(db, ORDER, elements=[{"name": "channel", "kind": "field", "value_type": "str"}])
    rush = element(described(db, "acme.sales.RushOrder"), "channel")
    assert rush["inherited_from"] == ORDER


def test_the_code_layer_excludes_data_extensions(db):
    accepted_extension(db, CUSTOMER, elements=[SEGMENT])
    model = semantic(db.new_transaction()).catalog()
    assert "segment" in [a["name"] for a in model["entities"][CUSTOMER]["attributes"]]
    assert "segment" not in [a["name"] for a in model["code_entities"][CUSTOMER]["attributes"]]


def test_an_install_that_disagrees_with_a_data_extension_is_refused(db):
    accepted_extension(db, ORDER, elements=[{"name": "delivery_date", "kind": "field", "value_type": "str"}])
    with pytest.raises(ProtoValidationError, match="value_type") as raised:
        db.run(lambda tr: tr.install_module("acme_delivery"))
    assert not isinstance(raised.value, ProtoCorruptionError)


def test_a_data_operational_rule_is_reported_at_commit(db, cells):
    accepted_extension(db, CUSTOMER, elements=[
        {"name": "cautious", "scope": "entity", "enforced": False, "level": "warned",
         "expression": {"ast": ["<=", ["attr", "credit_limit"], ["const", 500]]}}])
    db.run(lambda tr: semantic(tr).update(cells["ann"], credit_limit=Decimal("900")))
    report = semantic(db.new_transaction()).commit_report()
    assert [r["rule"] for r in report] == [CUSTOMER + ".cautious"]


def test_an_agent_never_reads_a_withheld_attribute_through_a_data_computed(db, cells):
    accepted_extension(db, CUSTOMER, elements=[{"name": "who", "kind": "computed", "value_type": "str",
                                                "expression": {"ast": ["attr", "name"]}}])
    customers = ["via", ["cell", cells["company"].name], "customers"]
    rows = operations.query(db, {"from": customers, "select": ["who", "credit_limit"]})["rows"]
    assert rows and all(set(r["values"]) == {"credit_limit"} for r in rows)


def test_a_data_field_reads_none_when_absent(db, cells):
    accepted_extension(db, CUSTOMER, elements=[SEGMENT])
    assert semantic(db.new_transaction()).get(MutableObject(cells["bob"].name)).segment is None


# -- fix round 1: an allowlist of descriptive fields, fail closed (I1, I2) -------------------------------------

@pytest.mark.parametrize("type_name, item, match", [
    (CUSTOMER, {"name": "name", "kind": "field", "value_type": "str", "values": ["Zed"]}, "values"),   # probe P1
    (ORDER, {"name": "date", "kind": "field", "value_type": "date", "unit": "x"}, "unit"),            # probe P1b
    (CUSTOMER, {"name": "orders", "target": ORDER, "cardinality": "many", "ordered": True}, "ordered"),
    (CUSTOMER, {"name": "credit_limit", "kind": "field", "value_type": "decimal", "certification": "audited"},
     "certification"),
    (CUSTOMER, {"name": "credit_limit", "kind": "field", "value_type": "decimal", "deprecated": True}, "deprecated"),
    (CUSTOMER, {"name": "credit_limit", "kind": "field", "value_type": "decimal", "ext": {"k": 1}}, "ext"),
])
def test_a_data_module_changes_only_descriptive_fields_of_a_code_element(db, type_name, item, match):
    with pytest.raises(ProtoValidationError, match=match):
        accepted_extension(db, type_name, elements=[item])


def test_a_data_module_never_declassifies_an_element(db, cells):
    public = {"name": "name", "kind": "field", "value_type": "str", "sensitivity": "public"}          # probe P2
    with pytest.raises(ProtoValidationError, match="sensitivity"):
        accepted_extension(db, CUSTOMER, elements=[public])
    with pytest.raises(ProtoValidationError, match="sensitivity"):
        accepted_extension(db, CUSTOMER, elements=[{**public, "sensitivity": "secret"}])
    customers = ["via", ["cell", cells["company"].name], "customers"]
    rows = operations.query(db, {"from": customers, "select": ["name", "credit_limit"]})["rows"]
    assert rows and all("name" not in r["values"] for r in rows)                  # still withheld


def test_a_later_data_extension_changes_only_descriptive_fields_of_an_earlier_one(db):
    accepted_extension(db, CUSTOMER, elements=[SEGMENT])
    with pytest.raises(ProtoValidationError, match="values"):
        accepted_extension(db, CUSTOMER, elements=[{**SEGMENT, "values": ["retail"]}])
    with pytest.raises(ProtoValidationError, match="sensitivity"):
        accepted_extension(db, CUSTOMER, elements=[{**SEGMENT, "sensitivity": "public"}])
    accepted_extension(db, CUSTOMER, elements=[{**SEGMENT, "label": {"en": "Segment"}, "meaning": "The segment"}])
    assert element(described(db), "segment")["label"] == {"en": "Segment"}


def test_a_field_the_model_does_not_know_is_refused(db):
    with pytest.raises(ProtoValidationError, match="colour"):
        accepted_extension(db, CUSTOMER, elements=[{**SEGMENT, "colour": "blue"}])
    with pytest.raises(ProtoValidationError, match="colour"):
        accepted_extension(db, CUSTOMER, elements=[{"name": "credit_limit", "kind": "field", "colour": "blue"}])


def test_a_data_module_describes_a_code_element(db):
    accepted_extension(db, CUSTOMER, elements=[{"name": "credit_limit", "kind": "field", "value_type": "decimal",
                                                "sensitivity": "internal", "label": {"en": "Limit"},
                                                "meaning": "The credit the customer may use"}])
    limit = element(described(db), "credit_limit")
    assert (limit["label"], limit["meaning"]) == ({"en": "Limit"}, "The credit the customer may use")
    assert limit["provenance"][:2] == ["acme_sales", "data:data"]


def test_a_data_module_states_no_certification_of_a_type(db):
    with pytest.raises(ProtoValidationError, match="certification"):
        db.run(lambda tr: semantic(tr).extend(CUSTOMER, elements=[SEGMENT], entity={"certification": "audited"}),
               attribution=ann)


# -- risk 2: code installed after a data element of the same name ---------------------------------------------

def test_code_installed_later_with_the_same_structure_keeps_the_data_meaning_by_layer_order(db):
    sid = accepted_extension(db, ORDER, elements=[{"name": "delivery_date", "kind": "field", "value_type": "date",
                                                   "meaning": "The date the customer was promised"}])
    db.run(lambda tr: tr.install_module("acme_delivery"))
    delivery = element(described(db, ORDER), "delivery_date")
    assert delivery["meaning"] == "The date the customer was promised"        # layer 2 folds after layer 1
    assert delivery["provenance"] == ["acme_delivery", "data:data", sid]
