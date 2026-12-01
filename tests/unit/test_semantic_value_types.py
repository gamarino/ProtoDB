"""Declared value types are a structural rule (Task 22e, part C).

Catches: a field declared ``int`` that stores ``"seven"`` (at creation, update or ``relate``); a refusal that quotes the
value of a personal or secret field; nil, an unset field or the opt-in ``UNKNOWN`` / ``NO_VALUE`` of D83 refused where
they are accepted today; an upgrade that makes a catalog stored before this enforcement stricter (its fields must keep
accepting any value until a promotion audits them); a promotion accepted while a stored entity holds a value of another
kind; an install that enforces a value type over stored entities without auditing them, or one that leaves the
installing transaction's own writes unchecked; a ``describe`` that does not say whether each field's value type is
enforced, or a baseline ``describe`` that does; a record that carries the new markers and is not format 8.
"""
from __future__ import annotations

from datetime import date
from decimal import Decimal

import pytest

from proto_db.agent import operations
from proto_db.catalog.atoms import SEMANTIC_CATALOG_ROOT
from proto_db.errors import ProtoConstraintError, ProtoValidationError
from proto_db.semantic import semantic
from proto_db.storage import format as fmt
from proto_db.storage.memory import MemoryStorage
from proto_db.transactions import ObjectSpace
from proto_db.values import NO_VALUE, UNKNOWN
from tests.support.semantic_statements import (accepted_by_an_earlier_writer, accepted_extension, ann,
                                               installed_by_an_earlier_writer, written_by_an_earlier_writer)
from tests.unit.semantic_modules import MAPPING

pytestmark = [pytest.mark.timeout(120)]

ORDER, CUSTOMER, LINE, PRODUCT = "acme.sales.Order", "acme.sales.Customer", "acme.sales.OrderLine", \
    "acme.catalog.Product"
NUMBER = f"{ORDER}.number"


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
def old(space):
    """A database whose ``acme_sales`` was installed by a writer before value types were enforced."""
    database = space.new_database("old")
    installed_by_an_earlier_writer(database, "acme_sales")
    return database


def base(db) -> dict:
    def build(tr):
        s = semantic(tr)
        company = s.create("acme.core.Company", name="ACME")
        customer = s.create(CUSTOMER, name="Bob", credit_limit=Decimal("1000"), company=company)
        product = s.create(PRODUCT, name="widget", list_price=Decimal("10"), company=company)
        return {"company": company, "customer": customer, "product": product}
    return db.run(build)


def order(db, cells, number, **fields):
    return db.run(lambda tr: semantic(tr).create(ORDER, number=number, company=cells["company"],
                                                 customer=cells["customer"], **fields))


def field(db, type_name: str, name: str) -> dict:
    tr = db.new_transaction()
    try:
        return next(a for a in semantic(tr).describe(type_name)["attributes"] if a["name"] == name)
    finally:
        tr.abort()


def promote_number(tr):
    semantic(tr).promote(NUMBER, reason="an order number is an int", to={"value_type_enforced": True})


# -- the rule ----------------------------------------------------------------------------------------------------

def test_a_value_of_another_kind_is_refused_at_creation(db):
    cells = base(db)
    with pytest.raises(ProtoConstraintError, match="'str'.*'int'.*acme.sales.Order.number") as caught:
        order(db, cells, "seven")
    assert caught.value.constraint == "acme.sales.Order.number.value_type"
    for wrong in (True, Decimal("7"), 7.0):
        with pytest.raises(ProtoConstraintError, match="value_type|kind"):
            order(db, cells, wrong)
    with pytest.raises(ProtoConstraintError, match="'int'.*'date'"):
        order(db, cells, 1, date=20260601)
    order(db, cells, 7, date=date(2026, 6, 1))


def test_a_value_of_another_kind_is_refused_at_update_and_relate(db):
    cells = base(db)
    handle = order(db, cells, 1)
    with pytest.raises(ProtoConstraintError, match="acme.sales.Order.number"):
        db.run(lambda tr: semantic(tr).update(handle, number="1"))
    with pytest.raises(ProtoConstraintError, match="acme.sales.OrderLine.quantity"):
        db.run(lambda tr: semantic(tr).relate(LINE, order=handle, product=cells["product"], quantity="two",
                                              price=Decimal("10")))
    with pytest.raises(ProtoConstraintError, match="acme.sales.Customer.credit_limit"):
        db.run(lambda tr: semantic(tr).update(cells["customer"], credit_limit="lots"))
    db.run(lambda tr: semantic(tr).update(handle, number=2))
    assert semantic(db.new_transaction()).get(handle).number == 2


def test_nil_and_unset_stay_allowed(db):
    cells = base(db)
    handle = order(db, cells, 1, date=date(2026, 6, 1))
    db.run(lambda tr: semantic(tr).update(handle, date=None))
    db.run(lambda tr: semantic(tr).update(cells["product"], list_price=None))
    assert semantic(db.new_transaction()).get(handle).date is None


def test_unknown_and_no_value_stay_allowed_where_the_field_opts_in(db):
    cells = base(db)
    db.run(lambda tr: tr.install_module("acme_unknown"))
    db.run(lambda tr: semantic(tr).update(cells["customer"], score=UNKNOWN, tax_id=NO_VALUE))
    with pytest.raises(ProtoConstraintError, match="acme.sales.Customer.score.value_type"):
        db.run(lambda tr: semantic(tr).update(cells["customer"], score="high"))
    with pytest.raises(ProtoValidationError):
        db.run(lambda tr: semantic(tr).update(cells["customer"], credit_limit=UNKNOWN))   # not opted in (D83)


def test_a_refusal_never_quotes_the_value_of_a_personal_or_secret_field(db):
    cells = base(db)
    db.run(lambda tr: tr.install_module("acme_unknown"))
    with pytest.raises(ProtoConstraintError) as caught:
        db.run(lambda tr: semantic(tr).update(cells["customer"], name=987654321))
    assert "987654321" not in str(caught.value) and "name" not in caught.value.values
    assert "'int'" in str(caught.value) and caught.value.constraint == "acme.sales.Customer.name.value_type"
    with pytest.raises(ProtoConstraintError) as caught:
        db.run(lambda tr: semantic(tr).update(cells["customer"], rating="s3cr3t-rating"))
    assert "s3cr3t-rating" not in str(caught.value) and "rating" not in caught.value.values
    with pytest.raises(ProtoConstraintError) as caught:
        db.run(lambda tr: semantic(tr).update(cells["customer"], credit_limit="lots"))
    assert caught.value.values == {"credit_limit": "lots"}               # an internal field: the program sees it


# -- lossless widening (controller ruling) ------------------------------------------------------------------------

def test_an_int_is_widened_losslessly_into_a_decimal_or_a_float_field(db):
    cells = base(db)
    db.run(lambda tr: tr.install_module("acme_typed_weight"))
    db.run(lambda tr: semantic(tr).update(cells["customer"], credit_limit=1500))
    db.run(lambda tr: semantic(tr).update(cells["product"], weight=3, ratio=2))
    tr = db.new_transaction()
    s = semantic(tr)
    limit, product = s.get(cells["customer"]).credit_limit, s.get(cells["product"])
    assert type(limit) is Decimal and limit == Decimal("1500")              # stored as the decimal value
    assert type(product.weight) is Decimal and product.weight == 3
    assert type(product.ratio) is float and product.ratio == 2.0
    tr.abort()
    handle = db.run(lambda tr: semantic(tr).create(PRODUCT, name="gear", list_price=12, company=cells["company"]))
    assert type(semantic(db.new_transaction()).get(handle).list_price) is Decimal


def test_a_lossy_or_cross_kind_value_is_refused(db):
    cells = base(db)
    db.run(lambda tr: tr.install_module("acme_typed_weight"))
    for name, wrong in (("weight", True), ("weight", 2.5), ("ratio", 2 ** 53 + 1), ("ratio", Decimal("0.5")),
                        ("ratio", False), ("list_price", "12")):
        with pytest.raises(ProtoConstraintError, match=f"acme.catalog.Product.{name}.value_type"):
            db.run(lambda tr: semantic(tr).update(cells["product"], **{name: wrong}))
    handle = order(db, cells, 1)
    for wrong in (True, Decimal("2"), 2.0):                                 # nothing narrows into an int
        with pytest.raises(ProtoConstraintError, match=f"{NUMBER}.value_type"):
            db.run(lambda tr: semantic(tr).update(handle, number=wrong))


def test_a_described_field_widens_an_int_too_and_stores_any_other_value(old):
    """Widening applies on every semantic write to a field with a value type, enforced or described, so stored data
    converges on the declared kind (fix round 1, ruling I1)."""
    cells = base(old)
    old.run(lambda tr: semantic(tr).update(cells["customer"], credit_limit=1500))
    assert type(semantic(old.new_transaction()).get(cells["customer"]).credit_limit) is Decimal
    bad = order(old, cells, "seven")
    assert semantic(old.new_transaction()).get(bad).number == "seven"


def test_a_huge_int_into_a_float_field_is_a_value_type_refusal(db):
    cells = base(db)
    db.run(lambda tr: tr.install_module("acme_typed_weight"))
    with pytest.raises(ProtoConstraintError, match="acme.catalog.Product.ratio.value_type"):
        db.run(lambda tr: semantic(tr).update(cells["product"], ratio=10 ** 400))


# -- one acceptance predicate (fix round 1, ruling I1) -------------------------------------------------------------

def test_a_promotion_accepts_an_int_stored_in_a_decimal_field(old):
    """An int an earlier writer stored in a decimal field is a value a write would accept (widened): not a
    violator."""
    cells = base(old)
    written_by_an_earlier_writer(old, lambda tr: semantic(tr).update(cells["customer"], credit_limit=1500))
    assert type(semantic(old.new_transaction()).get(cells["customer"]).credit_limit) is int
    old.run(lambda tr: semantic(tr).promote(f"{CUSTOMER}.credit_limit", reason="a limit is an amount",
                                            to={"value_type_enforced": True}), attribution=ann)
    assert field(old, CUSTOMER, "credit_limit")["value_type_enforced"] is True


def test_a_stored_value_no_write_would_accept_is_refused_naming_the_rewrite(old):
    cells = base(old)
    order(old, cells, "abc")
    with pytest.raises(ProtoValidationError, match=r"1 violator.*rewrite.*'int'"):
        old.run(promote_number, attribution=ann)
    with pytest.raises(ProtoValidationError, match=r"1 stored entity.*rewrite.*'int'"):
        old.run(lambda tr: tr.install_module("acme_typed"))


# -- fields a data extension declares (fix round 1, ruling I2) -----------------------------------------------------

SKU = [{"name": "sku_n", "kind": "field", "value_type": "int"}]


def test_a_field_a_data_extension_declares_is_enforced(db):
    cells = base(db)
    accepted_extension(db, PRODUCT, elements=SKU)
    assert field(db, PRODUCT, "sku_n")["value_type_enforced"] is True
    with pytest.raises(ProtoConstraintError, match="acme.catalog.Product.sku_n.value_type"):
        db.run(lambda tr: semantic(tr).update(cells["product"], sku_n="abc"))
    db.run(lambda tr: semantic(tr).update(cells["product"], sku_n=5))


def test_an_older_data_extension_reads_described_until_promoted(db):
    cells = base(db)
    accepted_by_an_earlier_writer(db, PRODUCT, elements=SKU)
    assert field(db, PRODUCT, "sku_n")["value_type_enforced"] is False
    db.run(lambda tr: semantic(tr).update(cells["product"], sku_n="abc"))

    def promote(tr):
        semantic(tr).promote(f"{PRODUCT}.sku_n", reason="a number", to={"value_type_enforced": True})
    with pytest.raises(ProtoValidationError, match="1 violator"):
        db.run(promote, attribution=ann)
    db.run(lambda tr: semantic(tr).update(cells["product"], sku_n=5))
    db.run(promote, attribution=ann)
    assert field(db, PRODUCT, "sku_n")["value_type_enforced"] is True


def test_accepting_a_data_extension_over_stored_violators_is_refused(db):
    """An extension accepted by this revision that restates a described field is audited at the commit of its
    acceptance (``audit_transaction``) over the stored entities."""
    cells = base(db)
    accepted_by_an_earlier_writer(db, PRODUCT, elements=SKU)
    db.run(lambda tr: semantic(tr).update(cells["product"], sku_n="abc"))
    restated = [{**SKU[0], "label": {"und": "SKU number"}}]
    with pytest.raises(ProtoValidationError, match=r"sku_n.*'int'.*1 stored entity.*rewrite"):
        accepted_extension(db, PRODUCT, elements=restated)
    assert field(db, PRODUCT, "sku_n")["value_type_enforced"] is False
    db.run(lambda tr: semantic(tr).update(cells["product"], sku_n=5))
    accepted_extension(db, PRODUCT, elements=restated)
    assert field(db, PRODUCT, "sku_n")["value_type_enforced"] is True


# -- describe -------------------------------------------------------------------------------------------------------

def test_describe_states_per_field_whether_its_value_type_is_enforced(db, old):
    assert field(db, ORDER, "number")["value_type_enforced"] is True
    assert field(db, ORDER, "state")["value_type_enforced"] is True
    assert "value_type_enforced" not in field(db, ORDER, "total")               # an aggregate is never written
    assert field(old, ORDER, "number")["value_type_enforced"] is False
    agent = operations.describe(db, ORDER)
    assert next(a for a in agent["attributes"] if a["name"] == "number")["value_type_enforced"] is True
    baseline = operations.describe(db, ORDER, baseline=True)
    assert all("value_type_enforced" not in a for a in baseline["attributes"])


# -- a catalog stored before the enforcement ------------------------------------------------------------------------

def test_an_old_catalog_refuses_nothing_until_a_promotion_audits_it(old):
    cells = base(old)
    bad = order(old, cells, "seven")                       # described only: accepted
    old.run(lambda tr: tr.install_module("acme_typed_weight"))       # an unrelated install keeps it described
    order(old, cells, "eight")
    assert field(old, ORDER, "number")["value_type_enforced"] is False
    assert field(old, PRODUCT, "weight")["value_type_enforced"] is True     # the new install's own field
    with pytest.raises(ProtoValidationError, match="2 violator"):
        old.run(promote_number, attribution=ann)
    assert field(old, ORDER, "number")["value_type_enforced"] is False
    tr = old.new_transaction()
    eight = next(n for n in tr.mutable_names() if n.startswith(ORDER + "#") and n != bad.name)
    tr.abort()
    old.run(lambda tr: semantic(tr).update(bad, number=7))
    from proto_db.values import MutableObject
    old.run(lambda tr: semantic(tr).update(MutableObject(eight), number=8))
    old.run(promote_number, attribution=ann)
    assert field(old, ORDER, "number")["value_type_enforced"] is True
    with pytest.raises(ProtoConstraintError, match="acme.sales.Order.number.value_type"):
        order(old, cells, "nine")
    assert field(old, ORDER, "state")["value_type_enforced"] is False     # each field is promoted on its own


def test_a_promotion_checks_the_transactions_own_writes_at_commit(old):
    cells = base(old)

    def write_then_promote(tr):
        semantic(tr).create(ORDER, number="seven", company=cells["company"], customer=cells["customer"])
        promote_number(tr)
    with pytest.raises(ProtoConstraintError, match="acme.sales.Order.number.value_type"):
        old.run(write_then_promote, attribution=ann)

    def promote_then_write(tr):
        promote_number(tr)
        semantic(tr).create(ORDER, number="seven", company=cells["company"], customer=cells["customer"])
    with pytest.raises(ProtoConstraintError, match="acme.sales.Order.number.value_type"):
        old.run(promote_then_write, attribution=ann)
    assert field(old, ORDER, "number")["value_type_enforced"] is False


def test_what_a_value_type_promotion_takes(db, old):
    for subject, why in ((f"{ORDER}.customer", "stored field"), (f"{ORDER}.total", "stored field"),
                         (ORDER, "of a type")):
        with pytest.raises(ProtoValidationError, match=why):
            old.run(lambda tr: semantic(tr).promote(subject, reason="r", to={"value_type_enforced": True}),
                    attribution=ann)
    with pytest.raises(ProtoValidationError, match="enforced already"):
        db.run(promote_number, attribution=ann)


# -- installs over stored entities ------------------------------------------------------------------------------------

def test_an_install_that_enforces_a_stored_value_type_audits_the_stored_entities(old):
    cells = base(old)
    bad = order(old, cells, "seven")
    with pytest.raises(ProtoValidationError, match=r"acme.sales.Order'.*'number'.*'int'.*1 stored entity.*"
                                                   + bad.name.replace(".", r"\.")):
        old.run(lambda tr: tr.install_module("acme_typed"))
    assert "acme_typed" not in old.new_transaction().installed_modules()
    old.run(lambda tr: semantic(tr).update(bad, number=7))
    old.run(lambda tr: tr.install_module("acme_typed"))
    assert field(old, ORDER, "number")["value_type_enforced"] is True
    assert field(old, CUSTOMER, "note")["value_type_enforced"] is True
    with pytest.raises(ProtoConstraintError, match="acme.sales.Order.number.value_type"):
        order(old, cells, "eight")


def test_an_install_checks_the_transactions_own_writes_at_commit(old):
    cells = base(old)

    def write_then_install(tr):
        semantic(tr).create(ORDER, number="seven", company=cells["company"], customer=cells["customer"])
        tr.install_module("acme_typed")
    with pytest.raises(ProtoConstraintError, match="acme.sales.Order.number.value_type"):
        old.run(write_then_install)
    assert "acme_typed" not in old.new_transaction().installed_modules()


def test_an_install_of_a_new_field_over_stored_entities_is_audited_too(db):
    cells = base(db)
    db.run(lambda tr: tr.install_module("acme_typed_weight"))
    assert field(db, PRODUCT, "weight")["value_type_enforced"] is True
    with pytest.raises(ProtoConstraintError, match="acme.catalog.Product.weight.value_type"):
        db.run(lambda tr: semantic(tr).update(cells["product"], weight="heavy"))


# -- the format ---------------------------------------------------------------------------------------------------------

def attribute_records(db, type_name: str) -> dict:
    tr = db.new_transaction()
    try:
        entity = tr.get_root_object(SEMANTIC_CATALOG_ROOT).entities.get_at(type_name)
        return {a.name: a for a in entity.attributes if type(a).__name__ == "Attribute"}
    finally:
        tr.abort()


def test_an_install_of_this_revision_marks_its_module_and_no_field(db, old):
    """One marker per Module record (controller ruling): the composed fields' records are written as before (format
    6); only a promotion marks a field of its own."""
    tr = db.new_transaction()
    stored = tr.get_root_object(SEMANTIC_CATALOG_ROOT)
    module = stored.modules.get_at("acme_sales")
    assert module.value_types_enforced is True and module._record_features() == {"catalog", "semantic_evolution"}
    tr.abort()
    records = attribute_records(db, ORDER)
    assert not getattr(records["number"], "value_type_enforced", None)
    assert records["number"]._record_features() == {"catalog"}
    old.run(promote_number, attribution=ann)
    promoted = attribute_records(old, ORDER)
    assert promoted["number"].value_type_enforced is True
    assert promoted["number"]._record_features() == {"catalog", "semantic_evolution"}
    assert not getattr(promoted["state"], "value_type_enforced", None)
    tr = old.new_transaction()
    assert not getattr(tr.get_root_object(SEMANTIC_CATALOG_ROOT).modules.get_at("acme_sales"), "value_types_enforced",
                       False)
    tr.abort()


@pytest.mark.parametrize("tag, state", [(29, {"name": "n", "kind": "field", "value_type": "int",
                                              "value_type_enforced": True}),
                                        (25, {"name": "m", "version": "1", "value_types_enforced": True}),
                                        (26, {"module": "data:m", "extends": "a.T", "value_types_enforced": True})])
def test_a_record_that_carries_a_value_type_marker_is_version_8(tag, state):
    assert "semantic_evolution" in fmt.payload_features({"t": tag, "s": state})


def test_the_markers_agree_with_the_format():
    from proto_db.catalog import atoms
    assert "value_type_enforced" in atoms.evolved_fields("proto_db.catalog.Attribute")
    assert "value_types_enforced" in atoms.evolved_fields("proto_db.catalog.Module")
    assert atoms.evolved_fields("proto_db.catalog.Attribute") == fmt._EVOLVED_FIELDS[29]
    assert atoms.evolved_fields("proto_db.catalog.Module") == fmt._EVOLVED_FIELDS[25]
    assert atoms.evolved_fields("proto_db.catalog.Extension") == fmt._EVOLVED_FIELDS[26] == ("value_types_enforced",)
