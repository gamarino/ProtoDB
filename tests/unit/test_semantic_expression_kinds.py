"""Every expression of the model type-checks against the declared kinds at install (Task 22g; D90).

Catches: a computed attribute that divides a ``float`` field (``area / rows``), which installed and then failed on
every read ("Operator '/' takes int and decimal operands only"); an aggregate that sums a text field; a rule whose ``and`` takes a decimal; the same refusals missing for a
defined concept and a data module's computed attribute; a well-kinded division, a float field nothing computes with,
or a comparison of two kinds (which D28 defines as false, a total function) refused by mistake.
"""
from __future__ import annotations

from decimal import Decimal

import pytest

from proto_db.errors import ProtoValidationError
from proto_db.semantic import semantic
from proto_db.storage.memory import MemoryStorage
from proto_db.transactions import ObjectSpace
from tests.unit.semantic_modules import MAPPING

pytestmark = [pytest.mark.timeout(120)]

CUSTOMER = "acme.sales.Customer"
PERSON = {"agent": "carla"}


@pytest.fixture
def db():
    space = ObjectSpace(MemoryStorage(), modules_mapping=MAPPING)
    try:
        database = space.new_database("db")
        database.run(lambda tr: tr.install_module("acme_sales"))
        yield database
    finally:
        space.close()


def _install(db, name):
    db.run(lambda tr: tr.install_module(name))


@pytest.mark.parametrize("module, element, why", [
    ("acme_float_ratio", "acme.sales.Customer.density", r"operator '/' takes int and decimal operands only, and "
                                                        r"'area' is a float"),
    ("acme_text_total", "acme.sales.Customer.states", r"operator 'sum' takes int and decimal operands only, and "
                                                      r"'state' is a str"),
    ("acme_not_boolean", "acme.sales.Customer.odd_limit", r"operator 'and' takes booleans, and 'credit_limit' is a "
                                                          r"decimal"),
])
def test_an_expression_over_a_kind_its_operator_does_not_take_is_refused_at_install(db, module, element, why):
    with pytest.raises(ProtoValidationError, match=rf"{element.replace('.', chr(92) + '.')} cannot be evaluated.*{why}"
                                                   rf".*Instead, "):
        _install(db, module)
    tr = db.new_transaction()
    try:
        assert module not in tr.installed_modules()
    finally:
        tr.abort()


def test_the_float_refusal_says_what_to_write_instead(db):
    with pytest.raises(ProtoValidationError, match="declare the fields it computes with as decimal"):
        _install(db, "acme_float_ratio")


def test_the_same_division_over_a_decimal_field_installs_and_evaluates(db):
    _install(db, "acme_decimal_ratio")

    def create(tr):
        s = semantic(tr)
        company = s.create("acme.core.Company", name="ACME")
        return s.create(CUSTOMER, name="Bob", company=company, credit_limit=Decimal("1000"), plot=Decimal("10"), beds=4)
    bob = db.run(create)
    tr = db.new_transaction()
    try:
        assert semantic(tr).get(bob).per_bed == Decimal("2.5")
    finally:
        tr.abort()


def test_a_float_field_nothing_computes_with_installs(db):
    _install(db, "acme_float_field")


def test_a_comparison_of_two_kinds_keeps_its_d28_meaning_and_installs(db):
    _install(db, "acme_date_text")          # a date compared with a text is false (D28), never a failure


def test_a_defined_concept_over_a_float_field_is_refused_when_proposed(db):
    _install(db, "acme_float_field")
    with pytest.raises(ProtoValidationError, match=r"acme\.sales\.Customer\.half.*'/'.*'surface' is a float"):
        db.run(lambda tr: semantic(tr).propose("defined_concept", "acme.sales.Customer.half",
                                               ["/", ["attr", "surface"], ["const", 2]]))


def test_a_data_module_computed_attribute_over_a_float_field_is_refused(db):
    _install(db, "acme_float_field")
    with pytest.raises(ProtoValidationError, match=r"'/'.*'surface' is a float"):
        db.run(lambda tr: semantic(tr).extend(CUSTOMER, elements=[
            {"name": "half", "kind": "computed", "expression": {"ast": ["/", ["attr", "surface"], ["const", 2]]}}],
            module="shop"))


# -- the kinds of the model in force: a change_type migration counts (fix round 1, I1) --------------------------

def _retyped_surface(db):
    proposal = db.run(lambda tr: semantic(tr).declare_migration(
        "change_type", "acme.sales.Customer.surface", to={"value_type": "decimal"}, conversion=["const", Decimal(0)]),
        attribution=PERSON)
    db.run(lambda tr: semantic(tr).accept(proposal), attribution=PERSON)


def test_an_expression_over_a_field_a_migration_retyped_is_judged_by_the_kind_in_force(db):
    _install(db, "acme_float_field")
    _retyped_surface(db)
    _install(db, "acme_half_surface")             # the repair the refusal recommends

    def create(tr):
        s = semantic(tr)
        company = s.create("acme.core.Company", name="ACME")
        return s.create(CUSTOMER, name="Bob", company=company, credit_limit=Decimal("1000"), surface=Decimal("9"))
    bob = db.run(create)
    tr = db.new_transaction()
    try:
        assert semantic(tr).get(bob).half == Decimal("4.5")
    finally:
        tr.abort()


def test_the_same_expression_over_the_float_field_is_still_refused(db):
    _install(db, "acme_float_field")
    with pytest.raises(ProtoValidationError, match=r"acme\.sales\.Customer\.half.*'surface' is a float"):
        _install(db, "acme_half_surface")
