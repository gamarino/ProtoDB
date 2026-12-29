"""Every registry module of the tutorials' running ERP installs into one database (Task 22e, part A).

The tutorials present ``examples/tutorial/erp_*.py`` as extensions of one ERP: a reader who combines the chapters on
their own database installs them together. Catches: two modules that give one perennial name two meanings (a type
name declared twice, as ``erp.KeyAccount`` was by ``erp_forecast`` and ``erp_sales``), and two modules whose
contributions do not compose (a structural field stated two ways).

Some modules are, by design, alternatives of one element that a chapter compares: ``erp_regions_required`` states the
``region`` of ``erp_regions`` required (chapter 6), and ``erp_positive`` states structural the rule ``positive_amount``
that ``erp_positive_warned`` (chapter 4) and ``erp_rules`` (chapter 10) state operational. A structural field differs
between two alternatives, so they never compose (that is the lesson); every module is installed with every module
that is not its alternative, in two databases. ``erp_customer_pipeline`` (chapter 3) never installs: it shows a
refusal (D126).
"""
from __future__ import annotations

import os
import sys

import pytest

from proto_db import MemoryStorage, ObjectSpace
from proto_db.errors import ProtoValidationError
from proto_db.semantic import semantic

TUTORIAL = os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))),
                        "examples", "tutorial")

#: Every registry module of the tutorials, in an order its dependencies allow, but for the alternatives.
COMMON = ("erp_model", "erp_labels", "erp_crm", "erp_forecast", "erp_unknown", "erp_sales", "erp_pricing",
          "erp_scopes", "erp_actions", "erp_rights", "erp_collectors", "erp_collector_scope", "erp_demo")
#: The two databases: COMMON and the first alternatives, COMMON and the second ones.
VARIANTS = (("erp_rules", "erp_regions", "erp_positive_warned"), ("erp_regions_required", "erp_positive"))
#: The alternatives of one element, which never compose: the first installed, the second refused.
ALTERNATIVES = (("erp_regions", "erp_regions_required"), ("erp_positive_warned", "erp_positive"),
                ("erp_rules", "erp_positive"))
#: The modules a chapter installs to show that they are refused.
REFUSED = ("erp_customer_pipeline",)


@pytest.fixture(autouse=True)
def tutorial_on_path():
    added = TUTORIAL not in sys.path
    if added:
        sys.path.insert(0, TUTORIAL)
    try:
        yield
    finally:
        if added:
            sys.path.remove(TUTORIAL)


def test_every_registry_module_file_is_listed():
    found = {name[:-3] for name in os.listdir(TUTORIAL)
             if name.startswith("erp_") and name.endswith(".py") and name != "erp_app.py"}
    assert found == set(COMMON) | {name for variant in VARIANTS for name in variant} | set(REFUSED)


@pytest.mark.parametrize("variant", (0, 1), ids=("first-alternatives", "second-alternatives"))
def test_every_tutorial_module_installs_into_one_database(variant):
    modules = COMMON + VARIANTS[variant]
    space = ObjectSpace(MemoryStorage())
    try:
        db = space.new_database("erp")
        for name in modules:
            db.run(lambda tr, name=name: tr.install_module(name))
        tr = db.new_transaction()
        try:
            assert set(modules) <= set(tr.installed_modules())
            s = semantic(tr)
            entities = s.catalog()["entities"]
            assert entities["erp.KeyContact"]["supertypes"] == ["erp.Person"]
            assert entities["erp.KeyAccount"]["supertypes"] == ["erp.Company"]
            for type_name in entities:
                s.describe(type_name)
        finally:
            tr.abort()
    finally:
        space.close()


@pytest.mark.parametrize("pair", ALTERNATIVES, ids=lambda pair: "-".join(pair))
def test_the_alternatives_of_one_element_do_not_compose(pair):
    space = ObjectSpace(MemoryStorage())
    try:
        db = space.new_database("erp")
        db.run(lambda tr: tr.install_module("erp_model"))
        db.run(lambda tr: tr.install_module(pair[0]))
        with pytest.raises(ProtoValidationError, match="structural field"):
            db.run(lambda tr: tr.install_module(pair[1]))
    finally:
        space.close()


def test_a_maintained_aggregate_through_a_relation_never_installs():
    space = ObjectSpace(MemoryStorage())
    try:
        db = space.new_database("erp")
        db.run(lambda tr: tr.install_module("erp_model"))
        with pytest.raises(ProtoValidationError, match="would leave the stored value stale"):
            db.run(lambda tr: tr.install_module("erp_customer_pipeline"))
        assert "erp_customer_pipeline" not in db.new_transaction().installed_modules()
    finally:
        space.close()
