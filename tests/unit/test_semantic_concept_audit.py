"""A statement change that alters what a structural rule evaluates is audited over the stored data (Task 22d; spec
section 6.4 as amended, section 11's "nothing stricter takes effect over stored data without an audit"; D74, D77;
E2, P-C).

Catches: a replacement of a defined concept that a structural rule reads accepted while a stored entity breaks the
rule under the new expression (the stored data would violate a rule called structural); a retraction of such a
concept accepted while the rule then judges every stored entity; an audit that evaluates the old expression, or the
version read instead of the composition the transaction commits; a write of the changing transaction itself that is
checked against the old expression only; an audit of a rule at an operational level (it reports, it never refuses);
an evaluation under the root lock.
"""
from __future__ import annotations

from decimal import Decimal

import pytest

from proto_db.errors import ProtoConstraintError, ProtoValidationError
from proto_db.semantic import rules, semantic
from proto_db.storage.memory import MemoryStorage
from proto_db.transactions import ObjectSpace
from tests.support.semantic_statements import accepted, ann, spy_on_evaluation
from tests.unit.semantic_modules import MAPPING
from tests.unit.test_agent_operations import _load

pytestmark = [pytest.mark.timeout(120)]

CUSTOMER = "acme.sales.Customer"
VIP = CUSTOMER + ".vip"
RULE = CUSTOMER + ".no_vip"


def limit_above(amount: int) -> list:
    return [">", ["attr", "credit_limit"], ["const", amount]]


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
def world(db):
    """Bob (credit limit 1000) and Ann (100); the defined concept ``vip`` (a limit above 5000: nobody) and the data
    module rule ``no_vip`` (``vip == false``: a customer without a ``vip`` value breaks it), audited; returns the
    cells and the id of the concept's statement."""
    found = _load(db)
    found["vip"] = accepted(db, "defined_concept", VIP, limit_above(5000))
    extension = db.run(lambda tr: semantic(tr).extend(CUSTOMER, module="limits", elements=[{
        "name": "no_vip", "scope": "entity", "enforced": False, "level": "audited", "meaning": "No customer is a VIP",
        "expression": {"ast": ["==", ["attr", "vip"], ["const", False]]}}]), attribution=ann)
    db.run(lambda tr: semantic(tr).accept(extension), attribution=ann)
    return found


@pytest.fixture
def structural(db, world):
    db.run(lambda tr: semantic(tr).promote(RULE, reason="no VIP customers"), attribution=ann)
    return world


def replace(db, statement_id: str, amount: int) -> str:
    return db.run(lambda tr: semantic(tr).replace(statement_id, limit_above(amount), reason="new threshold"),
                  attribution=ann)


def expression(db) -> list:
    tr = db.new_transaction()
    try:
        entity = semantic(tr).describe(CUSTOMER)
        return next(a for a in entity["attributes"] if a["name"] == "vip")["expression"]["ast"]
    finally:
        tr.abort()


def test_a_replacement_that_breaks_a_structural_rule_over_stored_data_is_refused(db, structural):
    with pytest.raises(ProtoValidationError, match=r"no_vip.*1 stored entity") as refused:
        replace(db, structural["vip"], 500)
    assert structural["bob"].name in str(refused.value)
    assert expression(db) == limit_above(5000)


def test_a_replacement_the_stored_data_satisfies_is_accepted_and_the_rule_binds(db, structural):
    replace(db, structural["vip"], 2000)
    assert expression(db) == limit_above(2000)
    with pytest.raises(ProtoConstraintError, match="no_vip"):
        db.run(lambda tr: semantic(tr).update(structural["ann"], credit_limit=Decimal("3000")))


def test_fixing_the_violators_then_replacing_is_accepted(db, structural):
    db.run(lambda tr: semantic(tr).update(structural["bob"], credit_limit=Decimal("400")))
    replace(db, structural["vip"], 500)
    assert expression(db) == limit_above(500)


def test_retracting_a_concept_a_structural_rule_reads_is_refused(db, structural):
    with pytest.raises(ProtoValidationError, match="no_vip"):
        db.run(lambda tr: semantic(tr).retract(structural["vip"], reason="unused"), attribution=ann)
    assert expression(db) == limit_above(5000)


def test_accepting_a_conflicting_concept_a_structural_rule_reads_is_refused(db, structural):
    """Two concepts of one name in force that disagree are a conflict (spec 4.6): neither composes, so ``vip`` leaves
    the model and the rule no longer holds for any stored customer; the acceptance is audited like a replacement."""
    proposal = db.run(lambda tr: semantic(tr).propose("defined_concept", VIP, limit_above(9000)), attribution=ann)
    with pytest.raises(ProtoValidationError, match=r"no_vip.*2 stored entities"):
        db.run(lambda tr: semantic(tr).accept(proposal), attribution=ann)
    assert expression(db) == limit_above(5000)


def test_a_replacement_over_an_operational_rule_is_accepted_and_reported(db, world):
    replace(db, world["vip"], 500)
    report = db.run(lambda tr: semantic(tr).audit(RULE), attribution=ann)
    assert report["violators"] == [world["bob"].name]


def test_a_write_of_the_replacing_transaction_before_the_replacement_is_checked_at_commit(db, structural):
    def both(tr):
        s = semantic(tr)
        s.update(structural["ann"], credit_limit=Decimal("3000"))    # conforms to the old threshold (5000)
        s.replace(structural["vip"], limit_above(2000), reason="new threshold")
    with pytest.raises(ProtoConstraintError, match="no_vip"):
        db.run(both, attribution=ann)
    assert expression(db) == limit_above(5000)


def test_a_write_of_the_replacing_transaction_after_the_replacement_is_refused(db, structural):
    def both(tr):
        s = semantic(tr)
        s.replace(structural["vip"], limit_above(2000), reason="new threshold")
        s.update(structural["ann"], credit_limit=Decimal("3000"))
    with pytest.raises(ProtoConstraintError, match="no_vip"):
        db.run(both, attribution=ann)


def test_the_audit_evaluates_outside_the_root_lock(db, structural, monkeypatch):
    seen = spy_on_evaluation(monkeypatch)
    replace(db, structural["vip"], 2000)
    assert seen and not any(seen)


def test_a_change_no_structural_rule_reads_runs_no_audit(db, structural, monkeypatch):
    seen = spy_on_evaluation(monkeypatch)
    accepted(db, "definition", VIP, {"en": "A customer with a high credit limit"})
    assert seen == []
    assert rules.effective_level(next(c for c in semantic(db.new_transaction()).catalog()["entities"][CUSTOMER]
                                      ["constraints"] if c["name"] == "no_vip")) == "structural"


# -- fix round 1: one audit over the transaction's final composition ----------------------------------------------

@pytest.mark.parametrize("promote_first", [True, False])
def test_a_promotion_and_a_concept_change_in_one_transaction_are_audited_together(db, world, promote_first):
    """The promotion and the replacement are audited once, over the composition the commit installs, whatever their
    order: the rule becomes structural over the new ``vip``, which Bob (1000 > 500) breaks."""
    def both(tr):
        s = semantic(tr)
        steps = [lambda: s.promote(RULE, reason="no VIP customers"),
                 lambda: s.replace(world["vip"], limit_above(500), reason="new threshold")]
        for step in steps if promote_first else reversed(steps):
            step()
    with pytest.raises(ProtoValidationError, match=r"no_vip.*1 violator"):
        db.run(both, attribution=ann)
    assert expression(db) == limit_above(5000)
    assert level(db) == "audited"


@pytest.mark.parametrize("promote_first", [True, False])
def test_a_promotion_and_a_concept_change_that_together_hold_are_accepted(db, world, promote_first):
    def both(tr):
        s = semantic(tr)
        steps = [lambda: s.promote(RULE, reason="no VIP customers"),
                 lambda: s.replace(world["vip"], limit_above(2000), reason="new threshold")]
        for step in steps if promote_first else reversed(steps):
            step()
    db.run(both, attribution=ann)
    assert expression(db) == limit_above(2000) and level(db) == "structural"


def test_a_replacement_that_fixes_the_concept_lets_a_promotion_through_in_one_transaction(db, world):
    """Order cannot matter: the promotion alone would be refused under ``vip`` = above 500, but the same transaction
    restores a threshold nobody exceeds, and the final composition is what is audited."""
    replace(db, world["vip"], 500)                       # operational: accepted, Bob reported

    def both(tr):
        s = semantic(tr)
        current = s.statements(subject=VIP, kind="defined_concept", status="accepted")[-1]["id"]
        s.promote(RULE, reason="no VIP customers")
        s.replace(current, limit_above(2000), reason="new threshold")
    db.run(both, attribution=ann)
    assert level(db) == "structural"


def level(db) -> str:
    tr = db.new_transaction()
    try:
        return next(c for c in semantic(tr).describe(CUSTOMER)["constraints"] if c["name"] == "no_vip")["level"]
    finally:
        tr.abort()


def test_describe_states_every_rule_level_structural_included(db, structural):
    assert level(db) == "structural"


def test_retracting_a_concept_any_rule_reads_is_refused_naming_the_rule(db, world):
    with pytest.raises(ProtoValidationError, match=r"no_vip.*change or retract the rule first"):
        db.run(lambda tr: semantic(tr).retract(world["vip"], reason="unused"), attribution=ann)


# -- follow-up: the relationship branch, a reclassification, an install -------------------------------------------

def test_a_concept_change_is_audited_over_the_atoms_of_a_relationship(space):
    """The audit's relationship branch: ``acme_rel_small`` makes ``small`` (a defined concept of ``acme.rel.Lot``)
    structural on the atoms; a replacement that a stored atom breaks is refused, one the atoms satisfy is accepted."""
    db = space.new_database("rel")
    db.run(lambda tr: tr.install_module("acme_rel_base"))
    good, depot = db.run(lambda tr: (semantic(tr).create("acme.rel.Good", name="g"),
                                     semantic(tr).create("acme.rel.Depot", name="d")))
    db.run(lambda tr: semantic(tr).relate("acme.rel.Lot", good=good, depot=depot, qty=3))
    small = accepted(db, "defined_concept", "acme.rel.Lot.small", ["<", ["attr", "qty"], ["const", 10]])
    db.run(lambda tr: tr.install_module("acme_rel_small"), attribution=ann)
    with pytest.raises(ProtoValidationError, match=r"small_only.*1 stored entity"):
        db.run(lambda tr: semantic(tr).replace(small, ["<", ["attr", "qty"], ["const", 2]], reason="smaller"),
               attribution=ann)
    db.run(lambda tr: semantic(tr).replace(small, ["<", ["attr", "qty"], ["const", 5]], reason="smaller"),
           attribution=ann)


@pytest.mark.parametrize("reclassify_first", [True, False])
def test_a_violating_entity_reclassified_into_the_type_and_a_promotion_in_one_transaction_are_refused(
        space, reclassify_first):
    """The promotion's audit reads the version the transaction started from; the entity the same transaction
    reclassifies into the rule's type (an ``acme.rc.U`` without a ``label`` becoming an ``acme.rc.S``, a subtype of
    ``acme.rc.T``) is one of its own writes, checked by the commit against the rule it makes structural."""
    db = space.new_database("rc")
    db.run(lambda tr: tr.install_module("acme_reclass"))
    db.run(lambda tr: semantic(tr).create("acme.rc.T", label="a"))
    u = db.run(lambda tr: semantic(tr).create("acme.rc.U", x=1))
    extension = db.run(lambda tr: semantic(tr).extend("acme.rc.T", module="labels", elements=[{
        "name": "labelled", "scope": "entity", "enforced": False, "level": "audited", "meaning": "A T has a label",
        "expression": {"ast": ["not", ["is_missing", ["attr", "label"]]]}}]), attribution=ann)
    db.run(lambda tr: semantic(tr).accept(extension), attribution=ann)

    def both(tr):
        s = semantic(tr)
        steps = [lambda: s.reclassify(u, "acme.rc.S"), lambda: s.promote("acme.rc.T.labelled", reason="labelled")]
        for step in steps if reclassify_first else reversed(steps):
            step()
    with pytest.raises(ProtoConstraintError, match="invariant labelled"):
        db.run(both, attribution=ann)
    tr = db.new_transaction()
    try:
        rule = next(c for c in semantic(tr).describe("acme.rc.T")["constraints"] if c["name"] == "labelled")
        assert rule["level"] == "audited"
    finally:
        tr.abort()


@pytest.mark.parametrize("install_first", [True, False])
def test_an_install_adding_a_structural_rule_and_a_change_of_the_concept_it_reads_are_refused(
        db, world, install_first):
    """``acme_vip_rule`` adds the structural ``not vip`` to the stored customers: alone it holds (nobody is a VIP
    above 5000); with the replacement of ``vip`` (above 500: Bob) in the same transaction, in either order, it would
    not, so the commit's audit over the final composition refuses."""
    def both(tr):
        s = semantic(tr)
        steps = [lambda: tr.install_module("acme_vip_rule"),
                 lambda: s.replace(world["vip"], limit_above(500), reason="new threshold")]
        for step in steps if install_first else reversed(steps):
            step()
    with pytest.raises(ProtoValidationError, match=r"installed_no_vip.*1 violator") as refused:
        db.run(both, attribution=ann)
    message = str(refused.value)               # an install added the rule; nothing was promoted (Task 22d minor)
    assert "which this transaction adds" in message and "promot" not in message
    assert expression(db) == limit_above(5000)
    db.run(lambda tr: tr.install_module("acme_vip_rule"), attribution=ann)     # alone, it holds
