"""Promotion of an operational rule to structural, and of a field to required: a ``tighten`` migration (phase 5;
evolving semantic model spec sections 6.4 and 7.1; Task 17; D77, D78).

Catches: a promotion accepted while a stored entity violates the rule, or while an exception to it is in force (the
stored entities would not satisfy a structural rule); a promotion that does not make the rule refuse commits; a
promotion written as anything but a proposal and its acceptance in one commit; a promotion whose audit evaluates the
rule under the root lock (P-C); an acceptance of a ``tighten`` declared separately that skips the audit; an agent
that promotes (agents only propose, spec 4.8); a violating write of the promoting transaction itself that the audit
(which reads the version the transaction started from) does not see and the commit does not refuse; a field made
required while an entity lacks it, including an entity reclassified into the type from a cell of another type.
"""
from __future__ import annotations

from decimal import Decimal

import pytest

from proto_db.errors import ProtoConstraintError, ProtoValidationError
from proto_db.refusals import REFUSALS, refusal
from proto_db.semantic import rules, semantic
from proto_db.storage.memory import MemoryStorage
from proto_db.transactions import ObjectSpace
from tests.support.semantic_statements import accepted, ann, renamed, spy_on_evaluation, zero_priced
from tests.unit.semantic_modules import MAPPING
from tests.unit.test_agent_operations import _load

pytestmark = [pytest.mark.timeout(120)]

RULE = "acme.catalog.Product.positive_price"
PRICE = "acme.catalog.Product.list_price"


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
    database.run(lambda tr: tr.install_module("acme_rules"))
    return database


@pytest.fixture
def cells(db):
    return _load(db)


@pytest.fixture
def rc(space):
    database = space.new_database("rc")
    database.run(lambda tr: tr.install_module("acme_reclass"))
    return database


def promote(db, subject: str = RULE, attribution=ann):
    return db.run(lambda tr: semantic(tr).promote(subject, reason="clean"), attribution=attribution)


def constraint(db, type_name: str, name: str) -> dict:
    return next(c for c in semantic(db.new_transaction()).catalog()["entities"][type_name]["constraints"]
                if c["name"] == name)


# -- the brief's tests ---------------------------------------------------------------------------------------------

def test_promotion_is_refused_while_a_violation_exists(db, cells):
    zero_priced(db, 1)
    with pytest.raises(ProtoValidationError, match="1 violator") as caught:
        db.run(lambda tr: semantic(tr).promote("acme.catalog.Product.positive_price", reason="clean"), attribution=ann)
    assert refusal(caught.value)["code"] == "rule.promotion_refused"          # its own code and hint (D142)
    assert refusal(caught.value)["rule"] == "acme.catalog.Product.positive_price"
    assert refusal(caught.value)["hint"] == REFUSALS["rule.promotion_refused"].hint


def test_promotion_is_refused_while_an_exception_is_in_force(db, cells):
    accepted(db, "rule_exception", "acme.catalog.Product.positive_price", (cells["widget"].name, "legacy"))
    with pytest.raises(ProtoValidationError, match="1 exception") as caught:
        db.run(lambda tr: semantic(tr).promote("acme.catalog.Product.positive_price", reason="clean"), attribution=ann)
    assert refusal(caught.value)["code"] == "rule.promotion_refused"


def test_after_promotion_the_rule_refuses_commits(db, cells):
    db.run(lambda tr: semantic(tr).promote("acme.catalog.Product.positive_price", reason="clean"), attribution=ann)
    with pytest.raises(ProtoConstraintError):
        db.run(lambda tr: semantic(tr).update(cells["widget"], list_price=Decimal("0")))


def test_promotion_writes_a_proposal_and_its_acceptance(db):
    db.run(lambda tr: semantic(tr).promote("acme.catalog.Product.positive_price", reason="clean"), attribution=ann)
    [p, a] = sorted(semantic(db.new_transaction()).statements(kind="migration"), key=lambda st: st["sequence"])
    assert (p["status"], a["status"], a["supersedes"], a["transaction"]) == ("proposed", "accepted", p["id"], p["transaction"])


def test_promotion_audit_runs_outside_the_root_lock(db, cells, monkeypatch):
    seen = spy_on_evaluation(monkeypatch)
    db.run(lambda tr: semantic(tr).promote("acme.catalog.Product.positive_price", reason="clean"), attribution=ann)
    assert seen and not any(seen)


# -- what the promotion composes and writes ---------------------------------------------------------------------------

def test_the_promoted_rule_is_structural_with_no_level(db, cells):
    promote(db)
    composed = constraint(db, "acme.catalog.Product", "positive_price")
    assert "level" not in composed and rules.effective_level(composed) == "structural"
    [p, a] = sorted(semantic(db.new_transaction()).statements(kind="migration"), key=lambda st: st["sequence"])
    assert a["sequence"] == p["sequence"] + 1
    assert (a["value"]["op"], a["value"]["from"]["enforced"], a["value"]["from"]["level"]) == \
        ("tighten", False, "audited")
    assert rules.effective_level(a["value"]["to"]) == "structural" and "level" not in a["value"]["to"]


def test_the_promotion_stores_its_audit_report_in_the_same_commit(db, cells):
    base = db.history()[0].version
    promote(db)
    report = semantic(db.new_transaction()).reports()[RULE]
    assert (report["version"], report["checked"], report["conforming"], report["violators"]) == (base, 2, 2, [])
    assert db.history()[0].version == base + 1          # the audit, the proposal and the acceptance: one commit


def test_a_structural_rule_admits_no_exception_after_promotion(db, cells):
    promote(db)
    with pytest.raises(ProtoValidationError, match="structural"):
        accepted(db, "rule_exception", RULE, (cells["widget"].name, "legacy"))


def test_a_structural_rule_is_not_promoted_again(db, cells):
    promote(db)
    with pytest.raises(ProtoValidationError):
        promote(db)


def test_an_agent_cannot_promote(db, cells):
    with pytest.raises(ProtoValidationError, match="acceptance policy"):
        promote(db, attribution={"agent": "claude", "on_behalf_of": "ann"})
    assert semantic(db.new_transaction()).statements(kind="migration") == []


def test_accepting_a_declared_tighten_runs_the_audit(db, cells):
    """A ``tighten`` proposed on its own (an agent may propose one) is audited by the transaction that accepts it."""
    proposal = db.run(lambda tr: semantic(tr).declare_migration("tighten", RULE, to={"enforced": True}),
                      attribution={"agent": "claude", "on_behalf_of": "ann"})
    zero_priced(db, 1)
    with pytest.raises(ProtoValidationError, match="1 violator"):
        db.run(lambda tr: semantic(tr).accept(proposal), attribution=ann)
    assert rules.effective_level(constraint(db, "acme.catalog.Product", "positive_price")) == "audited"


def test_an_agent_proposes_a_tighten_and_a_person_accepts_it(db, cells):
    proposal = db.run(lambda tr: semantic(tr).declare_migration("tighten", RULE, to={"enforced": True}),
                      attribution={"agent": "claude", "on_behalf_of": "ann"})
    db.run(lambda tr: semantic(tr).accept(proposal), attribution=ann)
    assert rules.effective_level(constraint(db, "acme.catalog.Product", "positive_price")) == "structural"
    assert semantic(db.new_transaction()).reports()[RULE]["violators"] == []


def test_a_tighten_only_tightens(db, cells):
    with pytest.raises(ProtoValidationError, match="tighter"):
        db.run(lambda tr: semantic(tr).declare_migration("tighten", "acme.catalog.Product.name",
                                                         to={"required": True}), attribution=ann)
    with pytest.raises(ProtoValidationError, match="tighter"):
        db.run(lambda tr: semantic(tr).declare_migration("tighten", RULE, to={"enforced": False}), attribution=ann)


def test_retracting_the_only_exception_and_promoting_in_one_transaction_is_refused(db, cells):
    """Review C1 (the reviewer's probe): the audit reads the version the transaction started from, where the exception
    exempts the violator, so retracting it in the same transaction must not let the promotion through."""
    [bad] = zero_priced(db, 1)
    exception = accepted(db, "rule_exception", RULE, (bad, "legacy"))

    def go(tr):
        s = semantic(tr)
        s.retract(exception, reason="cleanup")
        s.promote(RULE, reason="clean")
    with pytest.raises(ProtoValidationError, match="1 exception"):
        db.run(go, attribution=ann)
    tr = db.new_transaction()
    assert rules.effective_level(constraint(db, "acme.catalog.Product", "positive_price")) == "audited"
    assert tr.get_mutable(bad)._own_probe("list_price") == Decimal("0")


def test_accepting_a_tighten_while_retracting_the_only_exception_is_refused(db, cells):
    [bad] = zero_priced(db, 1)
    exception = accepted(db, "rule_exception", RULE, (bad, "legacy"))
    proposal = db.run(lambda tr: semantic(tr).declare_migration("tighten", RULE, to={"enforced": True}),
                      attribution={"agent": "claude", "on_behalf_of": "ann"})

    def go(tr):
        s = semantic(tr)
        s.retract(exception, reason="cleanup")
        s.accept(proposal)
    with pytest.raises(ProtoValidationError, match="1 violator"):
        db.run(go, attribution=ann)
    assert rules.effective_level(constraint(db, "acme.catalog.Product", "positive_price")) == "audited"


def test_an_exempted_entity_that_conforms_still_blocks_promotion_until_the_exception_is_retracted(db, cells):
    exception = accepted(db, "rule_exception", RULE, (cells["widget"].name, "legacy"))
    db.run(lambda tr: semantic(tr).retract(exception, reason="resolved"), attribution=ann)
    promote(db)
    assert rules.effective_level(constraint(db, "acme.catalog.Product", "positive_price")) == "structural"


def test_a_violation_written_by_the_promoting_transaction_is_refused_at_commit(db, cells):
    """The audit reads the version the transaction started from; the transaction's own earlier write is checked by
    the commit, against the promoted rule."""
    def write_then_promote(tr):
        s = semantic(tr)
        s.update(cells["gadget"], list_price=Decimal("0"))
        s.promote(RULE, reason="clean")
    with pytest.raises(ProtoConstraintError, match="positive_price"):
        db.run(write_then_promote, attribution=ann)
    assert rules.effective_level(constraint(db, "acme.catalog.Product", "positive_price")) == "audited"


def test_a_violation_written_after_the_promotion_in_the_same_transaction_is_refused(db, cells):
    def promote_then_write(tr):
        s = semantic(tr)
        s.promote(RULE, reason="clean")
        s.update(cells["gadget"], list_price=Decimal("0"))
    with pytest.raises(ProtoConstraintError, match="positive_price"):
        db.run(promote_then_write, attribution=ann)


def test_a_promoted_rule_over_a_renamed_field_refuses_commits(db, cells):
    """The rule reads ``list_price``, renamed ``price`` (D78): a write that changes the value of a record already
    stored under the new key changes an operand of the now structural rule, which is checked (the operands of an
    invariant are compared under every key the element may be stored under)."""
    renamed(db, PRICE, "price")
    db.run(lambda tr: semantic(tr).update(cells["widget"], price=Decimal("11")))   # now stored under "price"
    promote(db)
    with pytest.raises(ProtoConstraintError, match="positive_price"):
        db.run(lambda tr: semantic(tr).update(cells["widget"], price=Decimal("0")))


def test_promotion_needs_a_reason(db, cells):
    with pytest.raises(ProtoValidationError, match="reason"):
        db.run(lambda tr: semantic(tr).promote(RULE, reason=""), attribution=ann)


def test_an_unknown_rule_is_not_promoted(db, cells):
    with pytest.raises(ProtoValidationError):
        promote(db, "acme.catalog.Product.no_such_rule")


# -- a field made required ------------------------------------------------------------------------------------------

def test_a_field_promotion_is_refused_while_an_entity_lacks_it(db, cells):
    db.run(lambda tr: semantic(tr).create("acme.catalog.Product", name="unpriced", company=cells["company"]))
    with pytest.raises(ProtoValidationError, match="1 violator"):
        promote(db, PRICE)


def test_a_field_promotion_makes_the_field_required(db, cells):
    promote(db, PRICE)
    with pytest.raises(ProtoValidationError, match="list_price"):
        db.run(lambda tr: semantic(tr).create("acme.catalog.Product", name="unpriced", company=cells["company"]))
    db.run(lambda tr: semantic(tr).create("acme.catalog.Product", name="priced", list_price=Decimal("1"),
                                          company=cells["company"]))
    [a] = semantic(db.new_transaction()).statements(kind="migration", status="accepted")
    assert (a["value"]["op"], a["value"]["to"]["required"]) == ("tighten", True)


def test_a_field_promotion_sees_an_entity_reclassified_from_another_cell_type(rc):
    """An ``acme.rc.U`` reclassified as an ``acme.rc.S`` (a subtype of ``T`` and ``U``) lives in a cell named for
    ``U``: making ``T.label`` required must find it."""
    rc.run(lambda tr: semantic(tr).create("acme.rc.T", label="a"))
    u = rc.run(lambda tr: semantic(tr).create("acme.rc.U", x=1))
    rc.run(lambda tr: semantic(tr).reclassify(u, "acme.rc.S"))
    with pytest.raises(ProtoValidationError, match="1 violator"):
        promote(rc, "acme.rc.T.label")


def test_a_field_written_without_value_by_the_promoting_transaction_is_refused_at_commit(db, cells):
    def create_then_promote(tr):
        s = semantic(tr)
        s.create("acme.catalog.Product", name="unpriced", company=cells["company"])
        s.promote(PRICE, reason="clean")
    with pytest.raises(ProtoConstraintError, match="list_price"):
        db.run(create_then_promote, attribution=ann)
