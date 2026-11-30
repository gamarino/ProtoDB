"""Audits, reports about one version, query caveats and model examples (phase 4; spec sections 6.3 and 6.4; Task 13;
D77).

Catches: an audit that misses or double-counts an entity (subtypes, exemptions) or whose sample is unbounded; a report
that is not reproducible from the version it names (a "current compliance"); an audit that does not conflict with a
concurrent new entity (it would describe a version that is gone); an audit run under the root lock or one that records
preconditions through its evaluation; a structural or unknown rule audited; a describe that shows a stale or
unversioned report; a query that returns the sum of an attribute a rule reads without the caveat, or one that
reports a caveat for a rule that does not read the attribute; examples that are stored lossy or that a misbehaving
one passes; an agent answer that shows a violator or a rule over a withheld attribute.
"""
from __future__ import annotations

from decimal import Decimal

import pytest

from proto_db.errors import ProtoConflictError, ProtoUserError, ProtoValidationError
from proto_db.semantic import rules, semantic
from proto_db.semantic.rules import REPORT_SAMPLE
from proto_db.agent import operations
from proto_db.storage.memory import MemoryStorage
from proto_db.transactions import ObjectSpace
from tests.support.semantic_statements import accepted, spy_on_evaluation, zero_priced
from tests.unit.semantic_modules import MAPPING
from tests.unit.test_agent_operations import _load

pytestmark = [pytest.mark.timeout(120)]

RULE = "acme.catalog.Product.positive_price"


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
def examples_db(space):
    database = space.new_database("examples")
    database.run(lambda tr: tr.install_module("acme_sales"))
    database.run(lambda tr: tr.install_module("acme_examples"))
    return database


def test_an_audit_counts_and_samples(db, cells):
    zero_priced(db, 25)                              # 25 products with list_price 0, plus widget and gadget
    report = db.run(lambda tr: semantic(tr).audit(RULE))
    assert (report["checked"], report["conforming"], report["exempted"]) == (27, 2, 0)
    assert len(report["violators"]) == REPORT_SAMPLE == 20
    assert report["violators"] == sorted(report["violators"])
    assert report["kind"] == "audit" and report["rule"] == RULE


def test_an_audit_skips_exempted_entities_and_counts_them(db, cells):
    names = zero_priced(db, 3)
    accepted(db, "rule_exception", RULE, (names[0], "a free sample"))
    report = db.run(lambda tr: semantic(tr).audit(RULE))
    assert (report["checked"], report["conforming"], report["exempted"]) == (4, 2, 1)
    assert names[0] not in report["violators"] and len(report["violators"]) == 2


def test_a_report_is_reproducible_at_its_version(db, cells):
    zero_priced(db, 3)
    report = db.run(lambda tr: semantic(tr).audit(RULE))
    zero_priced(db, 4)
    entry = next(e for e in db.history() if e.version == report["version"])
    assert rules.audit_at(db.snapshot_at(entry), RULE) == report
    assert rules.audit_at(db.snapshot_at(db.history()[0]), RULE)["checked"] == 9      # the latest version: 2 + 3 + 4


def test_the_audit_is_stored_and_replaced_by_the_next_one(db, cells):
    first = db.run(lambda tr: semantic(tr).audit(RULE))
    assert semantic(db.snapshot_at(db.history()[0])).reports() == {RULE: first}
    zero_priced(db, 1)
    second = db.run(lambda tr: semantic(tr).audit(RULE))
    latest = semantic(db.snapshot_at(db.history()[0])).reports()
    assert latest == {RULE: second} and second["version"] > first["version"]
    assert latest[RULE]["violators"] and not first["violators"]


def test_an_audit_conflicts_with_a_concurrent_new_entity(db, cells):
    a = db.new_transaction()
    semantic(a).audit(RULE)
    zero_priced(db, 1)
    with pytest.raises(ProtoConflictError):
        a.commit()


def test_two_audits_of_one_rule_conflict_and_of_two_rules_do_not(db, cells):
    a, b = db.new_transaction(), db.new_transaction()
    semantic(a).audit(RULE)
    semantic(b).audit(RULE)
    a.commit()
    with pytest.raises(ProtoConflictError):
        b.commit()
    c, d = db.new_transaction(), db.new_transaction()
    semantic(c).audit(RULE)
    semantic(d).audit("acme.sales.Customer.limit_cap")
    c.commit()
    d.commit()
    assert set(semantic(db.snapshot_at(db.history()[0])).reports()) == {RULE, "acme.sales.Customer.limit_cap"}


def test_an_audit_runs_outside_the_root_lock_and_records_no_precondition_through_its_evaluation(db, cells, monkeypatch):
    seen = spy_on_evaluation(monkeypatch)
    tr = db.new_transaction()
    try:
        before = len(tr._read_log.preconditions())
        semantic(tr).audit(RULE)
        recorded = len(tr._read_log.preconditions()) - before
    finally:
        tr.abort()
    assert seen == [False] * 2
    assert recorded == 1 + 2 + 1            # the cell names, the two products, the report key (root absent: ROOT)


def test_an_audit_of_a_structural_unknown_or_unauditable_rule_is_refused(db, cells):
    for bad in ("acme.sales.Customer.nonexistent", "acme.sales.Nothing.rule", "nodots"):
        with pytest.raises(ProtoValidationError, match="holds no rule"):
            db.run(lambda tr, bad=bad: semantic(tr).audit(bad))
    structural = next(c for c in semantic(db.new_transaction()).describe("acme.sales.Customer")["constraints"]
                      if rules.effective_level(c) == "structural")
    with pytest.raises(ProtoValidationError, match="structural"):
        db.run(lambda tr: semantic(tr).audit(f"acme.sales.Customer.{structural['name']}"))


def test_an_audit_in_a_read_only_session_is_refused(db, cells):
    with pytest.raises(ProtoUserError):
        semantic(db.snapshot_at(db.history()[0])).audit(RULE)


def test_describe_shows_the_latest_report_and_its_version(db):
    report = db.run(lambda tr: semantic(tr).audit(RULE))
    assert semantic(db.new_transaction()).describe("acme.catalog.Product")["reports"]["positive_price"] == report
    assert "reports" not in semantic(db.new_transaction()).describe("acme.sales.Customer")


def test_query_caveats_name_the_rule_its_level_and_report(db, cells):
    answer = operations.query(db, {"from": ["via", ["cell", cells["company"].name], "products"],
                                   "aggregate": ["sum", ["attr", "list_price"]]})
    assert answer["caveats"] == [{"kind": "rule", "rule": RULE, "level": "audited", "report": None,
                                  "paths": ["/aggregate/1"]}]
    report = db.run(lambda tr: semantic(tr).audit(RULE))
    again = operations.query(db, {"from": ["via", ["cell", cells["company"].name], "products"],
                                  "aggregate": ["sum", ["attr", "list_price"]]})
    assert again["caveats"][0]["report"]["version"] == report["version"]


def test_a_query_that_reads_no_attribute_of_a_rule_has_no_caveat(db, cells):
    answer = operations.query(db, {"from": ["via", ["cell", cells["company"].name], "products"],
                                   "aggregate": ["count"], "where": ["==", ["attr", "name"], ["const", "widget"]]})
    assert "caveats" not in answer


def test_caveats_point_at_each_term_that_reads_the_attribute(db, cells):
    tree = {"from": ["via", ["cell", cells["company"].name], "products"],
            "where": ["and", [">", ["attr", "list_price"], ["const", 0]], ["==", ["attr", "name"], ["const", "x"]]],
            "group_by": [["attr", "list_price"]], "aggregate": ["count"]}
    caveats = semantic(db.new_transaction()).query(tree)["caveats"]
    assert [c["rule"] for c in caveats] == [RULE]
    assert caveats[0]["paths"] == ["/where/1/1", "/group_by/0"]


def test_verify_model_reports_an_example_that_misbehaves(examples_db):
    assert semantic(examples_db.new_transaction()).verify_model() == \
        [{"rule": RULE, "example": {"list_price": Decimal("0")}, "expected": "conforming", "got": False}]


def test_a_model_without_examples_verifies_clean(db):
    assert semantic(db.new_transaction()).verify_model() == []


def test_an_agent_describe_shows_reports_but_not_those_of_a_rule_over_a_withheld_attribute(space):
    database = space.new_database("secret")
    for module in ("acme_sales", "acme_rules"):
        database.run(lambda tr, module=module: tr.install_module(module))
    world = _load(database)
    database.run(lambda tr: semantic(tr).update(world["bob"], credit_limit=Decimal("9000")))
    for rule in (RULE, "acme.sales.Customer.limit_cap"):
        assert database.run(lambda tr, rule=rule: semantic(tr).audit(rule))["rule"] == rule
    assert semantic(database.new_transaction()).describe("acme.sales.Customer")["reports"]["limit_cap"]["violators"]
    database.run(lambda tr: tr.install_module("acme_tighten"))          # credit_limit becomes secret
    shown = operations.describe(database, "acme.sales.Customer")
    assert "reports" not in shown
    assert "reports" in operations.describe(database, "acme.catalog.Product")
    assert "reports" not in operations.describe(database, "acme.sales.Customer", baseline=True)
