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
from proto_db.semantic import migrations, rules, semantic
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


# -- fix round 1 ----------------------------------------------------------------------------------------------------

def test_an_audit_in_a_writing_transaction_describes_the_version_it_read_only(db, cells):
    """I1: the pending write is not in the report, so audit_at of the read version reproduces it exactly."""
    def build(tr):
        s = semantic(tr)
        company = next(name for name in tr.mutable_names() if name.startswith("acme.core.Company#"))
        s.create("acme.catalog.Product", name="free", list_price=Decimal("0"), company=type(cells["company"])(company))
        return s.audit(RULE)
    report = db.run(build)
    assert (report["checked"], report["conforming"], report["violators"]) == (2, 2, [])
    entry = next(e for e in db.history() if e.version == report["version"])
    assert rules.audit_at(db.snapshot_at(entry), RULE) == report
    assert semantic(db.snapshot_at(db.history()[0])).reports()[RULE] == report


def test_an_audit_ignores_the_pending_statements_of_its_transaction(db, cells):
    names = zero_priced(db, 1)

    def build(tr):
        s = semantic(tr)
        s.accept(s.propose("rule_exception", RULE, (names[0], "pending")))
        return s.audit(RULE)
    report = db.run(build, attribution={"agent": "ann"})
    assert report["exempted"] == 0 and report["violators"] == names


def test_an_audit_covers_the_cells_of_subtypes(db):
    db.run(lambda tr: tr.install_module("acme_rush"))
    model = semantic(db.new_transaction()).catalog()
    names = ["acme.sales.Order#1", "acme.sales.RushOrder#2", "acme.sales.Customer#3"]
    prefixes = migrations._family(model, "acme.sales.Order")[0]     # the cells an audit reads (Task 17)
    assert list(migrations.family_cells(names, prefixes)) == ["acme.sales.Order#1", "acme.sales.RushOrder#2"]


def test_a_concurrent_update_of_an_audited_cell_conflicts_the_audit(db, cells):
    a = db.new_transaction()
    semantic(a).audit(RULE)
    db.run(lambda tr: semantic(tr).update(cells["widget"], list_price=Decimal("0")))
    with pytest.raises(ProtoConflictError):
        a.commit()


def _far(enforced_key: dict) -> dict:
    return {"modules": {}, "module_set": [], "entities": {"t.T": {
        "type_name": "t.T", "attributes": [{"name": "other", "target": "t.T", "cardinality": "0..1"},
                                           {"name": "n", "value_type": "int"}],
        "constraints": [{"name": "far", "scope": "entity", "meaning": "The other one is positive",
                         "expression": {"ast": [">", ["attr", "other", "n"], ["const", 0]]}, **enforced_key}]}}}


def test_caveats_never_present_an_unchecked_rule_as_checked():
    tree = {"from": ["root", "x"], "where": ["==", ["attr", "other"], ["const", None]]}
    [caveat] = rules.query_caveats(_far({"enforced": False, "level": "warned"}), ["t.T"], tree, dict, dict)
    assert caveat["level"] == "described" and caveat["paths"] == ["/where/1"]
    [caveat] = rules.query_caveats(_far({}), ["t.T"], tree, dict, dict)       # enforced, yet this revision cannot enforce it
    assert caveat["level"] == "described"


def test_caveats_follow_aggregates_and_roles_to_the_type_they_read(db, cells):
    lines = semantic(db.new_transaction()).query(
        {"from": ["via", ["cell", cells["orders"][0].name], "lines"],
         "aggregate": ["sum", ["attr", "product", "list_price"]]})
    assert [(c["rule"], c["paths"]) for c in lines["caveats"]] == [(RULE, ["/aggregate/1"])]
    model = semantic(db.new_transaction()).catalog()
    tree = {"from": ["root", "x"], "where": [">", ["sum", "products", ["attr", "list_price"]], ["const", 0]]}
    [caveat] = rules.query_caveats(model, ["acme.core.Company"], tree, dict, dict)
    assert (caveat["rule"], caveat["paths"]) == (RULE, ["/where/1/2"])
    via = {"from": ["root", "x"], "group_by": [["sum", ["via", ["self"], "products"], ["attr", "list_price"]]]}
    assert [c["paths"] for c in rules.query_caveats(model, ["acme.core.Company"], via, dict, dict)] == [["/group_by/0/2"]]
    assert rules.query_caveats(model, ["acme.core.Company"],
                               {"from": ["root", "x"], "where": [">", ["attr", "name"], ["const", "a"]]}, dict,
                               dict) == []


def test_an_agent_query_drops_the_caveat_of_a_rule_that_reads_a_withheld_attribute(space):
    database = space.new_database("secret2")
    for module in ("acme_sales", "acme_rules", "acme_tighten"):
        database.run(lambda tr, module=module: tr.install_module(module))
    world = _load(database)
    answer = operations.query(database, {"from": ["via", ["cell", world["company"].name], "products"],
                                         "aggregate": ["sum", ["attr", "list_price"]]})
    assert [c["rule"] for c in answer["caveats"]] == [RULE]
    policy = operations._Strictest(operations._Withholding(semantic(database.new_transaction()).catalog()))
    assert policy.rule_withheld("acme.sales.Customer.limit_cap") and not policy.rule_withheld(RULE)
    assert operations._caveats([{"rule": "acme.sales.Customer.limit_cap"}, {"rule": RULE}], policy) == [{"rule": RULE}]


# -- what a write found outlives the commit report (Task 22k, ruling 1, D99) --------------------------------------

def _caveat(db, cells):
    answer = operations.query(db, {"from": ["via", ["cell", cells["company"].name], "products"],
                                   "aggregate": ["sum", ["attr", "list_price"]]})
    [caveat] = answer["caveats"]
    return caveat


def _touch_customer(db, cells):
    db.run(lambda tr: semantic(tr).update(cells["bob"], name="Bob B."))


def _latest(db):
    return semantic(db.snapshot_at(db.history()[0]))


def zero_priced_in(tr, company):
    """Create, in ``tr``, one product of ``company`` that breaks the rule (no read of the cell names)."""
    semantic(tr).create("acme.catalog.Product", name="free", list_price=Decimal("0"), company=company)


def test_a_caveat_carries_a_violation_a_write_recorded_after_later_commits(db, cells):
    """The learner's scenario: a load commit violates a checked rule and later commits violate nothing; the caveat
    must not read as "never audited, nothing known" while the database recorded the violation."""
    names = zero_priced(db, 2)
    written = db.history()[0].version
    _touch_customer(db, cells)
    _touch_customer(db, cells)
    assert _latest(db).commit_report() == []                    # the per-commit report moved on
    caveat = _caveat(db, cells)
    assert caveat["report"] is None                             # never audited: still true
    found = caveat["write_report"]
    assert (found["kind"], found["version"], found["checked"], found["conforming"]) == ("commit", written, 2, 0)
    assert found["violators"] == sorted(names)
    assert _latest(db).write_reports() == {RULE: found}
    described = semantic(db.new_transaction()).describe("acme.catalog.Product")
    assert described["write_reports"] == {"positive_price": found} and "reports" not in described


def test_an_audit_clears_the_write_report_and_a_later_violating_write_sets_it_again(db, cells):
    zero_priced(db, 1)
    audit = db.run(lambda tr: semantic(tr).audit(RULE))
    caveat = _caveat(db, cells)
    assert caveat["report"] == audit and "write_report" not in caveat   # the audit checked everything, later
    assert _latest(db).write_reports() == {}
    _touch_customer(db, cells)                                  # a commit that violates nothing changes nothing
    zero_priced(db, 1)
    caveat = _caveat(db, cells)
    assert caveat["report"] == audit                            # the exhaustive audit is kept
    assert caveat["write_report"]["version"] == db.history()[0].version > audit["version"]


def test_a_transaction_that_audits_and_violates_keeps_both(db, cells):
    def both(tr):
        zero_priced_in(tr, cells["company"])
        return semantic(tr).audit(RULE)
    audit = db.run(both)
    assert _latest(db).reports() == {RULE: audit}
    found = _latest(db).write_reports()[RULE]
    assert found["version"] == db.history()[0].version == audit["version"] + 1


def test_two_concurrent_violating_writes_do_not_conflict_and_the_later_version_is_kept(db, cells):
    other = db.run(lambda tr: semantic(tr).create("acme.core.Company", name="Other"))
    a, b = db.new_transaction(), db.new_transaction()
    zero_priced_in(a, cells["company"])
    zero_priced_in(b, other)                    # another company: the two writes share no cell
    a.commit()
    b.commit()
    found = _latest(db).write_reports()[RULE]
    assert found["version"] == db.history()[0].version and found["checked"] == 1


def test_an_agent_never_sees_the_write_report_of_a_rule_over_a_withheld_attribute(space):
    database = space.new_database("secret3")
    for module in ("acme_sales", "acme_rules"):
        database.run(lambda tr, module=module: tr.install_module(module))
    world = _load(database)
    database.run(lambda tr: semantic(tr).update(world["bob"], credit_limit=Decimal("9000")))
    assert semantic(database.new_transaction()).describe("acme.sales.Customer")["write_reports"]["limit_cap"]
    database.run(lambda tr: tr.install_module("acme_tighten"))          # credit_limit becomes secret
    answer = operations.describe(database, "acme.sales.Customer")
    assert "write_reports" not in answer and "reports" not in answer
    assert "write_reports" not in operations.describe(database, "acme.sales.Customer", baseline=True)


# -- a corrupt report root is corruption, never read as no report (Task 22k, round 1, M1) --------------------------

def _report(tr, **fields):
    from proto_db.catalog.atoms import ValidationReport
    return ValidationReport(context=tr, **{"rule": "positive_price", "kind": "commit", "version": 1, "checked": 1,
                                           "conforming": 1, "exempted": 0, **fields})


_CORRUPT = {
    "wrong kind": lambda tr, kind: _report(tr, kind="audit" if kind == "commit" else "commit"),
    "another rule's report": lambda tr, kind: _report(tr, kind=kind, rule="other_rule"),
    "not a report": lambda tr, kind: "positive_price",
}


@pytest.mark.parametrize("root, kind, read", [
    ("__semanticReports", "audit", lambda session: session.reports()),
    ("__semanticWriteReports", "commit", lambda session: session.write_reports()),
], ids=["audit reports", "write reports"])
@pytest.mark.parametrize("corruption", sorted(_CORRUPT))
def test_a_corrupt_report_entry_is_corruption_naming_the_root_and_the_rule(db, root, kind, read, corruption):
    from proto_db.collections.dictionaries import Dictionary
    from proto_db.errors import ProtoCorruptionError

    def plant(tr):
        tr._writes[root] = Dictionary(context=tr).set_at("positive_price", _CORRUPT[corruption](tr, kind))
    db.run(plant)
    with pytest.raises(ProtoCorruptionError, match=root) as corrupt:
        read(_latest(db))
    assert "'positive_price'" in str(corrupt.value)
    with pytest.raises(ProtoCorruptionError, match=root):
        semantic(db.new_transaction()).describe("acme.catalog.Product")
    with pytest.raises(ProtoCorruptionError, match=root):
        read(semantic(db.new_transaction()))


@pytest.mark.parametrize("root, read", [
    ("__semanticReports", lambda session: session.reports()),
    ("__semanticWriteReports", lambda session: session.write_reports()),
], ids=["audit reports", "write reports"])
def test_a_report_root_that_is_not_a_dictionary_is_corruption(db, root, read):
    from proto_db.collections.lists import List
    from proto_db.errors import ProtoCorruptionError
    db.run(lambda tr: tr._writes.__setitem__(root, List(context=tr)))
    with pytest.raises(ProtoCorruptionError, match=f"{root}.*not a Dictionary"):
        read(_latest(db))
    with pytest.raises(ProtoCorruptionError, match=f"{root}.*not a Dictionary"):
        read(semantic(db.new_transaction()))
