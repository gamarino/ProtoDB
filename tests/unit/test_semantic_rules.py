"""Rule levels, exceptions and commit reports (phase 4; spec sections 6.1-6.3; Task 12; D77).

Catches: an operational rule that refuses a commit (E2); a warned violation that is not reported, or a report that
outlives the next commit; a ``described`` rule that is checked; an exception that does not exempt its entity, or
an exception or a level accepted on a structural rule; a level on an enforced invariant; rule evaluation under the
root lock (P-C); ``enforced`` changed by a later module as a free field; a report that widens the conflict surface
of its commit (a concurrent write of another entity conflicts it), or one written from a level or an exemption
that changed concurrently (P5); a Constraint carrying a level, or a ValidationReport, that a reader of format 7
would read without refusing.
"""
from __future__ import annotations

import copy
from decimal import Decimal

import pytest

from proto_db.catalog.atoms import (COMMIT_REPORT_ROOT, Constraint, Expression, ValidationReport,
                                    semantic_catalog_root)
from proto_db.catalog.model import from_atoms
from proto_db.errors import ProtoConflictError, ProtoNotSupportedError, ProtoValidationError
from proto_db.semantic import Invariant, rules, semantic
from proto_db.semantic.compose import compose_modules
from proto_db.storage import format as fmt
from proto_db.storage.memory import MemoryStorage
from proto_db.transactions import ObjectSpace
from tests.support.semantic_statements import accepted, spy_on_evaluation
from tests.unit.semantic_modules import MAPPING
from tests.unit.test_agent_operations import _load

pytestmark = [pytest.mark.timeout(120)]

CUSTOMER = "acme.sales.Customer"
LIMIT_CAP = "acme.sales.Customer.limit_cap"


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


def install_variant(db, module: str, type_name: str, constraint: str, *, omit: tuple = (), **fields) -> dict:
    """Compose the catalog of ``db`` with a module ``<module>_variant`` (depending on ``module``) that redeclares the
    constraint ``constraint`` of ``type_name`` with ``fields`` changed and the fields ``omit`` left out: the fold an install of such a module runs
    (:func:`~proto_db.semantic.compose.compose_modules`).  Return the composed model."""
    tr = db.new_transaction()
    try:
        model = from_atoms(semantic_catalog_root(tr._objects))
    finally:
        tr.abort()
    declared = next(element for item in model["modules"][module]["extensions"] if item["extends"] == type_name
                    for element in item["elements"] if element["name"] == constraint)
    redeclared = {**copy.deepcopy(declared), **fields}
    redeclared.pop("provenance", None)
    for name in omit:
        redeclared.pop(name, None)
    variant = {"name": f"{module}_variant", "version": "1", "depends": [module],
               "extensions": [{"module": f"{module}_variant", "extends": type_name, "elements": [redeclared]}]}
    return compose_modules({**model["modules"], variant["name"]: variant})


def reports_of(db, position: int = 0) -> list:
    return semantic(db.snapshot_at(db.history()[position])).commit_report()


# -- the brief's tests ------------------------------------------------------------------------------------------

def test_a_warned_rule_never_refuses_and_reports_the_violation(db, cells):
    db.run(lambda tr: semantic(tr).update(cells["bob"], credit_limit=Decimal("9000")))
    [report] = semantic(db.snapshot_at(db.history()[0])).commit_report()
    assert report == {"rule": "acme.sales.Customer.limit_cap", "kind": "commit", "version": db.history()[0].version,
                      "checked": 1, "conforming": 0, "exempted": 0, "violators": [cells["bob"].name]}


def test_the_next_commit_drops_the_commit_report(db, cells):
    db.run(lambda tr: semantic(tr).update(cells["bob"], credit_limit=Decimal("9000")))
    db.run(lambda tr: tr.set_root_object("x", 1))
    assert semantic(db.new_transaction()).commit_report() == []
    assert len(semantic(db.snapshot_at(db.history()[1])).commit_report()) == 1


def test_a_described_rule_is_never_checked(db, cells):
    accepted(db, "rule_level", "acme.sales.Customer.limit_cap", "described")
    db.run(lambda tr: semantic(tr).update(cells["bob"], credit_limit=Decimal("9000")))
    assert semantic(db.new_transaction()).commit_report() == []


def test_an_exception_exempts_one_entity(db, cells):
    accepted(db, "rule_exception", "acme.sales.Customer.limit_cap", (cells["bob"].name, "board approval 2026-11"))
    db.run(lambda tr: semantic(tr).update(cells["bob"], credit_limit=Decimal("9000")))
    assert semantic(db.new_transaction()).commit_report() == []


def test_a_structural_rule_admits_no_exception_and_no_level(db, cells):
    for kind, value in (("rule_exception", (cells["bob"].name, "x")), ("rule_level", "warned")):
        with pytest.raises(ProtoValidationError, match="structural"):
            db.run(lambda tr: semantic(tr).propose(kind, "acme.sales.Customer.invariant_9d9f212a", value))


def test_a_level_on_an_enforced_invariant_is_refused():
    with pytest.raises(ProtoValidationError):
        Invariant("x > 0", meaning="m", enforced=True, level="warned")


def test_warned_rules_run_outside_the_root_lock(db, cells, monkeypatch):
    seen = spy_on_evaluation(monkeypatch)
    db.run(lambda tr: semantic(tr).update(cells["bob"], credit_limit=Decimal("9000")))
    assert seen and not any(seen)


def test_a_module_cannot_change_enforced(db):
    with pytest.raises(ProtoValidationError, match="enforced"):
        install_variant(db, "acme_rules", "acme.sales.Customer", "limit_cap", enforced=True)


# -- levels -----------------------------------------------------------------------------------------------------

def test_effective_level():
    assert rules.LEVELS == ("described", "warned", "audited") and rules.REPORT_SAMPLE == 20
    assert rules.effective_level({"name": "r"}) == "structural"
    assert rules.effective_level({"name": "r", "enforced": False}) == "described"
    assert rules.effective_level({"name": "r", "enforced": False, "level": "audited"}) == "audited"
    # A stored invariant declared enforced that this revision cannot enforce (describe's not_enforced) is not
    # structural: nothing refuses a write that violates it.
    assert rules.effective_level({"name": "r", "not_enforced": "reads another entity"}) == "described"


def test_a_level_is_one_of_the_levels():
    with pytest.raises(ProtoValidationError, match="level"):
        Invariant("x > 0", meaning="m", enforced=False, level="refused")
    assert Invariant("x > 0", meaning="m", enforced=False, level="audited").element("entity")["level"] == "audited"
    assert "level" not in Invariant("x > 0", meaning="m", enforced=False).element("entity")


def test_an_audited_rule_is_checked_at_commit_too(db, cells):
    db.run(lambda tr: semantic(tr).update(cells["widget"], list_price=Decimal("0")))
    [report] = reports_of(db)
    assert (report["rule"], report["checked"], report["violators"]) == (
        "acme.catalog.Product.positive_price", 1, [cells["widget"].name])


def test_a_module_cannot_make_an_enforced_rule_operational(db):
    with pytest.raises(ProtoValidationError, match="enforced"):
        install_variant(db, "acme_sales", CUSTOMER, "invariant_9d9f212a", enforced=False)


def test_a_later_module_changes_the_level_freely(db):
    model = install_variant(db, "acme_rules", CUSTOMER, "limit_cap", level="audited")
    [rule] = [c for c in model["entities"][CUSTOMER]["constraints"] if c["name"] == "limit_cap"]
    assert rule["level"] == "audited" and rule["provenance"] == ["acme_rules", "acme_rules_variant"]


def test_a_later_module_changes_the_examples_freely(db):
    model = install_variant(db, "acme_rules", CUSTOMER, "limit_cap", examples_conforming=[{"credit_limit": 100}],
                            examples_violating=[{"credit_limit": 9000}])
    [rule] = [c for c in model["entities"][CUSTOMER]["constraints"] if c["name"] == "limit_cap"]
    assert rule["examples_conforming"] == [{"credit_limit": 100}] and rule["examples_violating"] == [
        {"credit_limit": 9000}]
    assert rule["level"] == "warned"


def test_a_rule_level_statement_sets_the_level_and_its_retraction_restores_it(db, cells):
    sid = accepted(db, "rule_level", LIMIT_CAP, "audited")
    tr = db.new_transaction()
    [rule] = [c for c in semantic(tr).describe(CUSTOMER)["constraints"] if c["name"] == "limit_cap"]
    tr.abort()
    assert rule["level"] == "audited" and sid in rule["provenance"]
    assert any(s == "Rule limit_cap (audited): A credit limit above 5000 needs a second approval."
               for s in semantic(db.new_transaction()).verbalization(CUSTOMER))
    db.run(lambda tr: semantic(tr).retract(sid, reason="back to warned"), attribution={"agent": "ann"})
    assert any(s.startswith("Rule limit_cap (warned)") for s in semantic(db.new_transaction()).verbalization(CUSTOMER))


def test_a_warned_rule_over_another_entity_is_refused_at_composition():
    model = {"modules": {}, "module_set": [], "entities": {"t.T": {
        "type_name": "t.T", "attributes": [{"name": "other", "target": "t.T", "cardinality": "0..1"}],
        "constraints": [{"name": "far", "scope": "entity", "expression": {"ast": [">", ["attr", "other", "n"],
                                                                               ["const", 0]]},
                         "enforced": False, "level": "warned"}]}}}
    from proto_db.semantic.constraints import check_enforceable
    with pytest.raises(ProtoNotSupportedError, match="far"):
        check_enforceable(model["entities"])
    model["entities"]["t.T"]["constraints"][0]["level"] = "described"
    check_enforceable(model["entities"])


def test_a_redefinition_that_omits_enforced_of_an_operational_rule_is_refused(db):
    """An omitted ``enforced`` is the default, ``True`` (an Invariant always declares its enforcement): a later
    module that redefines an operational rule (here its meaning) without restating ``enforced=False`` would make it
    structural, and is refused (D77)."""
    with pytest.raises(ProtoValidationError, match="enforced"):
        install_variant(db, "acme_rules", CUSTOMER, "limit_cap", omit=("enforced",), meaning="Reworded")
    model = install_variant(db, "acme_rules", CUSTOMER, "limit_cap", meaning="Reworded")
    [rule] = [c for c in model["entities"][CUSTOMER]["constraints"] if c["name"] == "limit_cap"]
    assert rule["meaning"] == "Reworded" and rule["enforced"] is False


def _far_model(level: str) -> dict:
    """A model whose operational rule ``t.T.far`` reads another entity (``other.n``), at ``level``."""
    return {"modules": {}, "module_set": [], "entities": {"t.T": {
        "type_name": "t.T", "attributes": [{"name": "other", "target": "t.T", "cardinality": "0..1"}],
        "constraints": [{"name": "far", "scope": "entity", "meaning": "The other one is positive",
                         "expression": {"ast": [">", ["attr", "other", "n"], ["const", 0]]},
                         "enforced": False, "level": level}]}}}


@pytest.mark.parametrize("level", ["warned", "audited"])
def test_a_rule_level_statement_cannot_raise_an_uncheckable_rule_to_a_checked_level(level):
    """Review I1 (a): a ``rule_level`` of a checked level on a rule that reads another entity is refused when it is
    proposed or accepted, as a module stating it is (``check_enforceable``): no commit could check the rule."""
    from proto_db.semantic.statements import check_statement
    model = _far_model("described")
    for status in ("proposed", "accepted"):
        with pytest.raises(ProtoValidationError, match="its entity's own attributes"):
            check_statement(model, {"kind": "rule_level", "subject": "t.T.far", "value": level, "status": status})
    check_statement(model, {"kind": "rule_level", "subject": "t.T.far", "value": "described", "status": "proposed"})
    check_statement(model, {"kind": "rule_level", "subject": "t.T.far", "value": level, "status": "retracted",
                            "reason": "a retraction needs the rule only"})


def test_a_rule_level_statement_on_a_checkable_rule_is_accepted(db, cells):
    sid = accepted(db, "rule_level", LIMIT_CAP, "audited")
    assert sid


def test_a_stored_uncheckable_rule_reads_as_described_and_not_checked():
    """Review I1 (b): a catalog another writer stored may hold a warned rule that reads another entity.  No commit
    checks it (``commit_reports`` skips it), so ``describe`` marks it ``not_checked`` and its effective level, and so
    its verbalization, is ``described``: it is never presented as checked."""
    from proto_db.semantic.compose import describe
    from proto_db.semantic.verbalize import verbalize
    model = _far_model("warned")
    [rule] = describe(model, "t.T")["constraints"]
    assert "its entity's own attributes" in rule["not_checked"]
    assert rules.effective_level(rule) == "described"
    assert any(s.startswith("Rule far (described)") for s in verbalize(model, "t.T"))
    assert not any("(warned)" in s for s in verbalize(model, "t.T"))
    record = type("Version", (), {"__type_name__": "t.T", "other": None})()
    assert rules.commit_reports(model, {"t.T#1": record}, [], None) == []
    [plain] = describe(_far_model("described"), "t.T")["constraints"]
    assert "not_checked" not in plain


# -- exceptions and their checks ----------------------------------------------------------------------------------

def test_exempted_reads_the_exceptions_in_force(db, cells):
    sid = accepted(db, "rule_exception", LIMIT_CAP, (cells["bob"].name, "board approval"))
    items = semantic(db.new_transaction())._statement_items()[0]
    assert rules.exempted(items, LIMIT_CAP) == frozenset({cells["bob"].name})
    assert rules.exempted(items, "acme.catalog.Product.positive_price") == frozenset()
    db.run(lambda tr: semantic(tr).retract(sid, reason="approval withdrawn"), attribution={"agent": "ann"})
    assert rules.exempted(semantic(db.new_transaction())._statement_items()[0], LIMIT_CAP) == frozenset()


@pytest.mark.parametrize("kind, subject, value", [
    ("rule_level", LIMIT_CAP, "refused"),
    ("rule_level", CUSTOMER + ".credit_limit", "warned"),
    ("rule_exception", LIMIT_CAP, "acme.sales.Customer#x"),
    ("rule_exception", LIMIT_CAP, ("acme.sales.Customer#x", "")),
    ("rule_exception", CUSTOMER, ("acme.sales.Customer#x", "why")),
])
def test_rule_statements_are_checked(db, kind, subject, value):
    with pytest.raises(ProtoValidationError):
        db.run(lambda tr: semantic(tr).propose(kind, subject, value))


# -- the report: content, reproducibility and concurrency (P5) ----------------------------------------------------

def test_a_report_counts_checked_conforming_and_exempted(db, cells):
    accepted(db, "rule_exception", LIMIT_CAP, (cells["ann"].name, "board approval"))

    def write(tr):
        s = semantic(tr)
        s.update(cells["bob"], credit_limit=Decimal("9000"))
        s.update(cells["ann"], credit_limit=Decimal("7000"))
        s.create(CUSTOMER, name="Cid", credit_limit=Decimal("10"), company=cells["company"])
    db.run(write)
    [report] = reports_of(db)
    assert (report["checked"], report["conforming"], report["exempted"], report["violators"]) == (
        2, 1, 1, [cells["bob"].name])


def test_the_violators_are_a_bounded_sample(db, cells):
    def many(tr):
        s = semantic(tr)
        for n in range(rules.REPORT_SAMPLE + 5):
            s.create(CUSTOMER, name=f"c{n}", credit_limit=Decimal("6000"), company=cells["company"])
    db.run(many)
    [report] = reports_of(db)
    assert report["checked"] == rules.REPORT_SAMPLE + 5 and report["conforming"] == 0
    assert len(report["violators"]) == rules.REPORT_SAMPLE and report["violators"] == sorted(report["violators"])


def test_a_report_is_the_rule_evaluated_on_its_version(db, cells):
    """Reproducible from history: the report of a version equals the rules evaluated on the records that version
    holds for the violators it names."""
    db.run(lambda tr: semantic(tr).update(cells["bob"], credit_limit=Decimal("9000")))
    db.run(lambda tr: semantic(tr).update(cells["bob"], name="Bobby"))
    [report] = reports_of(db)
    snapshot = db.snapshot_at(db.history()[0])
    assert report["version"] == snapshot.version
    assert semantic(snapshot).get(cells["bob"]).credit_limit == Decimal("9000")


def test_the_report_adds_no_precondition(db, cells):
    """A concurrent commit of another entity never conflicts a commit whose report it would not change: the
    report reads only what the structural check reads."""
    slow = db.new_transaction()
    semantic(slow).update(cells["bob"], credit_limit=Decimal("9000"))
    db.run(lambda tr: semantic(tr).update(cells["ann"], credit_limit=Decimal("8000")))
    slow.commit()
    [report] = reports_of(db)
    assert report["violators"] == [cells["bob"].name]
    [earlier] = reports_of(db, 1)
    assert earlier["violators"] == [cells["ann"].name]


def test_an_exception_accepted_concurrently_conflicts_the_data_write(db, cells):
    """The report is computed before the root lock: an exception (or a level) accepted between that and the commit
    changes ``__semanticCatalog``, which every semantic write holds as a precondition, so the data write conflicts
    and its retry reports against the new exemptions; it never publishes a report computed on stale ones (P5)."""
    proposal = db.run(lambda tr: semantic(tr).propose("rule_exception", LIMIT_CAP, (cells["bob"].name, "board")),
                      attribution={"agent": "ann"})
    slow = db.new_transaction()
    semantic(slow).update(cells["bob"], credit_limit=Decimal("9000"))
    db.run(lambda tr: semantic(tr).accept(proposal), attribution={"agent": "ann"})
    with pytest.raises(ProtoConflictError):
        slow.commit()
    db.run(lambda tr: semantic(tr).update(cells["bob"], credit_limit=Decimal("9000")))
    assert reports_of(db) == []


def test_a_proposal_concurrent_with_a_data_write_does_not_conflict_it(db, cells):
    slow = db.new_transaction()
    semantic(slow).update(cells["bob"], credit_limit=Decimal("9000"))
    db.run(lambda tr: semantic(tr).propose("rule_exception", LIMIT_CAP, (cells["bob"].name, "board")),
           attribution={"agent": "ann"})
    slow.commit()
    assert len(reports_of(db)) == 1


def test_a_transaction_sees_the_report_of_its_snapshot(db, cells):
    db.run(lambda tr: semantic(tr).update(cells["bob"], credit_limit=Decimal("9000")))
    tr = db.new_transaction()
    try:
        assert [r["rule"] for r in semantic(tr).commit_report()] == [LIMIT_CAP]
    finally:
        tr.abort()


# -- the records and the format ----------------------------------------------------------------------------------

def test_the_validation_report_record():
    from proto_db.core.atom import BUILTIN_TYPE_ALIASES
    assert BUILTIN_TYPE_ALIASES.index(ValidationReport.__type_name__) == 37
    assert fmt.SEMANTIC_EVOLUTION_TYPES[ValidationReport.__type_name__] == 37
    record = ValidationReport(rule=LIMIT_CAP, kind="commit", version=4, checked=2, conforming=1, exempted=0,
                              violators=("acme.sales.Customer#1",))
    assert record.violators == ("acme.sales.Customer#1",)
    for wrong in ({"kind": "nightly"}, {"version": -1}, {"checked": "2"}, {"violators": ["a"]}, {"rule": ""}):
        fields = {**dict(rule=LIMIT_CAP, kind="audit", version=4, checked=2, conforming=1, exempted=0), **wrong}
        with pytest.raises(ProtoValidationError):
            ValidationReport(**fields)
    with pytest.raises(ProtoValidationError, match="conforming"):
        ValidationReport(rule=LIMIT_CAP, kind="audit", version=4, checked=1, conforming=2, exempted=0)


def test_a_constraint_with_a_level_and_a_report_use_the_feature_semantic_evolution(tmp_path):
    from proto_db.core.atom import type_tag
    expression = Expression(ast=[">", ["attr", "n"], ["const", 0]])
    plain = Constraint(name="c", scope="entity", expression=expression, enforced=False)
    levelled = Constraint(name="c", scope="entity", expression=expression, enforced=False, level="warned")
    for record, features in ((plain, {"catalog"}), (levelled, {"catalog", "semantic_evolution"})):
        payload = {"t": type_tag(Constraint.__type_name__), "oid": b"0" * 16,
                   "s": {name: 0 for name in record._state()}}
        assert fmt.payload_features(payload) == features
        assert fmt.atom_version(payload, features) == (8 if "semantic_evolution" in features else 6)
    assert levelled._record_features() == frozenset({"catalog", "semantic_evolution"})
    assert plain._record_features() == frozenset({"catalog"})


def test_a_database_without_reports_keeps_its_roots(db, cells):
    tr = db.new_transaction()
    try:
        assert not tr._objects.has(COMMIT_REPORT_ROOT)
    finally:
        tr.abort()
    db.run(lambda tr: semantic(tr).update(cells["bob"], credit_limit=Decimal("9000")))
    db.run(lambda tr: semantic(tr).update(cells["bob"], credit_limit=Decimal("2000")))
    tr = db.new_transaction()
    try:
        assert not tr._objects.has(COMMIT_REPORT_ROOT)
    finally:
        tr.abort()
