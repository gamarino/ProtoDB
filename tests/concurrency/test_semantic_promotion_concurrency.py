"""A promotion against concurrent writes (phase 5; evolving semantic model spec sections 6.4 and 4.5; Task 17;
D77, D78; P5).

Catches: a violating write that slips in around a promotion. Either it commits first, and the promotion, whose audit
read every cell of the type and the cell names through its transaction, conflicts and its retry is refused; or the
promotion commits first, and the write, which holds ``__semanticCatalog`` as a ROOT precondition (R37), conflicts
and its retry is refused by the now structural rule. No sleep decides anything (R82): the threaded test releases
its threads with a barrier, joins them, and checks the end state, which holds under any schedule.
"""
from __future__ import annotations

import threading
from decimal import Decimal

import pytest

from proto_db.errors import ProtoConflictError, ProtoConstraintError, ProtoValidationError
from proto_db.semantic import rules, semantic
from proto_db.storage.memory import MemoryStorage
from proto_db.transactions import ObjectSpace
from tests.support.semantic_statements import ann
from tests.unit.semantic_modules import MAPPING
from tests.unit.test_agent_operations import _load

pytestmark = [pytest.mark.freethreaded, pytest.mark.timeout(240)]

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


def level(db) -> str:
    model = semantic(db.new_transaction()).catalog()
    return rules.effective_level(next(c for c in model["entities"]["acme.catalog.Product"]["constraints"]
                                      if c["name"] == "positive_price"))


def violators(db) -> list:
    """The products of the current version that break the rule, read directly (no audit machinery)."""
    tr = db.new_transaction()
    try:
        found = []
        for name in tr.mutable_names():
            if name.startswith("acme.catalog.Product#"):
                price = tr.get_mutable(name)._own_probe("list_price")
                if not (isinstance(price, Decimal) and price > 0):
                    found.append(name)
        return found
    finally:
        tr.abort()


def test_promotion_conflicts_with_a_concurrent_violating_write(db, cells):
    a = db.new_transaction(attribution=ann)
    semantic(a).promote("acme.catalog.Product.positive_price", reason="clean")
    db.run(lambda tr: semantic(tr).update(cells["gadget"], list_price=Decimal("0")))
    with pytest.raises(ProtoConflictError):
        a.commit()
    with pytest.raises(ProtoValidationError, match="1 violator"):
        db.run(lambda tr: semantic(tr).promote("acme.catalog.Product.positive_price", reason="clean"), attribution=ann)


def test_promotion_conflicts_with_a_concurrent_new_violating_entity(db, cells):
    a = db.new_transaction(attribution=ann)
    semantic(a).promote(RULE, reason="clean")
    db.run(lambda tr: semantic(tr).create("acme.catalog.Product", name="free", list_price=Decimal("0"),
                                          company=cells["company"]))
    with pytest.raises(ProtoConflictError):
        a.commit()


def test_a_violating_write_that_read_the_catalog_before_the_promotion_conflicts(db, cells):
    """The write started before the promotion and commits after it: it read the catalog where the rule was
    operational, and its ``__semanticCatalog`` precondition makes it conflict; retried, the structural rule refuses
    it."""
    b = db.new_transaction()
    semantic(b).update(cells["gadget"], list_price=Decimal("0"))
    db.run(lambda tr: semantic(tr).promote(RULE, reason="clean"), attribution=ann)
    with pytest.raises(ProtoConflictError):
        b.commit()
    with pytest.raises(ProtoConstraintError):
        db.run(lambda tr: semantic(tr).update(cells["gadget"], list_price=Decimal("0")))
    assert violators(db) == []


@pytest.fixture
def rc(space):
    """``acme.rc.S`` is a subtype of ``acme.rc.T`` (``label``) and ``acme.rc.U``: a ``U`` reclassified as an ``S``
    enters ``T``'s type while living in a cell named for ``U``."""
    database = space.new_database("rc")
    database.run(lambda tr: tr.install_module("acme_reclass"))
    database.run(lambda tr: semantic(tr).create("acme.rc.T", label="a"))
    return database


def label_required(db) -> bool:
    model = semantic(db.new_transaction()).catalog()
    return bool(next(a for a in model["entities"]["acme.rc.T"]["attributes"] if a["name"] == "label").get("required"))


def unlabelled(db) -> list:
    """The entities of ``acme.rc.T`` or a subtype without a ``label``, read directly from every cell."""
    tr = db.new_transaction()
    try:
        found = []
        for name in tr.mutable_names():
            record = tr.get_mutable(name)
            if getattr(type(record), "__type_name__", None) in ("acme.rc.T", "acme.rc.S") and (
                    not record.has_defined_attr("label") or record._own_probe("label") is None):
                found.append(name)
        return found
    finally:
        tr.abort()


def test_a_reclassification_into_the_type_committed_first_conflicts_the_promotion(rc):
    """Interleaving (c): the violating entity enters the type by reclassification, committed before the promotion;
    its cell (named for ``U``) is in the type family the promotion read, so the promotion conflicts and its retry is
    refused."""
    u = rc.run(lambda tr: semantic(tr).create("acme.rc.U", x=1))
    p = rc.new_transaction(attribution=ann)
    semantic(p).promote("acme.rc.T.label", reason="clean")
    rc.run(lambda tr: semantic(tr).reclassify(u, "acme.rc.S"))
    with pytest.raises(ProtoConflictError):
        p.commit()
    with pytest.raises(ProtoValidationError, match="1 violator"):
        rc.run(lambda tr: semantic(tr).promote("acme.rc.T.label", reason="clean"), attribution=ann)
    assert not label_required(rc)


def test_a_reclassification_into_the_type_committed_after_the_promotion_conflicts(rc):
    """Interleaving (c), the other order: the reclassification read the catalog before the promotion, so it conflicts
    on ``__semanticCatalog``; its retry is refused, since ``S`` now requires the ``label`` the entity lacks."""
    u = rc.run(lambda tr: semantic(tr).create("acme.rc.U", x=1))
    w = rc.new_transaction()
    semantic(w).reclassify(u, "acme.rc.S")
    rc.run(lambda tr: semantic(tr).promote("acme.rc.T.label", reason="clean"), attribution=ann)
    with pytest.raises(ProtoConflictError):
        w.commit()
    with pytest.raises(ProtoValidationError, match="label"):
        rc.run(lambda tr: semantic(tr).reclassify(u, "acme.rc.S"))
    assert label_required(rc) and unlabelled(rc) == []


@pytest.mark.parametrize("writers", [2, 8])
def test_no_violation_survives_a_promotion_under_any_schedule(db, cells, writers):
    """One thread promotes while ``writers`` threads each write a violating price, all released together and each
    retried by ``Database.run``: whatever the order, when the rule ends structural no stored product violates it."""
    barrier = threading.Barrier(writers + 1)
    outcomes: list = []
    errors: list = []

    def promoter():
        barrier.wait()
        try:
            db.run(lambda tr: semantic(tr).promote(RULE, reason="clean"), attribution=ann)
            outcomes.append("promoted")
        except ProtoValidationError as error:          # an audit after a violating write refuses
            outcomes.append(f"refused: {error}")
        except BaseException as error:                 # pragma: no cover - reported below
            errors.append(error)

    def writer(i):
        barrier.wait()
        try:
            db.run(lambda tr: semantic(tr).create("acme.catalog.Product", name=f"free {i}", list_price=Decimal("0"),
                                                  company=cells["company"]))
            outcomes.append("written")
        except ProtoConstraintError:                   # the promoted rule refuses the retry
            outcomes.append("refused write")
        except BaseException as error:                 # pragma: no cover - reported below
            errors.append(error)

    threads = [threading.Thread(target=promoter)] + [threading.Thread(target=writer, args=(i,))
                                                      for i in range(writers)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert errors == []
    assert len(outcomes) == writers + 1
    if level(db) == "structural":
        assert "promoted" in outcomes and violators(db) == []
    else:
        assert any(o.startswith("refused:") for o in outcomes) and "refused write" not in outcomes
