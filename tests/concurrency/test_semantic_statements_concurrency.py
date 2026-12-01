"""Statements against concurrent writes (spec section 4.5 as amended; decision D74).

Catches: an acceptance that does not rewrite ``__semanticCatalog`` (a data write checked against the old model
would commit after the model changed, R37); a proposal that does (every agent proposal would conflict every
concurrent data write); two concurrent statement writes where the last writer wins instead of one conflicting
and retrying; two concurrent relationship atoms with one key (decision D84, Task 21) that both commit.  The
interleavings are explicit (a transaction is opened, another commits, the first commits): no
timing decides anything.
"""
from __future__ import annotations

from decimal import Decimal

import pytest

from proto_db.errors import ProtoConflictError
from proto_db.semantic import semantic
from proto_db.storage.memory import MemoryStorage
from proto_db.transactions import ObjectSpace
from proto_db.values import MutableObject
from tests.support.semantic_statements import MEANING, accepted, ann
from tests.unit.semantic_modules import MAPPING

pytestmark = [pytest.mark.timeout(120)]


@pytest.fixture
def db():
    space = ObjectSpace(MemoryStorage(), modules_mapping=MAPPING)
    try:
        database = space.new_database("db")
        database.run(lambda tr: tr.install_module("acme_sales"))
        yield database
    finally:
        space.close()


@pytest.fixture
def cells(db):
    """The handle of a customer, Bob."""
    def load(tr):
        s = semantic(tr)
        company = s.create("acme.core.Company", name="ACME")
        return {"bob": s.create("acme.sales.Customer", name="Bob", credit_limit=Decimal("1000"), company=company)}
    return db.run(load)


def test_an_accepted_statement_conflicts_a_concurrent_data_write(db, cells):
    a = db.new_transaction()
    semantic(a).update(cells["bob"], credit_limit=Decimal("900"))
    accepted(db, "definition", "acme.sales.Customer", {"en": MEANING})
    with pytest.raises(ProtoConflictError):
        a.commit()


def test_a_proposal_does_not_conflict_a_data_write(db, cells):
    a = db.new_transaction()
    semantic(a).update(cells["bob"], credit_limit=Decimal("900"))
    db.run(lambda tr: semantic(tr).propose("definition", "acme.sales.Customer", {"en": MEANING}))
    a.commit()


def test_a_data_write_does_not_conflict_a_proposal(db, cells):
    a = db.new_transaction()
    semantic(a).propose("definition", "acme.sales.Customer", {"en": MEANING})
    db.run(lambda tr: semantic(tr).update(cells["bob"], credit_limit=Decimal("900")))
    a.commit()


def test_two_concurrent_statements_conflict_and_one_retries(db):
    a = db.new_transaction(attribution=ann)
    semantic(a).accept(semantic(a).propose("definition", "acme.sales.Customer", {"en": "a"}))
    accepted(db, "definition", "acme.catalog.Product", {"en": "b"})
    with pytest.raises(ProtoConflictError):
        a.commit()
    db.run(lambda tr: semantic(tr).accept(semantic(tr).propose("definition", "acme.sales.Customer", {"en": "a"})),
           attribution=ann)                                   # the retry
    tr = db.new_transaction()
    s = semantic(tr)
    assert (s.describe("acme.sales.Customer")["meaning"], s.describe("acme.catalog.Product")["meaning"]) == ("a", "b")
    tr.abort()


def test_an_acceptance_concurrent_with_an_install_conflicts_and_the_retry_keeps_both(db):
    a = db.new_transaction(attribution=ann)
    semantic(a).accept(semantic(a).propose("definition", "acme.sales.Customer", {"en": "a"}))
    db.run(lambda tr: tr.install_module("acme_delivery"))
    with pytest.raises(ProtoConflictError):
        a.commit()
    accepted(db, "definition", "acme.sales.Customer", {"en": "a"})
    db.run(lambda tr: tr.install_module("acme_rush"))         # an install recomposes over the statements in force
    tr = db.new_transaction()
    assert semantic(tr).describe("acme.sales.Customer")["meaning"] == "a"
    tr.abort()


def test_an_acceptance_and_a_withdrawal_of_one_proposal_conflict(db):
    proposal = db.run(lambda tr: semantic(tr).propose("definition", "acme.sales.Customer", {"en": MEANING}))
    a = db.new_transaction(attribution=ann)
    semantic(a).accept(proposal)
    db.run(lambda tr: semantic(tr).withdraw(proposal, reason="not needed"))
    with pytest.raises(ProtoConflictError):
        a.commit()
    tr = db.new_transaction()
    s = semantic(tr)
    assert [item["status"] for item in s.statements()] == ["proposed", "superseded"]
    assert s.describe("acme.sales.Customer")["meaning"] != MEANING
    tr.abort()


def test_two_first_proposals_on_a_database_without_statements_conflict(db):
    a = db.new_transaction()
    semantic(a).propose("definition", "acme.sales.Customer", {"en": "a"})
    db.run(lambda tr: semantic(tr).propose("definition", "acme.catalog.Product", {"en": "b"}))
    with pytest.raises(ProtoConflictError):
        a.commit()
    tr = db.new_transaction()
    assert [item["subject"] for item in semantic(tr).statements()] == ["acme.catalog.Product"]
    tr.abort()


def line(tr, cells, product: str):
    """A line of the ERP's first order for the product ``cells[product]``, in the transaction ``tr``."""
    return semantic(tr).relate("erp.OrderLine", order=MutableObject(cells["order"]),
                               product=MutableObject(cells[product]), quantity=Decimal(1),
                               agreed_price=Decimal("9.50"))


def test_two_concurrent_lines_for_one_product_conflict(erp_db, erp_cells):
    a = erp_db.new_transaction()
    line(a, erp_cells, "widget")
    erp_db.run(lambda tr: line(tr, erp_cells, "widget"))
    with pytest.raises(ProtoConflictError):
        a.commit()
