"""Data modules against concurrent installs and acceptances (spec sections 4.3 and 4.5; decision D76).

Catches: an install of code that disagrees with a data extension accepted meanwhile that commits anyway (the stored
catalog would hold an element the code and the data define differently), or that is reported as a corrupt database
instead of refused; an acceptance checked before a disagreeing install committed that commits after it unchecked;
two disagreeing data extensions accepted concurrently that both commit.  The interleavings are explicit (a
transaction is opened, another commits, the first commits): no timing decides anything.
"""
from __future__ import annotations

import pytest

from proto_db.errors import ProtoConflictError, ProtoCorruptionError, ProtoValidationError
from proto_db.semantic import semantic
from proto_db.storage.memory import MemoryStorage
from proto_db.transactions import ObjectSpace
from tests.support.semantic_statements import ann
from tests.unit.semantic_modules import MAPPING

pytestmark = [pytest.mark.timeout(120)]

CUSTOMER, ORDER = "acme.sales.Customer", "acme.sales.Order"
#: ``acme_delivery`` declares ``Order.delivery_date`` a date; this data extension declares it a str.
TEXT_DELIVERY = [{"name": "delivery_date", "kind": "field", "value_type": "str"}]


@pytest.fixture
def db():
    space = ObjectSpace(MemoryStorage(), modules_mapping=MAPPING)
    try:
        database = space.new_database("db")
        database.run(lambda tr: tr.install_module("acme_sales"))
        yield database
    finally:
        space.close()


def proposed(db, type_name, elements):
    return db.run(lambda tr: semantic(tr).extend(type_name, elements=elements), attribution=ann)


def installed(db) -> list:
    tr = db.new_transaction()
    try:
        return semantic(tr).catalog()["module_set"]
    finally:
        tr.abort()


def test_an_install_opened_before_a_disagreeing_acceptance_is_refused_at_commit(db):
    sid = proposed(db, ORDER, TEXT_DELIVERY)
    install = db.new_transaction()
    install.install_module("acme_delivery")                 # checked against the proposal only: it passes
    db.run(lambda tr: semantic(tr).accept(sid), attribution=ann)
    with pytest.raises(ProtoValidationError, match="value_type") as raised:
        install.commit()
    assert not isinstance(raised.value, (ProtoCorruptionError, ProtoConflictError))      # refused, not retried
    assert "acme_delivery" not in installed(db)


def test_an_acceptance_checked_before_a_disagreeing_install_conflicts_and_its_retry_is_refused(db):
    sid = proposed(db, ORDER, TEXT_DELIVERY)
    accept = db.new_transaction(attribution=ann)
    semantic(accept).accept(sid)                              # checked against the catalog without acme_delivery
    db.run(lambda tr: tr.install_module("acme_delivery"))
    with pytest.raises(ProtoConflictError):
        accept.commit()
    with pytest.raises(ProtoValidationError, match="value_type"):
        db.run(lambda tr: semantic(tr).accept(sid), attribution=ann)


def test_two_disagreeing_data_acceptances_conflict(db):
    text = proposed(db, CUSTOMER, [{"name": "segment", "kind": "field", "value_type": "str"}])
    number = proposed(db, CUSTOMER, [{"name": "segment", "kind": "field", "value_type": "int"}])
    first, second = db.new_transaction(attribution=ann), db.new_transaction(attribution=ann)
    semantic(first).accept(text)
    semantic(second).accept(number)
    first.commit()
    with pytest.raises(ProtoConflictError):
        second.commit()
    with pytest.raises(ProtoValidationError, match="value_type"):
        db.run(lambda tr: semantic(tr).accept(number), attribution=ann)


def test_an_install_that_disagrees_with_an_accepted_data_extension_is_refused_at_the_call(db):
    sid = proposed(db, ORDER, TEXT_DELIVERY)
    db.run(lambda tr: semantic(tr).accept(sid), attribution=ann)
    tr = db.new_transaction()
    try:
        with pytest.raises(ProtoValidationError, match="value_type"):
            tr.install_module("acme_delivery")                # refused before anything is pending
        assert "acme_delivery" not in tr._installed_names()
    finally:
        tr.abort()
