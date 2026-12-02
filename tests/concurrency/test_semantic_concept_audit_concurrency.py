"""A replacement of a defined concept that a structural rule reads, against concurrent writes (Task 22d; spec
sections 4.5 and 6.4; D74, D77; P5).

Catches: a violating write that slips in around the replacement. Either it commits first, and the replacement, whose
audit read the cell names and every cell of the rule's type family through its transaction, conflicts and its retry
is refused; or the replacement commits first, and the write, which holds ``__semanticCatalog`` as a ROOT precondition
(R37), conflicts and its retry is refused by the rule under the new expression. No sleep decides anything (R82).
"""
from __future__ import annotations

import threading
from decimal import Decimal

import pytest

from proto_db.errors import ProtoConflictError, ProtoConstraintError, ProtoValidationError
from proto_db.semantic import semantic
from tests.support.semantic_statements import ann
from tests.unit.test_semantic_concept_audit import (CUSTOMER, expression, limit_above, structural, world,  # noqa: F401
                                                     db, space)

pytestmark = [pytest.mark.freethreaded, pytest.mark.timeout(240)]


def violators(db, threshold: int) -> list:
    """The customers of the current version whose credit limit is above ``threshold``, read directly."""
    tr = db.new_transaction()
    try:
        return [name for name in tr.mutable_names() if name.startswith(CUSTOMER + "#")
                and tr.get_mutable(name)._own_probe("credit_limit") > threshold]
    finally:
        tr.abort()


def test_a_violating_write_committed_first_conflicts_the_replacement(db, structural):
    a = db.new_transaction(attribution=ann)
    semantic(a).replace(structural["vip"], limit_above(2000), reason="new threshold")
    db.run(lambda tr: semantic(tr).update(structural["ann"], credit_limit=Decimal("3000")))   # conforms: 3000 <= 5000
    with pytest.raises(ProtoConflictError):
        a.commit()
    with pytest.raises(ProtoValidationError, match="no_vip"):
        db.run(lambda tr: semantic(tr).replace(structural["vip"], limit_above(2000), reason="new threshold"),
               attribution=ann)
    assert expression(db) == limit_above(5000)


def test_a_write_that_read_the_old_catalog_conflicts_after_the_replacement(db, structural):
    b = db.new_transaction()
    semantic(b).update(structural["ann"], credit_limit=Decimal("3000"))
    db.run(lambda tr: semantic(tr).replace(structural["vip"], limit_above(2000), reason="new threshold"),
           attribution=ann)
    with pytest.raises(ProtoConflictError):
        b.commit()
    with pytest.raises(ProtoConstraintError, match="no_vip"):
        db.run(lambda tr: semantic(tr).update(structural["ann"], credit_limit=Decimal("3000")))
    assert violators(db, 2000) == []


@pytest.mark.parametrize("writers", [2, 8])
def test_no_violation_survives_a_replacement_under_any_schedule(db, structural, writers):
    """One thread replaces the concept while ``writers`` threads each raise a credit limit to 3000 (conforming before,
    violating after), all released together and each retried by ``Database.run``: whatever the order, no stored
    customer violates the rule under the expression in force at the end."""
    barrier = threading.Barrier(writers + 1)
    errors: list = []
    names = [structural["ann"], structural["bob"]]

    def replacer():
        barrier.wait()
        try:
            db.run(lambda tr: semantic(tr).replace(structural["vip"], limit_above(2000), reason="new threshold"),
                   attribution=ann)
        except ProtoValidationError:                   # an audit after a violating write refuses
            pass
        except BaseException as error:                 # pragma: no cover - reported below
            errors.append(error)

    def writer(i):
        barrier.wait()
        try:
            db.run(lambda tr: semantic(tr).update(names[i % 2], credit_limit=Decimal(3000 + i)))
        except ProtoConstraintError:                   # the rule under the new expression refuses the retry
            pass
        except BaseException as error:                 # pragma: no cover - reported below
            errors.append(error)

    threads = [threading.Thread(target=replacer)] + [threading.Thread(target=writer, args=(i,))
                                                      for i in range(writers)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert errors == []
    threshold = expression(db)[2][1]
    assert violators(db, threshold) == []
