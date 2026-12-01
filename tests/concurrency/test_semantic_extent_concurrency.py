"""A transaction that relied on a type's extent, against concurrent writes (Task 22e, part B; D73, D79; P5).

Catches: a commit that decided something from "every order" while another transaction created an order, or changed
one, and committed first. The extent reads the cell names (``CELL_NAMES``) and every cell of the type family
(``CELL``) through the transaction, the reads the audits of a family make, so a creation of any cell or a change of a
member conflicts the commit, whose retry sees the new entity. A change of a cell outside the family does not. No
sleep decides anything (R82).
"""
from __future__ import annotations

import threading
from decimal import Decimal

import pytest

from proto_db.errors import ProtoConflictError
from proto_db.semantic import semantic
from tests.unit.test_semantic_extent import ORDER, cells, db, space  # noqa: F401

pytestmark = [pytest.mark.freethreaded, pytest.mark.timeout(240)]

COUNT = {"from": ["extent", ORDER], "aggregate": ["count"]}


def record_count(tr, product) -> int:
    """Count the orders through the extent and store the count as the product's list price (a write that depends
    on the extent)."""
    s = semantic(tr)
    count = s.query(COUNT)["rows"][0]["count"]
    s.update(product, list_price=Decimal(count))
    return count


def list_price(db, product) -> Decimal:
    tr = db.new_transaction()
    try:
        return semantic(tr).get(product).list_price
    finally:
        tr.abort()


def test_a_new_entity_of_the_type_conflicts_a_commit_that_relied_on_the_extent(db, cells):
    a = db.new_transaction()
    assert record_count(a, cells["widget"]) == 5
    db.run(lambda tr: semantic(tr).create(ORDER, number=6, company=cells["company"], customer=cells["bob"]))
    with pytest.raises(ProtoConflictError):
        a.commit()
    assert db.run(lambda tr: record_count(tr, cells["widget"])) == 6
    assert list_price(db, cells["widget"]) == Decimal(6)


def test_a_new_entity_of_a_subtype_conflicts_it_too(db, cells):
    a = db.new_transaction()
    record_count(a, cells["widget"])
    db.run(lambda tr: semantic(tr).create("acme.sales.RushOrder", number=6, company=cells["company"],
                                          customer=cells["bob"], priority=2))
    with pytest.raises(ProtoConflictError):
        a.commit()


def test_a_change_of_a_member_conflicts_it(db, cells):
    a = db.new_transaction()
    s = semantic(a)
    total = s.query({"from": ["extent", ORDER], "aggregate": ["sum", ["attr", "number"]]})["rows"][0]["sum"]
    s.update(cells["widget"], list_price=Decimal(total))
    db.run(lambda tr: semantic(tr).update(cells["orders"][0], number=10))
    with pytest.raises(ProtoConflictError):
        a.commit()


def test_a_change_outside_the_family_does_not_conflict_it(db, cells):
    a = db.new_transaction()
    record_count(a, cells["widget"])
    db.run(lambda tr: semantic(tr).update(cells["gadget"], list_price=Decimal("11")))
    a.commit()
    assert list_price(db, cells["widget"]) == Decimal(5)


@pytest.mark.parametrize("creators", [2, 8])
def test_every_committed_count_is_the_count_of_its_own_version_under_any_schedule(db, cells, creators):
    """Writers create orders while counters store the extent's count as the widget's price; in every version a
    counter's commit produced, the stored count equals the number of orders of that version (no commit relied on a
    stale extent), whatever the schedule."""
    start = threading.Barrier(creators * 2)
    errors: list = []

    def run(work):
        try:
            start.wait()
            work()
        except BaseException as error:      # noqa: BLE001 - reported below
            errors.append(error)

    def create(number):
        db.run(lambda tr: semantic(tr).create(ORDER, number=number, company=cells["company"], customer=cells["bob"]))

    threads = [threading.Thread(target=run, args=(lambda n=100 + i: create(n),)) for i in range(creators)]
    threads += [threading.Thread(target=run, args=(lambda: db.run(lambda tr: record_count(tr, cells["widget"])),))
                for _ in range(creators)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert errors == []
    counted = 0
    previous = None
    for entry in reversed(db.history()):
        s = semantic(db.snapshot_at(entry))
        record = entry.get_mutable(cells["widget"].name)
        price = None if record is None else record._own_probe("list_price")
        if previous is not None and price != previous:      # a counter's commit: the price is a count
            orders = s.query(COUNT)["rows"][0]["count"]
            assert price == Decimal(orders), (entry.version, price, orders)
            counted += 1
        previous = price
    assert counted >= 1
    assert db.run(lambda tr: semantic(tr).query(COUNT)["rows"][0]["count"]) == 5 + creators
