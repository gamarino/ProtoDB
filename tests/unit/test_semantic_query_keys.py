"""The query keys ``group_by``, ``order_by`` and ``limit`` and the aggregates ``min``, ``max`` and ``avg`` (phase 1,
D79; spec section 8.1).

Catches: a grouped row that is not ``{"group": [...], <op>: value}``; an order that is not applied (or applied to
the wrong term); a ``limit`` that stops the scan early, so the reads recorded are the returned rows' instead of
the whole scan's (D73: a concurrent change of a member the limit dropped would go unnoticed); a ``group_by`` or
``order_by`` term that reads a withheld attribute through the agent interface; a malformed key that is accepted.
"""
from __future__ import annotations

from decimal import Decimal

import pytest

from proto_db.agent import operations
from proto_db.errors import ProtoConflictError, ProtoValidationError
from proto_db.semantic import semantic
from proto_db.semantic.entities import check_query
from proto_db.values import MutableObject
from tests.unit.test_agent_operations import _load, db, space   # noqa: F401  (the fixtures and the data)

pytestmark = [pytest.mark.timeout(120)]


@pytest.fixture
def cells(db):
    """The names of the cells of ``_load``'s data: Bob (limit 1000; orders 45 and 70), Ann (limit 100; orders 45
    and 25), the widget (lines 2x10, 5x9, 7x10)."""
    world = _load(db)
    return {name: world[name].name for name in ("company", "bob", "ann", "widget", "gadget")}


def query(db, tree):
    tr = db.new_transaction()
    try:
        return semantic(tr).query(tree)
    finally:
        tr.abort()


def test_group_by_sums_the_orders_of_each_customer(db, cells):
    rows = query(db, {"from": ["via", ["cell", cells["company"]], "orders"], "aggregate": ["sum", ["attr", "total"]],
                      "group_by": [["attr", "customer"]], "order_by": [["aggregate", "desc"]]})["rows"]
    assert rows == [{"group": [MutableObject(cells["bob"])], "sum": Decimal("115")},
                    {"group": [MutableObject(cells["ann"])], "sum": Decimal("70")}]


def test_order_by_and_limit_name_the_customer_closest_to_its_limit(db, cells):
    rows = query(db, {"from": ["via", ["cell", cells["company"]], "customers"],
                      "order_by": [[["-", ["attr", "credit_limit"], ["attr", "committed"]], "asc"]],
                      "limit": 1})["rows"]
    assert [r.entity for r in rows] == [MutableObject(cells["ann"])]


def test_max_of_an_expression(db, cells):
    assert query(db, {"from": ["via", ["cell", cells["company"]], "customers"],
                      "aggregate": ["max", ["-", ["attr", "credit_limit"], ["attr", "committed"]]]})["rows"] == \
        [{"max": Decimal("885")}]


def test_avg_of_the_widget_prices(db, cells):
    assert query(db, {"from": ["via", ["cell", cells["widget"]], "order_lines"],
                      "aggregate": ["avg", ["attr", "price"]]})["rows"] == \
        [{"avg": Decimal("9.666666666666666666666666667")}]


def test_a_limit_still_reads_every_member(db, cells):
    a = db.new_transaction()
    semantic(a).query({"from": ["via", ["cell", cells["company"]], "customers"],
                       "order_by": [[["attr", "credit_limit"], "asc"]], "limit": 1})
    db.run(lambda tr: semantic(tr).update(MutableObject(cells["bob"]), credit_limit=Decimal("2000")))   # not the row
    a.set_root_object("touch", 1)
    with pytest.raises(ProtoConflictError):
        a.commit()


def test_group_by_on_a_withheld_attribute_is_refused_to_agents(db, cells):
    with pytest.raises(ProtoValidationError, match="personal"):
        operations.query(db, {"from": ["via", ["cell", cells["company"]], "orders"], "aggregate": ["count"],
                              "group_by": [["attr", "customer", "name"]]})


def test_a_grouped_row_is_json_through_the_agent_interface(db, cells):
    rows = operations.query(db, {"from": ["via", ["cell", cells["company"]], "orders"],
                                 "aggregate": ["max", ["attr", "total"]], "group_by": [["attr", "customer"]],
                                 "order_by": [["aggregate", "asc"]]})["rows"]
    assert rows == [{"group": [{"cell": cells["ann"]}], "max": "45"}, {"group": [{"cell": cells["bob"]}], "max": "70"}]


@pytest.mark.parametrize("bad", [{"limit": 0}, {"order_by": [[["attr", "total"], "up"]]},
                                 {"group_by": [["attr", "customer"]]},
                                 {"aggregate": ["count"], "order_by": [["aggregate", "asc"]]},
                                 {"aggregate": ["count"], "group_by": [["attr", "a"]],
                                  "order_by": [[["attr", "b"], "asc"]]},
                                 {"limit": True}])
def test_check_query_refuses_malformed_keys(bad):
    with pytest.raises(ProtoValidationError):
        check_query({"from": ["root", "r"], **bad})
