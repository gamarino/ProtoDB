"""The evaluation budget of a call (W7; D123).

Catches: a call that reaches more records than its budget and is answered; a time budget enforced after the
evaluation finished (or by stopping a thread) rather than inside it; a refusal that is not ``budget.exceeded`` with
``retry: never`` and the budget's name in ``field``, or whose message carries what was read; a budget that charges
the records of a slice the caller cannot see (the figure, and so whether a call is refused, would depend on them);
a caller without a budget that is charged anything; a server limit (``budget_records``, ``budget_seconds``) that its
tools do not apply.

Red first: ``test_a_planted_charge_outside_the_scope_is_caught`` charges every member reached, in scope or not, and
sees the slice test's measure differ between the two sizes of the hidden slice.
"""
from __future__ import annotations

import asyncio
import json
import os
import sys
import time
from decimal import Decimal

import pytest

from proto_db import MemoryStorage, ObjectSpace
from proto_db.agent import mcp_server, operations
from proto_db.errors import ProtoValidationError
from proto_db.semantic import expressions, scopes, semantic
from proto_db.semantic.budget import Budget, current_budget, evaluation_budget

pytestmark = [pytest.mark.timeout(300)]

TUTORIAL = os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))),
                        "examples", "tutorial")


@pytest.fixture(autouse=True)
def tutorial_on_path():
    added = TUTORIAL not in sys.path
    if added:
        sys.path.insert(0, TUTORIAL)
    try:
        yield
    finally:
        if added:
            sys.path.remove(TUTORIAL)


def _products(count: int):
    space = ObjectSpace(MemoryStorage())
    db = space.new_database("erp")
    for name in ("erp_model", "erp_sales"):
        db.run(lambda tr, name=name: tr.install_module(name))

    def load(tr):
        s = semantic(tr)
        for number in range(count):
            s.create("erp.Product", name=f"p{number}", sku=f"S{number % 7}")
    db.run(load)
    return space, db


@pytest.fixture(scope="module")
def products():
    space, db = _products(50)
    yield db
    space.close()


COUNT = {"from": ["extent", "erp.Product"], "aggregate": ["count"]}


def test_without_a_budget_nothing_is_charged(products):
    assert current_budget() is None
    assert operations.query(products, COUNT)["rows"] == [{"count": 50}]
    with evaluation_budget() as budget:            # no limit given: no budget at all
        assert budget is None and current_budget() is None


def test_a_call_within_its_budget_is_answered_and_counted(products):
    with evaluation_budget(records=50) as budget:
        assert operations.query(products, COUNT)["rows"] == [{"count": 50}]
    assert budget.visited == 50
    assert current_budget() is None


def test_a_call_over_its_records_budget_is_refused_naming_the_budget(products):
    with evaluation_budget(records=49):
        with pytest.raises(ProtoValidationError) as caught:
            operations.query(products, {"from": ["extent", "erp.Product"], "select": ["name"]})
    shape = operations.refusal(caught.value)
    assert shape["code"] == "budget.exceeded" and shape["retry"] == "never" and shape["field"] == "records"
    assert "49 records visited" in shape["message"]
    assert "p4" not in shape["message"] and shape["entity"] is None and shape["values"] is None


def test_budget_limits_are_checked():
    for records, seconds in ((0, None), (-1, None), (1.5, None), (None, 0), (None, float("inf")), (None, True)):
        with pytest.raises(ProtoValidationError):
            Budget(records, seconds)


def test_a_query_built_to_exceed_the_time_budget_is_refused_within_it():
    """20,000 records take several times the budget unbudgeted; with the budget the refusal arrives within it (plus
    one record's evaluation), counted inside the evaluation, on the calling thread."""
    space, db = _products(20_000)
    try:
        tree = {"from": ["extent", "erp.Product"], "where": ["!=", ["attr", "sku"], ["const", "S3"]],
                "aggregate": ["count"]}
        start = time.perf_counter()
        operations.query(db, tree)
        unbudgeted = time.perf_counter() - start
        seconds = unbudgeted / 4
        start = time.perf_counter()
        with evaluation_budget(seconds=seconds) as budget:
            with pytest.raises(ProtoValidationError) as caught:
                operations.query(db, tree)
        elapsed = time.perf_counter() - start
        shape = operations.refusal(caught.value)
        assert shape["code"] == "budget.exceeded" and shape["field"] == "seconds"
        assert 0 < budget.visited < 20_000
        assert elapsed < seconds + unbudgeted / 8, (elapsed, seconds, unbudgeted)
    finally:
        space.close()


def test_the_server_applies_its_limits_to_every_tool(products):
    server = mcp_server.build_server(products, budget_records=10)
    with pytest.raises(Exception) as caught:
        asyncio.run(server.call_tool("query", {"tree": {"from": ["extent", "erp.Product"], "select": ["name"]}}))
    shape = json.loads(mcp_server._refusal_text(caught.value.__cause__))
    assert shape["code"] == "budget.exceeded" and shape["retry"] == "never"
    answer = asyncio.run(server.call_tool("list_entities", {}))       # reaches no record: never charged
    assert answer
    with pytest.raises(ProtoValidationError):
        mcp_server.build_server(products, budget_seconds=-1)


# -- the budget is charged inside the slice ------------------------------------------------------------------------

def _scoped(hidden: int):
    """North and South, Globex's orders in both (South's ``hidden`` times as many), and North's agent."""
    space = ObjectSpace(MemoryStorage())
    db = space.new_database("erp")
    for name in ("erp_model", "erp_sales", "erp_scopes"):
        db.run(lambda tr, name=name: tr.install_module(name))

    def load(tr):
        s = semantic(tr)
        north = s.create("erp.BusinessUnit", name="North", sales_basis="orders")
        south = s.create("erp.BusinessUnit", name="South", sales_basis="orders")
        ann = s.create("erp.User", login="ann", name="Ann Lee")
        pat = s.create("erp.Person", name="Pat Doe", company="Globex")
        deal = s.create("erp.Opportunity", number=1, title="deal", amount=Decimal(1), owner=ann, contact=pat)
        globex = s.create("erp.Company", name="Globex")
        pump = s.create("erp.Product", name="Pump")
        for number, unit in [(n, north) for n in range(3)] + [(100 + n, south) for n in range(3 * hidden)]:
            order = s.create("erp.SalesOrder", number=number, customer=globex, contact=pat, opportunity=deal,
                             business_unit=unit)
            s.relate("erp.OrderLine", order=order, product=pump, quantity=Decimal(1), agreed_price=Decimal(5))
        role = scopes.create_role(s, "sales", ["erp.SalesOrder", "erp.OrderLine", "erp.Company"])
        agent = scopes.create_principal(s, "north", kind="agent", roles=[role], bindings={"company": [north]})
        return globex, agent
    globex, agent = db.run(load)
    return space, db, globex, agent


def _visited(db, globex, agent) -> int:
    tree = {"from": ["via", ["cell", globex.name], "orders"], "aggregate": ["sum", ["attr", "total"]]}
    with evaluation_budget(records=10 ** 6) as budget:
        assert operations.query(db, tree, principal=agent)["rows"] == [{"sum": "15"}]
    return budget.visited


def _visited_at(hidden_sizes) -> list:
    out = []
    for hidden in hidden_sizes:
        space, db, globex, agent = _scoped(hidden)
        try:
            out.append(_visited(db, globex, agent))
        finally:
            space.close()
    return out


def test_the_records_of_a_hidden_slice_are_never_charged():
    small, large = _visited_at((1, 10))
    assert small == large > 0


def test_a_planted_charge_outside_the_scope_is_caught(monkeypatch):
    def planted(holder, step, member):
        budget = expressions._BUDGET.get()
        if budget is not None and member is not expressions.MISSING:
            budget.charge()                 # charged before the scope test: the defect
        check = expressions._REACHED.get()
        if check is not None and member is not expressions.MISSING and (
                expressions.scope_active() is None or expressions.in_scope(member, "reached")):
            check(holder, step, member)
    monkeypatch.setattr(expressions, "reached", planted)
    from proto_db.semantic import entities
    monkeypatch.setattr(entities, "reached", planted)
    # The per-end index (D150) serves the caller's bucket, so a hidden member is never reached at all: the plant reads
    # the whole end too.
    monkeypatch.setattr(scopes.ScopeView, "end_slice",
                        lambda self, holder, end, collection, holder_cell=None: (collection, None))
    small, large = _visited_at((1, 10))
    assert small != large
