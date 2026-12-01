"""A query that compares or computes across the kinds the catalog declares is refused before anything is read
(Task 22h, maintainer ruling 1; decision D93).

Catches: an agent query whose refusal of a date compared with a text depends on whether a dated entity is stored (over
none it answered "no rows", a confident wrong answer); a ``check_query`` that passes the same tree as ``ok``; a
program's query that loses D28's total meaning (a comparison of two kinds is false, never refused); a refusal for a
term whose kind the catalog does not state; a kind refusal that comes before, and so tells apart, the withholding of
a personal attribute.
"""
from __future__ import annotations

from datetime import date
from decimal import Decimal

import pytest

from proto_db.agent import operations
from proto_db.errors import ProtoValidationError
from proto_db.semantic import semantic
from proto_db.semantic.diagnostics import diagnose
from proto_db.storage.memory import MemoryStorage
from proto_db.transactions import ObjectSpace
from tests.unit.semantic_modules import MAPPING
from tests.unit.test_agent_operations import _load

pytestmark = [pytest.mark.timeout(120)]

ORDERS = ["extent", "acme.sales.Order"]
AFTER_A_TEXT = [">", ["attr", "date"], ["const", "2026-11-01"]]


@pytest.fixture
def space():
    space = ObjectSpace(MemoryStorage(), modules_mapping=MAPPING)
    try:
        yield space
    finally:
        space.close()


@pytest.fixture
def empty(space):
    """A database whose catalog declares orders and holds none."""
    database = space.new_database("empty")
    database.run(lambda tr: tr.install_module("acme_sales"))
    return database


@pytest.fixture
def full(space):
    database = space.new_database("full")
    database.run(lambda tr: tr.install_module("acme_sales"))
    _load(database)
    return database


def _refusal(db, tree) -> str:
    with pytest.raises(ProtoValidationError) as refused:
        operations.query(db, tree)
    return str(refused.value)


@pytest.mark.parametrize("name", ["empty", "full"])
def test_the_agent_refuses_a_date_compared_with_a_text_whatever_is_stored(request, name):
    db = request.getfixturevalue(name)
    message = _refusal(db, {"from": ORDERS, "where": AFTER_A_TEXT, "aggregate": ["count"]})
    assert "'>'" in message and "date" in message and "text" in message and "'date'" in message
    assert "2026-11-01" not in message                  # the constant is named by its kind only


@pytest.mark.parametrize("name", ["empty", "full"])
def test_check_query_reports_it_as_an_error_whatever_is_stored(request, name):
    db = request.getfixturevalue(name)
    answer = operations.check_query(db, {"from": ORDERS, "where": AFTER_A_TEXT, "aggregate": ["count"]})
    assert answer["ok"] is False
    [found] = [d for d in answer["diagnostics"] if d["code"] == "wrong_kind"]
    assert (found["severity"], found["path"], found["element"]) == ("error", "/where", "acme.sales.Order.date")
    assert found["catalog"]["value_type"] == "date"
    assert "date" in found["repair"] and "text" in found["repair"]
    checked = operations.query(db, {"from": ORDERS, "where": AFTER_A_TEXT, "aggregate": ["count"]}, checked=True)
    assert checked["ok"] is False and "rows" not in checked


def test_a_program_query_refuses_it_too_and_diagnose_reports_it(empty, full):
    """Task 22h fix round, ruling 1: one behaviour for every consumer.  A program's query over declared kinds is
    refused before reading, as the agent's is; ``diagnose`` reports it.  D28's "false" stays where no kind is
    declared: a query over the stored structure alone (``query_stored``)."""
    from proto_db.semantic.entities import query_stored
    for db in (empty, full):
        tr = db.new_transaction()
        s = semantic(tr)
        tree = {"from": ORDERS, "where": AFTER_A_TEXT, "aggregate": ["count"]}
        with pytest.raises(ProtoValidationError, match=r"'date', a date, with a constant, a text"):
            s.query(tree)
        assert [d["code"] for d in diagnose(s, tree)] == ["wrong_kind"]
        tr.abort()
    world = _load(full)
    raw = {"from": ["via", ["cell", world["company"].name], "orders"], "where": AFTER_A_TEXT, "aggregate": ["count"]}
    assert query_stored(full.snapshot_at(full.new_transaction().snapshot_ref), raw)["rows"] == [{"count": 0}]


@pytest.mark.parametrize("where", [
    [">", ["const", "2026-11-01"], ["attr", "date"]],                          # the constant first
    ["and", ["==", ["attr", "number"], ["const", 1]], ["<", ["attr", "date"], ["const", "x"]]],   # nested
    ["==", ["attr", "number"], ["const", "1"]],                                # a number with a text
    ["!=", ["attr", "date"], ["attr", "number"]],                              # two attributes
    ["==", ["attr", "state"], ["const", 1]],                                   # an enumerated text with a number
    ["in", ["attr", "date"], ["const", ["2026-11-01"]]],                       # a date among texts
    ["in", ["attr", "number"], ["const", [1, "2"]]]])                          # one text among numbers
def test_every_declared_cross_kind_comparison_is_refused_over_no_member(empty, where):
    _refusal(empty, {"from": ORDERS, "where": where})


@pytest.mark.parametrize("where, rows", [
    ([">", ["attr", "date"], ["const", date(2026, 6, 1)]], [{"count": 3}]),   # one kind
    (["==", ["attr", "number"], ["const", Decimal("1.0")]], [{"count": 1}]),  # int and decimal are one kind
    (["==", ["attr", "date"], ["const", None]], [{"count": 0}]),             # nil keeps its meaning
    (["is_missing", ["attr", "date"]], [{"count": 0}]),
    (["in", ["attr", "number"], ["const", [1, Decimal(2), None]]], [{"count": 2}]),   # numbers, and nil
    (["in", ["attr", "date"], ["const", []]], [{"count": 0}])])                      # an empty list
def test_what_one_kind_compares_is_answered(full, where, rows):
    assert operations.query(full, {"from": ORDERS, "where": where, "aggregate": ["count"]})["rows"] == rows
    assert operations.check_query(full, {"from": ORDERS, "where": where, "aggregate": ["count"]})["ok"] is True


def test_arithmetic_and_sums_over_a_kind_they_do_not_take_are_refused_over_no_member(empty):
    message = _refusal(empty, {"from": ORDERS, "aggregate": ["sum", ["attr", "date"]]})
    assert "'sum'" in message and "date" in message
    _refusal(empty, {"from": ORDERS, "where": [">", ["+", ["attr", "date"], ["const", 1]], ["const", 2]]})
    _refusal(empty, {"from": ORDERS, "where": ["not", ["attr", "number"]]})
    found = operations.check_query(empty, {"from": ORDERS, "aggregate": ["sum", ["attr", "date"]]})
    assert [(d["code"], d["path"]) for d in found["diagnostics"]] == [("wrong_kind", "/aggregate")]


def test_the_withholding_screen_comes_before_the_kind(full):
    """Comparing a personal attribute with a number is refused as a withheld read, the same message as with a text:
    the kind check is no oracle on what the agent may not read."""
    lines = ["extent", "acme.sales.OrderLine"]
    texts = _refusal(full, {"from": lines, "where": ["==", ["attr", "order", "customer", "name"], ["const", "Bob"]]})
    number = _refusal(full, {"from": lines, "where": ["==", ["attr", "order", "customer", "name"], ["const", 3]]})
    assert texts == number and "name" in number


def test_a_fault_in_the_judge_is_never_an_acceptance(empty, monkeypatch):
    """Task 22h review Minor 4: a fault in the static judge propagates; it is never taken for "nothing to refuse"
    (a malformed tree is refused by the shape check before the judge runs)."""
    from proto_db.semantic import kinds

    def faulty(self, *args):
        raise TypeError("a fault in the judge")
    monkeypatch.setattr(kinds._Judge, "visit", faulty)
    s = semantic(empty.new_transaction())
    with pytest.raises(TypeError, match="a fault in the judge"):
        s.query({"from": ORDERS, "where": AFTER_A_TEXT, "aggregate": ["count"]})
    monkeypatch.undo()
    with pytest.raises(ProtoValidationError):
        s.query({"from": ORDERS, "where": [">", ["attr"], 1], "aggregate": ["count"]})
