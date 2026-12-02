"""Type-wide queries: the ``extent`` origin, every current entity of a type and its subtypes (Task 22e, part B).

Catches: a query that can only start at one cell or a root, so "every opportunity" needs a detour through some
entity that happens to reach them all; an extent that misses a subtype, an entity a reclassification moved down into
a subtype while its cell keeps the supertype's name, or one in a cell named for a second supertype (multiple
inheritance); an extent in no fixed order; an extent that ignores ``where``, ``select``, aggregates, ``group_by``,
``order_by``, ``limit`` or ``as_of``; a term the type does not declare that is read as missing instead of refused;
``check_query``, the diagnostics or ``explain`` that do not know the origin; an agent that reads a withheld attribute
through an extent, enumerates a type the catalog does not describe, or uses an extent in raw mode (no catalog says what
a type's family is: fail closed); an MCP baseline description that changes.
"""
from __future__ import annotations

from datetime import date
from decimal import Decimal

import pytest

from proto_db.agent import mcp_server, operations
from proto_db.errors import ProtoValidationError
from proto_db.semantic import semantic
from proto_db.semantic.entities import check_query
from proto_db.storage.memory import MemoryStorage
from proto_db.transactions import ObjectSpace
from proto_db.values import MutableObject
from tests.unit.semantic_modules import MAPPING
from tests.unit.test_agent_operations import _load

pytestmark = [pytest.mark.timeout(120)]

ORDER, RUSH, CUSTOMER = "acme.sales.Order", "acme.sales.RushOrder", "acme.sales.Customer"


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
    database.run(lambda tr: tr.install_module("acme_rush"))
    return database


@pytest.fixture
def cells(db):
    return _load(db, rush=True)


def ask(db, tree, **kwargs):
    tr = db.new_transaction()
    try:
        return semantic(tr).query(tree, **kwargs)
    finally:
        tr.abort()


def numbers(answer) -> list:
    return [row["number"] for row in answer["rows"]]


# -- the shape ---------------------------------------------------------------------------------------------------

def test_the_shape_of_an_extent():
    check_query({"from": ["extent", ORDER]})
    for bad in (["extent"], ["extent", ""], ["extent", 3], ["extent", ORDER, "lines"], ["extent", [ORDER]]):
        with pytest.raises(ProtoValidationError, match="extent"):
            check_query({"from": bad})


def test_an_extent_is_an_origin_of_the_from_only(db, cells):
    with pytest.raises(ProtoValidationError):
        ask(db, {"from": ["root", "x"], "where": ["==", ["extent", ORDER], ["const", 1]]})
    with pytest.raises(ProtoValidationError):
        ask(db, {"from": ["via", ["extent", ORDER], "lines"]})


def test_an_extent_of_a_type_the_catalog_does_not_describe_is_refused(db, cells):
    with pytest.raises(ProtoValidationError, match="describes no type 'acme.sales.Nope'"):
        ask(db, {"from": ["extent", "acme.sales.Nope"]})


# -- what it reads ---------------------------------------------------------------------------------------------------

def test_an_extent_is_every_entity_of_the_type_and_its_subtypes_in_cell_name_order(db, cells):
    answer = ask(db, {"from": ["extent", ORDER], "select": ["number"]}, members=True)
    assert sorted(numbers(answer)) == [1, 2, 3, 4, 5]
    entities = [version.entity.name for version in answer["members"]]
    assert entities == sorted(entities)
    assert {type(version.record).__type_name__ for version in answer["members"]} == {ORDER, RUSH}
    assert numbers(ask(db, {"from": ["extent", RUSH], "select": ["number"]})) == [5]
    assert ask(db, {"from": ["extent", ORDER], "select": ["number"]})["rows"] == answer["rows"]   # deterministic


def test_an_extent_with_where_select_order_and_limit(db, cells):
    tree = {"from": ["extent", ORDER], "where": [">=", ["attr", "date"], ["const", date(2026, 6, 1)]],
            "select": ["number", "customer.credit_limit"], "order_by": [[["attr", "date"], "desc"]], "limit": 2}
    answer = ask(db, tree)
    assert answer["rows"] == [{"number": 3, "customer.credit_limit": Decimal("1000")},
                              {"number": 2, "customer.credit_limit": Decimal("100")}]
    assert answer["explain"] == {"from": ["extent", ORDER], "plan": None, "indexed": [],
                                 "residual": [[">=", ["attr", "date"], ["const", date(2026, 6, 1)]]]}
    assert {(t["type_name"], t["name"]) for t in answer["terms"]} >= {(ORDER, "number"), (ORDER, "customer"),
                                                                      (CUSTOMER, "credit_limit")}


def test_an_extent_with_aggregates_and_groups(db, cells):
    assert ask(db, {"from": ["extent", ORDER], "aggregate": ["count"]})["rows"] == [{"count": 5}]
    assert ask(db, {"from": ["extent", CUSTOMER], "aggregate": ["sum", ["attr", "credit_limit"]]})["rows"] == \
        [{"sum": Decimal("1100")}]
    rows = ask(db, {"from": ["extent", ORDER], "aggregate": ["count"], "group_by": [["attr", "customer"]],
                    "order_by": [["aggregate", "desc"]]})["rows"]
    assert [(row["group"][0].name, row["count"]) for row in rows] == [(cells["bob"].name, 3), (cells["ann"].name, 2)]


def test_an_extent_with_of_type(db, cells):
    answer = ask(db, {"from": ["extent", ORDER], "of_type": RUSH, "select": ["number", "priority"]})
    assert answer["rows"] == [{"number": 5, "priority": 1}]


def test_a_term_the_type_does_not_declare_is_refused_before_reading(db, cells):
    with pytest.raises(ProtoValidationError, match="declares no attribute or role 'nope'"):
        ask(db, {"from": ["extent", ORDER], "where": ["==", ["attr", "nope"], ["const", 1]]})
    with pytest.raises(ProtoValidationError, match="declares no attribute or role 'nope'"):
        tr = db.new_transaction()
        try:
            semantic(tr).check_declared({"from": ["extent", ORDER], "select": ["nope"]})
        finally:
            tr.abort()


def test_an_extent_as_of_reads_the_entities_of_that_version(db, cells):
    tr = db.new_transaction()
    old = semantic(db.snapshot_at(tr.snapshot_ref))
    tr.abort()
    ref = old.version()["ref"]
    db.run(lambda tr: semantic(tr).create(ORDER, number=6, company=cells["company"], customer=cells["ann"]))
    assert ask(db, {"from": ["extent", ORDER], "aggregate": ["count"]})["rows"] == [{"count": 6}]
    assert old.query({"from": ["extent", ORDER], "aggregate": ["count"], "as_of": ref})["rows"] == [{"count": 5}]
    agent = operations.query(db, {"from": ["extent", ORDER], "aggregate": ["count"],
                                  "as_of": operations.to_json(ref)})
    assert agent["rows"] == [{"count": 5}]


def test_an_extent_finds_an_entity_reclassified_into_a_subtype(db, cells):
    order = cells["orders"][0]
    db.run(lambda tr: semantic(tr).reclassify(order, RUSH))
    assert order.name.startswith(ORDER + "#")
    assert sorted(numbers(ask(db, {"from": ["extent", RUSH], "select": ["number"]}))) == [1, 5]
    assert sorted(numbers(ask(db, {"from": ["extent", ORDER], "select": ["number"]}))) == [1, 2, 3, 4, 5]


def test_an_extent_inside_a_transaction_sees_its_own_new_entities(db, cells):
    tr = db.new_transaction()
    try:
        s = semantic(tr)
        s.create(ORDER, number=7, company=cells["company"], customer=cells["bob"])
        assert s.query({"from": ["extent", ORDER], "aggregate": ["count"]})["rows"] == [{"count": 6}]
    finally:
        tr.abort()


def test_an_empty_extent(db):
    assert ask(db, {"from": ["extent", ORDER], "aggregate": ["count"]})["rows"] == [{"count": 0}]
    assert ask(db, {"from": ["extent", ORDER]})["rows"] == []


def test_the_raw_engine_refuses_an_extent(db, cells):
    from proto_db.semantic.entities import query_stored
    tr = db.new_transaction()
    snapshot = db.snapshot_at(tr.snapshot_ref)
    tr.abort()
    with pytest.raises(ProtoValidationError, match="extent.*catalog"):
        query_stored(snapshot, {"from": ["extent", ORDER]})


# -- check_query and the diagnostics --------------------------------------------------------------------------------

def test_check_query_knows_an_extent(db, cells):
    answer = operations.check_query(db, {"from": ["extent", ORDER], "aggregate": ["sum", ["attr", "number"]]})
    assert answer["ok"] is True and answer["diagnostics"] == []
    with pytest.raises(ProtoValidationError, match="declares no attribute or role 'nope'"):
        operations.check_query(db, {"from": ["extent", ORDER], "select": ["nope"]})
    answer = operations.check_query(db, {"from": ["extent", ORDER], "where": ["==", ["attr", "state"],
                                                                              ["const", "shipped"]]})
    # state's values are described, not enforced: a warning (Task 22k, ruling 3)
    assert answer["ok"] is True and [(d["code"], d["severity"]) for d in answer["diagnostics"]] == \
        [("undeclared_value", "warning")]


# -- the agent interface -----------------------------------------------------------------------------------------------

def test_the_agent_reads_an_extent(db, cells):
    answer = operations.query(db, {"from": ["extent", ORDER], "select": ["number"], "order_by": [[["attr", "number"],
                                                                                                    "asc"]]})
    assert [row["values"]["number"] for row in answer["rows"]] == [1, 2, 3, 4, 5]
    assert [row["type_name"] for row in answer["rows"]] == [ORDER] * 4 + [RUSH]
    assert all(row["entity"]["cell"].startswith(ORDER + "#") or row["entity"]["cell"].startswith(RUSH + "#")
               for row in answer["rows"])
    assert answer["explain"]["from"] == ["extent", ORDER]
    assert operations.query(db, {"from": ["extent", ORDER], "of_type": RUSH, "aggregate": ["count"]})["rows"] == \
        [{"count": 1}]


def test_the_agent_never_reads_a_withheld_attribute_through_an_extent(db, cells):
    answer = operations.query(db, {"from": ["extent", CUSTOMER]})
    assert len(answer["rows"]) == 2
    assert all("name" not in row["values"] for row in answer["rows"])
    assert all("credit_limit" in row["values"] for row in answer["rows"])
    answer = operations.query(db, {"from": ["extent", CUSTOMER], "select": ["name", "credit_limit"]})
    assert all(set(row["values"]) == {"credit_limit"} for row in answer["rows"])
    for tree in ({"from": ["extent", CUSTOMER], "where": ["==", ["attr", "name"], ["const", "Ann"]]},
                 {"from": ["extent", ORDER], "group_by": [["attr", "customer", "name"]], "aggregate": ["count"]},
                 {"from": ["extent", ORDER], "order_by": [[["attr", "customer", "name"], "asc"]]}):
        with pytest.raises(ProtoValidationError, match="'name' of acme.sales.Customer, which is personal"):
            operations.query(db, tree)
        with pytest.raises(ProtoValidationError, match="'name' of acme.sales.Customer, which is personal"):
            operations.check_query(db, tree)


def test_the_agent_may_not_enumerate_a_type_the_catalog_does_not_describe(db, cells):
    for tree in ({"from": ["extent", "acme.sales.Nope"]}, {"from": ["extent", "proto_db.catalog.Module"]}):
        with pytest.raises(ProtoValidationError, match="describes no type"):
            operations.query(db, tree)
        with pytest.raises(ProtoValidationError, match="describes no type"):
            operations.check_query(db, tree)


def test_raw_mode_refuses_an_extent(db, cells):
    with pytest.raises(ProtoValidationError, match="extent"):
        operations.query(db, {"from": ["extent", ORDER]}, raw=True)


def test_the_mcp_query_description_teaches_the_extent_and_the_baseline_is_unchanged():
    assert "[\"extent\", <type name>]" in mcp_server._QUERY_HELP
    assert "extent" not in mcp_server._BASELINE_QUERY_HELP
    assert mcp_server._BASELINE_QUERY_HELP.startswith(
        "Run a query tree (spec section 11): {\"from\": [\"via\", [\"cell\", <cell name>], <role>, ...] or "
        "[\"root\", <name>], \"of_type\": <type name>? (subtypes included), ")


def test_a_cell_handle_is_the_entity_an_extent_row_reads(db, cells):
    answer = ask(db, {"from": ["extent", CUSTOMER]}, members=True)
    assert {version.entity for version in answer["members"]} == {cells["bob"], cells["ann"]}
    assert all(isinstance(version.entity, MutableObject) for version in answer["members"])


def test_an_extent_finds_an_entity_in_a_cell_named_for_a_second_supertype(space):
    """``acme.rc.S`` is a subtype of ``T`` and ``U``: an entity created as a ``U`` and reclassified as an ``S`` keeps
    its cell named for ``U``, which is not in ``T``'s family by name; the extent of ``T`` still finds it."""
    rc = space.new_database("rc")
    rc.run(lambda tr: tr.install_module("acme_reclass"))
    t = rc.run(lambda tr: semantic(tr).create("acme.rc.T", label="plain"))
    u = rc.run(lambda tr: semantic(tr).create("acme.rc.U", x=1))
    rc.run(lambda tr: semantic(tr).reclassify(u, "acme.rc.S"))
    assert u.name.startswith("acme.rc.U#")
    assert t.name.startswith("acme.rc.T#")
    rows = ask(rc, {"from": ["extent", "acme.rc.T"], "select": ["label"]})["rows"]
    assert rows == [{"label": "plain"}, {}]          # in cell name order: T#... before U#... (no label: left out)
    assert ask(rc, {"from": ["extent", "acme.rc.S"], "select": ["x"]})["rows"] == [{"x": 1}]
