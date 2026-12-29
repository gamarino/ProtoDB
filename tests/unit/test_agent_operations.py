"""The agent operations (spec section 11; Task 7; preflight F18, F19, F23 and row 45).

Catches: a list or a description that loses the label, the meaning or the provenance; a term reported as
answerable when nothing in the catalog names it, or a substring match counted as a match (S7); a query that
runs a second engine (no ``explain`` naming the index), reports another version than the one it read, or
reads the current version when ``as_of`` names an older one; ``of_type`` that drops subtypes or keeps
supertypes; a ``personal`` or ``secret`` attribute that reaches the agent through a row, a ``select``, a
``where`` or an aggregate (directly, through a role path or through a computed attribute); raw mode that
leaks the catalog (labels, meanings, provenance, reserved roots); values that are not JSON-ready.
"""
from __future__ import annotations

import base64
import json
from datetime import date
from decimal import Decimal

import pytest

from proto_db.agent import operations
from proto_db.agent.operations import check_answerable, describe, list_entities, query, to_json
from proto_db.errors import ProtoValidationError
from proto_db.semantic import semantic
from proto_db.storage.memory import MemoryStorage
from proto_db.transactions import ObjectSpace
from proto_db.values import MutableObject
from tests.unit.semantic_modules import MAPPING

pytestmark = [pytest.mark.timeout(120)]

ORDER, LINE, CUSTOMER = "acme.sales.Order", "acme.sales.OrderLine", "acme.sales.Customer"
JUNE = ["and", [">=", ["attr", "order", "date"], ["const", date(2026, 6, 1)]],
        ["<=", ["attr", "order", "date"], ["const", date(2026, 6, 30)]]]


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
    return database


def _load(db, *, rush: bool = False, attribution=None) -> dict:
    """A company, two customers, two products and four orders (two in June), every ``one`` role set, in one commit
    attributed with ``attribution`` (D75; ``None``: unknown)."""
    def build(tr):
        s = semantic(tr)
        company = s.create("acme.core.Company", name="ACME")
        bob = s.create(CUSTOMER, name="Bob", credit_limit=Decimal("1000"), company=company)
        ann = s.create(CUSTOMER, name="Ann", credit_limit=Decimal("100"), company=company)
        widget = s.create("acme.catalog.Product", name="widget", list_price=Decimal("10"), company=company)
        gadget = s.create("acme.catalog.Product", name="gadget", list_price=Decimal("25"), company=company)
        orders = []
        plan = [(1, bob, date(2026, 6, 3), [(widget, "2", "10"), (gadget, "1", "25")]),
                (2, ann, date(2026, 6, 20), [(widget, "5", "9")]),
                (3, bob, date(2026, 7, 1), [(widget, "7", "10")]),
                (4, ann, date(2026, 5, 31), [(gadget, "1", "25")])]
        for number, customer, day, lines in plan:
            order = s.create(ORDER, number=number, date=day, company=company, customer=customer)
            for product, quantity, price in lines:
                s.relate(LINE, order=order, product=product, quantity=Decimal(quantity), price=Decimal(price))
            orders.append(order)
        rushed = None
        if rush:
            rushed = s.create("acme.sales.RushOrder", number=5, date=date(2026, 6, 9), company=company,
                              customer=bob, priority=1)
        return {"company": company, "bob": bob, "ann": ann, "widget": widget, "gadget": gadget, "orders": orders,
                "rush": rushed}
    return db.run(build, attribution=attribution)


def _index_names(explain) -> set:
    found, stack = set(), [explain]
    while stack:
        node = stack.pop()
        if isinstance(node, dict):
            if isinstance(node.get("index"), dict):
                found.add(node["index"]["index"])
            stack.extend(node.values())
        elif isinstance(node, list):
            stack.extend(node)
    return found


def _json_ready(value) -> None:
    """``value`` round-trips through ``json`` unchanged (only JSON types inside)."""
    assert json.loads(json.dumps(value)) == value


# -- list_entities and describe -------------------------------------------------------------------------

def test_list_entities_gives_label_and_meaning(db):
    world = _load(db)
    listed = list_entities(db)
    _json_ready(listed)
    assert set(listed) == {"entities", "next"} and listed["next"] is None
    by_name = {e["type_name"]: e for e in listed["entities"]}
    assert set(by_name) == {"acme.core.Company", CUSTOMER, "acme.catalog.Product", ORDER, LINE}
    assert by_name[ORDER]["label"] == {"und": "Order"}
    assert by_name[ORDER]["meaning"].startswith("A customer's order")
    assert by_name[LINE]["label"] is None and by_name[LINE]["meaning"].startswith("A product included")
    # where an agent starts: the cells of each entity type (a relationship's atoms have none)
    assert by_name["acme.core.Company"]["cells"] == [world["company"].name]
    assert sorted(by_name[CUSTOMER]["cells"]) == sorted([world["bob"].name, world["ann"].name])
    assert sorted(by_name[ORDER]["cells"]) == sorted(o.name for o in world["orders"])
    assert by_name[LINE]["cells"] == []
    purchase = list_entities(db, "purchase")                                       # by synonym
    assert [e["type_name"] for e in purchase["entities"]] == [ORDER] and len(purchase["entities"][0]["cells"]) == 4
    assert list_entities(db, "advertising") == {"entities": [], "next": None}


def test_list_entities_pages_its_cells(db):
    world = _load(db)
    expected = sorted([world["company"].name, world["bob"].name, world["ann"].name, world["widget"].name,
                       world["gadget"].name, *(o.name for o in world["orders"])])
    seen, after, pages = [], None, 0
    while True:
        page = list_entities(db, limit=3, after=after)
        _json_ready(page)
        cells = [c for e in page["entities"] for c in e["cells"]]
        assert len(cells) <= 3
        seen += cells
        pages += 1
        after = page["next"]
        if after is None:
            break
        db.run(lambda tr: semantic(tr).create("acme.core.Company", name=f"later {pages}"))   # pages read one version
    assert sorted(seen) == expected and pages == 3
    raw, after = [], None
    while True:
        page = list_entities(db, limit=4, after=after, raw=True)
        raw += page["cells"]
        after = page["next"]
        if after is None:
            break
    assert len(raw) == len(expected) + 2 and set(expected) <= set(raw)               # the two later companies
    with pytest.raises(ProtoValidationError):
        list_entities(db, limit=0)
    with pytest.raises(ProtoValidationError):
        list_entities(db, after="not a token")


def test_describe_includes_provenance(db):
    db.run(lambda tr: tr.install_module("acme_delivery"))
    order = describe(db, ORDER)
    _json_ready(order)
    elements = {e["name"]: e for e in order["attributes"] + order.get("roles", [])}
    assert order["kind"] == "entity" and order["meaning"].startswith("A customer's order")
    assert elements["delivery_date"]["provenance"] == ["acme_delivery"]
    assert elements["number"]["provenance"] == ["acme_sales", "acme_delivery"]
    assert elements["number"]["label"] == {"und": "Order no."}
    customer = describe(db, CUSTOMER)
    name = next(e for e in customer["attributes"] if e["name"] == "name")
    assert name["sensitivity"] == "personal"                     # describe lists a personal attribute
    with pytest.raises(ProtoValidationError, match="advertising"):
        describe(db, "acme.ads.advertising")


# -- check_answerable -----------------------------------------------------------------------------------

def test_advertising_is_not_answerable(db):
    answer = check_answerable(db, ["advertising", "spend"])
    _json_ready(answer)
    assert answer["answerable"] is False
    assert sorted(answer["unmatched"]) == ["advertising", "spend"]
    assert answer["matches"] == {"advertising": [], "spend": []}


def test_answerable_terms_match_by_name_label_and_synonym_case_folded(db):
    answer = check_answerable(db, ["Credit_Limit", "PURCHASE ORDER", "customer", "price"])
    assert answer["answerable"] is True and answer["unmatched"] == []
    assert {"kind": "attribute", "type_name": CUSTOMER, "name": "credit_limit", "via": "name"} \
        in answer["matches"]["Credit_Limit"]
    assert {"kind": "entity", "type_name": ORDER, "name": None, "via": "synonym"} in answer["matches"]["PURCHASE ORDER"]
    assert {"kind": "entity", "type_name": CUSTOMER, "name": None, "via": "name"} in answer["matches"]["customer"]
    assert {"kind": "role", "type_name": ORDER, "name": "customer", "via": "name"} in answer["matches"]["customer"]
    assert {"kind": "attribute", "type_name": LINE, "name": "price", "via": "name"} in answer["matches"]["price"]
    # "price" is part of "list_price": a suggestion, never a match (S7)
    assert all(c["name"] != "list_price" for c in answer["matches"]["price"])
    near = check_answerable(db, ["limit"])
    assert near["answerable"] is False and near["unmatched"] == ["limit"]
    assert {"kind": "attribute", "type_name": CUSTOMER, "name": "credit_limit", "via": "name"} \
        in near["suggestions"]["limit"]


# -- query ----------------------------------------------------------------------------------------------

def test_product_sales_in_june(db):
    world = _load(db)

    def other_months(tr):               # enough widget lines outside June for the planner to prefer the index
        s = semantic(tr)
        for number, month in enumerate((1, 2, 3, 4, 8, 9, 10, 11, 12), start=10):
            order = s.create(ORDER, number=number, date=date(2026, month, 15), company=world["company"],
                             customer=world["bob"])
            for _ in range(2):
                s.relate(LINE, order=order, product=world["widget"], quantity=Decimal(1), price=Decimal(10))
    db.run(other_months)
    tree ={"from": ["via", ["cell", world["widget"].name], "order_lines"], "where": JUNE,
            "select": ["quantity", "price"]}
    answer = query(db, tree)
    _json_ready(answer)
    assert set(answer) == {"rows", "explain", "version", "query", "terms", "trust"}
    assert sorted(row["values"]["quantity"] for row in answer["rows"]) == ["2", "5"]
    assert "by_order_date" in _index_names(answer["explain"])
    tr = db.new_transaction()
    snapshot = db.snapshot_at(tr.snapshot_ref)
    tr.abort()
    assert answer["version"] == {"number": snapshot.version, "ref": base64.b64encode(snapshot.ref).decode("ascii")}
    assert answer["query"]["where"][1][2] == ["const", "2026-06-01"]
    assert {"type_name": LINE, "name": "quantity", "kind": "field", "certification": None,
            "sensitivity": "internal"} in answer["terms"]
    total = query(db, {**tree, "select": None, "aggregate": ["sum", ["attr", "quantity"]]})
    assert total["rows"] == [{"sum": "7"}]


def test_closest_to_limit(db):
    world = _load(db)
    answer = query(db, {"from": ["via", ["cell", world["company"].name], "customers"],
                        "select": ["name", "committed", "credit_limit"],
                        "order_by": [[["-", ["attr", "credit_limit"], ["attr", "committed"]], "asc"]], "limit": 1})
    [closest] = answer["rows"]                      # one tree: the engine orders and cuts
    assert closest["entity"] == {"cell": world["ann"].name}
    assert closest["values"] == {"committed": "70", "credit_limit": "100"}       # name is personal: omitted


def test_query_as_of_reads_that_version(db):
    world = _load(db)
    before = query(db, {"from": ["via", ["cell", world["company"].name], "orders"], "aggregate": ["count"]})
    db.run(lambda tr: semantic(tr).create(ORDER, number=9, date=date(2026, 6, 1), company=world["company"],
                                          customer=world["bob"]))
    now = query(db, {"from": ["via", ["cell", world["company"].name], "orders"], "aggregate": ["count"]})
    assert (before["rows"], now["rows"]) == ([{"count": 4}], [{"count": 5}])
    assert now["version"]["number"] == before["version"]["number"] + 1
    then = query(db, {"from": ["via", ["cell", world["company"].name], "orders"], "aggregate": ["count"],
                      "as_of": before["version"]["ref"]})
    assert then["rows"] == [{"count": 4}] and then["version"] == before["version"]
    with pytest.raises(ProtoValidationError):
        query(db, {"from": ["via", ["cell", world["company"].name], "orders"], "as_of": "not base64!"})


def test_query_over_orders_includes_subtypes_and_of_type_narrows(db):
    db.run(lambda tr: tr.install_module("acme_rush"))
    world = _load(db, rush=True)
    orders = ["via", ["cell", world["bob"].name], "orders"]
    every = query(db, {"from": orders, "select": ["number"]})
    assert sorted(r["values"]["number"] for r in every["rows"]) == [1, 3, 5]          # the RushOrder included
    urgent = query(db, {"from": orders, "where": ["==", ["attr", "priority"], ["const", 1]], "select": ["number"]})
    assert [r["values"]["number"] for r in urgent["rows"]] == [5]                     # false for plain orders
    rushed = query(db, {"from": orders, "of_type": "acme.sales.RushOrder"})
    assert [r["entity"] for r in rushed["rows"]] == [{"cell": world["rush"].name}]
    assert rushed["rows"][0]["type_name"] == "acme.sales.RushOrder"
    assert rushed["rows"][0]["values"]["priority"] == 1
    plain = query(db, {"from": orders, "of_type": ORDER})
    assert len(plain["rows"]) == 3


def test_entity_rows_are_json_values_of_the_catalogued_attributes(db):
    world = _load(db)
    answer = query(db, {"from": ["via", ["cell", world["bob"].name], "orders"], "where":
                        ["==", ["attr", "number"], ["const", 1]]})
    _json_ready(answer)
    [row] = answer["rows"]
    assert row["entity"] == {"cell": world["orders"][0].name} and row["type_name"] == ORDER
    assert row["values"]["number"] == 1 and row["values"]["date"] == "2026-06-03"
    assert row["values"]["state"] == "open" and row["values"]["total"] == "45"
    assert row["values"]["customer"] == {"cell": world["bob"].name}
    assert "lines" not in row["values"]                    # a many end is reached with "from", not listed


def test_personal_attributes_are_omitted(db):
    world = _load(db)
    customers = ["via", ["cell", world["company"].name], "customers"]
    rows = query(db, {"from": customers})["rows"]
    assert len(rows) == 2 and all("name" not in r["values"] for r in rows)
    assert all("credit_limit" in r["values"] for r in rows)
    selected = query(db, {"from": customers, "select": ["name", "credit_limit"]})
    assert all(set(r["values"]) == {"credit_limit"} for r in selected["rows"])
    assert {"type_name": CUSTOMER, "name": "name", "kind": "field", "certification": None,
            "sensitivity": "personal", "withheld": True,
            "withheld_because": {"reads": {"type_name": CUSTOMER, "name": "name", "sensitivity": "personal"}}} \
        in selected["terms"]
    through = query(db, {"from": ["via", ["cell", world["company"].name], "orders"], "select": ["customer.name"]})
    assert all(r["values"] == {} for r in through["rows"])                 # a path to a personal attribute
    for tree in ({"from": customers, "where": ["==", ["attr", "name"], ["const", "Ann"]]},
                 {"from": ["via", ["cell", world["company"].name], "orders"],
                  "where": ["==", ["attr", "customer", "name"], ["const", "Ann"]]},
                 {"from": customers, "aggregate": ["sum", ["attr", "name"]]},
                 {"from": ["root", "anything"], "where": ["==", ["attr", "name"], ["const", "Ann"]]}):
        with pytest.raises(ProtoValidationError, match=r"personal.*'name'|'name'.*personal"):
            query(db, tree)


def test_raw_mode_hides_the_catalog(db):
    world = _load(db)
    db.run(lambda tr: tr.set_root_object("customers", tr.new_list().append_last(world["bob"])))
    listed = list_entities(db, raw=True)
    _json_ready(listed)
    assert set(listed) == {"roots", "cells", "next"}                       # root and cell names (spec 11)
    assert listed["roots"] == ["customers"]                                 # no reserved root
    assert {world["bob"].name, world["ann"].name, world["company"].name} <= set(listed["cells"])
    assert all(isinstance(name, str) for name in listed["cells"])
    text = json.dumps([listed, describe(db, ORDER, raw=True)])
    for leaked in ("meaning", "label", "provenance", "certification", "A customer's order", "__semanticCatalog",
                   "synonyms"):
        assert leaked not in text
    order = describe(db, ORDER, raw=True)
    assert order["type_name"] == ORDER and order["cells"] == 4
    assert {"number", "date", "customer", "company", "lines", "total"} <= set(order["attributes"])
    answer = query(db, {"from": ["via", ["cell", world["widget"].name], "order_lines"], "where": JUNE,
                        "select": ["quantity"]}, raw=True)
    _json_ready(answer)
    assert sorted(r["values"]["quantity"] for r in answer["rows"]) == ["2", "5"]
    assert answer["terms"] == [] and answer["explain"]["indexed"] == []      # an entry's key needs the catalog
    customers = query(db, {"from": ["via", ["cell", world["company"].name], "customers"]}, raw=True)
    assert all("name" not in r["values"] for r in customers["rows"])               # still withheld
    with pytest.raises(ProtoValidationError, match="not available"):
        query(db, {"from": ["root", "__semanticCatalog"]}, raw=True)
    for tree in ({"from": ["via", ["cell", world["company"].name], "customers"],
                  "where": ["==", ["attr", "name"], ["const", "Ann"]]},
                 {"from": ["via", ["cell", world["company"].name], "orders"], "select": ["customer.name"],
                  "aggregate": ["sum", ["attr", "customer", "name"]]}):
        with pytest.raises(ProtoValidationError) as refused:
            query(db, tree, raw=True)
        message = str(refused.value)
        assert "not available" in message                                  # generic: no catalog type or sensitivity
        assert "personal" not in message and "acme.sales.Customer" not in message and "sensitiv" not in message


def test_raw_and_catalog_modes_run_one_engine(db):
    world = _load(db)
    trees = [{"from": ["via", ["cell", world["widget"].name], "order_lines"], "where": JUNE,
              "select": ["quantity", "price", "order.number"]},
             {"from": ["via", ["cell", world["orders"][0].name], "lines"],
              "where": ["==", ["attr", "quantity"], ["const", Decimal(2)]], "select": ["quantity", "price"]},
             {"from": ["via", ["cell", world["company"].name], "customers"], "select": ["credit_limit", "committed"]},
             {"from": ["via", ["cell", world["company"].name], "orders", "lines"],
              "aggregate": ["sum", ["*", ["attr", "quantity"], ["attr", "price"]]]},
             {"from": ["via", ["cell", world["company"].name], "orders"], "aggregate": ["count"]}]
    for tree in trees:
        catalog, raw = query(db, tree), query(db, tree, raw=True)
        # the same rows; an index may give a Set's members in another order than a scan does
        assert sorted(map(json.dumps, catalog["rows"])) == sorted(map(json.dumps, raw["rows"])), tree
        assert catalog["rows"] and catalog["version"] == raw["version"]
    # raw mode plans over a stored collection of records, as the catalog mode does
    catalog, raw = query(db, trees[1]), query(db, trees[1], raw=True)
    assert raw["explain"]["plan"] is not None and raw["explain"]["indexed"] != []
    assert raw["explain"]["plan"] == catalog["explain"]["plan"]
    assert raw["explain"]["indexed"] == catalog["explain"]["indexed"]


def test_a_version_bound_role_keeps_the_version_it_binds(db):
    world = _load(db)
    db.run(lambda tr: semantic(tr).update(world["widget"], list_price=Decimal("12")))
    for raw in (False, True):
        rows = query(db, {"from": ["via", ["cell", world["orders"][0].name], "lines"]}, raw=raw)["rows"]
        product = rows[0]["values"]["product"]
        assert product["entity"] == {"cell": world["widget"].name}
        assert product["version"]["type_name"] == "acme.catalog.Product"
        assert product["version"]["values"]["list_price"] == "10"               # the product as sold
        assert product["version"]["values"]["name"] == "widget"


def test_a_root_origin_select_agrees_with_the_default_selection(db):
    world = _load(db)
    db.run(lambda tr: tr.set_root_object("starts", tr.new_list().append_last(world["company"])
                                         .append_last(world["bob"])))
    default = query(db, {"from": ["root", "starts"]})["rows"]
    selected = query(db, {"from": ["root", "starts"], "select": ["name"]})["rows"]
    by_type = {row["type_name"]: row["values"] for row in default}
    assert by_type["acme.core.Company"]["name"] == "ACME" and "name" not in by_type[CUSTOMER]
    assert {row["type_name"]: row["values"] for row in selected} == {"acme.core.Company": {"name": "ACME"},
                                                                     CUSTOMER: {}}


def test_to_json():
    assert to_json(Decimal("10.50")) == "10.50"
    assert to_json(date(2026, 6, 1)) == "2026-06-01"
    assert to_json(MutableObject("acme.sales.Order#" + "0" * 32)) == {"cell": "acme.sales.Order#" + "0" * 32}
    assert to_json({"a": [1, True, None, "x"]}) == {"a": [1, True, None, "x"]}
    assert operations.from_json({"decimal": "10.50"}) == Decimal("10.50")
    assert operations.from_json({"date": "2026-06-01"}) == date(2026, 6, 1)
    assert operations.from_json({"cell": "c"}) == MutableObject("c")


# -- fix round 2: withheld paths never evaluated; paging; raw planning -------------------------------------

SECRET, PUBLIC = "Ann Secret", "Public Org Name"


def _leaky_installed(database):
    """Install ``acme_leaky`` as a revision before Task 22g did: its computed attributes add 1 to a text, which an
    install now refuses (D90), and a catalog an earlier revision stored still holds them; a read of one must fail
    without leaking a value."""
    from unittest import mock
    from proto_db.semantic import store
    with mock.patch.object(store, "check_expressions", lambda *args: None):
        database.run(lambda tr: tr.install_module("acme_leaky"))


@pytest.fixture
def leaky(space):
    from tests.unit.semantic_modules import acme_leaky
    database = space.new_database("leaky")
    _leaky_installed(database)

    def build(tr):
        s = semantic(tr)
        org = s.create("leak.Org", name=PUBLIC)
        s.create("leak.Person", name=SECRET, org=org)
        return org
    org = database.run(build)
    acme_leaky.CALLS.clear()
    return database, org, acme_leaky.CALLS


@pytest.mark.parametrize("raw", [False, True])
def test_a_withheld_path_is_never_evaluated(leaky, raw):
    db, org, calls = leaky
    people = ["via", ["cell", org.name], "people"]
    for select in (["bad"], ["py"], ["name"], ["bad", "py", "name", "org"], None):
        tree = {"from": people} if select is None else {"from": people, "select": select}
        answer = query(db, tree, raw=raw)
        assert len(answer["rows"]) == 1
        assert not set(answer["rows"][0]["values"]) & {"bad", "py", "name"}, (select, answer["rows"])
        assert SECRET not in json.dumps(answer)
    assert calls == []                                   # the withheld Python-only computed never ran


def test_a_failing_selected_path_is_reported_without_its_value(leaky):
    db, org, _ = leaky
    with pytest.raises(ProtoValidationError) as refused:      # Org.oops is "name + 1" over a public str
        query(db, {"from": ["via", ["cell", org.name], "people"], "select": ["org.oops"]})
    message = str(refused.value)
    assert "'org.oops'" in message and PUBLIC not in message and SECRET not in message
    assert refused.value.__cause__ is None


def test_raw_roots_are_paged_like_cells(db):
    world = _load(db)

    def roots(tr):
        for name in ("r1", "r2", "r3"):
            tr.set_root_object(name, tr.new_list().append_last(world["bob"]))
    db.run(roots)
    seen_roots, seen_cells, after = [], [], None
    while True:
        page = list_entities(db, limit=2, after=after, raw=True)
        assert len(page["roots"]) + len(page["cells"]) <= 2
        seen_roots += page["roots"]
        seen_cells += page["cells"]
        after = page["next"]
        if after is None:
            break
    assert seen_roots == ["r1", "r2", "r3"] and len(seen_cells) == 9


def test_paging_does_not_sort_every_name_per_page(db, monkeypatch):
    world = _load(db)
    from proto_db.transactions import Snapshot

    def no_sort(self):
        raise AssertionError("a page re-sorted every cell name")
    monkeypatch.setattr(Snapshot, "mutable_names", property(no_sort))
    monkeypatch.setattr(Snapshot, "root_names", property(no_sort))
    pages, after = 0, None
    while True:
        page = list_entities(db, limit=2, after=after)
        pages += 1
        after = page["next"]
        if after is None:
            break
    assert pages == 5
    assert list_entities(db, limit=50, raw=True)["cells"]


def test_raw_planning_reads_the_kind_of_the_whole_collection(db):
    from proto_db.core.dbobject import DBObject

    def build(tr):
        target = tr.new_mutable("target", DBObject(x=1))
        items = tr.new_list().append_last(DBObject(x=1)).append_last(target)
        tr.new_mutable("holder", DBObject(items=items))
    db.run(build)
    answer = query(db, {"from": ["via", ["cell", "holder"], "items"], "where": ["==", ["attr", "x"], ["const", 1]]},
                   raw=True)
    assert len(answer["rows"]) == 2                       # the handle is followed, as a residual follows it
    assert answer["explain"]["indexed"] == []


# -- fix round 3: no value through an error; term sensitivity is the element's own ---------------------------

def _person_cell(db, org) -> str:
    [row] = query(db, {"from": ["via", ["cell", org.name], "people"], "select": ["org"]})["rows"]
    return row["entity"]["cell"]


def _never_discloses(db, tree, raw):
    """Run ``tree``: an answer, or a failure, that holds no personal value (nor a chained exception that does)."""
    try:
        answer = query(db, tree, raw=raw)
    except ProtoValidationError as error:
        assert SECRET not in str(error), (tree, str(error))
        assert error.__cause__ is None and error.__context__ is None, tree
        return error
    assert SECRET not in json.dumps(answer), tree
    return None


@pytest.mark.parametrize("raw", [False, True])
def test_an_evaluation_failure_never_carries_a_value_to_the_agent(leaky, raw):
    db, org, _ = leaky
    person = _person_cell(db, org)

    def everyone(tr):
        tr.set_root_object("everyone", tr.new_list().append_last(tr.get_mutable(person)))
    db.run(everyone)
    people = ["via", ["cell", org.name], "people"]
    to_org = ["via", ["cell", person], "org"]
    failing = {
        "where via +": ({"from": people, "where": ["==", ["+", ["via", ["cell", org.name], "people"], ["const", 1]],
                                                     ["const", 1]]}, "'where'"),
        "where root +": ({"from": people, "where": ["==", ["+", ["root", "everyone"], ["const", 1]], ["const", 1]]},
                         "'where'"),
        "sum via": ({"from": to_org, "aggregate": ["sum", ["via", ["self"], "people"]]}, "aggregate"),
        "where via truth": ({"from": people, "where": ["via", ["cell", person], "org"]}, "'where'"),
    }
    for label, (tree, part) in failing.items():
        error = _never_discloses(db, tree, raw)
        assert error is not None, label
        assert part in str(error) and "ProtoValidationError" in str(error), (label, str(error))
    for tree in ({"from": to_org, "where": [">", ["via", ["self"], "people"], ["const", 1]]},
                 {"from": ["root", "everyone"], "select": ["org"]}):
        _never_discloses(db, tree, raw)


def test_the_evaluator_describes_a_record_or_a_collection_by_kind(leaky):
    db, org, _ = leaky
    session = semantic(db.snapshot_at(db.history()[0]))
    tree = {"from": ["via", ["cell", org.name], "people"],
            "where": ["==", ["+", ["via", ["cell", org.name], "people"], ["const", 1]], ["const", 1]]}
    with pytest.raises(ProtoValidationError) as refused:
        session.query(tree)
    assert SECRET not in str(refused.value) and "a collection (tuple)" in str(refused.value)
    from proto_db.semantic.expressions import describe_operand
    record = db.snapshot_at(db.history()[0]).get_mutable(_person_cell(db, org))
    assert describe_operand(record) == "a record of type leak.Person"
    assert describe_operand((record,)) == "a collection (tuple)" and describe_operand([record]) == "a collection (list)"
    assert describe_operand(MutableObject("leak.Person#1")) == "an identity handle"
    assert describe_operand(Decimal("1.5")) == "a Decimal" and describe_operand("text") == "a str"
    assert describe_operand(7) == "an int" and describe_operand(None) == "None"


def test_a_term_carries_its_own_sensitivity_and_why_it_was_withheld(leaky):
    from proto_db.semantic.descriptors import SENSITIVITIES
    db, org, _ = leaky
    answer = query(db, {"from": ["via", ["cell", org.name], "people"], "select": ["bad", "py", "name", "org"]})
    terms = {term["name"]: term for term in answer["terms"] if term["type_name"] == "leak.Person"}
    assert all(term["sensitivity"] in SENSITIVITIES for term in answer["terms"]), answer["terms"]
    reads = {"reads": {"type_name": "leak.Person", "name": "name", "sensitivity": "personal"}}
    assert terms["name"]["sensitivity"] == "personal" and terms["name"]["withheld_because"] == reads
    assert terms["bad"]["sensitivity"] == "internal" and terms["bad"]["withheld"] is True
    assert terms["bad"]["withheld_because"] == reads
    assert terms["py"]["sensitivity"] == "internal" and terms["py"]["withheld_because"] == {"python_only": True}
    assert terms["org"]["sensitivity"] == "internal" and "withheld" not in terms["org"]
    assert "withheld_because" not in terms["org"]


@pytest.mark.parametrize("raw", [False, True])
def test_a_storage_failure_during_evaluation_propagates_unchanged(leaky, monkeypatch, raw):
    from proto_db.semantic import entities
    db, org, _ = leaky
    people = ["via", ["cell", org.name], "people"]

    def broken(*args, **kwargs):
        raise OSError("the object store is unreachable")
    monkeypatch.setattr(entities, "evaluate", broken)
    for tree in ({"from": people, "select": ["org"]}, {"from": people, "where": ["==", ["attr", "org"], ["const", 1]]},
                 {"from": people, "aggregate": ["sum", ["const", 1]]}):
        with pytest.raises(OSError) as failed:              # the kind is kept, the message is the agent's own
            query(db, tree, raw=raw)
        assert type(failed.value) is OSError and "unreachable" not in str(failed.value)
        assert "OSError" in str(failed.value)


# -- fix round 4: no stored value through any error of any agent operation -------------------------------------

#: Every stored scalar of the sentinel fixture holds this marker; no error, explain or terms may show it.
MARK = "SNTNL"


def _sentinels():
    count = iter(range(1000))
    return lambda: f"{MARK}{next(count):03d}"


@pytest.fixture
def sentinel_db(space):
    """A catalogued database (``acme_leaky``) whose every stored scalar is a unique sentinel string: the
    fields of its entities, the items of its root lists and sets, a root that is a scalar, the keys and values
    of a root dictionary, and the fields of an uncatalogued record cell."""
    from proto_db.core.dbobject import DBObject
    database = space.new_database("sentinel")
    _leaky_installed(database)
    s = _sentinels()

    def build(tr):
        session = semantic(tr)
        org = session.create("leak.Org", name=s())
        person = session.create("leak.Person", name=s(), org=org)
        loose = DBObject(x=s(), note=s())
        tr.set_root_object("ssns", tr.new_list().append_last(s()).append_last(s()))
        tr.set_root_object("scalar", s())
        tr.set_root_object("mixed", tr.new_list().append_last(tr.get_mutable(person.name)).append_last(loose)
                           .append_last(s()))
        tr.set_root_object("nested", tr.new_list().append_last(tr.new_list().append_last(s())))
        tr.set_root_object("tags", tr.new_set().add(s()))
        tr.set_root_object("dict", tr.new_dictionary().set_at(s(), s()))
        tr.new_mutable("holder", DBObject(note=s(), items=tr.new_list().append_last(DBObject(x=s())),
                                          tags=tr.new_list().append_last(s())))
        return org.name, person.name
    org, person = database.run(build)
    return database, org, person


def _no_mark_in_error(error: BaseException, label) -> None:
    """Neither ``error`` nor any exception chained to it shows a sentinel."""
    seen = set()
    while error is not None and id(error) not in seen:
        seen.add(id(error))
        assert MARK not in str(error) and MARK not in repr(error.args), (label, type(error).__name__, str(error))
        error = error.__cause__ or error.__context__


def _sentinel_trees(org: str, person: str) -> list:
    froms = [["root", "ssns"], ["root", "scalar"], ["root", "mixed"], ["root", "nested"], ["root", "tags"],
             ["root", "dict"], ["via", ["root", "scalar"], "org"], ["via", ["root", "ssns"], "org"],
             ["via", ["root", "mixed"], "org"], ["via", ["root", "nested"], "x"], ["via", ["root", "dict"], "x"],
             ["via", ["cell", org], "people"], ["via", ["cell", org], "name"], ["via", ["cell", person], "org"],
             ["via", ["cell", person], "org", "name"], ["via", ["cell", "holder"], "note"],
             ["via", ["cell", "holder"], "items"], ["via", ["cell", "holder"], "tags"],
             ["via", ["cell", "holder"], "items", "x"]]
    wheres = [["attr", "x"], ["attr", "note"], ["not", ["attr", "note"]], ["and", ["attr", "x"], ["const", True]],
              ["==", ["+", ["attr", "x"], ["const", 1]], ["const", 1]],
              ["==", ["*", ["attr", "note"], ["attr", "x"]], ["const", 1]],
              ["<", ["attr", "x"], ["root", "ssns"]], [">", ["attr", "x"], ["const", 1]],
              ["==", ["count", ["root", "ssns"]], ["const", 1]], ["==", ["count", ["root", "scalar"]], ["const", 1]],
              ["==", ["sum", ["root", "mixed"], ["attr", "x"]], ["const", 1]],
              ["via", ["root", "scalar"], "org"], ["==", ["attr", "oops"], ["const", 1]],
              ["==", ["-", ["via", ["root", "ssns"], "x"], ["const", 1]], ["const", 0]],
              ["==", ["count", ["via", ["self"], "org"], ["attr", "oops"]], ["const", 1]]]
    aggregates = [["count"], ["sum", ["attr", "x"]], ["sum", ["attr", "note"]], ["sum", ["root", "scalar"]],
                  ["sum", ["count", ["root", "ssns"]]], ["sum", ["attr", "oops"]],
                  ["sum", ["via", ["root", "ssns"], "x"]], ["sum", ["+", ["attr", "x"], ["root", "dict"]]]]
    selects = [["x"], ["note"], ["oops"], ["org.oops"], ["org.name"], ["x.y"], ["items"], ["tags"]]
    trees = []
    for origin in froms:
        trees.append({"from": origin})
        trees += [{"from": origin, "where": where} for where in wheres]
        trees += [{"from": origin, "aggregate": aggregate} for aggregate in aggregates]
        trees += [{"from": origin, "select": select} for select in selects]
        trees.append({"from": origin, "of_type": "leak.Org", "where": wheres[4], "select": ["oops"]})
    return trees


@pytest.mark.parametrize("raw", [False, True])
def test_no_agent_operation_shows_a_stored_value_through_an_error_explain_or_terms(sentinel_db, raw):
    db, org, person = sentinel_db
    failures = 0
    for tree in _sentinel_trees(org, person):
        try:
            answer = query(db, tree, raw=raw)
        except Exception as error:      # noqa: BLE001 -- every failure, whatever its kind, is checked
            failures += 1
            _no_mark_in_error(error, tree)
            continue
        assert MARK not in json.dumps(answer["explain"]) and MARK not in json.dumps(answer["terms"]), tree
    assert failures > 100                               # the battery reaches the failing paths
    for type_name in ("leak.Org", "leak.Person", "DBObject", "no.Such", 5, None):
        try:
            describe(db, type_name, raw=raw)
        except Exception as error:      # noqa: BLE001
            _no_mark_in_error(error, type_name)
    for terms in (["name", "x", "note", "org"], ["zz"], [MARK.lower()], "x", [5]):
        try:
            check_answerable(db, terms, raw=raw)
        except Exception as error:      # noqa: BLE001
            _no_mark_in_error(error, terms)
    for filter_ in (None, "leak", "x", "holder"):
        after = None
        while True:
            page = list_entities(db, filter_, limit=1, after=after, raw=raw)
            after = page["next"]
            if after is None:
                break
    for bad in ({"limit": 0}, {"after": "bm90IGEgdG9rZW4="}, {"filter": 5}):
        try:
            list_entities(db, **bad, raw=raw)
        except Exception as error:      # noqa: BLE001
            _no_mark_in_error(error, bad)


@pytest.mark.parametrize("raw", [False, True])
def test_a_root_of_strings_fails_the_from_by_type_only(sentinel_db, raw):
    db, _, _ = sentinel_db
    for origin in (["root", "ssns"], ["via", ["root", "scalar"], "org"]):
        for tree in ({"from": origin}, {"from": origin, "aggregate": ["count"]}):
            with pytest.raises(ProtoValidationError) as refused:
                query(db, tree, raw=raw)
            message = str(refused.value)
            assert MARK not in message, message
            assert "the query's 'from'" in message and "ProtoValidationError" in message, message
            assert "a str" in message, message
            assert refused.value.__cause__ is None and refused.value.__context__ is None


def test_the_engine_describes_a_role_holding_a_scalar_by_its_type(sentinel_db):
    db, _, _ = sentinel_db
    session = semantic(db.snapshot_at(db.history()[0]))
    with pytest.raises(ProtoValidationError) as refused:
        session.query({"from": ["root", "ssns"]})
    message = str(refused.value)
    assert MARK not in message and message.endswith("not a str"), message


@pytest.mark.parametrize("raw", [False, True])
def test_a_scrubbed_failure_names_the_part_the_kind_and_the_operand_type(sentinel_db, raw):
    db, org, person = sentinel_db
    cases = [({"from": ["via", ["cell", "holder"], "items"], "where": ["==", ["+", ["attr", "x"], ["const", 1]],
                                                                       ["const", 1]]}, "the query's 'where'", "a str"),
             ({"from": ["via", ["cell", "holder"], "items"], "aggregate": ["sum", ["attr", "x"]]},
              "the query's aggregate", "a str"),
             ({"from": ["via", ["cell", "holder"], "items"], "where": ["attr", "x"]}, "the query's 'where'", "a str"),
             ({"from": ["via", ["cell", "holder"], "note"]}, "the query's 'from'", "a str")]
    if not raw:
        # The holder's items are uncatalogued records, read as stored (their ``x`` is present); a declared
        # attribute of a catalogued type holding a str fails the evaluation the same way.  Arithmetic and a sum over
        # its declared kind are refused before evaluation, from the catalog (Task 22h, D93), naming the kind.
        orgs = ["via", ["cell", person], "org"]
        cases += [({"from": orgs, "where": ["==", ["+", ["attr", "name"], ["const", 1]], ["const", 1]]},
                   "the query's 'where'", "'name' is a text"),
                  ({"from": orgs, "aggregate": ["sum", ["attr", "name"]]}, "the query's aggregate",
                   "'name' is a text"),
                  ({"from": orgs, "where": ["attr", "name"]}, "the query's 'where'", "a str")]
    for tree, part, operand in cases:
        with pytest.raises(ProtoValidationError) as refused:
            query(db, tree, raw=raw)
        message = str(refused.value)
        assert MARK not in message and part in message and operand in message, (tree, message)


@pytest.mark.parametrize("raw", [False, True])
def test_a_mistake_in_the_agents_own_input_is_still_explained(sentinel_db, raw):
    db, _, _ = sentinel_db
    with pytest.raises(ProtoValidationError, match="no.Such"):
        describe(db, "no.Such", raw=raw)
    with pytest.raises(ProtoValidationError, match="'from'"):
        query(db, {"from": ["attr", "x"]}, raw=raw)
    if not raw:
        with pytest.raises(ProtoValidationError, match="no.Such"):
            query(db, {"from": ["root", "ssns"], "of_type": "no.Such"})


def test_raw_planning_skips_the_element_scan_when_no_conjunct_could_plan(db, monkeypatch):
    from proto_db.core.dbobject import DBObject
    from proto_db.semantic import entities

    def build(tr):
        items = tr.new_list()
        for x in range(5):
            items = items.append_last(DBObject(x=x))
        tr.new_mutable("holder", DBObject(items=items))
    db.run(build)
    scans = []
    scan = entities._holds_records_only

    def counted(collection):
        scans.append(collection.count)
        return scan(collection)
    monkeypatch.setattr(entities, "_holds_records_only", counted)
    items = ["via", ["cell", "holder"], "items"]
    answer = query(db, {"from": items, "where": ["==", ["+", ["attr", "x"], ["const", 1]], ["const", 3]]}, raw=True)
    assert len(answer["rows"]) == 1 and answer["explain"]["indexed"] == []
    assert scans == []                                    # no conjunct could plan: the elements are not scanned
    answer = query(db, {"from": items, "where": ["==", ["attr", "x"], ["const", 2]]}, raw=True)
    assert len(answer["rows"]) == 1 and len(answer["explain"]["indexed"]) == 1
    assert scans == [5]                                   # a plannable conjunct: one scan of the whole collection


@pytest.mark.parametrize("raw", [False, True])
def test_a_member_that_is_a_stored_collection_is_a_row_without_values(sentinel_db, raw):
    db, _, _ = sentinel_db
    for root in ("nested", "dict"):
        [row] = query(db, {"from": ["root", root]}, raw=raw)["rows"]
        assert row["entity"] is None and row["values"] == {}, row
    from proto_db.collections.lists import List
    from proto_db.semantic.expressions import describe_operand
    assert describe_operand(List()) == "a collection (List)"


# -- fix round 5: storage failures keep their kind, never their message; the operator's log keeps it --------

def _corrupt_store(monkeypatch, marker: str):
    """A database whose cell ``holder`` holds a tuple field that the store answers malformed (its preview is
    ``marker``), reopened over the same storage so that every read decodes it again."""
    from proto_db.core.dbobject import DBObject
    storage = MemoryStorage()
    first = ObjectSpace(storage, modules_mapping=MAPPING)
    database = first.new_database("d")
    _leaky_installed(database)
    database.run(lambda tr: tr.new_mutable("holder", DBObject(t=(marker,), n=1)))
    original = MemoryStorage.get_atom

    def get_atom(self, pointer):
        def damaged(value):
            if isinstance(value, dict):
                if set(value) == {"@tup"} and isinstance(value["@tup"], list) and marker in value["@tup"]:
                    return {"@tup": marker}
                return {key: damaged(item) for key, item in value.items()}
            if isinstance(value, list):
                return [damaged(item) for item in value]
            return value
        return damaged(original(self, pointer))
    monkeypatch.setattr(MemoryStorage, "get_atom", get_atom)
    second = ObjectSpace(storage, modules_mapping=MAPPING)
    return first, second, second.open_database("d")


def _logged(caplog, level: str, kind):
    """The ``proto_db.agent`` records at ``level`` that carry an original failure of ``kind``."""
    return [r for r in caplog.records if r.name == "proto_db.agent" and r.levelname == level
            and r.exc_info and isinstance(r.exc_info[1], kind)]


@pytest.mark.parametrize("raw", [False, True])
def test_a_corrupt_store_reaches_the_agent_by_its_kind_only(monkeypatch, caplog, raw):
    import logging
    from proto_db.errors import ProtoCorruptionError
    marker = f"{MARK}-corrupt-123-45-6789"
    first, second, db = _corrupt_store(monkeypatch, marker)
    try:
        calls = [lambda: query(db, {"from": ["via", ["cell", "holder"], "t"]}, raw=raw)]
        if raw:
            calls += [lambda: describe(db, "DBObject", raw=True), lambda: check_answerable(db, ["t"], raw=True)]
        for call in calls:
            caplog.clear()
            with caplog.at_level(logging.WARNING, logger="proto_db.agent"):
                with pytest.raises(ProtoCorruptionError) as failed:
                    call()
            message = str(failed.value)
            assert MARK not in message and "ProtoCorruptionError" in message, message
            assert failed.value.__cause__ is None and failed.value.__context__ is None
            [record] = _logged(caplog, "ERROR", ProtoCorruptionError)
            assert marker in str(record.exc_info[1])           # the operator keeps the diagnosis
    finally:
        second.close()
        first.close()


@pytest.mark.parametrize("raw", [False, True])
def test_a_lookup_failure_is_scrubbed_for_the_agent_and_logged_for_the_operator(leaky, monkeypatch, caplog, raw):
    import logging
    from proto_db.semantic import entities
    db, org, _ = leaky

    def buggy(*args, **kwargs):
        raise KeyError(MARK)
    monkeypatch.setattr(entities, "evaluate", buggy)
    with caplog.at_level(logging.WARNING, logger="proto_db.agent"):
        with pytest.raises(ProtoValidationError) as failed:
            query(db, {"from": ["via", ["cell", org.name], "people"], "select": ["org"]}, raw=raw)
    assert MARK not in str(failed.value) and "KeyError" in str(failed.value)
    [record] = _logged(caplog, "WARNING", KeyError)
    assert MARK in str(record.exc_info[1])


def test_raw_describe_of_cells_holding_non_records(sentinel_db):
    db, _, _ = sentinel_db

    def build(tr):
        tr.new_mutable("text", f"{MARK}-text")
        tr.new_mutable("items", tr.new_list().append_last(f"{MARK}-item"))
    db.run(build)
    for type_name in ("str", "proto_db.collections.List"):
        answer = describe(db, type_name, raw=True)
        assert answer["cells"] == 1 and answer["attributes"] == {} and MARK not in json.dumps(answer), answer


@pytest.mark.parametrize("raw", [False, True])
def test_a_malformed_after_token_is_explained(sentinel_db, raw):
    db, _, _ = sentinel_db
    ref = list_entities(db, limit=1, raw=raw)["next"]
    snapshot_ref = json.loads(base64.b64decode(ref))["ref"]
    for name in ("", "\ud800"):
        token = base64.b64encode(json.dumps({"ref": snapshot_ref, "kind": "cell", "after": name}).encode()).decode()
        with pytest.raises(ProtoValidationError, match="'next' token"):
            list_entities(db, raw=raw, after=token)


def test_a_version_bound_reference_to_a_collection_is_a_row_value(db):
    from proto_db.core.dbobject import DBObject

    def build(tr):
        target = tr.new_mutable("target", DBObject(x=1))
        bound = {"entity": target, "version": tr.new_list().append_last(f"{MARK}-bound")}
        tr.set_root_object("h", tr.new_list().append_last(DBObject(ref=bound)))
    db.run(build)
    for tree in ({"from": ["root", "h"]}, {"from": ["root", "h"], "select": ["ref"]}):
        [row] = query(db, tree, raw=True)["rows"]
        assert row["values"]["ref"]["entity"] == {"cell": "target"}, row
        assert row["values"]["ref"]["version"]["values"] == {} and MARK not in json.dumps(row), row


# -- a term naming an attribute that is not there (Task 12A review I2) ----------------------------------------------

def _lines_of(world) -> list:
    return ["via", ["cell", world["widget"].name], "order_lines"]


@pytest.mark.parametrize("part, tree", [
    ("aggregate", {"aggregate": ["sum", ["attr", "no_such"]]}),
    ("aggregate", {"aggregate": ["sum", ["*", ["attr", "quantity"], ["attr", "no_such"]]]}),
    ("where", {"where": [">", ["attr", "no_such"], ["const", 1]]}),
    ("select", {"select": ["quantity", "no_such"]}),
    ("select", {"select": ["order.no_such"]}),
])
def test_catalog_mode_refuses_a_term_the_entity_does_not_declare(db, part, tree):
    """An undeclared attribute is refused at planning, never read as missing (a sum would answer 0): the
    message names the attribute and the type that does not declare it, for the agent and for the session."""
    world = _load(db)
    full = {"from": _lines_of(world), **tree}
    with pytest.raises(ProtoValidationError) as refused:
        query(db, full)
    message = str(refused.value)
    assert "no_such" in message and ("acme.sales.OrderLine" in message or "acme.sales.Order" in message), message
    tr = db.new_transaction()
    try:
        with pytest.raises(ProtoValidationError, match="no_such"):
            semantic(tr).query(full)
    finally:
        tr.abort()


def test_raw_mode_refuses_a_term_a_row_does_not_hold(db):
    """In raw mode an attribute absent from a row is refused, never read as missing: ``amount`` is a computed
    attribute, never stored, so its sum over the lines would otherwise answer 0."""
    world = _load(db)
    for tree in ({"aggregate": ["sum", ["attr", "amount"]]},
                 {"where": [">", ["attr", "amount"], ["const", 1]]},
                 {"select": ["quantity", "amount"]},
                 {"select": ["order.no_such"]},
                 {"aggregate": ["sum", ["attr", "no_such", "x"]]}):
        with pytest.raises(ProtoValidationError) as refused:
            query(db, {"from": _lines_of(world), **tree}, raw=True)
        message = str(refused.value)
        assert "amount" in message or "no_such" in message, message
        assert "acme.sales." in message and "not stored" in message, message
    answer = query(db, {"from": _lines_of(world), "aggregate": ["sum", ["*", ["attr", "quantity"],
                                                                         ["attr", "price"]]]}, raw=True)
    assert answer["rows"] == [{"sum": "135"}]        # what the stored attributes do answer: 2*10 + 5*9 + 7*10


def test_a_declared_attribute_without_a_value_keeps_its_meaning(db):
    """A declared attribute that a member does not hold is MISSING, as before (a sum skips it); a stored
    ``None`` in raw mode is a value, not an absent attribute."""
    world = _load(db)

    def unset(tr):
        semantic(tr).create("acme.catalog.Product", name="gizmo", company=world["company"])     # no list_price
    db.run(unset)
    products = ["via", ["cell", world["company"].name], "products"]
    assert query(db, {"from": products, "aggregate": ["sum", ["attr", "list_price"]]})["rows"] == [{"sum": "35"}]

    def stored_none(tr):
        tr.set_mutable(world["bob"].name, tr.get_mutable(world["bob"].name).with_(credit_limit=None))
    db.run(stored_none)
    answer = query(db, {"from": ["via", ["cell", world["bob"].name], "orders"],
                        "select": ["number", "customer.credit_limit"]}, raw=True)
    assert sorted((row["values"]["number"], row["values"]["customer.credit_limit"]) for row in answer["rows"]) == \
        [(1, None), (3, None)]


def test_catalog_mode_reads_an_uncatalogued_record_by_the_raw_rule(sentinel_db):
    """A row whose type the catalog does not describe is read as stored, in catalog mode too (Task 12A fix round
    2): a present field is read, an absent one is refused (never read as missing), naming only the path and the
    record's type."""
    db, _, _ = sentinel_db
    items = ["via", ["cell", "holder"], "items"]
    rows = query(db, {"from": items, "select": ["x"]})["rows"]
    assert len(rows) == 1 and set(rows[0]["values"]) == {"x"}
    assert query(db, {"from": items, "where": ["!=", ["attr", "x"], ["const", ""]], "aggregate": ["count"]})["rows"] \
        == [{"count": 1}]
    for tree in ({"from": items, "select": ["nope"]}, {"from": items, "aggregate": ["sum", ["attr", "nope"]]},
                 {"from": items, "where": ["==", ["attr", "nope", "x"], ["const", 1]]}):
        with pytest.raises(ProtoValidationError) as refused:
            query(db, tree)
        message = str(refused.value)
        assert "'nope'" in message and "not stored" in message and MARK not in message, message


# -- final review: the withholding policy never depends on the code or on the version read -----------------

def _customers_of_bob(db):
    """A company with the customer Bob (``name`` personal, ``credit_limit`` 777); returns the company."""
    def build(tr):
        s = semantic(tr)
        company = s.create("acme.core.Company", name="ACME")
        s.create(CUSTOMER, name=f"{MARK}-Bob", credit_limit=Decimal("777"), company=company)
        return company
    return db.run(build)


def test_raw_mode_withholds_from_the_stored_catalog_without_the_code():
    """C1: a raw server whose process cannot import the catalogued modules still withholds what the stored
    catalog marks personal or secret (fail closed), and catalog mode still refuses without the code."""
    from proto_db.errors import ProtoNotSupportedError
    storage = MemoryStorage()
    first = ObjectSpace(storage, modules_mapping=MAPPING)
    second = ObjectSpace(storage, modules_mapping={})        # an operator's server without the application's code
    try:
        db = first.new_database("db")
        db.run(lambda tr: tr.install_module("acme_sales"))
        company = _customers_of_bob(db)
        customers = ["via", ["cell", company.name], "customers"]
        bare = second.open_database("db")
        rows = query(bare, {"from": customers}, raw=True)["rows"]
        assert len(rows) == 1 and "name" not in rows[0]["values"] and rows[0]["values"]["credit_limit"] == "777"
        assert MARK not in json.dumps(query(bare, {"from": customers, "select": ["name", "credit_limit"]},
                                            raw=True))
        with pytest.raises(ProtoValidationError, match="not available"):
            query(bare, {"from": customers, "where": ["==", ["attr", "name"], ["const", "x"]]}, raw=True)
        with pytest.raises(ProtoNotSupportedError):
            query(bare, {"from": customers})
    finally:
        second.close()
        first.close()


def _damaged(monkeypatch, storage, original_text: str, replacement):
    """Every stored ``original_text`` read back from ``storage`` as ``replacement`` (a damaged store).  The
    process's memo of verified catalogs is emptied, since it remembers the catalog as it was first read."""
    from collections import OrderedDict
    from proto_db.semantic import store
    get_atom = MemoryStorage.get_atom
    for memo in ("_VERIFIED", "_CHECKED"):
        if hasattr(store, memo):
            monkeypatch.setattr(store, memo, OrderedDict())

    def damaged(self, pointer):
        def walk(value):
            if isinstance(value, dict):
                return {key: walk(item) for key, item in value.items()}
            if isinstance(value, list):
                return [walk(item) for item in value]
            return replacement if value == original_text else value
        payload = get_atom(self, pointer)
        return walk(payload) if self is storage else payload
    monkeypatch.setattr(MemoryStorage, "get_atom", damaged)


@pytest.mark.parametrize("mapping", ["code", "no code"])
def test_a_damaged_sensitivity_refuses_to_serve_never_serves_everything(monkeypatch, caplog, mapping):
    """C1 and deferred minor 150: a stored sensitivity outside its enumeration makes the catalog corrupt; raw
    mode (with or without the code) refuses with a content-free ProtoCorruptionError, never serves the
    personal value."""
    import logging
    from proto_db.errors import ProtoCorruptionError
    storage = MemoryStorage()
    first = ObjectSpace(storage, modules_mapping=MAPPING)
    try:
        db = first.new_database("db")
        db.run(lambda tr: tr.install_module("acme_sales"))
        company = _customers_of_bob(db)
        _damaged(monkeypatch, storage, "personal", f"{MARK}-sensitivity")
        second = ObjectSpace(storage, modules_mapping=MAPPING if mapping == "code" else {})
        try:
            bare = second.open_database("db")
            for raw in (True, False):
                with caplog.at_level(logging.ERROR, logger="proto_db.agent"):
                    with pytest.raises(ProtoCorruptionError) as refused:
                        query(bare, {"from": ["via", ["cell", company.name], "customers"]}, raw=raw)
                assert MARK not in str(refused.value), refused.value
                assert refused.value.__cause__ is None and refused.value.__context__ is None
        finally:
            second.close()
    finally:
        first.close()


def test_a_code_difference_reaches_the_agent_without_stored_catalog_values(monkeypatch, caplog):
    """M3: the code-vs-catalog difference quotes stored catalog values (``default``); at the agent boundary it
    keeps its type and the operator's log keeps the message, but the agent is told the kind only."""
    import logging
    storage = MemoryStorage()
    first = ObjectSpace(storage, modules_mapping=MAPPING)
    try:
        db = first.new_database("db")
        db.run(lambda tr: tr.install_module("acme_sales"))
        _customers_of_bob(db)
        _damaged(monkeypatch, storage, "open", f"{MARK}-default")
        second = ObjectSpace(storage, modules_mapping=MAPPING)
        try:
            bare = second.open_database("db")
            calls = [lambda: list_entities(bare), lambda: describe(bare, ORDER),
                     lambda: check_answerable(bare, ["order"]), lambda: query(bare, {"from": ["root", "x"]})]
            for call in calls:
                caplog.clear()
                with caplog.at_level(logging.ERROR, logger="proto_db.agent"):
                    with pytest.raises(ProtoValidationError) as refused:
                        call()
                assert MARK not in str(refused.value) and "ProtoValidationError" in str(refused.value), refused.value
                assert refused.value.__cause__ is None and refused.value.__context__ is None
                [record] = _logged(caplog, "ERROR", ProtoValidationError)
                assert MARK in str(record.exc_info[1])
        finally:
            second.close()
    finally:
        first.close()


def _leaves(value) -> list:
    """Every scalar of a JSON-like answer (dict keys and values, list items), at any depth."""
    if isinstance(value, dict):
        return [leaf for k, v in value.items() for leaf in _leaves(k) + _leaves(v)]
    if isinstance(value, (list, tuple)):
        return [leaf for item in value for leaf in _leaves(item)]
    return [value]


def test_as_of_applies_the_stricter_of_then_and_now(space):
    """I3: a later module that tightens a sensitivity binds reads of earlier versions too."""
    db = space.new_database("db")
    db.run(lambda tr: tr.install_module("acme_sales"))
    company = _customers_of_bob(db)
    customers = {"from": ["via", ["cell", company.name], "customers"]}
    before = query(db, customers)
    assert before["rows"][0]["values"]["credit_limit"] == "777"
    db.run(lambda tr: tr.install_module("acme_tighten"))
    assert "credit_limit" not in query(db, customers)["rows"][0]["values"]
    then = query(db, dict(customers, as_of=before["version"]["ref"]))
    assert then["version"] == before["version"] and "credit_limit" not in then["rows"][0]["values"]
    # The withheld value appears nowhere in the answer: compared by value, leaf by leaf, since
    # "777" may occur inside a random UUID of the answer's text (final review F1).
    assert all(str(leaf) != "777" for leaf in _leaves(then))
    term = next(t for t in query(db, dict(customers, select=["credit_limit"], as_of=before["version"]["ref"]))
                ["terms"] if t["name"] == "credit_limit")
    assert term["withheld"] is True and term["sensitivity"] == "secret"
    for raw in (False, True):
        with pytest.raises(ProtoValidationError):
            query(db, dict(customers, as_of=before["version"]["ref"],
                           where=[">", ["attr", "credit_limit"], ["const", 1]]), raw=raw)
        raw_rows = query(db, dict(customers, as_of=before["version"]["ref"]), raw=True)["rows"]
        assert "credit_limit" not in raw_rows[0]["values"]


def test_raw_as_of_before_the_catalog_uses_the_current_policy(space):
    """I3: a raw read of a version older than the catalog (data written raw before the first install) withholds
    what the current catalog marks personal or secret."""
    from proto_db.core.dbobject import DBObject
    db = space.new_database("db")
    db.run(lambda tr: tr.set_root_object("people", tr.new_list().append_last(DBObject(name=f"{MARK}-raw", n=1))))
    before = query(db, {"from": ["root", "people"]}, raw=True)
    assert before["rows"][0]["values"]["name"] == f"{MARK}-raw"
    db.run(lambda tr: tr.install_module("acme_sales"))
    then = query(db, {"from": ["root", "people"], "as_of": before["version"]["ref"]}, raw=True)
    assert then["rows"][0]["values"] == {"n": 1} and MARK not in json.dumps(then)


def test_an_inherited_intermediate_step_of_an_uncatalogued_row_is_refused_for_what_it_is(db):
    """Deferred minor 208 (N1): catalog mode reads an uncatalogued row's inherited value at a path's last step;
    an inherited intermediate step is refused, and the refusal says it is inherited (not "not stored" alone)."""
    from proto_db.core.dbobject import DBObject

    def build(tr):
        parent = DBObject(inherited=Decimal("7"), link=DBObject(v=Decimal("3")))
        tr.new_mutable("holder", DBObject(items=tr.new_list().append_last(DBObject(parents=(parent,),
                                                                                    own=Decimal("1")))))
    db.run(build)
    items = ["via", ["cell", "holder"], "items"]
    assert query(db, {"from": items, "select": ["own", "inherited"]})["rows"][0]["values"] == \
        {"own": "1", "inherited": "7"}
    with pytest.raises(ProtoValidationError) as refused:
        query(db, {"from": items, "select": ["link.v"]})
    message = str(refused.value)
    assert "'link'" in message and "inherited" in message and "last step" in message, message


# -- final re-review C1-b: a step the catalog does not declare never hides what follows it -----------------

def _notes_db(storage):
    """A database whose root ``notes`` holds an uncatalogued record ``{who: <Bob's handle>, n: 1}``; Bob's ``name``
    is personal."""
    from proto_db.core.dbobject import DBObject
    space = ObjectSpace(storage, modules_mapping=MAPPING)
    db = space.new_database("db")
    db.run(lambda tr: tr.install_module("acme_sales"))

    def build(tr):
        s = semantic(tr)
        company = s.create("acme.core.Company", name="ACME")
        bob = s.create(CUSTOMER, name=f"{MARK}-Bob", credit_limit=Decimal("1000"), company=company)
        tr.set_root_object("notes", tr.new_list().append_last(DBObject(who=bob, n=1)))
    db.run(build)
    return space, db


@pytest.mark.parametrize("mode", ["catalog", "raw", "raw without the code"])
def test_a_path_through_an_undeclared_step_is_checked_after_it(mode):
    """C1-b: after a step the catalog does not declare (an uncatalogued record's attribute), the members' type is
    unknown, so the next step is checked against every catalogued type that declares it: a personal attribute
    is withheld from a selection and refused in a where (no yes/no oracle), in every mode."""
    storage = MemoryStorage()
    space, db = _notes_db(storage)
    reader = ObjectSpace(storage, modules_mapping={}) if mode == "raw without the code" else None
    try:
        target = db if reader is None else reader.open_database("db")
        raw = mode != "catalog"
        selected = query(target, {"from": ["root", "notes"], "select": ["who.name", "n"]}, raw=raw)
        assert MARK not in json.dumps(selected)
        assert selected["rows"][0]["values"] == {"n": 1}
        through = query(target, {"from": ["via", ["root", "notes"], "who"]}, raw=raw)
        assert MARK not in json.dumps(through) and "name" not in through["rows"][0]["values"]
        for tree in ({"from": ["root", "notes"], "where": ["==", ["attr", "who", "name"], ["const", f"{MARK}-Bob"]],
                      "aggregate": ["count"]},
                     {"from": ["via", ["root", "notes"], "who"],
                      "where": ["==", ["attr", "name"], ["const", f"{MARK}-Bob"]], "aggregate": ["count"]},
                     {"from": ["via", ["root", "notes"], "who"], "aggregate": ["sum", ["attr", "name"]]}):
            with pytest.raises(ProtoValidationError) as refused:
                query(target, tree, raw=raw)
            assert MARK not in str(refused.value)
    finally:
        if reader is not None:
            reader.close()
        space.close()


@pytest.mark.parametrize("log", [False, True])
def test_serve_restores_the_operator_log_after_it_returns(tmp_path, monkeypatch, log):
    """Final re-review minor: while ``serve`` runs, the operator's log stays off the root handlers; once it
    returns, the 'proto_db.agent' logger is as it was (its propagation, level and handlers)."""
    import logging
    from proto_db import FileStorage
    from proto_db.agent import mcp_server
    path = str(tmp_path / "space")
    space = ObjectSpace(FileStorage(path, create=True))
    space.new_database("acme")
    space.close()
    logger = logging.getLogger("proto_db.agent")
    before = (logger.propagate, logger.level, list(logger.handlers))
    seen = []

    class Server:
        def run(self, transport):
            seen.append((logger.propagate, len(logger.handlers)))
    monkeypatch.setattr(mcp_server, "build_server", lambda db, **kwargs: Server())
    mcp_server.serve(path, "acme", log=str(tmp_path / "operator.log") if log else None)
    assert seen == [(False, len(before[2]) + 1)]
    assert (logger.propagate, logger.level, list(logger.handlers)) == before


# -- final verification: a member of another type than its role or cell declares refuses the query -------------

def _mistyped_db(storage):
    """A database whose order's ``company`` role holds Bob's customer handle and two spoofed cells named like
    orders, written raw (outside the semantic layer): ``acme.sales.Order#spoof`` holds the mistyped order,
    ``acme.sales.Order#bob`` holds Bob's customer record.  Bob's ``name`` is personal; a company's is not."""
    space = ObjectSpace(storage, modules_mapping=MAPPING)
    db = space.new_database("db")
    db.run(lambda tr: tr.install_module("acme_sales"))

    def build(tr):
        s = semantic(tr)
        company = s.create("acme.core.Company", name="ACME")
        bob = s.create(CUSTOMER, name=f"{MARK}-Bob", credit_limit=Decimal("1000"), company=company)
        order = s.create(ORDER, number=1, date=date(2026, 6, 1), company=company, customer=bob)
        return company, bob, order
    company, bob, order = db.run(build)

    def damage(tr):
        tr.set_mutable(order.name, tr.get_mutable(order.name).with_(company=bob))
        tr.new_mutable("acme.sales.Order#spoof", tr.get_mutable(order.name))
        tr.new_mutable("acme.sales.Order#bob", tr.get_mutable(bob.name))
    db.run(damage)
    return space, db, company, order


@pytest.mark.parametrize("mode", ["catalog", "raw", "raw without the code"])
def test_a_member_of_another_type_than_its_role_or_cell_declares_refuses_the_query(mode, caplog):
    """A role value or a cell written outside the semantic layer may hold another type than the catalog
    declares; the static check assumed the declared one, so the query is refused (by kind only), never answered
    with what the real member's personal attribute holds, and never with a yes/no answer about it."""
    import logging
    from proto_db.errors import ProtoCorruptionError
    storage = MemoryStorage()
    space, db, company, order = _mistyped_db(storage)
    reader = ObjectSpace(storage, modules_mapping={}) if mode == "raw without the code" else None
    try:
        target = db if reader is None else reader.open_database("db")
        raw = mode != "catalog"
        orders, of_order = ["via", ["cell", company.name], "orders"], ["via", ["cell", order.name], "company"]
        trees = [{"from": orders, "select": ["company.name", "number"]},
                 {"from": of_order, "where": ["==", ["attr", "name"], ["const", f"{MARK}-Bob"]], "aggregate": ["count"]},
                 {"from": of_order, "select": ["name"]},
                 {"from": orders, "where": ["==", ["attr", "company", "name"], ["const", f"{MARK}-Bob"]],
                  "aggregate": ["count"]},
                 {"from": ["via", ["cell", "acme.sales.Order#spoof"], "company"],
                  "where": ["==", ["attr", "name"], ["const", f"{MARK}-Bob"]], "aggregate": ["count"]},
                 {"from": ["via", ["cell", "acme.sales.Order#bob"], "company"], "aggregate": ["count"]}]
        for tree in trees:
            for guess in (f"{MARK}-Bob", "someone else"):
                probe = json.loads(json.dumps(tree).replace(f"{MARK}-Bob", guess))
                with caplog.at_level(logging.ERROR, logger="proto_db.agent"):
                    with pytest.raises(ProtoCorruptionError) as refused:
                        query(target, probe, raw=raw)
                assert MARK not in str(refused.value) and "Bob" not in str(refused.value), refused.value
    finally:
        if reader is not None:
            reader.close()
        space.close()


@pytest.mark.parametrize("mode", ["catalog", "raw", "raw without the code"])
def test_an_undeclared_attribute_holding_a_handle_stays_withheld_not_refused(mode):
    """An attribute the catalog does not declare (written raw on a catalogued company) makes no type
    assumption, so it is not a mistyped role: what follows it is withheld (C1-b) in raw mode, refused as
    undeclared in catalog mode, never refused as a damaged database."""
    from proto_db.errors import ProtoCorruptionError
    storage = MemoryStorage()
    space = ObjectSpace(storage, modules_mapping=MAPPING)
    reader = ObjectSpace(storage, modules_mapping={}) if mode == "raw without the code" else None
    try:
        db = space.new_database("db")
        db.run(lambda tr: tr.install_module("acme_sales"))
        company = _customers_of_bob(db)

        def extra(tr):
            bob = next(name for name in tr.mutable_names() if name.startswith(CUSTOMER))
            tr.set_mutable(company.name, tr.get_mutable(company.name).with_(extra=MutableObject(bob)))
        db.run(extra)
        target = db if reader is None else reader.open_database("db")
        raw = mode != "catalog"
        root = {"from": ["via", ["cell", company.name], "customers"]}
        selected = dict(root, select=["company.extra.name"])
        if raw:
            answer = query(target, selected, raw=raw)
            assert MARK not in json.dumps(answer) and answer["rows"][0]["values"] == {}
        else:
            with pytest.raises(ProtoValidationError, match="declares no attribute or role 'extra'"):
                query(target, selected)
        with pytest.raises(ProtoValidationError) as refused:
            query(target, dict(root, where=["==", ["attr", "company", "extra", "name"], ["const", "x"]]), raw=raw)
        assert MARK not in str(refused.value) and not isinstance(refused.value, ProtoCorruptionError)
    finally:
        if reader is not None:
            reader.close()
        space.close()



def test_a_record_inside_a_plain_container_is_summarized_never_dumped():
    """A record inside a plain list, tuple or dict value (the codec stores them), at any depth, is reached with
    ``from``, never inlined: a row shows ``{"record": type}``, so the withheld personal name never reaches the
    agent.  (The code-less server, whose records are opaque, is the subprocess test below.)"""
    storage = MemoryStorage()
    space = ObjectSpace(storage, modules_mapping=MAPPING)
    try:
        db = space.new_database("db")
        db.run(lambda tr: tr.install_module("acme_sales"))
        company = _customers_of_bob(db)

        def extra(tr):
            name = next(name for name in tr.mutable_names() if name.startswith(CUSTOMER))
            bob = tr.get_mutable(name)
            bound = {"entity": MutableObject(name), "version": bob}
            tr.set_mutable(company.name, tr.get_mutable(company.name).with_(
                extra=[bob], extra_map={"k": bob}, extra_tuple=(bob,), nested=[[bob], {"a": (bob, [bob])}],
                bound_in_list=[bound], bound=bound, record_key={bob: 1}))
        db.run(extra)
        root = {"from": ["via", ["cell", company.name], "customers"], "select": ["company"]}
        rows = query(db, {"from": ["via", ["cell", company.name], "customers", "company"]}, raw=True)["rows"]
        assert MARK not in json.dumps(rows)
        values, summary = rows[0]["values"], {"record": CUSTOMER}
        assert values["extra"] == [summary] and values["extra_tuple"] == [summary]
        assert values["extra_map"] == {"k": summary}
        assert values["nested"] == [[summary], {"a": [summary, [summary]]}]
        assert values["bound_in_list"][0]["version"] == summary
        assert list(values["record_key"]) == [json.dumps(summary)]
        # A bound version shows its values, the personal ones withheld (the product as sold).
        assert values["bound"]["version"]["type_name"] == CUSTOMER
        assert values["bound"]["version"]["values"]["credit_limit"] == "777"
        assert "name" not in values["bound"]["version"]["values"]
        for name in ("extra", "extra_map", "extra_tuple", "nested", "bound_in_list", "bound", "record_key"):
            answer = query(db, dict(root, select=[f"company.{name}"]), raw=True)
            assert MARK not in json.dumps(answer), name
    finally:
        space.close()


def test_map_keys_the_codec_stores_are_written_as_their_text():
    """A map keyed by a date, bytes, a tuple, a UUID, a timedelta or a handle (all stored by the codec) is a
    row value like any other: its keys are written as text, never refused."""
    import uuid as _uuid
    from datetime import timedelta
    storage = MemoryStorage()
    space = ObjectSpace(storage, modules_mapping=MAPPING)
    try:
        db = space.new_database("db")
        db.run(lambda tr: tr.install_module("acme_sales"))
        company = _customers_of_bob(db)
        key = _uuid.UUID(int=7)
        db.run(lambda tr: tr.set_mutable(company.name, tr.get_mutable(company.name).with_(
            by_day={date(2026, 1, 1): 1}, by_bytes={b"k": 2}, by_pair={(1, 2): 3}, by_uuid={key: 4},
            by_span={timedelta(days=1): 5}, by_cell={company: 6})))
        rows = query(db, {"from": ["via", ["cell", company.name], "customers", "company"]}, raw=True)["rows"]
        values = rows[0]["values"]
        assert values["by_day"] == {"2026-01-01": 1}
        assert values["by_bytes"] == {json.dumps({"bytes": base64.b64encode(b"k").decode()}): 2}
        assert values["by_pair"] == {"[1, 2]": 3} and values["by_uuid"] == {str(key): 4}
        assert values["by_span"] == {"1 day, 0:00:00": 5} and values["by_cell"] == {company.name: 6}
    finally:
        space.close()

def test_to_json_refuses_a_record():
    """A record has no JSON form of its own: rows summarize it, and the generic writer fails closed."""
    storage = MemoryStorage()
    space = ObjectSpace(storage, modules_mapping=MAPPING)
    try:
        db = space.new_database("db")
        db.run(lambda tr: tr.install_module("acme_sales"))
        company = _customers_of_bob(db)
        tr = db.new_transaction()
        try:
            record = tr.get_mutable(company.name)
            with pytest.raises(ProtoValidationError, match="record"):
                to_json([record])
        finally:
            tr.abort()
    finally:
        space.close()

_RAW_READER = r"""
import json, sys
from proto_db import FileStorage, ObjectSpace
from proto_db.agent import operations
from proto_db.core.atom import OpaqueAtom
# The raw server's process: the space opened with the mapping, the model's code never imported.
space = ObjectSpace(FileStorage(sys.argv[1], create=True), modules_mapping=json.loads(sys.argv[2]))
try:
    db = space.open_database(sys.argv[3])
    cells = operations.list_entities(db, raw=True)["cells"]
    order = next(name for name in cells if name.startswith("acme.sales.Order#"))
    record = operations._snapshot(db).get_mutable(order)
    company = next(name for name in cells if name.startswith("acme.core.Company#"))
    rows = operations.query(db, {"from": ["via", ["cell", company], "orders"]}, raw=True)["rows"]
    print(json.dumps({"opaque": isinstance(record, OpaqueAtom),
                      "describe": operations.describe(db, "acme.sales.Order", raw=True),
                      "row": rows[0]["values"],
                      "customers": [row["values"] for row in operations.query(
                          db, {"from": ["via", ["cell", company], "customers"]}, raw=True)["rows"]],
                      "customer": operations.describe(db, "acme.sales.Customer", raw=True),
                      "line": operations.describe(db, "acme.sales.OrderLine", raw=True),
                      "answerable": operations.check_answerable(db, ["total", "quantity"], raw=True)}))
finally:
    space.close()
"""


def test_raw_mode_reads_the_stored_fields_without_the_models_code(tmp_path):
    """The raw server never imports the model's code, so its records load as opaque atoms: their stored
    fields are still what raw mode describes, returns and matches (the agent experiment's control arm)."""
    import os
    import subprocess
    import sys
    from benchmarks.semantic import agent_experiment
    from docs.kit.semantic import queries
    path = agent_experiment.build_database(str(tmp_path / "work"))
    root = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    done = subprocess.run([sys.executable, "-c", _RAW_READER, path, json.dumps(queries.MAPPING), queries.DATABASE],
                          capture_output=True, text=True, timeout=120, cwd=root,
                          env={**os.environ, "PYTHONPATH": root})
    assert done.returncode == 0, done.stderr
    seen = json.loads(done.stdout.splitlines()[-1])
    assert seen["opaque"]                                   # the case under test: no class in that process
    assert {"number", "date", "customer", "lines", "total"} <= set(seen["describe"]["attributes"])
    assert {"number", "date", "total"} <= set(seen["row"])
    assert seen["answerable"]["matches"]["total"] == [{"kind": "attribute", "type_name": "acme.sales.Order",
                                                       "name": "total", "via": "stored"}]
    assert {"type_name": "acme.sales.OrderLine", "name": "quantity"}.items() <= \
        seen["answerable"]["matches"]["quantity"][0].items()            # a nested record's attribute (M2)
    # Lines are records inside each order's collection, never cells: read through the opaque order too.
    assert seen["line"]["cells"] == 0 and seen["line"]["records"] > 0
    assert {"product", "quantity", "price"} <= set(seen["line"]["attributes"])
    # The stored catalog's sensitivity still holds for opaque records: the personal name is never returned.
    assert seen["customers"] and all("credit_limit" in row and "name" not in row for row in seen["customers"])
    assert "name" in seen["customer"]["attributes"]          # listed by name (as in catalog mode), never its value


_CONTAINER_READER = r"""
import json, sys
from proto_db import FileStorage, ObjectSpace
from proto_db.agent import operations
from proto_db.core.atom import OpaqueAtom
space = ObjectSpace(FileStorage(sys.argv[1], create=True), modules_mapping={})      # no code: records load opaque
try:
    db = space.open_database("db")
    company = sys.argv[2]
    rows = operations.query(db, {"from": ["via", ["cell", company], "customers", "company"]}, raw=True)["rows"]
    selected = {name: operations.query(db, {"from": ["via", ["cell", company], "customers"],
                                            "select": [f"company.{name}"]}, raw=True)
                for name in ("extra", "extra_map", "extra_tuple")}
    record = operations._snapshot(db).get_mutable(company)
    print(json.dumps({"opaque": isinstance(record, OpaqueAtom), "rows": rows, "selected": selected}))
finally:
    space.close()
"""


def test_a_record_inside_a_plain_container_is_summarized_in_a_process_without_the_code(tmp_path):
    """The code-less server's records are opaque atoms: a record inside a plain container is summarized there
    too, and the withheld personal name never reaches the agent."""
    import os
    import subprocess
    import sys
    from proto_db.storage.file import FileStorage
    path = str(tmp_path / "space")
    space = ObjectSpace(FileStorage(path, create=True), modules_mapping=MAPPING)
    try:
        db = space.new_database("db")
        db.run(lambda tr: tr.install_module("acme_sales"))
        company = _customers_of_bob(db)

        def extra(tr):
            bob = tr.get_mutable(next(name for name in tr.mutable_names() if name.startswith(CUSTOMER)))
            tr.set_mutable(company.name, tr.get_mutable(company.name).with_(
                extra=[bob], extra_map={"k": bob}, extra_tuple=(bob,)))
        db.run(extra)
    finally:
        space.close()
    root = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    done = subprocess.run([sys.executable, "-c", _CONTAINER_READER, path, company.name], capture_output=True,
                          text=True, timeout=120, cwd=root, env={**os.environ, "PYTHONPATH": root})
    assert done.returncode == 0, done.stderr
    seen = json.loads(done.stdout.splitlines()[-1])
    assert seen["opaque"]
    assert MARK not in json.dumps(seen)
    assert seen["rows"][0]["values"]["extra"] == [{"record": CUSTOMER}]
    assert seen["rows"][0]["values"]["extra_map"] == {"k": {"record": CUSTOMER}}


# -- agent queries refuse the two silent-zero footguns (spec section 11, ruling R283) ------------------------

def _orders_of(world) -> list:
    return ["via", ["cell", world["company"].name], "orders"]


def _refused(db, tree, raw, *needles) -> str:
    """The message of the ``ProtoValidationError`` ``query`` raises for ``tree``; it names every needle."""
    with pytest.raises(ProtoValidationError) as refused:
        query(db, tree, raw=raw)
    message = str(refused.value)
    for needle in needles:
        assert needle in message, message
    return message


@pytest.mark.parametrize("raw", [False, True])
def test_an_agent_query_refuses_a_comparison_across_kinds(db, raw):
    """A date compared with a text, or a number with a text, would match nothing (D28): an agent query refuses
    it, naming the operator and both kinds, never a stored value.  Int and decimal are one kind: answered."""
    world = _load(db)
    orders = _orders_of(world)
    for where in ([">=", ["attr", "date"], ["const", "2026-01-01"]],
                  [">=", ["const", "2026-01-01"], ["attr", "date"]],
                  ["and", ["==", ["attr", "number"], ["const", 1]], ["<", ["attr", "date"], ["const", "x"]]]):
        message = _refused(db, {"from": orders, "where": where}, raw, "date", "text")
        assert "2026-0" not in message and "06-03" not in message, message
    message = _refused(db, {"from": orders, "where": ["==", ["attr", "number"], ["const", "1"]]}, raw,
                       "number", "text", "'=='")
    assert _refused(db, {"from": orders, "aggregate": ["count"], "where": ["!=", ["attr", "date"], ["const", 3]]},
                    raw, "date", "number", "'!='")
    answered = query(db, {"from": orders, "where": ["==", ["attr", "number"], ["const", Decimal("1.0")]],
                          "select": ["number"]}, raw=raw)
    assert [row["values"]["number"] for row in answered["rows"]] == [1]
    june = query(db, {"from": orders, "where": [">=", ["attr", "date"], ["const", date(2026, 6, 1)]],
                      "aggregate": ["count"]}, raw=raw)
    assert june["rows"] == [{"count": 3}]


def test_an_index_answered_comparison_across_kinds_is_refused_too(db):
    """A comparison the planner answers through an index never reaches the evaluator: the refusal must not
    depend on the plan (catalog mode plans ``order.date`` over the widget's entries)."""
    world = _load(db)
    tree = {"from": ["via", ["cell", world["widget"].name], "order_lines"], "select": ["quantity"],
            "where": [">=", ["attr", "order", "date"], ["const", "2026-06-01"]]}
    _refused(db, tree, False, "date", "text")
    planned = query(db, {**tree, "where": JUNE})
    assert len(planned["explain"]["indexed"]) == 2 and planned["explain"]["residual"] == []   # given to the planner
    assert sorted(row["values"]["quantity"] for row in planned["rows"]) == ["2", "5"]


@pytest.mark.parametrize("raw", [False, True])
def test_a_raw_planned_comparison_across_kinds_is_refused(db, raw):
    """Raw planning over a stored collection of records answers a one-attribute comparison by the planner too."""
    from proto_db.core.dbobject import DBObject

    def build(tr):
        items = tr.new_list().append_last(DBObject(x=date(2026, 6, 3))).append_last(DBObject(x=date(2026, 7, 1)))
        tr.new_mutable("holder", DBObject(items=items))
    db.run(build)
    items = ["via", ["cell", "holder"], "items"]
    message = _refused(db, {"from": items, "where": [">=", ["attr", "x"], ["const", "2026-06-01"]]}, raw,
                       "date", "text")
    assert "2026-06-03" not in message and "2026-07-01" not in message
    answered = query(db, {"from": items, "where": [">=", ["attr", "x"], ["const", date(2026, 6, 15)]]}, raw=raw)
    assert len(answered["rows"]) == 1


def test_a_missing_or_nil_operand_keeps_its_meaning_in_an_agent_query(db):
    """A comparison with MISSING is false and one with nil keeps D28's semantics: neither is refused."""
    db.run(lambda tr: tr.install_module("acme_rush"))
    world = _load(db, rush=True)
    orders = ["via", ["cell", world["bob"].name], "orders"]
    # priority is MISSING on plain orders (false), an int on the rush order: compared with an int, answered
    urgent = query(db, {"from": orders, "where": ["==", ["attr", "priority"], ["const", 1]], "select": ["number"]})
    assert [r["values"]["number"] for r in urgent["rows"]] == [5]

    def unset(tr):
        semantic(tr).create("acme.catalog.Product", name="gizmo", company=world["company"])     # no list_price
    db.run(unset)
    products = ["via", ["cell", world["company"].name], "products"]
    # the gizmo's MISSING price is false; the priced products' decimals against a text are refused
    _refused(db, {"from": products, "where": ["==", ["attr", "list_price"], ["const", "free"]],
                  "aggregate": ["count"]}, False, "number", "text")
    db.run(lambda tr: tr.set_mutable(world["bob"].name, tr.get_mutable(world["bob"].name).with_(credit_limit=None)))
    customers = ["via", ["cell", world["company"].name], "customers"]
    for raw in (False, True):
        nil = query(db, {"from": customers, "where": ["==", ["attr", "credit_limit"], ["const", None]],
                         "aggregate": ["count"]}, raw=raw)
        assert nil["rows"] == [{"count": 1}]
    bob = {"from": ["via", ["cell", world["bob"].name], "orders"], "aggregate": ["count"],
           "where": ["<", ["attr", "customer", "credit_limit"], ["const", "text"]]}
    assert query(db, bob, raw=True)["rows"] == [{"count": 0}]     # raw: nil against a text, false as before
    _refused(db, bob, False, "number", "text")      # the catalog declares a decimal: refused whatever is stored (D93)


def test_a_missing_attribute_compared_across_kinds(db):
    """The gizmo's MISSING price once made the comparison with a text false, and the answer "no rows" depended on
    which products were stored.  The catalog declares the price a decimal, so the comparison is refused before
    reading, whatever is stored (D93)."""
    world = _load(db)

    def unset(tr):
        semantic(tr).create("acme.catalog.Product", name="gizmo", company=world["company"])     # no list_price
    db.run(unset)
    products = ["via", ["cell", world["company"].name], "products"]
    priced = ["and", ["==", ["attr", "name"], ["const", "gizmo"]], ["==", ["attr", "list_price"], ["const", "free"]]]
    _refused(db, {"from": products, "where": priced, "aggregate": ["count"]}, False, "number", "text")


def test_outside_agent_queries_a_comparison_across_kinds_stays_false(db):
    """The expression language is unchanged for constraints and derived fields (D28; shared with protoBaseST through
    the conformance vectors).  The session's own query refuses a comparison across declared kinds, as the agent's
    does (Task 22h fix round, D93: one behaviour for every consumer)."""
    from proto_db.semantic.expressions import evaluate
    world = _load(db)
    assert evaluate([">=", ["const", date(2026, 6, 1)], ["const", "2026-01-01"]], None) is False
    snapshot = semantic(db.snapshot_at(_current_ref(db)))
    with pytest.raises(ProtoValidationError, match="'date', a date, with a constant, a text"):
        snapshot.query({"from": _orders_of(world), "where": [">=", ["attr", "date"], ["const", "2026-01-01"]],
                        "aggregate": ["count"]})
    absent = snapshot.query({"from": ["root", "ordrs"], "aggregate": ["count"]})
    assert absent["rows"] == [{"count": 0}]                       # R265: an absent root has no members


def _current_ref(db):
    tr = db.new_transaction()
    try:
        return tr.snapshot_ref
    finally:
        tr.abort()


@pytest.mark.parametrize("raw", [False, True])
def test_an_agent_query_refuses_an_absent_root_or_cell(db, raw):
    world = _load(db)
    _refused(db, {"from": ["root", "ordrs"]}, raw, "'ordrs'", "version read")
    _refused(db, {"from": ["root", "ordrs"], "aggregate": ["count"]}, raw, "'ordrs'")
    missing = ORDER + "#" + "0" * 32
    _refused(db, {"from": ["via", ["cell", missing], "lines"]}, raw, repr(missing))
    _refused(db, {"from": _orders_of(world), "where": ["==", ["count", ["root", "nope"]], ["const", 0]]}, raw,
             "'nope'")
    _refused(db, {"from": _orders_of(world), "where": ["==", ["count", ["via", ["cell", missing], "lines"]],
                                                       ["const", 0]]}, raw, repr(missing))
    _refused(db, {"from": _orders_of(world), "aggregate": ["sum", ["count", ["root", "nope"]]]}, raw, "'nope'")
    db.run(lambda tr: tr.set_root_object("empty", tr.new_list()))
    assert query(db, {"from": ["root", "empty"]}, raw=raw)["rows"] == []
    assert query(db, {"from": ["root", "empty"], "aggregate": ["count"]}, raw=raw)["rows"] == [{"count": 0}]


@pytest.mark.parametrize("raw", [False, True])
def test_an_origin_absent_from_the_version_read_is_refused_naming_it(db, raw):
    world = _load(db)
    before = query(db, {"from": _orders_of(world), "aggregate": ["count"]}, raw=raw)["version"]["ref"]
    db.run(lambda tr: tr.set_root_object("later", tr.new_list().append_last(world["bob"])))
    assert query(db, {"from": ["root", "later"], "aggregate": ["count"]}, raw=raw)["rows"] == [{"count": 1}]
    message = _refused(db, {"from": ["root", "later"], "aggregate": ["count"], "as_of": before}, raw, "'later'",
                       "version read")
    assert "as_of" in message


@pytest.mark.parametrize("raw", [False, True])
def test_a_withheld_attribute_compared_across_kinds_is_refused_as_withheld(db, raw):
    """No oracle: the withholding refusal comes first, whatever kind the agent compares the value with."""
    world = _load(db)
    customers = ["via", ["cell", world["company"].name], "customers"]
    for literal in (5, "Ann", date(2026, 1, 1)):
        message = _refused(db, {"from": customers, "where": ["==", ["attr", "name"], ["const", literal]]}, raw)
        assert "kind" not in message and "text" not in message, message
        assert ("not available" in message) if raw else ("personal" in message), message


_CROSS_KIND_READER = r"""
import json, sys
from proto_db import FileStorage, ObjectSpace
from proto_db.agent import operations
from proto_db.core.atom import OpaqueAtom
space = ObjectSpace(FileStorage(sys.argv[1], create=True), modules_mapping=json.loads(sys.argv[2]))
try:
    db = space.open_database(sys.argv[3])
    cells = operations.list_entities(db, raw=True)["cells"]
    company = next(name for name in cells if name.startswith("acme.core.Company#"))
    order = next(name for name in cells if name.startswith("acme.sales.Order#"))
    seen = {"opaque": isinstance(operations._snapshot(db).get_mutable(order), OpaqueAtom)}
    for name, tree in (("date", {"from": ["via", ["cell", company], "orders"],
                                 "where": [">=", ["attr", "date"], ["const", "2026-01-01"]]}),
                       ("root", {"from": ["root", "ordrs"]})):
        try:
            operations.query(db, tree, raw=True)
            seen[name] = None
        except Exception as error:
            seen[name] = [type(error).__name__, str(error)]
    print(json.dumps(seen))
finally:
    space.close()
"""


def test_the_code_less_raw_server_refuses_the_footguns_too(tmp_path):
    import os
    import subprocess
    import sys
    from benchmarks.semantic import agent_experiment
    from docs.kit.semantic import queries
    path = agent_experiment.build_database(str(tmp_path / "work"))
    root = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    done = subprocess.run([sys.executable, "-c", _CROSS_KIND_READER, path, json.dumps(queries.MAPPING),
                           queries.DATABASE], capture_output=True, text=True, timeout=120, cwd=root,
                          env={**os.environ, "PYTHONPATH": root})
    assert done.returncode == 0, done.stderr
    seen = json.loads(done.stdout.splitlines()[-1])
    assert seen["opaque"]
    kind, message = seen["date"]
    assert kind == "ProtoValidationError" and "date" in message and "text" in message, message
    kind, message = seen["root"]
    assert kind == "ProtoValidationError" and "'ordrs'" in message, message


# -- R283 fix round 1: only the agent's own expressions; origins checked on the tree -------------------------

@pytest.fixture
def kinds_db(space):
    """``acme_kinds``: things whose code is a text, a computed ``is_five`` and a non-maintained aggregate
    ``fives`` that compare it with a number (false under D28), held by one holder in the root ``holders``."""
    database = space.new_database("kinds")
    database.run(lambda tr: tr.install_module("acme_kinds"))

    def build(tr):
        s = semantic(tr)
        holder = s.create("acme.kinds.Holder", name="h")
        for code in ("a", "b"):
            s.create("acme.kinds.Thing", code=code, holder=holder)
        tr.set_root_object("holders", tr.new_list().append_last(holder))
        return holder.name
    return database, database.run(build)


def test_a_derived_field_comparing_across_kinds_keeps_d28_in_an_agent_query(kinds_db):
    """A computed attribute or an aggregate the catalog declares is not the agent's expression: it stays a total
    function (false), read through the default selection, a select, a where or an aggregate's term."""
    db, holder = kinds_db
    things = ["via", ["cell", holder], "things"]
    rows = query(db, {"from": things})["rows"]
    assert sorted(row["values"]["code"] for row in rows) == ["a", "b"]
    assert all(row["values"]["is_five"] is False for row in rows)
    assert [row["values"] for row in query(db, {"from": things, "select": ["is_five"]})["rows"]] == \
        [{"is_five": False}] * 2
    assert query(db, {"from": things, "where": ["==", ["attr", "is_five"], ["const", False]],
                      "aggregate": ["count"]})["rows"] == [{"count": 2}]
    assert query(db, {"from": ["root", "holders"], "select": ["fives"]})["rows"][0]["values"] == {"fives": 0}
    assert query(db, {"from": ["root", "holders"], "aggregate": ["sum", ["attr", "fives"]]})["rows"] == [{"sum": 0}]
    # the agent's own comparison is still held to the rule, also beside a derived field
    _refused(db, {"from": things, "where": ["==", ["attr", "is_five"], ["const", 0]]}, False, "boolean", "number")
    _refused(db, {"from": things, "where": ["==", ["attr", "code"], ["const", 5]]}, False, "text", "number")


@pytest.mark.parametrize("raw", [False, True])
def test_an_absent_origin_is_refused_whatever_evaluation_reaches(db, raw):
    """Origin existence is checked on the agent's tree before evaluation: behind an empty end, behind an
    ``and``/``or`` that stops early, in an aggregate's term over no members, and under ``as_of``."""
    world = _load(db)
    db.run(lambda tr: tr.set_root_object("empty", tr.new_list()))
    empty = ["root", "empty"]
    count_nope = ["==", ["count", ["root", "nope"]], ["const", 0]]
    missing = ORDER + "#" + "0" * 32
    for tree, name in (({"from": empty, "where": count_nope, "aggregate": ["count"]}, "'nope'"),
                       ({"from": empty, "aggregate": ["sum", ["count", ["root", "nope"]]]}, "'nope'"),
                       ({"from": _orders_of(world), "aggregate": ["count"],
                         "where": ["and", ["==", ["const", 1], ["const", 2]], count_nope]}, "'nope'"),
                       ({"from": _orders_of(world), "aggregate": ["count"],
                         "where": ["or", ["==", ["const", 1], ["const", 1]],
                                   ["==", ["count", ["via", ["cell", missing], "lines"]], ["const", 0]]]},
                        repr(missing))):
        _refused(db, tree, raw, name, "version read")
    before = query(db, {"from": empty, "aggregate": ["count"]}, raw=raw)["version"]["ref"]
    db.run(lambda tr: tr.set_root_object("later", tr.new_list().append_last(world["bob"])))
    late = ["==", ["count", ["root", "later"]], ["const", 0]]
    assert query(db, {"from": empty, "where": late, "aggregate": ["count"]}, raw=raw)["rows"] == [{"count": 0}]
    for tree in ({"from": empty, "where": late, "aggregate": ["count"], "as_of": before},
                 {"from": _orders_of(world), "aggregate": ["count"], "as_of": before,
                  "where": ["and", ["==", ["const", 1], ["const", 2]], late]}):
        _refused(db, tree, raw, "'later'", "version read", "as_of")


@pytest.mark.parametrize("raw", [False, True])
def test_a_root_holding_nil_exists_and_is_empty(db, raw):
    """A root the version lists exists, also when it holds nil (R265: a nil end is empty); a removed one is not."""
    db.run(lambda tr: tr.set_root_object("nul", None))
    assert "nul" in db.snapshot_at(_current_ref(db)).root_names
    assert query(db, {"from": ["root", "nul"]}, raw=raw)["rows"] == []
    assert query(db, {"from": ["root", "nul"], "aggregate": ["count"]}, raw=raw)["rows"] == [{"count": 0}]
    db.run(lambda tr: tr.set_root_object("gone", tr.new_list()))
    db.run(lambda tr: tr.remove_root_object("gone"))
    _refused(db, {"from": ["root", "gone"]}, raw, "'gone'")


# -- R283 fix round 2: O(log n) existence, linear origin walk, the planned 'or', messages ---------------------

@pytest.mark.parametrize("raw", [False, True])
def test_origin_existence_never_scans_the_version_names(db, raw, monkeypatch):
    """An absent or a nil origin is decided by one lookup of the name table, never by walking the version's root
    or cell names (on a real database the cell table is as large as the database)."""
    from proto_db.transactions import Snapshot
    world = _load(db)
    db.run(lambda tr: tr.set_root_object("nul", None))

    def scanned(*args, **kwargs):
        raise AssertionError("an agent query scanned the version's names")
    monkeypatch.setattr(Snapshot, "iter_root_names", scanned)
    monkeypatch.setattr(Snapshot, "iter_mutable_names", scanned)
    monkeypatch.setattr(Snapshot, "root_names", property(scanned))
    monkeypatch.setattr(Snapshot, "mutable_names", property(scanned))
    assert query(db, {"from": ["root", "nul"], "aggregate": ["count"]}, raw=raw)["rows"] == [{"count": 0}]
    _refused(db, {"from": ["root", "zzz-absent"]}, raw, "'zzz-absent'")
    _refused(db, {"from": ["via", ["cell", ORDER + "#" + "f" * 32], "lines"]}, raw, "does not exist")
    assert query(db, {"from": _orders_of(world), "aggregate": ["count"]}, raw=raw)["rows"] == [{"count": 4}]


def test_the_origin_walk_keeps_tree_order_and_names_each_origin_once():
    many = ["or", *(["==", ["count", ["root", f"r{i % 50}"]], ["const", 0]] for i in range(5000))]
    tree = {"from": ["via", ["cell", "c"], "x"], "where": many,
            "aggregate": ["sum", ["count", ["via", ["cell", "c"], "y"]]]}
    found = operations._origins(tree)
    assert [origin for origin, _ in found] == [("cell", "c")] + [("root", f"r{i}") for i in range(50)]
    assert [part for _, part in found[:2]] == ["the query's 'from'", "the query's 'where'"]


@pytest.mark.parametrize("raw", [False, True])
def test_an_absent_origin_refusal_names_the_query_part(db, raw):
    world = _load(db)
    message = _refused(db, {"from": _orders_of(world), "where": ["==", ["count", ["root", "nope"]], ["const", 0]]},
                       raw, "'nope'")
    assert message.startswith("the query's 'where': the root 'nope' does not exist"), message
    message = _refused(db, {"from": ["root", "nope"]}, raw)
    assert message.startswith("the query's 'from': the root 'nope'"), message


def _ints_db(db):
    """A holder cell whose stored list ``items`` holds records with an int ``x`` and an int ``y`` (raw mode plans
    over it; catalog mode, for which the holder is uncatalogued, scans it)."""
    from proto_db.core.dbobject import DBObject

    def build(tr):
        items = tr.new_list()
        for _ in range(3):
            items = items.append_last(DBObject(x=1, y=1))
        tr.new_mutable("holder", DBObject(items=items))
    db.run(build)
    return ["via", ["cell", "holder"], "items"]


def test_a_planned_or_is_checked_on_every_disjunct(db):
    """Under an index plan every comparison of a planned conjunct is checked on every element, also one under an
    ``or`` a scan never reaches: ``x == 1 or x == 'a'`` over int elements is refused when planned (raw mode here)
    and answered when scanned (catalog mode reads the uncatalogued holder as a residual), never silently empty
    (spec section 11, R283)."""
    items = _ints_db(db)
    tree = {"from": items, "where": ["or", ["==", ["attr", "x"], ["const", 1]], ["==", ["attr", "x"], ["const", "a"]]],
            "aggregate": ["count"]}
    _refused(db, tree, True, "number", "text")
    scanned = query(db, tree)
    assert scanned["rows"] == [{"count": 3}] and scanned["explain"]["indexed"] == []


def test_a_planned_refusal_names_the_first_mismatching_comparison(db):
    items = _ints_db(db)
    where = ["and", ["==", ["attr", "x"], ["const", "t"]], ["==", ["attr", "y"], ["const", date(2026, 1, 1)]]]
    _refused(db, {"from": items, "where": where}, True, "a number with a text")
    _refused(db, {"from": items, "where": ["and", where[2], where[1]]}, True, "a number with a date")
