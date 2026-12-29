"""Who may see what, and who answers for it (agent-ready work, step 1: W1a and W5; decisions D115 to D117).

Catches: a scope declaration composition should refuse (an unindexed attribute key, a role key without an inverse, a
``through`` that is not a ``one`` role, a key that would disclose other slices); a record out of the caller's scope
that reaches it through an extent, a ``via``, a path, an aggregate, a group, ``get``, navigation, an origin or a
refusal; a scoped extent whose cost grows with the slices the caller cannot see; a scoped session that writes; a
commit made as a principal that does not record it, or that a caller can forge; a database without scopes or
principals whose stored bytes differ from what the code before scopes wrote (S5).

The leak tests run red first: a build whose ``via`` step drops the scope conjunct (planted with ``monkeypatch``) fails
them.
"""
from __future__ import annotations

import datetime
import hashlib
import itertools
import json
import uuid
from decimal import Decimal
from unittest import mock

import pytest

from proto_db.agent import operations
from proto_db.catalog import atoms
from proto_db.catalog.atoms import Attribution, Entity, Statement
from proto_db.core import codec
from proto_db.core.atom import type_tag
from proto_db.errors import ProtoConstraintError, ProtoUserError, ProtoValidationError
from proto_db.refusals import coded
from proto_db.semantic import Scope, scopes, semantic
from proto_db.semantic.entities import Operations
from proto_db.storage import format as fmt
from proto_db.storage.memory import MemoryStorage
from proto_db.transactions import ObjectSpace
from proto_db.values import MutableObject
from tests.conformance.generate import saved_pointer
from tests.unit.semantic_modules import MAPPING

pytestmark = [pytest.mark.timeout(120)]

COMPANY, CUSTOMER, PRODUCT = "acme.core.Company", "acme.sales.Customer", "acme.catalog.Product"
ORDER, LINE = "acme.sales.Order", "acme.sales.OrderLine"
SALES = [ORDER, CUSTOMER, LINE, PRODUCT]


@pytest.fixture
def space():
    space = ObjectSpace(MemoryStorage(), modules_mapping=MAPPING)
    try:
        yield space
    finally:
        space.close()


def _database(space, *modules):
    db = space.new_database("db")
    for name in modules:
        db.run(lambda tr, name=name: tr.install_module(name))
    return db


def _load(db, *, south_orders: int = 1) -> dict:
    """Two companies, North and South; Ana (North) and Bob (South); orders 1 and 3 of North (Ana; sold by alice and
    bruno), order 2 of South (Bob, bruno) and order 4 of South for Ana, a North customer (bruno); a line on orders 1
    and 2; a product of each company; ``south_orders - 1`` more South orders of Bob without an owner.  Principals: a
    role ``sales`` that reads the sales types, ``north`` and ``south`` bound to their company, ``bruno`` bound to the
    owner ``bruno``, ``both`` bound to North and to ``alice``, ``manager`` with the role and no binding, ``nobody`` with
    no role.  The companies are ``north_co`` and ``south_co``."""
    def build(tr):
        s = semantic(tr)
        north, south = s.create(COMPANY, name="North"), s.create(COMPANY, name="South")
        ana = s.create(CUSTOMER, name="Ana", company=north, credit_limit=Decimal(1000))
        bob = s.create(CUSTOMER, name="Bob", company=south, credit_limit=Decimal(1000))
        pump = s.create(PRODUCT, name="Pump", company=north, list_price=Decimal(10))
        valve = s.create(PRODUCT, name="Valve", company=south, list_price=Decimal(4))
        o1 = s.create(ORDER, number=1, company=north, customer=ana, owner="alice")
        o2 = s.create(ORDER, number=2, company=south, customer=bob, owner="bruno")
        o3 = s.create(ORDER, number=3, company=north, customer=ana, owner="bruno")
        o4 = s.create(ORDER, number=4, company=south, customer=ana, owner="bruno")
        s.relate(LINE, order=o1, product=pump, quantity=Decimal(1), price=Decimal(5))
        s.relate(LINE, order=o2, product=valve, quantity=Decimal(2), price=Decimal(7))
        s.relate(LINE, order=o4, product=valve, quantity=Decimal(1), price=Decimal(300))
        for number in range(5, 4 + south_orders):
            s.create(ORDER, number=number, company=south, customer=bob)
        sales = scopes.create_role(s, "sales", SALES)
        principals = {
            "north": scopes.create_principal(s, "north-agent", kind="agent", roles=[sales],
                                             bindings={"company": [north]}),
            "bruno": scopes.create_principal(s, "bruno", kind="person", roles=[sales], bindings={"owner": ["bruno"]}),
            "both": scopes.create_principal(s, "both", kind="agent", roles=[sales],
                                            bindings={"company": [north], "owner": ["alice"]}),
            "manager": scopes.create_principal(s, "manager", kind="person", roles=[sales]),
            "south": scopes.create_principal(s, "south-agent", kind="agent", roles=[sales],
                                             bindings={"company": [south]}),
            "nobody": scopes.create_principal(s, "nobody", kind="agent"),
        }
        return {"north_co": north, "south_co": south, "ana": ana, "bob": bob, "pump": pump, "valve": valve,
                "orders": [o1, o2, o3, o4], **principals}
    return db.run(build)


@pytest.fixture
def db(space):
    return _database(space, "acme_scoped")


@pytest.fixture
def cells(db):
    return _load(db)


def _as(db, principal):
    """A scoped session over a fresh transaction (aborted by the caller's ``tr.abort()``)."""
    tr = db.new_transaction()
    return tr, semantic(tr, principal=principal)


def _numbers(session, tree) -> list:
    return sorted(row["number"] for row in session.query({**tree, "select": ["number"]})["rows"])


# -- declarations -------------------------------------------------------------------------------------------------

def test_a_scope_states_keys_through_or_shared():
    assert Scope(company="company").item() == {"keys": {"company": "company"}}
    assert Scope(company="company", owner="owner", absent="shared").item() == {
        "keys": {"company": "company", "owner": "owner"}, "absent": "shared"}
    assert Scope(through="order").item() == {"through": "order"}
    assert Scope(shared=True).item() == {"shared": True}
    for wrong in (lambda: Scope(), lambda: Scope(team="team"), lambda: Scope(company="c", through="o"),
                  lambda: Scope(shared=True, unique_across_slices=("name",)), lambda: Scope(through="o", absent="shared"),
                  lambda: Scope(company="c", absent="hidden"), lambda: Scope(company="not an identifier")):
        with pytest.raises(ProtoValidationError):
            wrong()


@pytest.mark.parametrize("module, says", [
    ("acme_scope_unindexed", "indexed=True"),
    ("acme_scope_no_inverse", "inverse"),
    ("acme_scope_many_through", "through"),
    ("acme_scope_open_key", "unique_across_slices"),
    ("acme_scope_unknown", "declares no attribute or role"),
])
def test_composition_refuses_a_scope_no_index_serves(space, module, says):
    db = _database(space, "acme_sales")
    with pytest.raises(ProtoValidationError, match=says):
        db.run(lambda tr: tr.install_module(module))


def test_describe_states_the_scope_and_the_known_disclosure(db):
    tr = db.new_transaction()
    try:
        s = semantic(tr)
        assert s.describe(ORDER)["scope"] == {"keys": {"company": "company", "owner": "owner"}}
        assert s.describe(LINE)["scope"] == {"through": "order"}
        customer = s.describe(CUSTOMER)
        assert customer["scope"] == {"keys": {"company": "company"}, "unique_across_slices": ["name"]}
        assert customer["known_disclosures"] == [{"kind": "unique_across_slices", "key": ["name"]}]
        assert "scope" not in s.describe(COMPANY)
    finally:
        tr.abort()


# -- the one rule: extents ----------------------------------------------------------------------------------------

def test_a_role_key_serves_the_bound_companys_orders_from_its_inverse(db, cells):
    tr, s = _as(db, cells["north"])
    try:
        answer = s.query({"from": ["extent", ORDER], "select": ["number"]})
        assert sorted(row["number"] for row in answer["rows"]) == [1, 3]
        assert answer["explain"]["scope"] == [{"served_by": "inverse", "dimension": "company", "key": "company",
                                               "index": f"{COMPANY}.orders"}]
    finally:
        tr.abort()


def test_an_attribute_key_serves_the_owners_orders_from_the_scope_index(db, cells):
    tr, s = _as(db, cells["bruno"])
    try:
        answer = s.query({"from": ["extent", ORDER], "select": ["number"]})
        assert sorted(row["number"] for row in answer["rows"]) == [2, 3, 4]
        assert answer["explain"]["scope"] == [{"served_by": "scope_index", "dimension": "owner", "key": "owner"}]
    finally:
        tr.abort()


def test_every_bound_dimension_must_hold(db, cells):
    tr, s = _as(db, cells["both"])
    try:
        assert _numbers(s, {"from": ["extent", ORDER]}) == [1]
    finally:
        tr.abort()


def test_an_unbound_principal_reads_every_slice_of_the_types_its_roles_list(db, cells):
    tr, s = _as(db, cells["manager"])
    try:
        assert _numbers(s, {"from": ["extent", ORDER]}) == [1, 2, 3, 4]
        assert s.query({"from": ["extent", ORDER], "select": ["number"]})["explain"]["scope"] == [
            {"served_by": "scan"}]
    finally:
        tr.abort()


def test_deny_by_default_a_type_without_a_scope_or_a_role_reads_nothing(db, cells):
    for who in ("manager", "nobody"):
        tr, s = _as(db, cells[who])
        try:
            assert s.query({"from": ["extent", COMPANY]})["rows"] == []
            assert s.query({"from": ["extent", "proto.Principal"]})["rows"] == []      # the system module, never
        finally:
            tr.abort()
    tr, s = _as(db, cells["nobody"])
    try:
        assert s.query({"from": ["extent", ORDER]})["rows"] == []
    finally:
        tr.abort()


def test_a_line_follows_its_order_and_a_shared_product_is_read_by_all(db, cells):
    tr, s = _as(db, cells["north"])
    try:
        assert [row["price"] for row in s.query({"from": ["via", ["cell", cells["orders"][0].name], "lines"],
                                                "select": ["price"]})["rows"]] == [Decimal(5)]
        assert s.query({"from": ["via", ["cell", cells["orders"][1].name], "lines"]})["rows"] == []
        assert sorted(row["name"] for row in s.query({"from": ["extent", PRODUCT], "select": ["name"]})["rows"]) == \
            ["Pump", "Valve"]
    finally:
        tr.abort()


def test_an_absent_key_is_hidden_unless_the_type_shares_it(space):
    db = _database(space, "acme_scoped_open")

    def build(tr):
        s = semantic(tr)
        north = s.create(COMPANY, name="North")
        ana = s.create(CUSTOMER, name="Ana", company=north, credit_limit=Decimal(1000))
        s.create(ORDER, number=1, company=north, customer=ana, owner="alice")
        s.create(ORDER, number=2, company=north, customer=ana)
        role = scopes.create_role(s, "sales", [ORDER])
        return scopes.create_principal(s, "bruno", kind="person", roles=[role], bindings={"owner": ["bruno"]})
    bruno = db.run(build)
    tr, s = _as(db, bruno)
    try:
        assert _numbers(s, {"from": ["extent", ORDER]}) == [2]          # alice's is hidden, the unowned one shared
    finally:
        tr.abort()


def test_an_order_without_an_owner_is_hidden_from_a_caller_bound_on_owner(space):
    db = _database(space, "acme_scoped")
    found = _load(db, south_orders=3)          # orders 5 and 6: South, no owner
    tr, s = _as(db, found["manager"])
    try:
        assert _numbers(s, {"from": ["extent", ORDER]}) == [1, 2, 3, 4, 5, 6]
    finally:
        tr.abort()
    tr, s = _as(db, found["bruno"])
    try:
        assert _numbers(s, {"from": ["extent", ORDER]}) == [2, 3, 4]
    finally:
        tr.abort()


# -- the one rule: every other step -------------------------------------------------------------------------------

def test_get_and_navigation_read_a_record_out_of_scope_as_absent(db, cells):
    tr, s = _as(db, cells["north"])
    try:
        south_order = cells["orders"][1]
        with pytest.raises(ProtoValidationError) as hidden:
            s.get(south_order)
        with pytest.raises(ProtoValidationError) as missing:
            s.get(MutableObject(f"{ORDER}#{'0' * 32}"))
        assert str(hidden.value).replace(south_order.name, "X") == str(missing.value).replace("0" * 32, "X").replace(
            f"{ORDER}#X", "X")
        ana = s.get(cells["ana"])
        orders = s.navigate(ana, "orders")
        assert sorted(version.number for version in orders) == [1, 3] and len(orders) == 2   # order 4 is South's
        assert s.navigate(s.get(cells["orders"][0]), "company") is None                      # Company: no scope
    finally:
        tr.abort()


def test_a_path_into_another_slice_reads_as_absent(db, cells):
    tr, s = _as(db, cells["bruno"])
    try:
        rows = {row["number"]: row for row in s.query({"from": ["extent", ORDER],
                                                       "select": ["number", "customer.name"]})["rows"]}
        assert rows[4]["customer.name"] == "Ana" and rows[2]["customer.name"] == "Bob"     # bruno: no company binding
    finally:
        tr.abort()
    tr, s = _as(db, cells["north"])
    try:
        rows = s.query({"from": ["via", ["cell", cells["ana"].name], "orders"], "select": ["number", "company"]})
        assert sorted(row["number"] for row in rows["rows"]) == [1, 3]
        assert all(row.get("company") is None for row in rows["rows"])                       # Company: no scope
    finally:
        tr.abort()


def test_aggregates_count_and_sum_only_what_the_caller_reads(db, cells):
    tr, s = _as(db, cells["north"])
    try:
        assert s.query({"from": ["extent", ORDER], "aggregate": ["count"]})["rows"] == [{"count": 2}]
        assert s.query({"from": ["via", ["cell", cells["ana"].name], "orders"], "aggregate": ["count"]})["rows"] == \
            [{"count": 2}]
        # A maintained aggregate is computed in the scope, never read as stored: Ana's committed is 5 for North (the
        # 300 of South's order 4 is not North's to see), 305 unscoped.
        [row] = s.query({"from": ["extent", CUSTOMER], "select": ["name", "committed"]})["rows"]
        assert row == {"name": "Ana", "committed": Decimal(5)}
        assert s.get(cells["ana"]).committed == Decimal(5)
    finally:
        tr.abort()
    tr = db.new_transaction()
    try:
        assert semantic(tr).get(cells["ana"]).committed == Decimal(305)
    finally:
        tr.abort()


def test_a_selected_collection_and_a_group_show_only_the_slice(db, cells):
    tr, s = _as(db, cells["north"])
    try:
        [row] = s.query({"from": ["extent", CUSTOMER], "select": ["orders"]})["rows"]
        assert isinstance(row["orders"], scopes.ScopedMembers) and len(row["orders"]) == 2
    finally:
        tr.abort()
    tr, s = _as(db, cells["south"])
    try:
        # South reads orders 2 (Bob, South) and 4 (Ana, a North customer): Ana groups as absent, never by name.
        groups = s.query({"from": ["extent", ORDER], "aggregate": ["count"], "group_by": [["attr", "customer"]]})
        assert sorted((g["group"][0] is None, g["count"]) for g in groups["rows"]) == [(False, 1), (True, 1)]
        named = s.query({"from": ["extent", ORDER], "aggregate": ["count"], "group_by": [["attr", "customer", "name"]]})
        assert sorted(str(g["group"][0]) for g in named["rows"]) == ["Bob", "None"]
    finally:
        tr.abort()


def test_an_origin_out_of_scope_is_empty_in_the_library_and_refused_as_absent_by_the_agent(db, cells):
    south = cells["orders"][1].name
    tr, s = _as(db, cells["north"])
    try:
        assert s.query({"from": ["via", ["cell", south], "lines"]})["rows"] == []
    finally:
        tr.abort()
    with pytest.raises(ProtoValidationError) as hidden:
        operations.query(db, {"from": ["via", ["cell", south], "lines"]}, principal=cells["north"])
    with pytest.raises(ProtoValidationError) as missing:
        operations.query(db, {"from": ["via", ["cell", f"{ORDER}#{'0' * 32}"], "lines"]}, principal=cells["north"])
    assert coded(hidden.value) == coded(missing.value) == "query.unknown_origin"


# -- red first: the leak tests fail when the via step drops the scope conjunct -------------------------------------

def _assert_no_leak(db, cells) -> None:
    """North's agent reaches nothing of South through any via (Ana, a North customer, has South's order 4)."""
    tr, s = _as(db, cells["north"])
    try:
        assert _numbers(s, {"from": ["via", ["cell", cells["ana"].name], "orders"]}) == [1, 3]
        lines = s.query({"from": ["via", ["cell", cells["ana"].name], "orders", "lines"], "select": ["price"]})
        assert [row["price"] for row in lines["rows"]] == [Decimal(5)]
        assert s.query({"from": ["via", ["cell", cells["ana"].name], "orders"], "aggregate": ["count"]})["rows"] == \
            [{"count": 2}]
    finally:
        tr.abort()


def test_no_via_leaks_another_slice(db, cells):
    _assert_no_leak(db, cells)


def test_a_build_whose_via_drops_the_scope_conjunct_fails_the_leak_tests(db, cells, monkeypatch):
    # The via reads the caller's bucket of the per-end index (D150) and tests each member it reads: the plant drops
    # both, so the step serves the whole end unscoped.
    monkeypatch.setattr(Operations, "_scope_via", lambda self, member: True)
    monkeypatch.setattr(scopes.ScopeView, "end_slice",
                        lambda self, holder, end, collection, holder_cell=None: (collection, None))
    with pytest.raises(AssertionError):
        _assert_no_leak(db, cells)


def test_the_per_end_index_alone_keeps_the_via_in_the_slice(db, cells, monkeypatch):
    monkeypatch.setattr(Operations, "_scope_via", lambda self, member: True)       # the per-member test dropped
    _assert_no_leak(db, cells)


# -- the cost of a scoped extent does not grow with the hidden slices ----------------------------------------------

def _records_read(space, south_orders: int, who: str) -> int:
    db = space.new_database(f"db{south_orders}{who}")
    db.run(lambda tr: tr.install_module("acme_scoped"))
    found = _load(db, south_orders=south_orders)
    tr, s = _as(db, found[who])
    calls = []
    original = scopes.ScopeView.visible
    try:
        with mock.patch.object(scopes.ScopeView, "visible",
                               lambda self, record, _depth=0: calls.append(1) or original(self, record, _depth)):
            s.query({"from": ["extent", ORDER], "aggregate": ["count"]})
    finally:
        tr.abort()
    return len(calls)


@pytest.mark.parametrize("who", ["north", "bruno"])
def test_a_scoped_extent_reads_the_same_records_at_one_and_ten_times_the_hidden_data(space, who):
    assert _records_read(space, 1, who) == _records_read(space, 10, who)


# -- what a scoped session refuses ---------------------------------------------------------------------------------

def test_every_write_through_a_scoped_session_is_refused(db, cells):
    tr, s = _as(db, cells["manager"])
    try:
        for write in (lambda: s.create(ORDER, number=9, company=cells["north_co"], customer=cells["ana"]),
                      lambda: s.update(cells["orders"][0], number=10),
                      lambda: s.propose("example", ORDER, {"en": "an order"}),
                      lambda: s.note(cells["orders"][0], "seen", True)):
            with pytest.raises(ProtoValidationError) as caught:
                write()
            assert coded(caught.value) == "scope.read_only"
    finally:
        tr.abort()


def test_the_reports_of_every_slice_are_not_served_in_a_scoped_session(db, cells):
    tr, s = _as(db, cells["manager"])
    try:
        for read in (s.reports, s.write_reports, s.commit_report, s.notes_usage):
            with pytest.raises(ProtoValidationError) as caught:
                read()
            assert coded(caught.value) == "scope.unscoped_only"
        assert "reports" not in s.describe(CUSTOMER)
    finally:
        tr.abort()


def test_a_transaction_commits_as_one_principal(db, cells):
    tr = db.new_transaction()
    try:
        semantic(tr, principal=cells["north"])
        with pytest.raises(ProtoValidationError) as caught:
            semantic(tr, principal=cells["bruno"])
        assert coded(caught.value) == "scope.principal_mismatch"
        semantic(tr, principal=cells["north"])          # the same one again is fine
    finally:
        tr.abort()


def test_a_handle_that_names_no_principal_is_refused(db, cells):
    tr = db.new_transaction()
    try:
        with pytest.raises(ProtoValidationError) as caught:
            semantic(tr, principal=cells["ana"])
        assert coded(caught.value) == "scope.unknown_principal"
    finally:
        tr.abort()


def test_whoami_says_who_a_session_reads_as(db, cells):
    tr, s = _as(db, cells["north"])
    try:
        me = s.whoami()
        assert me["name"] == "north-agent" and me["kind"] == "agent" and me["answerable"] is None
        assert me["roles"] == [{"name": "sales", "readable": SALES}]
        assert me["readable"] == sorted(SALES)
        assert me["bindings"] == {"company": [cells["north_co"]]} and me["unbound"] == ["owner"]
        assert me["withheld"] == ["personal", "secret"]
    finally:
        tr.abort()
    tr = db.new_transaction()
    try:
        with pytest.raises(ProtoUserError):
            semantic(tr).whoami()
    finally:
        tr.abort()


# -- records stored before a scope was declared, and as_of reads ---------------------------------------------------

def test_records_stored_before_an_attribute_key_are_indexed_by_the_install(space, caplog):
    """The install that declares a scope key builds the index over the stored records and reports those without a
    value (D119): no step is left for somebody who knew to run it."""
    db = _database(space, "acme_sales")

    def before(tr):
        s = semantic(tr)
        north = s.create(COMPANY, name="North")
        ana = s.create(CUSTOMER, name="Ana", company=north, credit_limit=Decimal(1000))
        return s.create(ORDER, number=1, company=north, customer=ana), s.create(ORDER, number=2, company=north,
                                                                              customer=ana)
    order, _ = db.run(before)
    # The owner a writer gave before the key existed (a field of the extension, so written raw here).
    db.run(lambda tr: tr.set_mutable(order.name, tr.get_mutable(order.name).with_(owner="bruno")))
    with caplog.at_level("WARNING", logger="proto_db.semantic.scopes"):
        db.run(lambda tr: tr.install_module("acme_scoped"))
    assert any("1 of 2 stored records have no value" in record.getMessage() for record in caplog.records)

    def principal(tr):
        s = semantic(tr)
        return scopes.create_principal(s, "bruno", kind="person", roles=[scopes.create_role(s, "sales", [ORDER])],
                                       bindings={"owner": ["bruno"]})
    bruno = db.run(principal)
    tr, s = _as(db, bruno)
    try:
        assert _numbers(s, {"from": ["extent", ORDER]}) == [1]
        assert s.query({"from": ["extent", ORDER]})["explain"]["scope"][0]["served_by"] == "scope_index"
    finally:
        tr.abort()
    assert db.run(lambda tr: scopes.rebuild_scope_index(tr, semantic(tr).catalog())) == 0     # nothing left to do


def test_todays_declarations_and_bindings_govern_an_as_of_read(space):
    db = _database(space, "acme_sales")

    def before(tr):
        s = semantic(tr)
        north, south = s.create(COMPANY, name="North"), s.create(COMPANY, name="South")
        ana = s.create(CUSTOMER, name="Ana", company=north, credit_limit=Decimal(1000))
        bob = s.create(CUSTOMER, name="Bob", company=south, credit_limit=Decimal(1000))
        s.create(ORDER, number=1, company=north, customer=ana)
        s.create(ORDER, number=2, company=south, customer=bob)
        return north
    north = db.run(before)
    old = operations.version_of(operations.snapshot_of(db))["ref"]     # the version before any scope
    db.run(lambda tr: tr.install_module("acme_scoped"))

    def principal(tr):
        s = semantic(tr)
        return scopes.create_principal(s, "north", kind="agent", roles=[scopes.create_role(s, "sales", [ORDER])],
                                       bindings={"company": [north]})
    agent = db.run(principal)
    answer = operations.query(db, {"from": ["extent", ORDER], "select": ["number"], "as_of": old}, principal=agent)
    assert [row["values"]["number"] for row in answer["rows"]] == [1]


# -- the agent interface -------------------------------------------------------------------------------------------

def test_the_agent_reads_inside_the_slice(db, cells):
    rows = operations.query(db, {"from": ["extent", ORDER], "select": ["number", "customer", "lines"]},
                            principal=cells["north"])["rows"]
    assert sorted(row["values"]["number"] for row in rows) == [1, 3]
    one = next(row for row in rows if row["values"]["number"] == 1)
    assert one["values"]["lines"] == {"collection": "list", "count": 1}
    listed = operations.list_entities(db, principal=cells["north"])
    shown = {entity["type_name"]: entity["cells"] for entity in listed["entities"]}
    assert sorted(shown[ORDER]) == sorted(cells["orders"][i].name for i in (0, 2))
    assert shown[COMPANY] == [] and shown.get("proto.Principal", []) == []


def test_raw_mode_is_refused_for_a_scoped_caller(db, cells):
    for call in (lambda: operations.query(db, {"from": ["root", "x"]}, raw=True, principal=cells["north"]),
                 lambda: operations.list_entities(db, raw=True, principal=cells["north"]),
                 lambda: operations.describe(db, ORDER, raw=True, principal=cells["north"])):
        with pytest.raises(ProtoValidationError) as caught:
            call()
        assert coded(caught.value) == "scope.raw_refused"


def test_the_agents_whoami(db, cells):
    me = operations.whoami(db, principal=cells["north"])
    assert me["principal"] == {"cell": cells["north"].name} and me["bindings"] == {
        "company": [{"cell": cells["north_co"].name}]}
    json.dumps(me)
    assert operations.whoami(db)["principal"] is None


def test_a_refusal_names_a_record_only_inside_the_slice(db, cells):
    """The two slices: a declared rule refuses a write over a South record and one over a North record; the North
    agent is told the second's entity and values, and nothing of the first's."""
    def refused_over(customer):
        with pytest.raises(ProtoConstraintError) as caught:
            db.run(lambda tr: semantic(tr).update(customer, credit_limit=Decimal(1)))
        return caught.value
    south, north = refused_over(cells["bob"]), refused_over(cells["ana"])
    unscoped = operations.refusal(south)
    assert unscoped["entity"] == cells["bob"].name and unscoped["values"]
    hidden = operations.refusal(south, db=db, principal=cells["north"])
    assert hidden["entity"] is None and hidden["values"] is None and "Bob" not in json.dumps(hidden)
    shown = operations.refusal(north, db=db, principal=cells["north"])
    assert shown["entity"] == cells["ana"].name and shown["values"] == unscoped_values(north)


def unscoped_values(error):
    return operations.refusal(error)["values"]


def test_the_scoped_policy_withholds_reports_and_rule_exceptions(db, cells):
    from proto_db.agent import surface
    answer = {"type_name": ORDER, "reports": {"r": {}}, "write_reports": {"r": {}},
              "notes": {ORDER: {"rule_exception": "x", "scope_note": "y"}}, "cells": 3}
    served = surface.served("describe", answer, surface.SCOPED_POLICY)
    assert served == {"type_name": ORDER, "notes": {ORDER: {"scope_note": "y"}}}
    assert surface.served("describe", answer) == answer


# -- W5: who answers for a commit ----------------------------------------------------------------------------------

def test_a_commit_made_as_a_principal_records_it_beside_the_declared_attribution(db, cells):
    person, agent = cells["manager"], cells["north"]
    db.run(lambda tr: semantic(tr).link(agent, "answerable", person))      # the manager answers for the agent
    sid = db.run(lambda tr: semantic(tr).propose("example", ORDER, {"en": "order 1"}),
                 attribution={"agent": "north-agent"}, principal=agent)
    entry = db.history()[0]
    assert entry.attribution == {"agent": "north-agent"}
    assert entry.authenticated == {"principal": agent.name, "answerable": person.name, "credential": None}
    [item] = [i for i in semantic(db.new_transaction()).statements() if i["id"] == sid]
    assert item["authenticated"] == {"principal": agent.name, "answerable": person.name}
    # P1: changing who answers for the agent later does not rewrite the past.
    db.run(lambda tr: semantic(tr).unlink(agent, "answerable", person))
    [old] = [e for e in db.history() if e.authenticated is not None]
    assert old.authenticated["answerable"] == person.name


def test_history_distinguishes_declared_from_authenticated_and_shows_a_mismatch(db, cells):
    agent = cells["north"]
    first = db.run(lambda tr: semantic(tr).propose("example", ORDER, {"en": "order 1"}),
                   attribution={"agent": "north-agent"}, principal=agent)
    second = db.run(lambda tr: semantic(tr).propose("example", ORDER, {"en": "order 2"}),
                    attribution={"agent": "someone-else"}, principal=agent)
    third = db.run(lambda tr: semantic(tr).propose("example", ORDER, {"en": "order 3"}),
                   attribution={"agent": "loader"})
    entries = {e["id"]: e for e in operations.history(db, ORDER)["statements"]}
    assert entries[first]["authenticated"] == {"principal": {"cell": agent.name}, "name": "north-agent",
                                               "answerable": None, "credential": None, "agent_mismatch": False}
    assert entries[second]["authenticated"]["agent_mismatch"] is True
    assert entries[second]["attribution"] == {"agent": "someone-else"}
    assert "authenticated" not in entries[third]


def test_the_agents_proposal_records_its_principal(db, cells):
    sid = operations.propose(db, {"kind": "example", "subject": ORDER, "value": {"en": "o"}},
                             attribution={"agent": "mcp-agent"}, principal=cells["north"])["id"]
    [entry] = [e for e in operations.history(db, sid)["statements"]]
    assert entry["authenticated"]["principal"] == {"cell": cells["north"].name}
    assert entry["authenticated"]["agent_mismatch"] is True        # declared mcp-agent, authenticated north-agent


def test_a_caller_never_sets_the_authenticated_fields(db, cells):
    for given in ({"agent": "a", "principal": cells["north"].name}, {"agent": "a", "answerable": "x"},
                  {"agent": "a", "credential": "key-1"}):
        with pytest.raises(ProtoValidationError) as caught:
            db.new_transaction(attribution=given)
        assert coded(caught.value) == "attribution.authenticated_field"
        with pytest.raises(ProtoValidationError):
            db.run(lambda tr: None, attribution=given)


# -- credentials ---------------------------------------------------------------------------------------------------

def test_a_credential_stores_a_digest_and_authenticates_its_principal(db, cells):
    later = datetime.datetime(2030, 1, 1, tzinfo=datetime.timezone.utc)
    identifier, secret = db.run(lambda tr: scopes.issue_credential(semantic(tr), cells["north"], expires=later))
    tr = db.new_transaction()
    try:
        [stored] = semantic(tr).query({"from": ["extent", "proto.Credential"], "select": ["digest"]})["rows"]
        assert stored["digest"] == hashlib.sha256(secret.encode()).hexdigest() and secret not in json.dumps(
            stored)
        assert all(secret not in str(tr.get_mutable(name)) for name in tr.mutable_names())
    finally:
        tr.abort()
    found = scopes.authenticate(db, identifier, secret)
    assert found == scopes.Authenticated(cells["north"], identifier)
    messages = set()
    for wrong in ((identifier, "not it", None), ("key-unknown", secret, None),
                  (identifier, secret, later + datetime.timedelta(seconds=1))):
        with pytest.raises(ProtoValidationError) as caught:
            scopes.authenticate(db, wrong[0], wrong[1], now=wrong[2])
        assert coded(caught.value) == "scope.unauthenticated"
        messages.add(str(caught.value))
    assert len(messages) == 1                                   # no oracle on which part failed
    tr = db.new_transaction()
    try:
        assert semantic(tr, principal=found).whoami()["credential"] == identifier
    finally:
        tr.abort()

    def commit(tr):
        semantic(tr, principal=found)
        return semantic(tr).propose("example", ORDER, {"en": "x"})
    db.run(commit)
    assert db.history()[0].authenticated == {"principal": cells["north"].name, "answerable": None,
                                             "credential": identifier}


# -- the records and their format ----------------------------------------------------------------------------------

def test_the_new_fields_are_format_9_and_records_without_them_are_as_before():
    entity = dict(type_name="acme.sales.Order")
    assert Entity(**entity)._record_features() == {"catalog"}
    assert Entity(**entity, scope={"through": "order"})._record_features() == {"catalog", "agent_ready"}
    assert Attribution(agent="ann")._record_features() == {"semantic_evolution"}
    assert Attribution(agent="ann", principal="proto.Principal#1")._record_features() == {"semantic_evolution",
                                                                                         "agent_ready"}
    assert Attribution(principal="proto.Principal#1").as_dict() is None
    with pytest.raises(ProtoValidationError):
        Attribution(activity="load")
    for record, tag in ((Attribution(agent="ann", principal="proto.Principal#1"), Attribution.__type_name__),
                        (Entity(**entity, scope={"shared": True}), Entity.__type_name__)):
        payload = {"t": type_tag(tag), "oid": bytes(16), "s": codec.encode_state(record._state(), saved_pointer)}
        assert "agent_ready" in fmt.payload_features(payload)
        assert fmt.atom_version(payload, record._record_features()) == 9
    statement = dict(id="stmt#" + "0" * 32, kind="example", subject=ORDER, status="proposed", transaction=1,
                     sequence=0, attribution={"agent": "a"})
    assert Statement(**statement)._record_features() == {"semantic_evolution"}
    assert Statement(**statement, authenticated={"principal": "p#1"})._record_features() == {"semantic_evolution",
                                                                                            "agent_ready"}
    with pytest.raises(ProtoValidationError):
        Statement(**statement, authenticated={"answerable": "p#1"})


#: The SHA-256 of the stored bytes of the database :func:`_fixed_database` builds, as the code before scopes and
#: principals wrote it (commit 7691292, measured on 2026-12-29).  S5: a database that declares no scope and has no
#: principal is written byte for byte as before.  A deliberate change of those bytes updates it, with its reason.
BEFORE_SCOPES = "5840b95743a48d31057166d05ecbb157f93dbf70c46184b05775643fc7ca6e56"


def _fixed_database() -> str:
    import proto_db.transactions as transactions
    counter, clock = itertools.count(1), itertools.count(0)
    start = datetime.datetime(2026, 1, 1, tzinfo=datetime.timezone.utc)
    with mock.patch("uuid.uuid4", lambda: uuid.UUID(int=next(counter))), \
            mock.patch.object(transactions, "_utc_now", lambda: start + datetime.timedelta(seconds=next(clock))):
        storage = MemoryStorage()
        space = ObjectSpace(storage, modules_mapping=MAPPING)
        try:
            db = space.new_database("db")
            db.run(lambda tr: tr.install_module("acme_sales"))

            def load(tr):
                s = semantic(tr)
                a = s.create(COMPANY, name="North")
                c = s.create(CUSTOMER, name="Ana", company=a, credit_limit=Decimal(1000))
                p = s.create(PRODUCT, name="Pump", company=a, list_price=Decimal("10"))
                o = s.create(ORDER, number=1, company=a, customer=c)
                s.relate(LINE, order=o, product=p, quantity=Decimal(1), price=Decimal(5))
            db.run(load, attribution={"agent": "loader"})
            sid = db.run(lambda tr: semantic(tr).propose("example", ORDER, {"en": "order 1"}),
                         attribution={"agent": "mcp-agent"})
            db.run(lambda tr: semantic(tr).accept(sid), attribution={"agent": "carla"})
            operations.query(db, {"from": ["extent", ORDER]})            # a read writes nothing
            digest = hashlib.sha256()
            for segment in sorted(storage._segments, key=str):
                digest.update(segment.bytes)
                digest.update(str(storage._segment_versions[segment]).encode())
                for kind, data in storage._segments[segment]:
                    digest.update(kind.name.encode())
                    digest.update(len(data).to_bytes(8, "little"))
                    digest.update(data)
                    assert scopes.MARKER_PREFIX.encode() not in data
            digest.update(repr(storage._root).encode())
            assert max(storage._segment_versions.values()) < 9
            return digest.hexdigest()
        finally:
            space.close()


def test_a_database_without_scopes_or_principals_is_written_as_before():
    assert _fixed_database() == BEFORE_SCOPES
