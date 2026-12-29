"""Who may see what, everywhere else (agent-ready work, step 1: W1b; decisions D118 to D121).

Catches: a count, a plan estimate, a refusal or a hint that is computed over every slice; a history, a statement or a
note that names a record of another slice; a ``list_entities`` page or cursor that reaches outside the slice; a
verified query answered outside the slice; a ``check_answerable`` that calls a question answerable over types the caller
cannot read; a ``shared`` type that needs a role; a scope index that a write outside the semantic layer, or a scope
key declared over stored records, leaves stale; a scoped extent through a transaction that lists every cell name.

The oracle test builds the same visible data twice, beside a hidden slice of two sizes and two contents, and requires
every answer a bound caller gets to be the same: it runs red first, against a build whose plan explains count the
stored collection.
"""
from __future__ import annotations

import base64
import itertools
import json
import re
import uuid
from decimal import Decimal
from unittest import mock

import pytest

from proto_db.agent import operations
from proto_db.errors import ProtoValidationError
from proto_db.refusals import coded
from proto_db.semantic import entities as _entities, scopes, semantic
from proto_db.storage.memory import MemoryStorage
from proto_db.transactions import ObjectSpace
from proto_db.values import MutableObject
from tests.support.semantic_statements import accepted
from tests.unit.semantic_modules import MAPPING

pytestmark = [pytest.mark.timeout(300)]

COMPANY, CUSTOMER, PRODUCT = "acme.core.Company", "acme.sales.Customer", "acme.catalog.Product"
ORDER, LINE = "acme.sales.Order", "acme.sales.OrderLine"
SALES = [ORDER, CUSTOMER, LINE]
LIMIT_CAP = "acme.sales.Customer.limit_cap"


@pytest.fixture
def space():
    space = ObjectSpace(MemoryStorage(), modules_mapping=MAPPING)
    try:
        yield space
    finally:
        space.close()


def _space():
    return ObjectSpace(MemoryStorage(), modules_mapping=MAPPING)


class _Counter:
    """Deterministic UUIDs: the same visible data gets the same cell names and statement ids in every build."""

    def __init__(self):
        self._next = itertools.count(1)

    def __call__(self):
        return uuid.UUID(int=next(self._next))


def _build(space, name: str, *, hidden: int, south_price: Decimal, south_customer: bool = True) -> dict:
    """North (visible to ``north``) and South (hidden from it), built in that order with deterministic ids.  The
    visible part is always the same: companies, Ana (North) with orders 1 and 3, and Ana's South order 4; Bob (South)
    with order 2; a rule exception for Ana; notes on order 1.  The hidden part grows with ``hidden``: that many more
    South orders of Bob and of Ana owned by carla, each with a line at ``south_price`` and a note; with
    ``south_customer`` (a caller that cannot read Bob), Bob's credit limit and that many exceptions for Bob, half of
    them retracted."""
    db = space.new_database(name)
    with mock.patch("uuid.uuid4", _Counter()):
        db.run(lambda tr: tr.install_module("acme_scoped"))
        db.run(lambda tr: tr.install_module("acme_rules"))

        def visible(tr):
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
            s.relate(LINE, order=o4, product=valve, quantity=Decimal(1), price=Decimal(300))
            s.note(o1, "seen_by", "alice")
            sales = scopes.create_role(s, "sales", SALES)
            north_agent = scopes.create_principal(s, "north-agent", kind="agent", roles=[sales],
                                                  bindings={"company": [north]})
            bruno = scopes.create_principal(s, "bruno", kind="person", roles=[sales], bindings={"owner": ["bruno"]})
            return {"north_co": north, "south_co": south, "ana": ana, "bob": bob, "valve": valve,
                    "orders": [o1, o2, o3, o4], "north": north_agent, "bruno": bruno}
        found = db.run(visible)
        accepted(db, "rule_exception", LIMIT_CAP, (found["ana"].name, "approved for North"))

        def hidden_part(tr):
            s = semantic(tr)
            for number in range(10, 10 + hidden):
                for customer in (found["bob"], found["ana"]):
                    order = s.create(ORDER, number=number * 10 + (customer is found["ana"]),
                                     company=found["south_co"], customer=customer, owner="carla")
                    s.relate(LINE, order=order, product=found["valve"], quantity=Decimal(1), price=south_price)
                    s.note(order, "seen_by", f"carla-{number}")
            if south_customer:
                s.update(found["bob"], credit_limit=south_price * 1000)
        db.run(hidden_part)
        for number in range(hidden if south_customer else 0):
            sid = accepted(db, "rule_exception", LIMIT_CAP, (found["bob"].name, f"approved for South {number}"))
            if number % 2:
                db.run(lambda tr, sid=sid: semantic(tr).retract(sid, reason="withdrawn by South"),
                       attribution={"agent": "ann"})
    return {"db": db, **found}


_REF = re.compile(r'"(ref|next|version)": ("[^"]*"|\{[^}]*\}|\d+|null)')


def _normal(answer) -> str:
    """``answer`` as JSON with what differs between two builds for reasons unrelated to the hidden slice removed:
    version references and numbers (the hidden slice's commits change them) and the version inside a cursor."""
    text = json.dumps(answer, sort_keys=True, default=str)
    return _REF.sub(lambda m: f'"{m.group(1)}": "*"', text)


def _cursor_after(token):
    return None if token is None else json.loads(base64.b64decode(token))["after"]


def _probes(found, who: str) -> dict:
    """Every answer the caller ``who`` gets, by name: the agent tools and the library, refusals included."""
    db, principal, ana = found["db"], found[who], found["ana"]
    out: dict = {}

    def run(name, call):
        try:
            out[name] = call()
        except Exception as error:      # noqa: BLE001 -- the refusal is part of the answer compared
            out[name] = {"refused": operations.refusal(error, db=db, principal=principal)}

    def q(tree):
        return lambda: operations.query(db, tree, principal=principal)

    run("extent", q({"from": ["extent", ORDER], "select": ["number", "total", "customer"]}))
    run("count", q({"from": ["extent", ORDER], "aggregate": ["count"]}))
    run("sum", q({"from": ["extent", ORDER], "aggregate": ["sum", ["attr", "total"]]}))
    run("lines", q({"from": ["extent", LINE], "aggregate": ["sum", ["attr", "price"]]}))
    run("committed", q({"from": ["extent", CUSTOMER], "select": ["name", "committed"]}))
    run("via", q({"from": ["via", ["cell", ana.name], "orders"], "select": ["number"]}))
    run("via planned", q({"from": ["via", ["cell", ana.name], "orders"],
                          "where": ["==", ["attr", "number"], ["const", 1]], "select": ["number"]}))
    run("via count", q({"from": ["via", ["cell", ana.name], "orders"], "aggregate": ["count"]}))
    run("via kinds", q({"from": ["via", ["cell", ana.name], "orders"],
                        "where": [">", ["attr", "number"], ["const", "1"]]}))
    run("grouped", q({"from": ["extent", ORDER], "aggregate": ["count"], "group_by": [["attr", "customer", "name"]]}))
    run("expression count", q({"from": ["extent", CUSTOMER],
                               "select": ["name"], "where": [">", ["count", ["attr", "orders"]], ["const", 1]]}))
    run("unknown origin", q({"from": ["via", ["cell", found["orders"][1].name], "lines"]}))
    run("describe", lambda: operations.describe(db, CUSTOMER, principal=principal))
    run("history", lambda: operations.history(db, LIMIT_CAP, principal=principal))
    run("verified", lambda: operations.verified_queries(db, ORDER, principal=principal))
    run("answerable", lambda: operations.check_answerable(db, ["order", "company", "number"], principal=principal))
    run("whoami", lambda: operations.whoami(db, principal=principal))
    pages, token = [], None
    while True:
        page = operations.list_entities(db, limit=2, after=token, principal=principal)
        pages.append({"entities": page["entities"], "after": _cursor_after(page["next"])})
        token = page["next"]
        if token is None:
            break
    out["pages"] = pages
    tr = db.new_transaction()
    try:
        s = semantic(tr, principal=principal)
        version = s.get(ana)
        out["library"] = {
            "committed": str(version.committed),
            "orders": sorted(v.number for v in s.navigate(version, "orders")),
            "length": len(s.navigate(version, "orders")),
            "notes": s.notes(found["orders"][0]) if who == "north" else None,
            "statements": [item["value"] for item in s.statements(kind="rule_exception")],
            "explain": s.query({"from": ["via", ["cell", ana.name], "orders"],
                                "where": ["==", ["attr", "number"], ["const", 1]]})["explain"],
        }
    finally:
        tr.abort()
    return out


@pytest.mark.parametrize("who", ["north", "bruno"])
def test_no_answer_depends_on_the_hidden_slice(who):
    small, large = (_probes(_build(_space(), "db", hidden=hidden, south_price=price, south_customer=who == "north"),
                            who)
                    for hidden, price in ((1, Decimal(7)), (10, Decimal(9))))
    assert [name for name in small if _normal(small[name]) != _normal(large[name])] == []


def _unindexed(monkeypatch) -> None:
    """Every many end read as stored, every member tested: the per-end index (D150) unused, as before it."""
    monkeypatch.setattr(scopes.ScopeView, "end_slice",
                        lambda self, holder, end, collection, holder_cell=None: (collection, None))


def test_a_build_whose_plans_count_every_slice_fails_the_oracle_test(monkeypatch):
    monkeypatch.setattr(_entities, "_plan_shape", lambda plan: plan)
    _unindexed(monkeypatch)         # the per-end index alone plans over the caller's bucket, whose counts are its own
    small, large = (_probes(_build(_space(), "db", hidden=hidden, south_price=Decimal(7)), "north")
                    for hidden in (1, 3))
    assert [name for name in small if _normal(small[name]) != _normal(large[name])] != []


# -- each surface, in the running fixture of test_semantic_scopes ---------------------------------------------------

from tests.unit.test_semantic_scopes import _as, _database, _load, _numbers  # noqa: E402


@pytest.fixture
def db(space):
    return _database(space, "acme_scoped", "acme_rules")


@pytest.fixture
def cells(db):
    return _load(db)


def test_a_plan_says_nothing_of_the_members_out_of_scope(db, cells):
    tree = {"from": ["via", ["cell", cells["ana"].name], "orders"], "where": ["==", ["attr", "number"], ["const", 1]]}
    tr = db.new_transaction()
    try:
        assert semantic(tr).query(tree)["explain"]["plan"]["rows"] == 3       # Ana's orders: 1, 3 and South's 4
    finally:
        tr.abort()
    tr, s = _as(db, cells["north"])
    try:
        plan = s.query(tree)["explain"]["plan"]
        assert plan["plan"] == "CollectionScan" and "rows" not in plan and "estimate" not in plan
    finally:
        tr.abort()


def test_a_member_out_of_scope_is_never_checked(db, cells, monkeypatch):
    """South's order 4 (on Ana, a North customer) is overwritten outside the semantic layer with a record of another
    type: the agent's check of reached members refuses it for a caller who reads it, never for North's agent."""
    def corrupt(tr):
        tr.set_mutable(cells["orders"][3].name, tr.get_mutable(cells["bob"].name))
    db.run(corrupt)
    tree = {"from": ["via", ["cell", cells["ana"].name], "orders"], "select": ["number"]}
    with pytest.raises(Exception) as caught:
        operations.query(db, tree, principal=cells["manager"])
    assert coded(caught.value) == "store.corrupt"
    rows = operations.query(db, tree, principal=cells["north"])["rows"]
    assert sorted(row["values"]["number"] for row in rows) == [1, 3]
    # Red first: a check that sees every member refuses North's agent too, so it would say that order 4 exists.  The
    # per-end index serves North's bucket alone, so the plant reads the whole end too.
    from proto_db.semantic import expressions
    monkeypatch.setattr(expressions, "in_scope", lambda value, step: True)
    _unindexed(monkeypatch)
    with pytest.raises(Exception):
        operations.query(db, tree, principal=cells["north"])


def _exceptions(db, cells) -> dict:
    """An exception for Ana (North) and two for Bob (South), the second replaced, then retracted."""
    ana = accepted(db, "rule_exception", LIMIT_CAP, (cells["ana"].name, "North's board"))
    accepted(db, "rule_exception", LIMIT_CAP, (cells["bob"].name, "South's board"))
    second = accepted(db, "rule_exception", LIMIT_CAP, (cells["bob"].name, "South, again"))
    replaced = db.run(lambda tr: semantic(tr).replace(second, (cells["bob"].name, "South, amended"),
                                                      reason="amended"), attribution={"agent": "ann"})
    db.run(lambda tr: semantic(tr).retract(replaced, reason="withdrawn"), attribution={"agent": "ann"})
    return {"ana": ana, "second": second}


def test_history_and_statements_name_no_record_out_of_scope(db, cells):
    found = _exceptions(db, cells)
    unscoped = operations.history(db, LIMIT_CAP)["statements"]
    assert len(unscoped) == 2 + 2 + 2 + 1 + 1
    shown = operations.history(db, LIMIT_CAP, principal=cells["north"])["statements"]
    assert [entry["value"] for entry in shown] == [[cells["ana"].name, "North's board"]] * 2
    assert cells["bob"].name not in json.dumps(shown)
    # A statement of a hidden chain is refused as an unknown one, with the same message.
    with pytest.raises(ProtoValidationError) as hidden:
        operations.history(db, found["second"], principal=cells["north"])
    with pytest.raises(ProtoValidationError) as missing:
        operations.history(db, "stmt#" + "0" * 32, principal=cells["north"])
    assert coded(hidden.value) == coded(missing.value) == "model.unknown_subject"
    assert str(hidden.value).replace(found["second"], "X") == str(missing.value).replace("stmt#" + "0" * 32, "X")
    tr, s = _as(db, cells["north"])
    try:
        values = [item["value"] for item in s.statements(kind="rule_exception")]
        assert values == [(cells["ana"].name, "North's board")] * 2
    finally:
        tr.abort()
    tr, s = _as(db, cells["south"])
    try:
        assert {item["value"][0] for item in s.statements(kind="rule_exception") if item["value"]} == {
            cells["bob"].name}
    finally:
        tr.abort()


def test_history_names_no_other_principal_to_a_scoped_caller(db, cells):
    db.run(lambda tr: semantic(tr).propose("example", ORDER, {"en": "by south"}),
           attribution={"agent": "south-agent"}, principal=cells["south"])
    db.run(lambda tr: semantic(tr).propose("example", ORDER, {"en": "by north"}),
           attribution={"agent": "north-agent"}, principal=cells["north"])
    by_value = {e["value"]["en"]: e["authenticated"]
                for e in operations.history(db, ORDER, principal=cells["north"])["statements"]}
    assert by_value["by north"]["name"] == "north-agent" and by_value["by north"]["agent_mismatch"] is False
    assert by_value["by south"] == {"principal": {"cell": cells["south"].name}, "name": None, "answerable": None,
                                    "credential": None, "agent_mismatch": None}
    unscoped = {e["value"]["en"]: e["authenticated"] for e in operations.history(db, ORDER)["statements"]}
    assert unscoped["by south"]["name"] == "south-agent"


def test_the_notes_of_a_record_out_of_scope_read_as_absent(db, cells):
    db.run(lambda tr: semantic(tr).note(cells["orders"][1], "seen_by", "carla"))
    tr, s = _as(db, cells["north"])
    try:
        with pytest.raises(ProtoValidationError) as hidden:
            s.notes(cells["orders"][1])
        with pytest.raises(ProtoValidationError) as missing:
            s.notes(MutableObject(f"{ORDER}#{'0' * 32}"))
        assert str(hidden.value).replace(cells["orders"][1].name, "X") == \
            str(missing.value).replace(f"{ORDER}#{'0' * 32}", "X")
    finally:
        tr.abort()
    tr, s = _as(db, cells["south"])
    try:
        assert s.notes(cells["orders"][1]) == {"seen_by": "carla"}
    finally:
        tr.abort()


def test_a_verified_query_is_run_in_the_callers_scope(db, cells):
    tree = {"from": ["extent", ORDER], "aggregate": ["count"]}
    accepted(db, "verified_query", ORDER, {"question": "How many orders are there?", "tree": tree})
    [listed] = operations.verified_queries(db, ORDER, principal=cells["north"])
    assert set(listed) == {"id", "question", "tree"}                # a definition, never a recorded answer
    count = (lambda who: operations.query(db, {"verified": listed["id"]}, **who)["rows"][0]["count"])
    assert count({}) == 4 and count({"principal": cells["north"]}) == 2 and count({"principal": cells["bruno"]}) == 3


def test_check_answerable_reads_the_vocabulary_of_the_types_the_caller_may_read(db, cells):
    terms = ["order", "digest"]                                 # proto.Credential.digest: the system module
    assert operations.check_answerable(db, terms)["answerable"] is True
    found = operations.check_answerable(db, terms, principal=cells["north"])
    assert found["answerable"] is False and found["unmatched"] == ["digest"] and found["suggestions"]["digest"] == []
    # Company declares no scope: its type is not in the vocabulary, the roles that reach it are.
    company = operations.check_answerable(db, ["company"], principal=cells["north"])["matches"]["company"]
    assert {c["type_name"] for c in company} == {ORDER, CUSTOMER, PRODUCT} and \
        {c["kind"] for c in company} == {"role"}
    nobody = operations.check_answerable(db, ["order", "product"], principal=cells["nobody"])
    assert nobody["unmatched"] == ["order"] and nobody["matches"]["product"]        # Product is shared


def test_a_shared_type_needs_no_role(db, cells):
    tr, s = _as(db, cells["nobody"])
    try:
        assert sorted(row["name"] for row in s.query({"from": ["extent", PRODUCT], "select": ["name"]})["rows"]) == \
            ["Pump", "Valve"]
        assert s.query({"from": ["extent", ORDER]})["rows"] == []
        assert s.whoami()["readable"] == [PRODUCT]
    finally:
        tr.abort()


def test_every_page_of_a_listing_stays_inside_the_slice(db, cells):
    names, token = [], None
    while True:
        page = operations.list_entities(db, limit=1, after=token, principal=cells["bruno"])
        names += [name for entity in page["entities"] for name in entity["cells"]]
        token = page["next"]
        if token is None:
            break
    # bruno: the orders he owns (2, 3 and 4, never alice's 1), every customer and every product (no binding on
    # company, which slices them), each once, in name order across the pages.
    shown = {cells["orders"][i].name for i in (1, 2, 3)} | {cells[n].name for n in ("ana", "bob", "pump", "valve")}
    assert set(names) == shown and len(names) == len(shown)


def _listing_reads(space, south_orders: int) -> int:
    db = space.new_database(f"list{south_orders}")
    db.run(lambda tr: tr.install_module("acme_scoped"))
    found = _load(db, south_orders=south_orders)
    calls = []
    original = scopes.ScopeView.visible_cell
    with mock.patch.object(scopes.ScopeView, "visible_cell",
                           lambda self, name: calls.append(name) or original(self, name)):
        token = None
        while True:
            token = operations.list_entities(db, filter="Order", limit=1, after=token,
                                             principal=found["bruno"])["next"]
            if token is None:
                break
    return len(calls)


def test_a_listing_costs_the_same_at_one_and_ten_times_the_hidden_data(space):
    assert _listing_reads(space, 1) == _listing_reads(space, 10)


# -- the scope index heals itself (D119) -----------------------------------------------------------------------------

def _owned(db, principal) -> list:
    tr, s = _as(db, principal)
    try:
        return _numbers(s, {"from": ["extent", ORDER]})
    finally:
        tr.abort()


def _markers(db) -> list:
    tr = db.new_transaction()
    try:
        return [name for name in tr.mutable_names() if name.startswith(scopes.MARKER_PREFIX)]
    finally:
        tr.abort()


def _raw_writes(db, cells) -> None:
    """Four writes outside the semantic layer: a marker removed, an order's owner changed, an order's cell removed,
    and an order created by copying another's record into a new cell."""
    orders = cells["orders"]
    marker = next(name for name in _markers(db) if name.endswith(orders[1].name))
    db.run(lambda tr: tr.remove_mutable(marker))                                                  # order 2: bruno's
    db.run(lambda tr: tr.set_mutable(orders[0].name, tr.get_mutable(orders[0].name).with_(owner="bruno")))   # 1
    db.run(lambda tr: tr.remove_mutable(orders[3].name))                                          # order 4: gone
    db.run(lambda tr: tr.new_mutable(f"{ORDER}#{'f' * 32}", tr.get_mutable(orders[2].name).with_(number=9)))


def test_a_write_outside_the_semantic_layer_keeps_the_scope_index(db, cells):
    assert _owned(db, cells["bruno"]) == [2, 3, 4]
    _raw_writes(db, cells)
    assert _owned(db, cells["bruno"]) == [1, 2, 3, 9]
    assert db.run(lambda tr: scopes.rebuild_scope_index(tr, semantic(tr).catalog())) == 0
    # A marker written by hand for a record that does not have it is removed at commit.
    stray = scopes.marker_name("owner", "bruno", cells["orders"][0].name)
    forged = scopes.marker_name("owner", "zoe", cells["orders"][0].name)
    db.run(lambda tr: tr.new_mutable(forged, cells["orders"][0]))
    assert forged not in _markers(db) and stray in _markers(db)


def test_a_build_that_does_not_keep_the_index_at_commit_fails_the_healing_test(db, cells, monkeypatch):
    from proto_db.transactions import Transaction
    monkeypatch.setattr(Transaction, "_keep_scope_index", lambda self: None)
    _raw_writes(db, cells)
    assert _owned(db, cells["bruno"]) != [1, 2, 3, 9]


def test_a_database_without_an_attribute_key_writes_no_marker(space):
    db = _database(space, "acme_sales")
    db.run(lambda tr: tr.new_mutable("plain", 1))
    db.run(lambda tr: tr.set_mutable("plain", 2))
    assert _markers(db) == []


# -- a scoped extent through a transaction is a range read (D120) ---------------------------------------------------

def test_a_scoped_extent_through_a_transaction_lists_no_cell_name_but_its_range(db, cells, monkeypatch):
    from proto_db.transactions import Transaction
    listed = []
    original = Transaction.mutable_names
    monkeypatch.setattr(Transaction, "mutable_names", lambda self: listed.append(1) or original(self))
    tr, s = _as(db, cells["bruno"])
    try:
        assert _numbers(s, {"from": ["extent", ORDER]}) == [2, 3, 4] and listed == []
    finally:
        tr.abort()


def _reads_then_writes(db, principal):
    """A transaction of a trusted application under ``principal``: it reads the principal's orders through a scoped
    session, then writes a statement through an unscoped one (a commit that relied on what it read)."""
    tr = db.new_transaction()
    _numbers(semantic(tr, principal=principal), {"from": ["extent", ORDER]})
    semantic(tr).propose("example", ORDER, {"en": "seen"})
    return tr


def test_a_scoped_extent_conflicts_only_with_a_change_inside_its_range(db, cells):
    from proto_db.errors import ProtoConflictError
    tr = _reads_then_writes(db, cells["bruno"])
    db.run(lambda t: semantic(t).create(ORDER, number=20, company=cells["north_co"], customer=cells["ana"],
                                        owner="alice"))
    tr.commit()                                     # alice's new order is not in bruno's range
    tr = _reads_then_writes(db, cells["bruno"])
    db.run(lambda t: semantic(t).create(ORDER, number=21, company=cells["north_co"], customer=cells["ana"],
                                        owner="bruno"))
    with pytest.raises(ProtoConflictError):
        tr.commit()                                 # bruno's new order is: the read is stale

