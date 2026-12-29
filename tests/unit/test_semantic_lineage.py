"""Lineage, identity across periods (decision D111, amends D108 and D109): ``supersede`` records that the successor
succeeds the atom (links in both cell records); a role declared ``binding="lineage"`` follows those links to the member
of the lineage whose period holds at the date read (the session's ``valid_at``, a query's, else now); a session opened
with ``valid_at`` also filters what navigation of a ``many`` end returns; ``session.lineage(handle)`` lists a lineage.

Catches: a supersede that leaves the two periods unrelated (nothing can follow the change); links written by another
operation, or lost by an update; a lineage binding accepted where nothing can succeed anything (a target without
identity or without a period, or a ``many`` end); a lineage role that stays at the cell it was given, or picks one of
several members silently, or answers a lapsed member; an identity role that starts following the lineage; navigation of
a ``many`` end that ignores the session's date; a query step through a lineage role that ignores the query's date or
the session's; links that do not survive a fresh session on disk; an unrelate that leaves a dangling link.
"""
from __future__ import annotations

import datetime

import pytest

from proto_db.agent import operations as agent
from proto_db.errors import ProtoValidationError
from proto_db.semantic import semantic
from proto_db.storage.file import FileStorage
from proto_db.storage.memory import MemoryStorage
from proto_db.transactions import ObjectSpace
from tests.unit.semantic_modules import MAPPING

pytestmark = [pytest.mark.timeout(120)]

PRICE, RATE, CUSTOMER, QUOTE = "acme.ln.Price", "acme.ln.Rate", "acme.ln.Customer", "acme.ln.Quote"
SUBSCRIPTION = "acme.ln.Subscription"
D = datetime.date
DT = datetime.datetime
PREDECESSORS, SUCCESSORS = "~predecessors", "~successors"


@pytest.fixture
def space():
    space = ObjectSpace(MemoryStorage(), modules_mapping=MAPPING)
    try:
        yield space
    finally:
        space.close()


@pytest.fixture
def db(space):
    database = space.new_database("ln")
    database.run(lambda tr: tr.install_module("acme_ln"))
    return database


def world(db) -> dict:
    def build(tr):
        s = semantic(tr)
        return {"list": s.create("acme.ln.PriceList", name="retail"),
                "other": s.create("acme.ln.PriceList", name="wholesale"),
                "bolt": s.create("acme.ln.Product", name="bolt"), "nut": s.create("acme.ln.Product", name="nut")}
    return db.run(build)


def price(db, w, value, valid_from, valid_to=None, product="bolt", pricelist="list"):
    fields = {"price": value, "valid_from": valid_from, **({} if valid_to is None else {"valid_to": valid_to})}
    return db.run(lambda tr: semantic(tr).relate(PRICE, pricelist=w[pricelist], product=w[product], **fields)).entity


def supersede(db, atom, at, **changes):
    return db.run(lambda tr: semantic(tr).supersede(atom, at, **changes)).entity


def customer(db, **roles):
    return db.run(lambda tr: semantic(tr).create(CUSTOMER, name="ann", **roles))


def quote(db, standing, quoted=None, quantity=1):
    """A quote of a new customer: ``standing`` bound by lineage, ``quoted`` (``standing`` when not given) by
    identity."""
    def build(tr):
        s = semantic(tr)
        return s.relate(QUOTE, customer=s.create(CUSTOMER, name="ann"), standing=standing,
                        quoted=standing if quoted is None else quoted, quantity=quantity).entity
    return db.run(build)


def current_ref(db):
    tr = db.new_transaction()
    try:
        return tr.snapshot_ref
    finally:
        tr.abort()


def read(db, ref=None, **kwargs):
    return semantic(db.snapshot_at(current_ref(db) if ref is None else ref), **kwargs)


def raw(db, handle):
    tr = db.new_transaction()
    try:
        return tr.get_mutable(handle.name)
    finally:
        tr.abort()


def links(db, handle) -> tuple:
    record = raw(db, handle)
    return tuple(record._state().get(PREDECESSORS, ())), tuple(record._state().get(SUCCESSORS, ()))


def history(db, w):
    """January 100, superseded in June by 90: ``(january, june)``."""
    january = price(db, w, 100, D(2026, 1, 1))
    june = supersede(db, january, D(2026, 6, 1), price=90)
    return january, june


# -- the links ------------------------------------------------------------------------------------------------------

def test_supersede_writes_the_links_in_both_cells(db):
    w = world(db)
    january, june = history(db, w)
    assert links(db, january) == ((), (june,))
    assert links(db, june) == ((january,), ())
    october = supersede(db, june, D(2026, 10, 1), price=80)
    assert links(db, june) == ((january,), (october,))
    assert links(db, october) == ((june,), ())
    assert links(db, january) == ((), (june,))


def test_links_are_written_only_by_supersede_and_kept_by_an_update(db):
    w = world(db)
    january = price(db, w, 100, D(2026, 1, 1))
    assert links(db, january) == ((), ())
    assert not {PREDECESSORS, SUCCESSORS} & set(raw(db, january)._state())       # nothing new is stored
    june = supersede(db, january, D(2026, 6, 1), price=90)
    db.run(lambda tr: semantic(tr).update(june, price=95))                          # a correction keeps the links
    db.run(lambda tr: semantic(tr).update(january, price=99))
    assert links(db, june) == ((january,), ()) and links(db, january) == ((), (june,))
    s = read(db)
    assert s.get(june).price == 95
    with pytest.raises(ProtoValidationError):
        db.run(lambda tr: semantic(tr).update(june, **{SUCCESSORS: (january,)}))
    assert "~successors" not in [a["name"] for a in s.describe(PRICE)["attributes"]]


def test_unrelate_takes_the_last_member_out_of_its_lineage(db):
    w = world(db)
    january, june = history(db, w)
    with pytest.raises(ProtoValidationError, match="successor") as refused:
        db.run(lambda tr: semantic(tr).unrelate(january))
    assert june.name in str(refused.value)
    db.run(lambda tr: semantic(tr).unrelate(june))                 # undoing the change in the world
    assert links(db, january) == ((), ())
    db.run(lambda tr: semantic(tr).update(january, valid_to=None))
    assert [m["entity"] for m in read(db).lineage(january)] == [january]


# -- the declaration ----------------------------------------------------------------------------------------------------

def module_items(target_entity: dict, role: dict | None = None) -> dict:
    """The Module items of a target ``x.T`` (entity-level fields ``target_entity``; a relationship when they say so)
    and of an entity ``x.Holder`` with the end ``t`` to it, bound by lineage (``role`` overrides its fields)."""
    period = [{"name": "valid_from", "kind": "field", "value_type": "date", "required": True},
              {"name": "valid_to", "kind": "field", "value_type": "date"}]
    owner = {"module": "m", "extends": "x.A", "elements": [{"name": "n", "kind": "field", "value_type": "str"}]}
    if target_entity.get("kind") == "relationship":
        elements = [{"name": "a", "target": "x.A", "inverse": "ts", "cardinality": "one", "inverse_cardinality": "many",
                     "participant": True},
                    {"name": "b", "target": "x.A", "cardinality": "one", "participant": True}]
    else:
        elements = []
    if target_entity.get("validity"):
        elements += period
    target = {"module": "m", "extends": "x.T", "entity": target_entity, "elements": elements}
    end = {"name": "t", "target": "x.T", "cardinality": "0..1", "binding": "lineage", **(role or {})}
    holder = {"module": "m", "extends": "x.Holder", "elements": [end]}
    return {"m": {"name": "m", "version": "1", "extensions": [owner, target, holder]}}


PERIOD = {"start": "valid_from", "end": "valid_to", "kind": "date"}


def test_a_lineage_binding_needs_a_target_with_identity_and_a_period():
    from proto_db.semantic.compose import compose_modules
    composed = compose_modules(module_items({"kind": "relationship", "identified": True, "validity": PERIOD}))
    assert composed["entities"]["x.Holder"]["attributes"][0]["binding"] == "lineage"
    compose_modules(module_items({"validity": PERIOD}))                                 # an entity with a period
    with pytest.raises(ProtoValidationError, match="identified") as refused:
        compose_modules(module_items({"kind": "relationship"}))
    assert "'x.T'" in str(refused.value) and "binding" in str(refused.value)
    with pytest.raises(ProtoValidationError, match="no period") as refused:
        compose_modules(module_items({"kind": "relationship", "identified": True}))
    assert "Validity" in str(refused.value)
    with pytest.raises(ProtoValidationError, match="no period"):
        compose_modules(module_items({}))
    with pytest.raises(ProtoValidationError, match="one end"):
        compose_modules(module_items({"validity": PERIOD}, {"cardinality": "many"}))


def test_the_descriptors_take_the_lineage_binding():
    from proto_db.semantic import Relation, Role
    assert Role("acme.ln.Price", binding="lineage").binding == "lineage"
    assert Relation("acme.ln.Price", cardinality="0..1", binding="lineage")._fields()["binding"] == "lineage"
    with pytest.raises(ProtoValidationError, match="lineage"):
        Role("acme.ln.Price", binding="successor")


def test_describe_states_the_binding(db):
    described = {r["name"]: r for r in read(db).describe(QUOTE)["roles"]}
    assert described["standing"]["binding"] == "lineage"
    assert described["quoted"].get("binding", "identity") == "identity"
    assert {r["name"]: r for r in agent.describe(db, QUOTE)["roles"]}["standing"]["binding"] == "lineage"


# -- resolution -----------------------------------------------------------------------------------------------------

def test_a_lineage_role_follows_the_member_that_holds_at_the_session_date(db):
    w = world(db)
    january, june = history(db, w)
    forward = quote(db, standing=january)
    backward = quote(db, standing=june)
    for day, expected in ((D(2026, 3, 15), january), (D(2026, 7, 1), june), (D(2026, 6, 1), june),
                          (D(2026, 5, 31), january)):
        s = read(db, valid_at=day)
        assert s.valid_at == day
        assert s.get(forward).standing.entity == expected
        assert s.get(backward).standing.entity == expected
        assert s.navigate(forward, "standing").entity == expected
        assert s.get(forward).quoted.entity == january and s.get(backward).quoted.entity == june    # identity
    assert read(db, valid_at=D(2026, 7, 1)).get(forward).standing.price == 90
    assert read(db, valid_at=D(2025, 12, 31)).get(forward).standing is None           # before the lineage starts


def test_without_a_date_a_lineage_role_reads_now(db):
    w = world(db)
    past = price(db, w, 10, D(2000, 1, 1))
    past_successor = supersede(db, past, D(2001, 1, 1), price=11)                       # in force today
    future = price(db, w, 20, D(2000, 1, 1), product="nut")
    supersede(db, future, D(2999, 1, 1), price=21)                                      # not in force before 2999
    lapsed = price(db, w, 30, D(2000, 1, 1), D(2001, 1, 1), pricelist="other")
    handles = [quote(db, past), quote(db, future), quote(db, lapsed)]
    s = read(db)
    assert s.valid_at is None
    assert s.get(handles[0]).standing.entity == past_successor
    assert s.get(handles[1]).standing.entity == future
    assert s.get(handles[2]).standing is None                                          # lapsed: a fact no longer true
    assert read(db, valid_at=D(2000, 6, 1)).get(handles[2]).standing.entity == lapsed


def test_an_entity_with_a_period_is_its_own_lineage(db):
    contract = db.run(lambda tr: semantic(tr).create("acme.ln.Contract", number=1, valid_from=D(2026, 1, 1),
                                                      valid_to=D(2026, 12, 31)))
    holder = customer(db, contract=contract)
    assert read(db, valid_at=D(2026, 6, 1)).get(holder).contract.entity == contract
    assert read(db, valid_at=D(2027, 1, 1)).get(holder).contract is None
    assert [m["entity"] for m in read(db).lineage(contract)] == [contract]


def test_a_lineage_with_two_members_at_the_date_is_refused_naming_them(db):
    w = world(db)
    first = price(db, w, 100, D(2026, 1, 1), D(2026, 6, 1))
    left = price(db, w, 60, D(2026, 6, 1))
    right = price(db, w, 40, D(2026, 6, 1), product="nut")

    def split(tr):          # what a split will write; no operation of this revision does
        operations = semantic(tr)._operations()
        operations.link_lineage(first, left)
        operations.link_lineage(first, right)
    db.run(split)
    holder = quote(db, first)
    assert read(db, valid_at=D(2026, 3, 1)).get(holder).standing.entity == first
    with pytest.raises(ProtoValidationError, match="lineage") as refused:
        read(db, valid_at=D(2026, 7, 1)).get(holder).standing
    assert left.name in str(refused.value) and right.name in str(refused.value)
    assert "2026-07-01" in str(refused.value)
    with pytest.raises(ProtoValidationError, match="lineage"):
        read(db).query({"from": ["extent", QUOTE], "select": ["standing.price"], "valid_at": D(2026, 7, 1)})
    assert [m["entity"] for m in read(db).lineage(first)][0] == first
    assert read(db).lineage(first)[0]["successors"] == (left, right)


def test_a_relationship_role_bound_by_lineage_and_one_bound_by_identity(db):
    w = world(db)
    january, june = history(db, w)
    holder = customer(db)
    db.run(lambda tr: semantic(tr).relate(QUOTE, customer=holder, quoted=january, standing=january, quantity=3))
    [found] = read(db, valid_at=D(2026, 7, 1)).get(holder).quotes
    assert found.quoted.entity == january and found.quoted.price == 100     # the price it was quoted at
    assert found.standing.entity == june and found.standing.price == 90     # the price in force at the date


def test_a_period_of_datetimes_and_a_session_date_of_another_kind(db):
    w = world(db)
    rate = db.run(lambda tr: semantic(tr).relate(RATE, product=w["bolt"], pricelist=w["list"], amount=5,
                                                 opens=DT(2000, 1, 1, 8))).entity
    later = supersede(db, rate, DT(2001, 1, 1, 8), amount=6)
    holder = db.run(lambda tr: semantic(tr).relate(SUBSCRIPTION, customer=semantic(tr).create(CUSTOMER, name="ann"),
                                                   rate=rate).entity)
    assert read(db).get(holder).rate.entity == later                                    # now, as a datetime
    assert read(db, valid_at=DT(2000, 6, 1)).get(holder).rate.entity == rate
    with pytest.raises(ProtoValidationError, match="datetime"):
        read(db, valid_at=D(2000, 6, 1)).get(holder).rate


def test_a_session_date_is_a_date_or_a_datetime(db):
    tr = db.new_transaction()
    try:
        with pytest.raises(ProtoValidationError, match="valid_at"):
            semantic(tr, valid_at="2026-07-01")
        assert semantic(tr, valid_at=D(2026, 7, 1)).valid_at == D(2026, 7, 1)
    finally:
        tr.abort()


# -- navigation of many ends --------------------------------------------------------------------------------------------

def test_the_session_date_filters_navigation_of_a_many_end(db):
    w = world(db)
    january, june = history(db, w)
    price(db, w, 7, D(2026, 3, 1), D(2026, 4, 1), product="nut")
    everything = read(db).get(w["list"]).prices
    assert len(everything) == 3 and sorted(m.price for m in everything) == [7, 90, 100]
    july = read(db, valid_at=D(2026, 7, 1))
    members = july.get(w["list"]).prices
    assert len(members) == 1 and [m.entity for m in members] == [june]
    assert july.get(june) in members and july.get(january) not in members
    assert sorted(m.price for m in read(db, valid_at=D(2026, 3, 15)).get(w["list"]).prices) == [7, 100]
    assert july.get(january).price == 100                       # a cell is read as stored
    assert members.collection.count == 3                        # the stored collection is the stored one


def test_navigation_of_ends_without_a_period_is_not_filtered(db):
    w = world(db)
    holder = customer(db)
    quoted, standing = price(db, w, 1, D(2026, 1, 1)), price(db, w, 2, D(2026, 1, 1), product="nut")
    db.run(lambda tr: semantic(tr).relate(QUOTE, customer=holder, quoted=quoted, standing=standing, quantity=1))
    [found] = read(db, valid_at=D(1990, 1, 1)).get(holder).quotes
    assert found.quoted.entity == quoted and found.standing is None        # the quote is read, its prices at 1990


# -- queries -----------------------------------------------------------------------------------------------------------

def test_a_query_step_through_a_lineage_role_resolves_at_the_query_date(db):
    w = world(db)
    january, june = history(db, w)
    holder = quote(db, january)
    s = read(db)
    at = lambda day, path="standing.price": [r.get(path) for r in s.query(
        {"from": ["extent", QUOTE], "select": [path], "valid_at": day})["rows"]]
    assert at(D(2026, 3, 1)) == [100] and at(D(2026, 7, 1)) == [90]
    assert at(D(2026, 7, 1), "quoted.price") == [None]          # identity: January does not hold in July (D109)
    via = s.query({"from": ["via", ["cell", holder.name], "standing"], "select": ["price"], "valid_at": D(2026, 7, 1)})
    assert [r["price"] for r in via["rows"]] == [90] and "caveats" not in via
    total = s.query({"from": ["extent", QUOTE], "aggregate": ["sum", ["attr", "standing", "price"]],
                     "valid_at": D(2026, 7, 1)})
    assert total["rows"] == [{"sum": 90}]
    nested = s.query({"from": ["extent", "acme.ln.PriceList"], "select": ["name"], "valid_at": D(2026, 7, 1),
                      "where": ["==", ["sum", ["via", ["self"], "prices"], ["attr", "price"]], ["const", 90]]})
    assert [r["name"] for r in nested["rows"]] == ["retail"]


def test_a_query_without_a_date_takes_the_session_date_or_now(db):
    w = world(db)
    january, june = history(db, w)
    quote(db, january)
    tree = {"from": ["extent", QUOTE], "select": ["standing.price"]}
    march = read(db, valid_at=D(2026, 3, 1))
    answer = march.query(tree)
    assert [r["standing.price"] for r in answer["rows"]] == [100] and "caveats" not in answer
    assert answer["query"]["valid_at"] == D(2026, 3, 1)
    assert [r["standing.price"] for r in march.query({**tree, "valid_at": D(2026, 7, 1)})["rows"]] == [90]
    prices = march.query({"from": ["extent", PRICE], "select": ["price"]})["rows"]
    assert [r["price"] for r in prices] == [100]                # the session's date filters the extent as well
    now = read(db).query(tree)
    assert [r["standing.price"] for r in now["rows"]] == [90]   # today: June's successor is open
    # The lineage step was read at the current date, not over every period (D155).
    assert now["caveats"] == [{"kind": "valid_time_now", "type_name": PRICE}]


def test_the_caveat_of_a_query_without_a_date_says_how_each_type_was_read(db):
    """D155: a type read through a lineage role at no date was read at the current date (``valid_time_now``); a type
    read any other way at no date was read over every period (``valid_time_unrestricted``); both when both."""
    w = world(db)
    january, june = history(db, w)
    quote(db, january)
    s = read(db)
    caveats = lambda *select: s.query({"from": ["extent", QUOTE], "select": list(select)}).get("caveats")
    assert caveats("standing.price") == [{"kind": "valid_time_now", "type_name": PRICE}]
    assert caveats("quoted.price") == [{"kind": "valid_time_unrestricted", "type_name": PRICE}]
    assert caveats("standing.price", "quoted.price") == [{"kind": "valid_time_unrestricted", "type_name": PRICE},
                                                          {"kind": "valid_time_now", "type_name": PRICE}]
    assert caveats("quantity") is None
    extent = s.query({"from": ["extent", PRICE], "select": ["price"]})
    assert extent["caveats"] == [{"kind": "valid_time_unrestricted", "type_name": PRICE}]
    dated = s.query({"from": ["extent", QUOTE], "select": ["standing.price"], "valid_at": D(2026, 7, 1)})
    assert "caveats" not in dated


def test_the_mcp_query_description_names_the_lineage_binding():
    from proto_db.agent import mcp_server
    assert "lineage" in mcp_server._QUERY_HELP and "lineage" not in mcp_server._BASELINE_QUERY_HELP


# -- lineage() -------------------------------------------------------------------------------------------------------

def test_lineage_lists_the_members_in_order_of_their_periods(db):
    w = world(db)
    january, june = history(db, w)
    october = supersede(db, june, D(2026, 10, 1), price=80)
    for handle in (january, june, october):
        found = read(db).lineage(handle)
        assert found == [
            {"entity": january, "start": D(2026, 1, 1), "end": D(2026, 6, 1), "predecessors": (),
             "successors": (june,)},
            {"entity": june, "start": D(2026, 6, 1), "end": D(2026, 10, 1), "predecessors": (january,),
             "successors": (october,)},
            {"entity": october, "start": D(2026, 10, 1), "end": None, "predecessors": (june,), "successors": ()}]
    assert read(db).lineage(read(db).get(june))[1]["entity"] == june          # a version is taken too
    with pytest.raises(ProtoValidationError, match="period"):
        read(db).lineage(w["bolt"])


def test_lineage_through_a_snapshot_reads_the_version(db):
    w = world(db)
    january = price(db, w, 100, D(2026, 1, 1))
    holder = quote(db, january)
    before = current_ref(db)
    june = supersede(db, january, D(2026, 6, 1), price=90)
    assert [m["entity"] for m in read(db, before).lineage(january)] == [january]
    assert read(db, before, valid_at=D(2026, 7, 1)).get(holder).standing.entity == january  # known then
    assert read(db, valid_at=D(2026, 7, 1)).get(holder).standing.entity == june            # known now


def test_a_fresh_session_on_disk_reads_the_links_back(tmp_path):
    path = str(tmp_path / "space")
    space = ObjectSpace(FileStorage(path, create=True), modules_mapping=MAPPING)
    try:
        database = space.new_database("ln")
        database.run(lambda tr: tr.install_module("acme_ln"))
        w = world(database)
        january, june = history(database, w)
        holder = quote(database, january)
    finally:
        space.close()
    space = ObjectSpace(FileStorage(path, create=True), modules_mapping=MAPPING)
    try:
        database = space.open_database("ln")
        assert [m["entity"] for m in read(database).lineage(june)] == [january, june]
        assert read(database, valid_at=D(2026, 7, 1)).get(holder).standing.price == 90
        assert links(database, january) == ((), (june,))
    finally:
        space.close()


# -- the format ------------------------------------------------------------------------------------------------------

def test_a_role_bound_by_lineage_uses_semantic_evolution():
    from proto_db.catalog.atoms import Role, _evolved
    from proto_db.core import codec
    from proto_db.storage import format as fmt
    assert _evolved("proto_db.catalog.Role", {"binding": "lineage"})
    assert not _evolved("proto_db.catalog.Role", {"binding": "version"})
    role = Role(name="standing", target="acme.ln.Price", cardinality="one", binding="lineage")
    payload = {"t": 30, "oid": b"\x00" * 16, "s": codec.encode_state(role._state(), None)}
    assert fmt.payload_features(payload) == {"catalog", "semantic_evolution"}
    plain = Role(name="quoted", target="acme.ln.Price", cardinality="one")
    assert fmt.payload_features({"t": 30, "oid": b"\x00" * 16,
                                 "s": codec.encode_state(plain._state(), None)}) == {"catalog"}
