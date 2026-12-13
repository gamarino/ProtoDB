"""Valid time (decision D109, amends D72): an entity type or an identified relationship declares a record period with
``__validity__ = Validity(...)``; a query reads the world at a date (``valid_at``), a change in the world is a new
record whose period starts where the old one's ends (``supersede``), and a correction stays an ``update``.

Catches: a period declared where it can never end (a relationship without identity) or on fields of another kind; a
write whose period ends before it starts, or with no start; two prices of one product in one list valid at once; a
supersede that loses the earlier period, changes the roles, or runs on an entity; a query at a date that still counts
a record outside its period (in the extent, through an end, in an aggregate, in a nested aggregate, in a maintained
aggregate); a query without a date that sums every period silently (no caveat); ``valid_at`` that ignores ``as_of``;
the operator ``valid_at`` accepted on a type without a period; ``describe`` silent about the period; an agent that
cannot give the date as ISO text.
"""
from __future__ import annotations

import datetime
import sys
import types

import pytest

from proto_db.agent import operations as agent
from proto_db.errors import ProtoConstraintError, ProtoValidationError
from proto_db.semantic import Validity, semantic
from proto_db.storage.memory import MemoryStorage
from proto_db.transactions import ObjectSpace
from tests.support.semantic_statements import accepted, ann
from tests.unit.semantic_modules import MAPPING

pytestmark = [pytest.mark.timeout(120)]

PRICE = "acme.vt.Price"
CONTRACT = "acme.vt.Contract"
D = datetime.date


@pytest.fixture
def space():
    space = ObjectSpace(MemoryStorage(), modules_mapping=MAPPING)
    try:
        yield space
    finally:
        space.close()


@pytest.fixture
def db(space):
    database = space.new_database("vt")
    database.run(lambda tr: tr.install_module("acme_vt"))
    return database


def world(db) -> dict:
    def build(tr):
        s = semantic(tr)
        return {"list": s.create("acme.vt.PriceList", name="retail"), "bolt": s.create("acme.vt.Product", name="bolt"),
                "nut": s.create("acme.vt.Product", name="nut"), "ann": s.create("acme.vt.Customer", name="ann")}
    return db.run(build)


def price(db, w, value, starts, ends=None, product="bolt"):
    fields = {"price": value, "starts": starts, **({} if ends is None else {"ends": ends})}
    return db.run(lambda tr: semantic(tr).relate(PRICE, pricelist=w["list"], product=w[product], **fields))


def contract(db, w, number, valid_from, valid_to=None, fee=10):
    fields = {"number": number, "fee": fee, "valid_from": valid_from,
              **({} if valid_to is None else {"valid_to": valid_to})}
    return db.run(lambda tr: semantic(tr).create(CONTRACT, customer=w["ann"], **fields))


def current_ref(db):
    tr = db.new_transaction()
    try:
        return tr.snapshot_ref
    finally:
        tr.abort()


def read(db, ref=None):
    return semantic(db.snapshot_at(current_ref(db) if ref is None else ref))


def _declare(name: str, source: str):
    found = types.ModuleType(name)
    sys.modules[name] = found
    try:
        exec(compile(source, f"<{name}>", "exec"), found.__dict__)
    finally:
        del sys.modules[name]
    return found


_HEADER = ("import datetime\nfrom proto_db import DBObject\nfrom proto_db.registry import module\n"
           "from proto_db.semantic import Field, Role, Relationship, Validity\n")


# -- declaration ---------------------------------------------------------------------------------------------------

def test_validity_declares_a_period_and_its_fields(db):
    s = read(db)
    described = s.describe(CONTRACT)
    assert described["validity"] == {"start": "valid_from", "end": "valid_to", "kind": "date"}
    fields = {a["name"]: a for a in described["attributes"]}
    assert fields["valid_from"]["value_type"] == "date" and fields["valid_from"].get("required") is True
    assert fields["valid_to"]["value_type"] == "date" and not fields["valid_to"].get("required")
    assert s.describe(PRICE)["validity"] == {"start": "starts", "end": "ends", "kind": "date"}
    assert s.describe("acme.vt.Shift")["validity"]["kind"] == "datetime"
    assert "validity" not in s.describe("acme.vt.Product")
    assert agent.describe(db, CONTRACT)["validity"] == {"start": "valid_from", "end": "valid_to", "kind": "date"}
    assert "validity" not in agent.describe(db, CONTRACT, baseline=True)


def test_the_validity_descriptor_checks_its_arguments():
    assert Validity().kind == "date" and (Validity().start, Validity().end) == ("valid_from", "valid_to")
    with pytest.raises(ProtoValidationError, match="'date' or 'datetime'"):
        Validity(kind="time")
    with pytest.raises(ProtoValidationError, match="two different fields"):
        Validity(start="at", end="at")
    with pytest.raises(ProtoValidationError, match="name"):
        Validity(start="")


def test_validity_on_a_relationship_without_identity_is_refused():
    source = _HEADER + ("m = module('sem_vt_plain')\nclass Pairing(Relationship):\n"
                        "    __type_name__ = 'acme.vtp.Pairing'\n    __validity__ = Validity()\n"
                        "    a = Role('acme.vtp.A', inverse='pairings')\n    b = Role('acme.vtp.B')\n")
    with pytest.raises(ProtoValidationError, match="__identified__ = True"):
        _declare("tests_semantic_vt_plain", source)


def test_validity_that_is_not_a_validity_or_on_fields_of_another_kind_is_refused():
    with pytest.raises(ProtoValidationError, match="Validity"):
        _declare("tests_semantic_vt_bad", _HEADER + "m = module('sem_vt_bad')\nclass T(DBObject):\n"
                 "    __type_name__ = 'acme.vtb.T'\n    __validity__ = 'x'\n")
    with pytest.raises(ProtoValidationError, match="'valid_from'.*date"):
        _declare("tests_semantic_vt_kind", _HEADER + "m = module('sem_vt_kind')\nclass T(DBObject):\n"
                 "    __type_name__ = 'acme.vtk.T'\n    __validity__ = Validity()\n    valid_from = Field(str)\n")


def test_a_period_is_inherited_and_never_redefined():
    from proto_db.semantic.compose import compose_modules
    period = {"start": "valid_from", "end": "valid_to", "kind": "date"}
    fields = [{"name": "valid_from", "kind": "field", "value_type": "date", "required": True},
              {"name": "valid_to", "kind": "field", "value_type": "date"}]

    def items(sub: dict) -> dict:
        base = {"module": "m", "extends": "x.Base", "entity": {"validity": period}, "elements": fields}
        child = {"module": "m", "extends": "x.Sub", "entity": {"supertypes": ["x.Base"], **sub}}
        return {"m": {"name": "m", "version": "1", "extensions": [base, child]}}
    composed = compose_modules(items({}))["entities"]
    assert composed["x.Sub"]["validity"] == period
    with pytest.raises(ProtoValidationError, match="validity"):
        compose_modules(items({"validity": {**period, "kind": "datetime"}}))


def test_an_install_that_gives_a_stored_type_a_period_is_refused_while_it_has_records(space):
    database = space.new_database("late")
    database.run(lambda tr: tr.install_module("acme_vt"))
    product = database.run(lambda tr: semantic(tr).create("acme.vt.Product", name="bolt"))
    with pytest.raises(ProtoValidationError, match="acme.vt.Product") as refused:
        database.run(lambda tr: tr.install_module("acme_vt_late"))
    assert "stored" in str(refused.value)
    fresh = space.new_database("late_fresh")
    fresh.run(lambda tr: tr.install_module("acme_vt"))
    fresh.run(lambda tr: tr.install_module("acme_vt_late"))
    assert read(fresh).describe("acme.vt.Product")["validity"]["start"] == "valid_from"
    assert product is not None


# -- writes --------------------------------------------------------------------------------------------------------

def test_a_period_needs_its_start_and_ends_after_it(db):
    w = world(db)
    with pytest.raises(ProtoConstraintError) as refused:
        db.run(lambda tr: semantic(tr).create(CONTRACT, customer=w["ann"], number=1, fee=1))
    assert refused.value.constraint == f"{CONTRACT}.valid_from.required"
    with pytest.raises(ProtoConstraintError, match="is not later than its valid_from") as refused:
        contract(db, w, 1, D(2026, 3, 1), D(2026, 3, 1))
    assert refused.value.constraint == f"{CONTRACT}.validity"
    with pytest.raises(ProtoConstraintError) as refused:
        price(db, w, 10, D(2026, 3, 1), D(2026, 2, 1))
    assert refused.value.constraint == f"{PRICE}.validity"
    version = contract(db, w, 1, D(2026, 3, 1))
    with pytest.raises(ProtoConstraintError) as refused:
        db.run(lambda tr: semantic(tr).update(version, valid_to=D(2026, 1, 1)))
    assert refused.value.constraint == f"{CONTRACT}.validity"
    db.run(lambda tr: semantic(tr).update(version, valid_to=D(2026, 12, 31)))   # ending an entity's period


def test_two_atoms_of_one_key_value_may_not_have_overlapping_periods(db):
    w = world(db)
    price(db, w, 100, D(2026, 1, 1), D(2026, 6, 1))
    with pytest.raises(ProtoConstraintError) as refused:
        price(db, w, 90, D(2026, 5, 1))
    assert refused.value.constraint == f"{PRICE}.key"
    with pytest.raises(ProtoConstraintError):
        price(db, w, 90, D(2025, 1, 1))                      # open end: overlaps everything after 2025
    price(db, w, 90, D(2026, 6, 1))                          # adjacent: [jan, jun) and [jun, ...)
    price(db, w, 80, D(2025, 1, 1), D(2026, 1, 1))           # adjacent before
    price(db, w, 7, D(2026, 1, 1), product="nut")            # another key value
    with pytest.raises(ProtoConstraintError):
        price(db, w, 70, D(2027, 1, 1))                      # inside the open period from june


# -- correction and change in the world ------------------------------------------------------------------------------

def test_a_correction_is_an_update_and_a_change_in_the_world_is_a_supersede(db):
    w = world(db)
    first = price(db, w, 2647, D(2026, 1, 1))
    typed = current_ref(db)
    db.run(lambda tr: semantic(tr).update(first, price=2467))            # it was always 24.67: a correction
    corrected = current_ref(db)
    assert read(db, typed).get(first.entity).price == 2647               # as the database stood before
    assert read(db).get(first.entity).price == 2467
    successor = db.run(lambda tr: semantic(tr).supersede(first, D(2026, 6, 1), price=2300))   # from june: a change
    s = read(db)
    old, new = s.get(first.entity), s.get(successor.entity)
    assert (old.starts, old.ends, old.price) == (D(2026, 1, 1), D(2026, 6, 1), 2467)
    assert (new.starts, new.ends, new.price) == (D(2026, 6, 1), None, 2300)
    assert new.pricelist.entity == w["list"] and new.product.entity == w["bolt"]
    assert sorted(m.price for m in s.get(w["list"]).prices) == [2300, 2467]     # both periods are kept
    assert read(db, corrected).get(first.entity).ends is None


def test_supersede_keeps_a_closed_end_and_checks_the_instant(db):
    w = world(db)
    first = price(db, w, 100, D(2026, 1, 1), D(2026, 12, 1))
    for at in (D(2026, 1, 1), D(2025, 6, 1), D(2026, 12, 1), D(2027, 1, 1)):
        with pytest.raises(ProtoValidationError, match="inside the period"):
            db.run(lambda tr: semantic(tr).supersede(first, at, price=90))
    successor = db.run(lambda tr: semantic(tr).supersede(first, D(2026, 6, 1)))
    assert read(db).get(successor.entity).ends == D(2026, 12, 1) and read(db).get(successor.entity).price == 100
    with pytest.raises(ProtoValidationError, match="period"):
        db.run(lambda tr: semantic(tr).supersede(successor, D(2026, 8, 1), starts=D(2026, 7, 1)))
    with pytest.raises(ProtoValidationError, match="roles"):
        db.run(lambda tr: semantic(tr).supersede(successor, D(2026, 8, 1), product=w["nut"]))


def test_supersede_refuses_an_entity_and_a_type_without_a_period(db):
    w = world(db)
    version = contract(db, w, 1, D(2026, 1, 1))
    with pytest.raises(ProtoValidationError, match="existence") as refused:
        db.run(lambda tr: semantic(tr).supersede(version, D(2026, 6, 1)))
    assert "valid_to" in str(refused.value)
    with pytest.raises(ProtoValidationError, match="no period"):
        db.run(lambda tr: semantic(tr).supersede(w["bolt"], D(2026, 6, 1)))


# -- queries at a date -------------------------------------------------------------------------------------------------

def history_of_prices(db, w):
    first = price(db, w, 100, D(2026, 1, 1))
    before = current_ref(db)
    db.run(lambda tr: semantic(tr).supersede(first, D(2026, 6, 1), price=90))
    price(db, w, 7, D(2026, 3, 1), product="nut")
    return before


def test_valid_at_keeps_the_records_whose_period_holds_the_date(db):
    w = world(db)
    history_of_prices(db, w)
    s = read(db)
    via = ["via", ["cell", w["list"].name], "prices"]
    assert sorted(r["price"] for r in s.query({"from": ["extent", PRICE], "select": ["price"]})["rows"]) == [7, 90, 100]
    at = lambda day: sorted(r["price"] for r in s.query(
        {"from": ["extent", PRICE], "select": ["price"], "valid_at": day})["rows"])
    assert at(D(2025, 12, 31)) == [] and at(D(2026, 1, 1)) == [100] and at(D(2026, 5, 31)) == [7, 100]
    assert at(D(2026, 6, 1)) == [7, 90] and at(D(2030, 1, 1)) == [7, 90]
    rows = s.query({"from": via, "select": ["price"], "valid_at": D(2026, 4, 1)})["rows"]
    assert sorted(r["price"] for r in rows) == [7, 100]
    total = s.query({"from": via, "aggregate": ["sum", ["attr", "price"]], "valid_at": D(2026, 7, 1)})["rows"]
    assert total == [{"sum": 97}]
    nested = s.query({"from": ["extent", "acme.vt.PriceList"], "valid_at": D(2026, 7, 1),
                      "aggregate": ["sum", ["sum", "prices", ["attr", "price"]]]})["rows"]
    assert nested == [{"sum": 97}]
    maintained = s.query({"from": ["extent", "acme.vt.PriceList"], "select": ["price_total"],
                          "valid_at": D(2026, 7, 1)})["rows"]
    assert maintained == [{"price_total": 97}]                  # computed at the date, never the sum of every period
    assert s.query({"from": ["extent", "acme.vt.PriceList"], "select": ["price_total"]})["rows"] == \
        [{"price_total": 197}]
    count = s.query({"from": ["via", ["cell", w["bolt"].name], "prices"], "aggregate": ["count"],
                     "valid_at": D(2026, 7, 1)})["rows"]
    assert count == [{"count": 1}]


def test_valid_at_leaves_types_without_a_period_alone(db):
    w = world(db)
    history_of_prices(db, w)
    rows = read(db).query({"from": ["extent", "acme.vt.Product"], "select": ["name"], "valid_at": D(1990, 1, 1)})
    assert sorted(r["name"] for r in rows["rows"]) == ["bolt", "nut"] and "caveats" not in rows


def test_valid_at_composes_with_as_of(db):
    """Bitemporal: the database as it stood at a version, about the world at a date."""
    w = world(db)
    before = history_of_prices(db, w)
    tree = {"from": ["via", ["cell", w["bolt"].name], "prices"], "select": ["price"], "valid_at": D(2026, 7, 1)}
    assert [r["price"] for r in read(db, before).query(tree)["rows"]] == [100]      # then, it was still 100 in july
    assert [r["price"] for r in read(db).query(tree)["rows"]] == [90]               # now it knows of june's change
    assert [r["price"] for r in read(db).query({**tree, "valid_at": D(2026, 3, 1)})["rows"]] == [100]


def test_a_query_over_a_type_with_a_period_and_no_date_carries_a_caveat(db):
    w = world(db)
    history_of_prices(db, w)
    contract(db, w, 1, D(2026, 1, 1))
    s = read(db)
    answer = s.query({"from": ["extent", PRICE], "aggregate": ["sum", ["attr", "price"]]})
    assert answer["rows"] == [{"sum": 197}]
    assert answer["caveats"] == [{"kind": "valid_time_unrestricted", "type_name": PRICE}]
    answer = s.query({"from": ["via", ["cell", w["ann"].name], "contracts"], "select": ["fee"]})
    assert answer["caveats"] == [{"kind": "valid_time_unrestricted", "type_name": CONTRACT}]
    answer = s.query({"from": ["extent", "acme.vt.PriceList"], "aggregate": ["sum", ["sum", "prices", ["attr", "price"]]]})
    assert {"kind": "valid_time_unrestricted", "type_name": PRICE} in answer["caveats"]
    dated = s.query({"from": ["extent", PRICE], "aggregate": ["sum", ["attr", "price"]], "valid_at": D(2026, 7, 1)})
    assert "caveats" not in dated
    assert "caveats" not in s.query({"from": ["extent", "acme.vt.Product"], "select": ["name"]})


def test_valid_at_of_the_wrong_kind_or_shape_is_refused(db):
    w = world(db)
    history_of_prices(db, w)
    s = read(db)
    with pytest.raises(ProtoValidationError, match="date"):
        s.query({"from": ["extent", PRICE], "valid_at": datetime.datetime(2026, 7, 1, 12)})
    with pytest.raises(ProtoValidationError, match="valid_at"):
        s.query({"from": ["extent", PRICE], "valid_at": "2026-07-01"})
    with pytest.raises(ProtoValidationError, match="datetime"):
        s.query({"from": ["extent", "acme.vt.Shift"], "valid_at": D(2026, 7, 1)})


def test_a_period_of_datetimes(db):
    shift = db.run(lambda tr: semantic(tr).create("acme.vt.Shift", crew="a", opens=datetime.datetime(2026, 7, 1, 8),
                                                   closes=datetime.datetime(2026, 7, 1, 16)))
    s = read(db)
    at = lambda moment: [r["crew"] for r in s.query({"from": ["extent", "acme.vt.Shift"], "select": ["crew"],
                                                      "valid_at": moment})["rows"]]
    assert at(datetime.datetime(2026, 7, 1, 8)) == ["a"] and at(datetime.datetime(2026, 7, 1, 16)) == []
    assert shift is not None


# -- the operator ---------------------------------------------------------------------------------------------------

def test_the_valid_at_operator_in_a_where(db):
    w = world(db)
    contract(db, w, 1, D(2026, 1, 1), D(2026, 6, 1))
    contract(db, w, 2, D(2026, 5, 1))
    s = read(db)
    rows = s.query({"from": ["extent", CONTRACT], "select": ["number"],
                    "where": ["valid_at", ["const", D(2026, 5, 15)]]})["rows"]
    assert sorted(r["number"] for r in rows) == [1, 2]
    rows = s.query({"from": ["extent", CONTRACT], "select": ["number"],
                    "where": ["not", ["valid_at", ["const", D(2026, 7, 1)]]]})["rows"]
    assert [r["number"] for r in rows] == [1]
    count = s.query({"from": ["extent", "acme.vt.Customer"],
                     "aggregate": ["sum", ["count", "contracts", ["valid_at", ["const", D(2026, 7, 1)]]]]})["rows"]
    assert count == [{"sum": 1}]
    with pytest.raises(ProtoValidationError, match="no period"):
        s.query({"from": ["extent", "acme.vt.Product"], "where": ["valid_at", ["const", D(2026, 1, 1)]]})


def test_the_valid_at_operator_in_a_defined_concept(db):
    w = world(db)
    contract(db, w, 1, D(2026, 1, 1), D(2026, 6, 1))
    contract(db, w, 2, D(2026, 5, 1))
    accepted(db, "defined_concept", "acme.vt.Customer.open_in_july",
             ["count", "contracts", ["valid_at", ["const", D(2026, 7, 1)]]])
    rows = read(db).query({"from": ["extent", "acme.vt.Customer"], "select": ["open_in_july"]})["rows"]
    assert rows == [{"open_in_july": 1}]
    with pytest.raises(ProtoValidationError, match="period"):
        db.run(lambda tr: semantic(tr).propose("defined_concept", "acme.vt.Customer.timeless",
                                               ["valid_at", ["const", D(2026, 7, 1)]]), attribution=ann)


# -- the agent interface ----------------------------------------------------------------------------------------------

def test_an_agent_gives_valid_at_as_iso_text(db):
    w = world(db)
    history_of_prices(db, w)
    tree = {"from": ["via", ["cell", w["bolt"].name], "prices"], "select": ["price"]}
    answer = agent.query(db, {**tree, "valid_at": "2026-07-01"})
    assert [row["values"]["price"] for row in answer["rows"]] == [90] and "caveats" not in answer
    answer = agent.query(db, tree)
    assert {"kind": "valid_time_unrestricted", "type_name": PRICE} in answer["caveats"]
    assert agent.check_query(db, {**tree, "valid_at": "2026-07-01"})["ok"] is True
    with pytest.raises(ProtoValidationError, match="valid_at"):
        agent.query(db, {**tree, "valid_at": "July"})
    with pytest.raises(ProtoValidationError, match="valid_at"):
        agent.query(db, {**tree, "valid_at": "2026-07-01T10:00:00"})


def test_the_mcp_query_description_names_valid_at():
    from proto_db.agent import mcp_server
    assert "valid_at" in mcp_server._QUERY_HELP and "valid_at" not in mcp_server._BASELINE_QUERY_HELP


def test_the_valid_at_operator_in_a_rule_reads_the_record_own_period():
    """A rule may test the record's own period: it reads only its own fields, so it is enforceable, and a change of
    either bound re-checks it."""
    from proto_db.semantic.constraints import _operands, unenforced_reason
    entity = {"type_name": "x.Contract", "validity": {"start": "valid_from", "end": "valid_to", "kind": "date"},
              "attributes": [{"name": "valid_from", "kind": "field", "value_type": "date"},
                             {"name": "valid_to", "kind": "field", "value_type": "date"}]}
    rule = {"name": "started", "expression": {"ast": ["valid_at", ["const", D(2026, 1, 1)]]}}
    assert unenforced_reason(entity, rule) is None
    assert {"valid_from", "valid_to"} <= _operands(entity, rule["expression"]["ast"])
    from proto_db.semantic.kinds import check_expression
    with pytest.raises(ProtoValidationError, match="no period"):
        check_expression({"x.Plain": {"type_name": "x.Plain"}}, "x.Plain", "started", rule["expression"]["ast"],
                         rule=True)
