"""Relationship identity (decision D108): a relationship declared ``__identified__ = True`` keeps each atom in a cell of
its own, so the atom is updated in place, read as of any version, carries notes, takes part in another relationship
and is a row with an ``entity``.

Catches: an identified atom stored inside the ends (no cell, so no identity); an update that rewrites the ends or
leaves the owner's maintained aggregate behind; an update that moves a role, or that gives two atoms of one owner one
key value, or that breaks a structural invariant, accepted; notes refused on an identified atom; ``unrelate`` that
leaves the handle in an end or the cell in the store; an extent or a ``via`` row of an identified relationship without
its cell; an identified relationship refused as a role target; ``describe`` silent about identity; an install that
changes the identity of a relationship with stored atoms (their storage would change meaning); a non-identified
relationship that changes behaviour.
"""
from __future__ import annotations

import sys
import types

import pytest

from proto_db.agent import operations as agent
from proto_db.errors import ProtoConstraintError, ProtoValidationError
from proto_db.semantic import semantic
from proto_db.storage.memory import MemoryStorage
from proto_db.transactions import ObjectSpace
from proto_db.values import MutableObject
from tests.support.semantic_statements import ann
from tests.unit.semantic_modules import MAPPING

pytestmark = [pytest.mark.timeout(120)]

LINE = "acme.idn.Line"


@pytest.fixture
def space():
    space = ObjectSpace(MemoryStorage(), modules_mapping=MAPPING)
    try:
        yield space
    finally:
        space.close()


@pytest.fixture
def db(space):
    database = space.new_database("idn")
    database.run(lambda tr: tr.install_module("acme_idn"))
    return database


def world(db) -> dict:
    def build(tr):
        s = semantic(tr)
        return {"order": s.create("acme.idn.Order", number=7), "other": s.create("acme.idn.Order", number=8),
                "item": s.create("acme.idn.Item", name="bolt"), "depot": s.create("acme.idn.Depot", name="north")}
    return db.run(build)


def line(db, w, *, position=1, qty=2, price=5, order="order"):
    return db.run(lambda tr: semantic(tr).relate(LINE, order=w[order], item=w["item"], position=position, qty=qty,
                                                 price=price))


def current_ref(db):
    tr = db.new_transaction()
    try:
        return tr.snapshot_ref
    finally:
        tr.abort()


def read(db):
    return semantic(db.snapshot_at(current_ref(db)))


def test_relate_creates_a_cell_and_answers_a_version_with_its_entity(db):
    w = world(db)
    version = line(db, w)
    assert isinstance(version.entity, MutableObject)
    assert version.entity.name.startswith(LINE + "#")
    s = read(db)
    stored = s.get(version.entity)
    assert stored.qty == 2 and stored.amount == 10 and stored.entity == version.entity
    assert stored.order.entity == w["order"] and stored.item.entity == w["item"]
    assert [m.entity for m in s.get(w["order"]).lines] == [version.entity]
    assert [m.entity for m in s.get(w["item"]).lines] == [version.entity]
    assert s.get(w["order"]).total == 10
    # Each end holds the cell's handle, never the atom: the end of the item holds a keyed entry whose member is it.
    order_lines = db.snapshot_at(current_ref(db)).get_mutable(w["order"].name).lines
    assert list(order_lines.elements()) == [version.entity]
    [entry] = db.snapshot_at(current_ref(db)).get_mutable(w["item"].name).lines.elements()
    assert entry.member == version.entity and entry.key == 7


def test_an_update_rewrites_the_cell_in_place(db):
    w = world(db)
    version = line(db, w)
    before = current_ref(db)
    ends_before = db.snapshot_at(before).get_mutable(w["order"].name).lines
    db.run(lambda tr: semantic(tr).update(version.entity, qty=3))
    s = read(db)
    assert s.get(version.entity).qty == 3
    assert s.get(w["order"]).total == 15                       # the owner's aggregate moved by the change
    ends_after = db.snapshot_at(current_ref(db)).get_mutable(w["order"].name).lines
    assert list(ends_after.elements()) == list(ends_before.elements()) == [version.entity]
    assert semantic(db.snapshot_at(before)).get(version.entity).qty == 2     # the earlier version, as of
    rows = s.query({"from": ["via", ["cell", w["order"].name], "lines"], "select": ["qty"]})["rows"]
    assert rows == [{"qty": 3}]


def test_an_update_refuses_a_role(db):
    w = world(db)
    version = line(db, w)
    with pytest.raises(ProtoValidationError, match="unrelate it and relate"):
        db.run(lambda tr: semantic(tr).update(version.entity, order=w["other"]))


def test_an_update_that_repeats_a_key_value_of_another_atom_is_refused(db):
    w = world(db)
    line(db, w, position=1)
    second = line(db, w, position=2)
    line(db, w, position=1, order="other")                      # another owner: its key values are its own
    with pytest.raises(ProtoConstraintError) as refused:
        db.run(lambda tr: semantic(tr).update(second.entity, position=1))
    assert refused.value.constraint == f"{LINE}.key"
    db.run(lambda tr: semantic(tr).update(second.entity, position=3))
    assert read(db).get(second.entity).position == 3


def test_an_update_checks_the_structural_invariants(db):
    w = world(db)
    version = line(db, w)
    with pytest.raises(ProtoConstraintError, match="The quantity 0 is not positive") as refused:
        db.run(lambda tr: semantic(tr).update(version.entity, qty=0))
    assert refused.value.constraint == "positive_qty" and refused.value.entity == version.entity.name
    with pytest.raises(ProtoConstraintError, match="The quantity 0 is not positive"):
        line(db, w, position=4, qty=0)


def test_a_warned_rule_of_an_identified_relationship_is_checked_at_commit_and_audited(db):
    w = world(db)
    version = line(db, w, price=0)
    [report] = read(db).commit_report()
    assert report["rule"] == f"{LINE}.priced" and report["violators"] == [version.entity.name]
    line(db, w, position=2, price=3)
    report = db.run(lambda tr: semantic(tr).audit(f"{LINE}.priced"))
    assert (report["checked"], report["violators"]) == (2, [version.entity.name])
    db.run(lambda tr: semantic(tr).update(version.entity, price=4))
    assert read(db).commit_report() == []


def test_an_identified_atom_carries_notes(db):
    w = world(db)
    version = line(db, w)
    db.run(lambda tr: semantic(tr).note(version.entity, "packing", "fragile"))
    assert read(db).notes(version.entity) == {"packing": "fragile"}
    assert read(db).get(version.entity).notes() == {"packing": "fragile"}


def test_unrelate_removes_the_handle_from_every_end_and_the_cell(db):
    w = world(db)
    version = line(db, w)
    kept = line(db, w, position=2, qty=1)
    before = current_ref(db)
    db.run(lambda tr: semantic(tr).unrelate(version))
    s = read(db)
    assert [m.entity for m in s.get(w["order"]).lines] == [kept.entity]
    assert [m.entity for m in s.get(w["item"]).lines] == [kept.entity]
    assert s.get(w["order"]).total == 5
    assert version.entity.name not in db.snapshot_at(current_ref(db)).mutable_names
    assert semantic(db.snapshot_at(before)).get(version.entity).qty == 2     # earlier versions keep it
    db.run(lambda tr: semantic(tr).unrelate(LINE, order=w["order"], item=w["item"], position=2))
    assert list(read(db).get(w["order"]).lines) == []
    assert kept.entity.name not in db.snapshot_at(current_ref(db)).mutable_names


def test_unrelate_refuses_an_identified_atom_another_relationship_still_holds(db):
    w = world(db)
    version = line(db, w)
    db.run(lambda tr: semantic(tr).relate("acme.idn.Shipment", line=version, depot=w["depot"], qty=1))
    with pytest.raises(ProtoValidationError, match="shipments"):
        db.run(lambda tr: semantic(tr).unrelate(version))


def test_the_extent_of_an_identified_relationship_reads_its_cells(db):
    w = world(db)
    one, two = line(db, w, position=1), line(db, w, position=2, qty=4)
    answer = read(db).query({"from": ["extent", LINE], "select": ["qty"]}, members=True)
    assert sorted(row["qty"] for row in answer["rows"]) == [2, 4]
    assert {member.entity for member in answer["members"]} == {one.entity, two.entity}


def test_a_via_row_of_an_identified_atom_carries_its_entity(db):
    w = world(db)
    version = line(db, w)
    for origin in (["via", ["cell", w["order"].name], "lines"], ["via", ["cell", w["item"].name], "lines"]):
        answer = read(db).query({"from": origin, "select": ["qty"]}, members=True)
        assert [member.entity for member in answer["members"]] == [version.entity]
    answer = agent.query(db, {"from": ["via", ["cell", w["order"].name], "lines"], "select": ["qty"]})
    assert answer["rows"] == [{"entity": {"cell": version.entity.name}, "type_name": LINE, "values": {"qty": 2}}]


def test_an_identified_relationship_is_a_role_target(db):
    w = world(db)
    version = line(db, w)
    shipment = db.run(lambda tr: semantic(tr).relate("acme.idn.Shipment", line=version, depot=w["depot"], qty=1))
    assert shipment.entity is None                             # Shipment is not identified
    s = read(db)
    [held] = list(s.get(version.entity).shipments)
    assert held.qty == 1 and held.line.entity == version.entity
    count = s.query({"from": ["via", ["cell", w["order"].name], "lines", "shipments"], "aggregate": ["count"]})
    assert count["rows"] == [{"count": 1}]


def test_a_relationship_that_is_not_identified_is_unchanged(db):
    w = world(db)
    version = line(db, w)
    shipment = db.run(lambda tr: semantic(tr).relate("acme.idn.Shipment", line=version, depot=w["depot"], qty=1))
    with pytest.raises(ProtoValidationError, match="__identified__"):
        db.run(lambda tr: semantic(tr).update(shipment, qty=2))
    with pytest.raises(ProtoValidationError, match="no identity"):
        db.run(lambda tr: semantic(tr).note(shipment, "packing", "fragile"))
    assert not any(name.startswith("acme.idn.Shipment#") for name in db.snapshot_at(current_ref(db)).mutable_names)


def test_describe_states_identity(db):
    s = read(db)
    assert s.describe(LINE)["identified"] is True
    assert "identified" not in s.describe("acme.idn.Shipment")
    assert agent.describe(db, LINE)["identified"] is True
    assert "identified" not in agent.describe(db, LINE, baseline=True)


def test_a_subtype_inherits_identity(space):
    database = space.new_database("sub")
    database.run(lambda tr: tr.install_module("acme_idn_sub"))
    w = world(database)
    version = database.run(lambda tr: semantic(tr).relate("acme.idn.SubLine", order=w["order"], item=w["item"],
                                                          position=1, qty=1, price=1, note="n"))
    assert version.entity.name.startswith("acme.idn.SubLine#")
    assert read(database).describe("acme.idn.SubLine")["identified"] is True


def module_items(sub: dict, base: dict | None = None) -> dict:
    """The Module items of a relationship ``x.Link`` (roles ``a``, with the inverse ``links`` on ``x.A``, and ``b``;
    entity-level fields ``base``) and of its subtype ``x.SubLink`` (entity-level fields ``sub``)."""
    a = {"module": "m", "extends": "x.A", "elements": [{"name": "n", "kind": "field", "value_type": "str"}]}
    b = {"module": "m", "extends": "x.B", "elements": [{"name": "n", "kind": "field", "value_type": "str"}]}
    link = {"module": "m", "extends": "x.Link", "entity": {"kind": "relationship", **(base or {})}, "elements": [
        {"name": "a", "target": "x.A", "inverse": "links", "cardinality": "one", "inverse_cardinality": "many",
         "participant": True},
        {"name": "b", "target": "x.B", "cardinality": "one", "participant": True}]}
    sublink = {"module": "m", "extends": "x.SubLink",
               "entity": {"kind": "relationship", "supertypes": ["x.Link"], **sub}}
    return {"base": {"name": "base", "version": "1"},
            "m": {"name": "m", "version": "1", "extensions": [a, b, link, sublink]}}


def test_a_subtype_agrees_with_its_supertype_on_identity():
    from proto_db.semantic.compose import compose_modules
    composed = compose_modules(module_items({}, {"identified": True}))["entities"]
    assert composed["x.SubLink"]["identified"] is True and composed["x.Link"]["identified"] is True
    with pytest.raises(ProtoValidationError, match="identified"):
        compose_modules(module_items({"identified": True}))


def test_an_entity_type_cannot_be_identified():
    source = ("from proto_db import DBObject\nfrom proto_db.registry import module\n"
              "from proto_db.semantic import Field\nm = module('sem_idn_entity')\n"
              "class Thing(DBObject):\n    __type_name__ = 'acme.idn.Thing'\n    __identified__ = True\n"
              "    n = Field(int)\n")
    found = types.ModuleType("tests_semantic_idn_entity")
    sys.modules[found.__name__] = found
    try:
        with pytest.raises(ProtoValidationError, match="__identified__"):
            exec(compile(source, "<tests_semantic_idn_entity>", "exec"), found.__dict__)
    finally:
        del sys.modules[found.__name__]


def test_an_install_that_makes_a_stored_relationship_identified_is_refused_while_it_has_atoms(space):
    database = space.new_database("flip")
    database.run(lambda tr: tr.install_module("acme_idn_plain"))

    def pick(tr):
        s = semantic(tr)
        bin_, tool = s.create("acme.idn.Bin", name="b"), s.create("acme.idn.Tool", name="t")
        return s.relate("acme.idn.Pick", bin=bin_, tool=tool, qty=1), bin_
    atom, bin_ = database.run(pick)
    with pytest.raises(ProtoValidationError, match="acme.idn.Pick") as refused:
        database.run(lambda tr: tr.install_module("acme_idn_flip"))
    assert "stored" in str(refused.value) and "unrelate" in str(refused.value)
    assert "acme_idn_flip" not in database.new_transaction().installed_modules()
    database.run(lambda tr: semantic(tr).unrelate(atom))
    database.run(lambda tr: tr.install_module("acme_idn_flip"))
    tool = database.run(lambda tr: semantic(tr).create("acme.idn.Tool", name="u"))
    version = database.run(lambda tr: semantic(tr).relate("acme.idn.Pick", bin=bin_, tool=tool, qty=2))
    assert version.entity.name.startswith("acme.idn.Pick#")


def test_a_new_relationship_may_be_identified_on_a_database_without_it(space):
    database = space.new_database("fresh")
    database.run(lambda tr: tr.install_module("acme_idn_plain"))
    database.run(lambda tr: tr.install_module("acme_idn_flip"))
    assert read(database).describe("acme.idn.Pick")["identified"] is True


def test_a_relation_cannot_become_an_identified_relationship_by_migration(db):
    with pytest.raises(ProtoValidationError, match="identified"):
        db.run(lambda tr: semantic(tr).declare_migration(
            "relation_to_relationship", "acme.idn.Order.watchers",
            to={"relationship": "acme.idn.Watch", "role": "order", "member": "item"}, conversion={}), attribution=ann)
