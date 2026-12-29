"""Maintained aggregates over a field that a ``change_type`` converts (D152).

Catches: a stored total that keeps the sum of the old values after a conversion that changes them, before or after
the backfill; a later member change that moves a stale total by a delta; an acceptance that rewrites the totals but
does not conflict with a concurrent change of a member; a conversion that changes nothing but the kind (int to decimal,
same value) that rewrites owners for nothing.
"""
from __future__ import annotations

from decimal import Decimal

import pytest

from proto_db.semantic import migrations, semantic
from proto_db.storage.memory import MemoryStorage
from proto_db.transactions import ObjectSpace
from tests.support.semantic_statements import ann
from tests.unit.semantic_modules import MAPPING

pytestmark = [pytest.mark.timeout(120)]

SHELF, BOX = "acme.stock.Shelf", "acme.stock.Box"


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
    database.run(lambda tr: tr.install_module("acme_stock"))
    return database


@pytest.fixture
def stocked(db):
    """Two shelves: ``A`` holds boxes of 500 g and 1500 g, ``B`` one box of 2000 g."""
    def build(tr):
        s = semantic(tr)
        a, b = s.create(SHELF, name="A"), s.create(SHELF, name="B")
        boxes = [s.create(BOX, grams=g, label=f"box {g}") for g in (500, 1500, 2000)]
        s.link(a, "boxes", boxes[0])
        s.link(a, "boxes", boxes[1])
        s.link(b, "boxes", boxes[2])
        return a, b, boxes
    return db.run(build)


def accepted(db, op, subject, **kwargs) -> str:
    proposal = db.run(lambda tr: semantic(tr).declare_migration(op, subject, **kwargs), attribution=ann)
    return db.run(lambda tr: semantic(tr).accept(proposal), attribution=ann)


def to_kilograms(db) -> str:
    """``grams`` becomes a decimal number of kilograms: every value changes."""
    return accepted(db, "change_type", "acme.stock.Box.grams", to={"value_type": "decimal"},
                    conversion=["/", ["attr", "grams"], ["const", Decimal("1000")]])


def totals(db, shelves):
    s = semantic(db.new_transaction())
    return [(s.get(shelf).load, s.get(shelf).heavy_count) for shelf in shelves]


def computed(db, shelves):
    """The same aggregates computed by a query over the members, at the current version."""
    s = semantic(db.new_transaction())
    out = []
    for shelf in shelves:
        grams = [s.get(box).grams for box in s.get(shelf).boxes]
        out.append((sum(grams), sum(1 for g in grams if g > 1000)))
    return out


def test_the_totals_follow_a_conversion_that_changes_the_values(db, stocked):
    a, b, _ = stocked
    assert totals(db, [a, b]) == [(2000, 1), (2000, 1)]
    to_kilograms(db)
    assert computed(db, [a, b]) == [(Decimal("2"), 0), (Decimal("2"), 0)]
    assert totals(db, [a, b]) == computed(db, [a, b])


def test_the_totals_stay_right_after_the_backfill_and_a_later_change(db, stocked):
    a, b, boxes = stocked
    statement = to_kilograms(db)
    migrations.backfill(db, statement, attribution=ann)
    assert totals(db, [a, b]) == computed(db, [a, b])
    db.run(lambda tr: semantic(tr).update(boxes[0], grams=Decimal("1.5")))
    assert totals(db, [a, b]) == computed(db, [a, b]) == [(Decimal("3"), 0), (Decimal("2"), 0)]


def test_a_concurrent_member_change_conflicts_the_acceptance(db, stocked):
    """The recomputation reads the members through the accepting transaction: a member changed meanwhile, under the
    old composition, conflicts it, and the retry recomputes with the change (P5)."""
    a, b, boxes = stocked
    proposal = db.run(lambda tr: semantic(tr).declare_migration(
        "change_type", "acme.stock.Box.grams", to={"value_type": "decimal"},
        conversion=["/", ["attr", "grams"], ["const", Decimal("1000")]]), attribution=ann)
    calls = []

    def accept(tr):
        statement = semantic(tr).accept(proposal)
        if not calls:
            db.run(lambda other: semantic(other).update(boxes[0], grams=700))
        calls.append(statement)
        return statement
    db.run(accept, attribution=ann)
    assert len(calls) == 2
    assert totals(db, [a, b]) == computed(db, [a, b]) == [(Decimal("2.2"), 0), (Decimal("2"), 0)]


def test_a_member_written_in_the_accepting_transaction_counts(db, stocked):
    a, b, boxes = stocked
    proposal = db.run(lambda tr: semantic(tr).declare_migration(
        "change_type", "acme.stock.Box.grams", to={"value_type": "decimal"},
        conversion=["/", ["attr", "grams"], ["const", Decimal("1000")]]), attribution=ann)

    def accept_and_move(tr):
        s = semantic(tr)
        s.update(boxes[0], grams=900)               # before the acceptance: the old composition, grams
        statement = s.accept(proposal)
        s.update(boxes[2], grams=Decimal("3"))      # after it: kilograms
        return statement
    db.run(accept_and_move, attribution=ann)
    assert totals(db, [a, b]) == computed(db, [a, b]) == [(Decimal("2.4"), 0), (Decimal("3"), 0)]


def test_a_conversion_that_keeps_the_values_writes_no_owner(db, stocked):
    a, b, _ = stocked
    before = db.run(lambda tr: [tr.get_mutable(shelf.name) for shelf in (a, b)])
    accepted(db, "change_type", "acme.stock.Box.grams", to={"value_type": "decimal"},
             conversion=["*", ["attr", "grams"], ["const", Decimal("1")]])
    after = db.run(lambda tr: [tr.get_mutable(shelf.name) for shelf in (a, b)])
    assert [x.oid == y.oid for x, y in zip(before, after)] == [True, True]
    assert totals(db, [a, b]) == [(2000, 1), (2000, 1)]


def test_an_aggregate_over_another_type_is_untouched(db, stocked):
    """A conversion of a field of a type no maintained aggregate is over rewrites no owner."""
    a, b, _ = stocked
    before = db.run(lambda tr: [tr.get_mutable(shelf.name) for shelf in (a, b)])
    accepted(db, "change_type", "acme.stock.Shelf.name", to={"value_type": "int"}, conversion=["const", 1])
    after = db.run(lambda tr: [tr.get_mutable(shelf.name) for shelf in (a, b)])
    assert [x.oid == y.oid for x, y in zip(before, after)] == [True, True]
