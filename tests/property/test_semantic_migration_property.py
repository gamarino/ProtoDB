"""Read-time conversion equals backfill (evolving semantic model spec sections 7.3-7.4; Task 16; D78).

Catches: a backfill that stores something a read-time conversion would not give (or the other way round), over any
mix of records written before the migrations and records a later write already converted.
"""
from __future__ import annotations

from decimal import Decimal

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from proto_db.semantic import migrations, semantic
from proto_db.storage.memory import MemoryStorage
from proto_db.transactions import ObjectSpace
from tests.support.semantic_statements import ann, renamed
from tests.unit.semantic_modules import MAPPING

pytestmark = [pytest.mark.timeout(600)]

ITEM = "acme.inv.Item"
_TEXT = st.text(alphabet=st.characters(blacklist_categories=("Cs",)), max_size=8)


def fresh_items(rows):
    """A new database with ``acme_qty`` and one item per ``(qty, label)`` row; ``(database, handles)``.  The space
    is closed when the database is garbage (a memory space holds nothing outside the process)."""
    space = ObjectSpace(MemoryStorage(), modules_mapping=MAPPING)
    db = space.new_database("db")
    db.run(lambda tr: tr.install_module("acme_qty"))
    items = db.run(lambda tr: [semantic(tr).create(ITEM, qty=qty, label=label) for qty, label in rows])
    return db, items


def renamed_and_changed(db) -> None:
    """Rename ``label`` to ``title``, then change ``qty`` from int to decimal (times 1.000)."""
    renamed(db, "acme.inv.Item.label", "title")
    proposal = db.run(lambda tr: semantic(tr).declare_migration(
        "change_type", "acme.inv.Item.qty", to={"value_type": "decimal"},
        conversion=["*", ["attr", "qty"], ["const", Decimal("1.000")]]), attribution=ann)
    db.run(lambda tr: semantic(tr).accept(proposal), attribution=ann)


def last_migration(db) -> str:
    """The id of the migration accepted last."""
    return [item["id"] for item in semantic(db.new_transaction()).statements(kind="migration", status="accepted")][-1]


def values_of(version) -> tuple:
    return version.title, version.qty


@given(st.lists(st.tuples(st.integers(-10**6, 10**6), _TEXT), min_size=1, max_size=30),
       st.lists(st.integers(0, 29), max_size=10))
@settings(max_examples=60, deadline=None)
def test_read_time_conversion_equals_backfill(rows, updated):
    db, items = fresh_items(rows)
    try:
        renamed_and_changed(db)                     # rename label->title, change_type qty int->decimal
        for i in updated:
            if i < len(items):
                db.run(lambda tr, h=items[i]: semantic(tr).update(h, title="u"))
        read = [values_of(semantic(db.new_transaction()).get(h)) for h in items]
        migrations.backfill(db, last_migration(db), attribution=ann, batch=7)
        assert [values_of(semantic(db.new_transaction()).get(h)) for h in items] == read
        tr = db.new_transaction()
        stored = [tr.get_mutable(h.name) for h in items]
        tr.abort()
        assert not any(r.has_defined_attr("qty") or r.has_defined_attr("label") for r in stored)
    finally:
        db.space.close()
