"""The stored statements are decoded once per statements root (final review I1; D104).

Catches: every query, describe and commit decoding (and validating) every statement ever written, several times per
call and with nothing kept between calls, so a database that accumulated proposals slowed every consumer, ordinary
data writes included; a cache that could serve a stale version (it is keyed by the immutable statements root, so a
commit that writes statements reads the new root); a consumer that changes a cached item, which would corrupt every
later reader of that version; and a cache whose memory grows with the number of versions read.

The tests count decodes, never time.
"""
from __future__ import annotations

import pytest

from proto_db.agent import operations
from proto_db.catalog.atoms import statements_root
from proto_db.semantic import semantic, statements
from proto_db.storage.memory import MemoryStorage
from proto_db.transactions import ObjectSpace
from tests.support.semantic_statements import ann
from tests.unit.semantic_modules import MAPPING

pytestmark = [pytest.mark.timeout(120)]

ORDER = "acme.sales.Order"
COUNT = {"from": ["extent", "acme.core.Company"], "aggregate": ["count"]}


@pytest.fixture
def db():
    space = ObjectSpace(MemoryStorage(), modules_mapping=MAPPING)
    database = space.new_database("db")
    database.run(lambda tr: tr.install_module("acme_sales"))
    database.run(lambda tr: semantic(tr).create("acme.core.Company", name="ACME"))

    def proposals(tr):
        s = semantic(tr)
        for i in range(20):
            s.propose("definition", f"{ORDER}", {"en": f"An order, take {i}"})
    database.run(proposals, attribution=ann)
    try:
        yield database
    finally:
        space.close()


@pytest.fixture
def decodes(monkeypatch) -> list:
    """The statements roots decoded, one entry per decode."""
    seen: list = []
    original = statements._decoded_items

    def counted(root):
        seen.append(root.atom_pointer)
        return original(root)

    monkeypatch.setattr(statements, "_decoded_items", counted)
    return seen


def _program_query(db) -> dict:
    tr = db.new_transaction()
    try:
        return semantic(tr).query(COUNT)
    finally:
        tr.abort()


def _root(db):
    tr = db.new_transaction()
    try:
        return statements_root(tr._objects)
    finally:
        tr.abort()


def test_every_consumer_of_one_version_decodes_its_statements_once(db, decodes):
    for _ in range(3):
        assert _program_query(db)["rows"] == [{"count": 1}]
        operations.query(db, COUNT)
        operations.describe(db, ORDER)
        tr = db.new_transaction()
        semantic(tr).describe(ORDER)
        tr.abort()
    db.run(lambda tr: semantic(tr).create("acme.core.Company", name="Other"))     # writes no statement
    _program_query(db)
    assert len(decodes) == 1


def test_a_commit_that_writes_statements_is_read_through_its_new_root(db, decodes):
    _program_query(db)
    before = _root(db).atom_pointer
    proposal = db.run(lambda tr: semantic(tr).propose("definition", ORDER, {"en": "A new text"}), attribution=ann)
    tr = db.new_transaction()
    try:
        assert proposal in {item["id"] for item in semantic(tr).statements(status="proposed")}
    finally:
        tr.abort()
    _program_query(db)
    assert decodes == [before, _root(db).atom_pointer]                  # each root once, the new one included


def test_a_consumer_never_changes_a_cached_item(db):
    root = _root(db)
    served = statements.statement_items(root)
    for item in served:
        item["status"] = "changed"
        item.clear()
    served.clear()
    _program_query(db)
    operations.describe(db, ORDER)
    operations.history(db, ORDER)
    assert statements.statement_items(root) == statements._decoded_items(root)


def test_the_cache_is_bounded(db):
    for i in range(statements.STATEMENTS_CACHE_SIZE + 5):
        db.run(lambda tr: semantic(tr).propose("definition", ORDER, {"en": f"text {i}"}), attribution=ann)
        _program_query(db)
    assert len(statements._DECODED) <= statements.STATEMENTS_CACHE_SIZE

