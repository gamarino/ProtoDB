"""Declared migrations (phase 5; evolving semantic model spec section 7; Task 15; D78).

Catches: a migration that is not reachable from what is stored (spec section 7.3 assumed the writing version is
known from an entity version; it is not, so a migration applies by the shape of the stored record).
"""
from __future__ import annotations

import dataclasses

import pytest

from proto_db.core.atom import AtomPointer
from proto_db.semantic import semantic
from proto_db.storage.memory import MemoryStorage
from proto_db.transactions import ObjectSpace
from tests.unit.semantic_modules import MAPPING
from tests.unit.test_agent_operations import _load

pytestmark = [pytest.mark.timeout(120)]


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


@pytest.fixture
def cells(db):
    return _load(db)


# -- the verification of spec section 7.3 (before phase 5) -------------------------------------------------------

def test_the_writing_version_is_not_reachable_from_an_entity_version(db, cells):
    """An entity version's stored envelope holds its type, oid, state and parents only, and its pointer a segment and
    an offset: nothing names the version (or the catalog) that wrote it, so a conversion cannot be chosen by the
    writing catalog without scanning history.  This records what the code is (spec 7.3, verified 2026-11-30)."""
    record = semantic(db.new_transaction()).get(cells["bob"]).record
    payload = record.context.storage.get_atom(record.atom_pointer)
    assert set(payload) <= {"t", "oid", "s", "p"}
    assert [f.name for f in dataclasses.fields(AtomPointer)] == ["segment", "offset"]
