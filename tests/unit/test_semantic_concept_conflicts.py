"""Two defined concepts in conflict: the refusal of a query that names the concept says why (D154).

Catches: a query (or ``check_declared``, or the agent's ``check_query``) naming an attribute that two conflicting
defined concepts define, refused as if the model never declared it, with nothing that names the conflict, its
statements or the way out; an explanation given to a refusal that has another cause.
"""
from __future__ import annotations

import pytest

from proto_db.errors import ProtoValidationError
from proto_db.semantic import semantic
from proto_db.semantic.diagnostics import diagnose
from proto_db.storage.memory import MemoryStorage
from proto_db.transactions import ObjectSpace
from tests.support.semantic_statements import accepted
from tests.unit.semantic_modules import MAPPING

pytestmark = [pytest.mark.timeout(120)]

ORDER = "acme.sales.Order"
QUERY = {"from": ["extent", ORDER], "where": ["attr", "big"], "aggregate": ["count"]}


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
def conflict(db):
    """Two unqualified defined concepts of ``acme.sales.Order.big`` with different expressions: their ids."""
    return [accepted(db, "defined_concept", f"{ORDER}.big", ["const", True]),
            accepted(db, "defined_concept", f"{ORDER}.big", ["const", False])]


def test_the_concept_is_gone_and_describe_reports_the_conflict(db, conflict):
    s = semantic(db.new_transaction())
    described = s.describe(ORDER)
    assert "big" not in [a["name"] for a in described["attributes"]]
    assert [(c["kind"], c["statements"]) for c in described["conflicts"]] == [("defined_concept", conflict)]


@pytest.mark.parametrize("call", ["query", "check_declared"])
def test_the_refusal_names_the_conflict_and_the_way_out(db, conflict, call):
    s = semantic(db.new_transaction())
    with pytest.raises(ProtoValidationError) as raised:
        getattr(s, call)(QUERY)
    message = str(raised.value)
    assert "declares no attribute or role 'big'" in message
    assert "conflict" in message and all(statement in message for statement in conflict)
    assert "replace" in message and "retract" in message
    assert raised.value.conflicting_concept == {"subject": f"{ORDER}.big", "statements": conflict}


def test_the_diagnostics_name_the_conflict(db, conflict):
    s = semantic(db.new_transaction())
    found = [f for f in diagnose(s, QUERY) if f["code"] == "not_computed"]
    assert len(found) == 1 and found[0]["element"] == f"{ORDER}.big" and found[0]["severity"] == "error"
    assert all(statement in found[0]["repair"] for statement in conflict)


def test_a_name_no_concept_defines_is_refused_as_before(db, conflict):
    s = semantic(db.new_transaction())
    with pytest.raises(ProtoValidationError) as raised:
        s.query({**QUERY, "where": ["attr", "huge"]})
    assert "conflict" not in str(raised.value) and not hasattr(raised.value, "conflicting_concept")


def test_resolving_the_conflict_brings_the_concept_back(db, conflict):
    db.run(lambda tr: semantic(tr).retract(conflict[1], reason="the first definition holds"),
           attribution={"agent": "ann"})
    s = semantic(db.new_transaction())
    assert "big" in [a["name"] for a in s.describe(ORDER)["attributes"]]
    s.check_declared(QUERY)
