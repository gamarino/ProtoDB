"""An aggregate answers in the declared kind of its term, over no member too (Task 22g; D89).

Catches: a sum of a decimal attribute over no member that answers the bare int 0 (in the agent interface a JSON
number, while every other decimal is a string such as ``"500"``, so a typed client breaks on the switch and an agent
cannot tell the answer's kind), grouped or not, through a verified query's parameter that matches nothing, and
through a computed attribute (the ``pipeline`` of a user with no deal); a sum of an int attribute that stops being
an int.
"""
from __future__ import annotations

import os
import sys
from decimal import Decimal

import pytest

from proto_db import MemoryStorage, ObjectSpace
from proto_db.agent import operations
from proto_db.semantic import semantic

pytestmark = [pytest.mark.timeout(120)]

TUTORIAL = os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))),
                        "examples", "tutorial")
PERSON = {"agent": "carla"}


@pytest.fixture
def db():
    added = TUTORIAL not in sys.path
    if added:
        sys.path.insert(0, TUTORIAL)
    space = ObjectSpace(MemoryStorage())
    try:
        database = space.new_database("erp")
        database.run(lambda tr: tr.install_module("erp_model"))

        def load(tr):
            s = semantic(tr)
            ann = s.create("erp.User", login="ann", name="Ann Lee")
            s.create("erp.User", login="zed", name="Zed Roe")          # owns no deal
            pat = s.create("erp.Person", name="Pat Doe", company="Globex")
            s.create("erp.Opportunity", number=1, title="deal 1", amount=Decimal("500"), stage="won", owner=ann,
                     contact=pat)
        database.run(load)
        yield database
    finally:
        space.close()
        if added:
            sys.path.remove(TUTORIAL)


def _rows(db, tree):
    tr = db.new_transaction()
    try:
        return semantic(tr).query(tree)["rows"]
    finally:
        tr.abort()


NOTHING = ["==", ["attr", "stage"], ["const", "lost"]]


def test_a_decimal_sum_over_no_member_is_the_decimal_zero(db):
    [row] = _rows(db, {"from": ["extent", "erp.Opportunity"], "where": NOTHING,
                       "aggregate": ["sum", ["attr", "amount"]]})
    assert row == {"sum": Decimal(0)} and type(row["sum"]) is Decimal


def test_an_int_sum_over_no_member_stays_the_int_zero(db):
    [row] = _rows(db, {"from": ["extent", "erp.Opportunity"], "where": NOTHING,
                       "aggregate": ["sum", ["attr", "number"]]})
    assert row == {"sum": 0} and type(row["sum"]) is int


def test_a_sum_of_a_decimal_expression_over_no_member_is_decimal(db):
    [row] = _rows(db, {"from": ["extent", "erp.Opportunity"], "where": NOTHING,
                       "aggregate": ["sum", ["*", ["attr", "amount"], ["const", 2]]]})
    assert type(row["sum"]) is Decimal


def test_a_computed_aggregate_over_no_member_is_decimal(db):
    rows = _rows(db, {"from": ["extent", "erp.User"], "where": ["==", ["attr", "login"], ["const", "zed"]],
                      "select": ["pipeline"]})
    assert rows == [{"pipeline": Decimal(0)}] and type(rows[0]["pipeline"]) is Decimal
    [row] = _rows(db, {"from": ["extent", "erp.User"], "where": ["==", ["attr", "login"], ["const", "zed"]],
                       "aggregate": ["sum", ["attr", "pipeline"]]})
    assert type(row["sum"]) is Decimal


def test_a_grouped_decimal_sum_answers_decimal(db):
    rows = _rows(db, {"from": ["extent", "erp.User"], "group_by": [["attr", "login"]],
                      "aggregate": ["sum", ["attr", "pipeline"]]})
    assert sorted((row["group"][0], row["sum"]) for row in rows) == [("ann", Decimal(500)), ("zed", Decimal(0))]
    assert all(type(row["sum"]) is Decimal for row in rows)


def test_the_agent_interface_serializes_the_empty_sum_as_every_decimal(db):
    tree = {"from": ["extent", "erp.Opportunity"], "aggregate": ["sum", ["attr", "amount"]]}
    assert operations.query(db, tree)["rows"] == [{"sum": "500"}]
    assert operations.query(db, {**tree, "where": NOTHING})["rows"] == [{"sum": "0"}]


def test_a_verified_query_whose_parameter_matches_nothing_answers_a_decimal(db):
    def verify(tr):
        s = semantic(tr)
        proposal = s.propose("verified_query", "erp.Opportunity", {
            "question": "How much has this user won?", "parameters": {"login": "str"},
            "tree": {"from": ["extent", "erp.Opportunity"],
                     "where": ["and", ["==", ["attr", "owner", "login"], ["param", "login"]],
                               ["==", ["attr", "stage"], ["const", "won"]]],
                     "aggregate": ["sum", ["attr", "amount"]]}})
        return s.accept(proposal, reason="checked by hand")
    vid = db.run(verify, attribution=PERSON)
    for login, total in (("ann", "500"), ("zed", "0"), ("nobody", "0")):
        answer = operations.query(db, {"verified": vid, "parameters": {"login": login}})
        assert answer["rows"] == [{"sum": total}], login


def test_a_maintained_aggregate_of_a_new_entity_reads_in_its_kind(db):
    tr = db.new_transaction()
    try:
        s = semantic(tr)
        [zed] = [row for row in s.query({"from": ["extent", "erp.User"],
                                          "where": ["==", ["attr", "login"], ["const", "zed"]]},
                                         members=True)["members"]]
        assert type(zed.pipeline) is Decimal and zed.pipeline == 0
    finally:
        tr.abort()
