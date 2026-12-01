"""Caveats follow the expression's dependencies (Task 22g; D88; spec section 6.5).

A query whose term reads a computed attribute, an aggregate or a defined concept reads what that expression reads,
so it carries the caveats of the operational rules over those attributes, as a tree that reads them directly does.
Catches: the tutorial's ``sum(pipeline)`` over ``erp.User``, which adds up the amounts that ``amount_cap`` and
``positive_amount`` govern and came back with no caveat, while ``sum(amount)`` over ``erp.Opportunity`` carried both
(a caveat lost by phrasing the question another way, and a rule presented as if nothing governed the answer); the
same tree through the agent interface; a computed attribute whose expression reads no governed attribute that
gains a caveat it should not have.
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
GOVERNING = ["erp.Opportunity.amount_cap", "erp.Opportunity.positive_amount"]


@pytest.fixture
def db():
    added = TUTORIAL not in sys.path
    if added:
        sys.path.insert(0, TUTORIAL)
    space = ObjectSpace(MemoryStorage())
    try:
        database = space.new_database("erp")
        for name in ("erp_model", "erp_rules"):
            database.run(lambda tr, name=name: tr.install_module(name))

        def load(tr):
            s = semantic(tr)
            ann = s.create("erp.User", login="ann", name="Ann Lee")
            pat = s.create("erp.Person", name="Pat Doe", company="Globex")
            for number, amount, stage in ((1, "12000", "proposal"), (2, "3000", "won"), (3, "500", "lost")):
                s.create("erp.Opportunity", number=number, title=f"deal {number}", amount=Decimal(amount),
                         stage=stage, owner=ann, contact=pat)
        database.run(load)
        yield database
    finally:
        space.close()
        if added:
            sys.path.remove(TUTORIAL)


def _rules(answer) -> list:
    return [caveat["rule"] for caveat in answer.get("caveats", ())]


def _query(db, tree):
    tr = db.new_transaction()
    try:
        return semantic(tr).query(tree)
    finally:
        tr.abort()


DIRECT = {"from": ["extent", "erp.Opportunity"], "aggregate": ["sum", ["attr", "amount"]]}
THROUGH = {"from": ["extent", "erp.User"], "aggregate": ["sum", ["attr", "pipeline"]]}


def test_a_sum_of_a_computed_attribute_carries_the_caveats_of_what_it_reads(db):
    assert _rules(_query(db, DIRECT)) == GOVERNING
    through = _query(db, THROUGH)
    assert _rules(through) == GOVERNING
    assert all(caveat["paths"] == ["/aggregate/1"] for caveat in through["caveats"])


def test_a_where_over_a_computed_attribute_carries_them_too(db):
    tree = {"from": ["extent", "erp.User"], "where": [">", ["attr", "pipeline"], ["const", 0]],
            "aggregate": ["count"]}
    answer = _query(db, tree)
    assert _rules(answer) == GOVERNING and answer["caveats"][0]["paths"] == ["/where/1"]


def test_a_computed_attribute_of_the_members_carries_them(db):
    tree = {"from": ["extent", "erp.Opportunity"], "aggregate": ["sum", ["attr", "expected"]]}   # amount * probability
    assert _rules(_query(db, tree)) == GOVERNING


def test_a_computed_attribute_that_reads_no_governed_attribute_has_no_caveat(db):
    tree = {"from": ["extent", "erp.User"], "where": ["==", ["attr", "login"], ["const", "ann"]],
            "aggregate": ["count"]}
    assert "caveats" not in _query(db, tree)


def test_the_agent_interface_carries_the_same_caveats(db):
    direct, through = operations.query(db, DIRECT), operations.query(db, THROUGH)
    assert _rules(direct) == _rules(through) == GOVERNING
    assert operations.query(db, THROUGH)["rows"] == [{"sum": "15000"}]      # 12000 + 3000, the lost deal excluded


# -- unit warnings follow the same dependencies (coordinator ruling on Task 22g, concern 5) ----------------------

def _units(answer) -> list:
    return [(d["element"], d["path"], d["severity"]) for d in answer["diagnostics"] if d["code"] == "mixed_units"]


def test_a_sum_of_a_computed_attribute_warns_of_the_unit_of_what_it_adds_up(db):
    direct, through = operations.check_query(db, DIRECT), operations.check_query(db, THROUGH)
    assert _units(direct) == [("erp.Opportunity.amount", "/aggregate/1", "warning")]
    assert _units(through) == _units(direct)
    [warning] = [d for d in through["diagnostics"] if d["code"] == "mixed_units"]
    assert warning["repair"].startswith("unit not checked: ")


def test_a_computed_attribute_that_declares_its_own_unit_is_judged_by_it(db):
    tree = {"from": ["extent", "erp.Opportunity"], "aggregate": ["sum", ["attr", "expected"]]}
    assert [element for element, _, _ in _units(operations.check_query(db, tree))] == ["erp.Opportunity.expected"]


def test_a_computed_attribute_that_reads_no_unit_has_no_unit_warning(db):
    tree = {"from": ["extent", "erp.User"], "aggregate": ["count"],
            "where": ["==", ["attr", "login"], ["const", "ann"]]}
    assert _units(operations.check_query(db, tree)) == []


# -- one walk per computed attribute: a shared dependency is expanded once (fix round 1, M3) ----------------------

def _diamond(depth: int) -> dict:
    """A type whose computed ``a<i>`` adds ``a<i-1>`` to itself, ``depth`` levels over the field ``a0``: walking each
    reference separately visits ``a0`` 2**depth times."""
    attributes = [{"name": "a0", "value_type": "int"}]
    attributes += [{"name": f"a{i}", "computed": True,
                    "expression": {"ast": ["+", ["attr", f"a{i - 1}"], ["attr", f"a{i - 1}"]]}}
                   for i in range(1, depth + 1)]
    return {"entities": {"t.T": {"attributes": attributes}}}


def test_a_shared_dependency_is_walked_once_per_query(monkeypatch):
    from proto_db.semantic import rules
    depth = 16                                       # 2**16 walks without the memo: fails, never hangs
    walks = []
    walk = rules._Reads.walk

    def counted(self, node, *args, **kwargs):
        walks.append(node)
        return walk(self, node, *args, **kwargs)
    monkeypatch.setattr(rules._Reads, "walk", counted)
    reads = rules.term_reads(_diamond(depth), "t.T", ["attr", f"a{depth}"], "/where")
    assert len(walks) <= 4 * depth + 4                  # linear in the chain, never 2**depth
    a0 = [read for read in reads if read.step == "a0"]
    assert a0 and all(read.path == "/where" and read.through[1]["name"] == f"a{depth}" for read in a0)
    assert {read.step for read in reads} == {f"a{i}" for i in range(depth + 1)}
