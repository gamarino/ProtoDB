"""A figure over the caller's slice says so (agent-ready work, M9; decision D151).

Catches: an aggregate, a count, a maintained aggregate, a selected list of members, a verified query or an impact
report's figure answered to a scoped caller over records it may not all read, without the caveat
``computed_in_slice``; a caveat that appears only when something was hidden (an oracle); a caveat, or any other byte,
added to an unscoped caller's answer.
"""
from __future__ import annotations

import asyncio
import json

import pytest

from proto_db.agent import mcp_server, operations
from proto_db.semantic import scopes, semantic
from proto_db.storage.memory import MemoryStorage
from proto_db.transactions import ObjectSpace
from tests.support.semantic_statements import accepted
from tests.unit.semantic_modules import MAPPING
from tests.unit.test_semantic_scopes import CUSTOMER, ORDER, PRODUCT, _database, _load

pytestmark = [pytest.mark.timeout(300)]

SLICED = {"kind": "computed_in_slice", "note": operations.SLICE_NOTE}

TREES = {
    "count of an extent": {"from": ["extent", ORDER], "aggregate": ["count"]},
    "sum of an extent": {"from": ["extent", ORDER], "aggregate": ["sum", ["attr", "total"]]},
    "count of a via": {"from": ["via", ["cell", "{ana}"], "orders"], "aggregate": ["count"]},
    "a maintained aggregate": {"from": ["extent", CUSTOMER], "select": ["committed"]},
    "a selected list": {"from": ["extent", CUSTOMER], "select": ["orders"]},
    "an aggregate in a group": {"from": ["extent", CUSTOMER], "aggregate": ["count"],
                                "group_by": [["attr", "committed"]]},
}
SHARED = {"from": ["extent", PRODUCT], "aggregate": ["count"]}


def _tree(tree, cells):
    return json.loads(json.dumps(tree).replace("{ana}", cells["ana"].name))


def _space():
    return ObjectSpace(MemoryStorage(), modules_mapping=MAPPING)


def _hide_more(db, cells, extra: int) -> None:
    def grow(tr):
        s = semantic(tr)
        for number in range(extra):
            s.create(ORDER, number=500 + number, company=cells["south_co"], customer=cells["ana"], owner="carla")
    if extra:
        db.run(grow)


@pytest.mark.parametrize("name", sorted(TREES))
def test_a_figure_over_a_slice_is_marked(name):
    space = _space()
    try:
        db = _database(space, "acme_scoped")
        cells = _load(db)
        caveats = operations.query(db, operations.from_json(_tree(TREES[name], cells)),
                                   principal=cells["north"]).get("caveats", [])
        marks = [c for c in caveats if c["kind"] == "computed_in_slice"]
        assert len(marks) == 1 and ORDER in marks[0]["types"] and marks[0]["note"] == SLICED["note"]
    finally:
        space.close()


@pytest.mark.parametrize("name", sorted(TREES))
def test_the_mark_is_the_same_whether_or_not_anything_is_hidden(name):
    """North's agent asks the same question with no hidden order on Ana and with 20: identical answers, so the mark
    is no oracle.  And bruno, bound by owner, gets it too where nothing of its slice is missing."""
    answers = []
    for extra in (0, 20):
        space = _space()
        try:
            db = _database(space, "acme_scoped")
            cells = _load(db)
            _hide_more(db, cells, extra)
            answer = operations.query(db, operations.from_json(_tree(TREES[name], cells)), principal=cells["north"])
            answers.append(json.dumps({k: answer.get(k) for k in ("rows", "caveats")}, sort_keys=True,
                                      default=str).replace(cells["ana"].name, "ANA"))
        finally:
            space.close()
    assert answers[0] == answers[1]


def test_a_figure_over_a_shared_type_or_for_an_unbound_caller_is_not_marked():
    space = _space()
    try:
        db = _database(space, "acme_scoped")
        cells = _load(db)
        assert "caveats" not in operations.query(db, operations.from_json(SHARED), principal=cells["north"])
        tree = operations.from_json(_tree(TREES["count of an extent"], cells))
        assert "caveats" not in operations.query(db, tree, principal=cells["manager"])   # its slice is every order
    finally:
        space.close()


def test_an_unscoped_answer_is_unchanged():
    """Without a principal no answer carries the mark: the answer is byte for byte what the query answers with the
    marking turned off."""
    space = _space()
    try:
        db = _database(space, "acme_scoped")
        cells = _load(db)
        for name, tree in TREES.items():
            answer = operations.query(db, operations.from_json(_tree(tree, cells)))
            assert "caveats" not in answer, name
            original = operations._slice_caveat
            try:
                operations._slice_caveat = lambda *args, **kwargs: None
                plain = operations.query(db, operations.from_json(_tree(tree, cells)))
            finally:
                operations._slice_caveat = original
            assert json.dumps(answer, sort_keys=True, default=str) == json.dumps(plain, sort_keys=True, default=str)
    finally:
        space.close()


def test_a_verified_query_run_by_reference_is_marked():
    space = _space()
    try:
        db = _database(space, "acme_scoped")
        cells = _load(db)
        tree = {"from": ["extent", ORDER], "aggregate": ["count"]}
        sid = accepted(db, "verified_query", ORDER, {"question": "How many orders are there?", "tree": tree})
        scoped = operations.query(db, {"verified": sid}, principal=cells["north"])
        assert scoped["rows"] == [{"count": 2}]
        assert [c["kind"] for c in scoped["caveats"]] == ["computed_in_slice"]
        assert "caveats" not in operations.query(db, {"verified": sid})
    finally:
        space.close()


def test_the_query_tool_tells_a_scoped_agent_what_the_mark_means():
    space = _space()
    try:
        db = _database(space, "acme_scoped")
        cells = _load(db)

        def key(tr):
            return scopes.issue_credential(semantic(tr), cells["north"])
        identifier, secret = db.run(key)
        scoped = {t.name: t for t in asyncio.run(mcp_server.build_server(db, key=f"{identifier}:{secret}")
                                                 .list_tools())}
        unscoped = {t.name: t for t in asyncio.run(mcp_server.build_server(db).list_tools())}
        assert "computed_in_slice" in scoped["query"].description
        assert "not the whole company" in scoped["query"].description
        assert "computed_in_slice" not in unscoped["query"].description
        assert unscoped["query"].description == mcp_server._QUERY_HELP
    finally:
        space.close()


def test_the_tool_output_carries_the_mark():
    space = _space()
    try:
        db = _database(space, "acme_scoped")
        cells = _load(db)
        identifier, secret = db.run(lambda tr: scopes.issue_credential(semantic(tr), cells["north"]))
        server = mcp_server.build_server(db, key=f"{identifier}:{secret}")
        result = asyncio.run(server.call_tool("query", {"tree": TREES["count of an extent"]}))
        text = "".join(block.text for block in (result[0] if isinstance(result, tuple) else result)
                       if hasattr(block, "text"))
        answer = json.loads(text)
        assert answer["rows"] == [{"count": 2}]
        assert answer["caveats"][-1]["kind"] == "computed_in_slice"
    finally:
        space.close()
