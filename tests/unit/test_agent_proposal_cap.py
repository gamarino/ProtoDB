"""The agent interface bounds the open proposals of one attribution (final review I1; D104).

Catches: an agent loop that writes proposals without bound (statements are permanent, E3, so each one costs every
later reader of the database); a cap that counts another attribution's proposals, or proposals already decided or
withdrawn; a refusal that does not say how to make room; a cap the operator cannot configure (the server, its
command line); a cap that limits a program writing through the semantic session.
"""
from __future__ import annotations

import asyncio

import pytest

from proto_db.agent import operations
from proto_db.agent.__main__ import main
from proto_db.agent.mcp_server import build_server
from proto_db.errors import ProtoValidationError
from proto_db.semantic import semantic
from proto_db.storage.memory import MemoryStorage
from proto_db.transactions import ObjectSpace
from tests.support.semantic_statements import ann
from tests.unit.semantic_modules import MAPPING

pytestmark = [pytest.mark.timeout(120)]

AGENT = {"agent": "mcp-agent", "on_behalf_of": "operator", "activity": "propose"}
OTHER = {"agent": "other-agent", "on_behalf_of": "operator", "activity": "propose"}
ORDER = "acme.sales.Order"


@pytest.fixture
def db():
    space = ObjectSpace(MemoryStorage(), modules_mapping=MAPPING)
    database = space.new_database("db")
    database.run(lambda tr: tr.install_module("acme_sales"))
    try:
        yield database
    finally:
        space.close()


def _proposal(i: int) -> dict:
    return {"kind": "definition", "subject": ORDER, "value": {"en": f"An order, take {i}"}}


def _open(db) -> list:
    tr = db.new_transaction()
    try:
        s = semantic(tr)
        everything = s.statements()
        closed = {item.get("supersedes") for item in everything}
        return [item["id"] for item in everything if item["status"] == "proposed" and item["id"] not in closed]
    finally:
        tr.abort()


def test_the_default_cap_is_documented_and_positive():
    assert type(operations.OPEN_PROPOSALS_LIMIT) is int and operations.OPEN_PROPOSALS_LIMIT >= 1


def test_an_attribution_at_its_cap_is_refused_saying_how_to_make_room(db):
    ids = [operations.propose(db, _proposal(i), attribution=AGENT, max_open=3)["id"] for i in range(3)]
    with pytest.raises(ProtoValidationError) as refused:
        operations.propose(db, _proposal(3), attribution=AGENT, max_open=3)
    message = str(refused.value)
    assert "3 open proposals" in message and "withdraw" in message and "accept" in message
    assert "mcp-agent" in message and "--max-open-proposals" in message
    assert "limit in force is 3" in message and "100" not in message       # the caller's limit, not the default
    assert sorted(_open(db)) == sorted(ids)


def test_the_cap_counts_only_this_attributions_open_proposals(db):
    first, second = (operations.propose(db, _proposal(i), attribution=AGENT, max_open=2)["id"] for i in range(2))
    operations.propose(db, _proposal(9), attribution=OTHER, max_open=2)             # another attribution's own count
    db.run(lambda tr: semantic(tr).withdraw(first, reason="out of scope"), attribution=ann)
    db.run(lambda tr: semantic(tr).accept(second), attribution=ann)
    for i in range(2):                                                                # both slots are free again
        operations.propose(db, _proposal(10 + i), attribution=AGENT, max_open=2)
    with pytest.raises(ProtoValidationError, match="open proposals"):
        operations.propose(db, _proposal(12), attribution=AGENT, max_open=2)


def test_a_program_writing_through_the_session_is_not_capped(db):
    def many(tr):
        s = semantic(tr)
        for i in range(operations.OPEN_PROPOSALS_LIMIT + 1):
            s.propose("definition", ORDER, {"en": f"take {i}"})
    db.run(many, attribution=AGENT)
    assert len(_open(db)) == operations.OPEN_PROPOSALS_LIMIT + 1
    with pytest.raises(ProtoValidationError, match="open proposals"):
        operations.propose(db, _proposal(0), attribution=AGENT)


@pytest.mark.parametrize("bad", [0, -1, 1.5, "3", True, None])
def test_the_cap_is_a_positive_int(db, bad):
    with pytest.raises(ProtoValidationError, match="max_open"):
        operations.propose(db, _proposal(0), attribution=AGENT, max_open=bad)


def test_the_server_applies_its_configured_cap(db):
    server = build_server(db, max_open_proposals=1)
    asyncio.run(server.call_tool("propose", {"statement": _proposal(0)}))
    with pytest.raises(Exception, match="open proposals"):
        asyncio.run(server.call_tool("propose", {"statement": _proposal(1)}))
    assert len(_open(db)) == 1


def test_the_command_line_passes_the_cap_to_the_server(monkeypatch):
    seen = {}
    monkeypatch.setattr("proto_db.agent.mcp_server.serve", lambda *args, **kwargs: seen.update(kwargs))
    main(["--path", "p", "--database", "d", "--max-open-proposals", "7"])
    assert seen["max_open_proposals"] == 7
    main(["--path", "p", "--database", "d"])
    assert seen["max_open_proposals"] == operations.OPEN_PROPOSALS_LIMIT
