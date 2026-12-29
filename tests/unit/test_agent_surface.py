"""The agent surface, inventoried (W0 of the agent-ready system of record; D112).

Catches: a tool the MCP server registers, or an argument it takes, that the surface table does not classify; an
operation parameter without a class; an answer field (at any depth the table descends to) that no entry classifies
and still reaches an agent; a table that is documentation only (the operations answer without consulting it); a
class outside scoped / model / refused.

Red first: the planted tests register an unclassified field, argument and tool on purpose and see the checks fail;
they stay in the suite, so the guard is shown to fail on every run, not only once.
"""
from __future__ import annotations

import asyncio
import inspect
from datetime import date

import pytest

from proto_db.agent import operations, surface
from proto_db.errors import ProtoUnexpectedError
from proto_db.semantic import semantic
from proto_db.storage.memory import MemoryStorage
from proto_db.transactions import ObjectSpace
from tests.unit.semantic_modules import MAPPING
from tests.unit.test_agent_operations import ORDER, _load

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
    database.run(lambda tr: tr.install_module("acme_rush"))
    _load(database, rush=True, attribution={"agent": "loader"})
    return database


def _tools(db, **options) -> dict:
    """``{tool name: input schema property names}`` of a server built with ``options``."""
    mcp = pytest.importorskip("mcp")
    del mcp
    from proto_db.agent.mcp_server import build_server
    server = build_server(db, **options)
    return {tool.name: set(tool.inputSchema.get("properties", {})) for tool in asyncio.run(server.list_tools())}


# -- the table itself -------------------------------------------------------------------------------------------------

def test_every_entry_of_the_table_is_one_of_the_three_classes():
    def leaves(spec):
        if isinstance(spec, str):
            yield spec
        else:
            for value in spec.values():
                yield from leaves(value)
    for tool, entry in surface.TOOLS.items():
        assert set(entry) == {"arguments", "answer"}, tool
        assert set(entry["arguments"].values()) <= surface.CLASSES, tool
        assert set(leaves(entry["answer"])) <= surface.CLASSES, tool
    assert set(leaves(surface.REFUSAL)) <= surface.CLASSES
    assert surface.CLASSES == {"scoped", "model", "refused"}


def test_every_operation_parameter_is_classified():
    for tool in surface.TOOLS:
        function = getattr(operations, tool)
        names = [name for name in inspect.signature(function).parameters if name != "db"]
        assert surface.unclassified_arguments(tool, names) == [], tool


@pytest.mark.parametrize("options", [{}, {"checked": True}, {"read_only": True}, {"baseline": True},
                                     {"raw": True}, {"raw": True, "checked": True}])
def test_every_registered_tool_and_argument_is_classified(db, options):
    tools = _tools(db, **options)
    assert surface.unclassified_tools(tools) == []
    for tool, arguments in tools.items():
        assert surface.unclassified_arguments(tool, arguments) == [], tool


# -- the answers ------------------------------------------------------------------------------------------------------

def _every_answer(db) -> dict:
    """One answer of every tool in every mode, over a database with notes, a verified query, history and reports."""
    def annotate(tr):
        s = semantic(tr)
        s.propose("scope_note", ORDER, {"en": "Every order of a customer"})
        statement = s.propose("verified_query", "acme_sales:june_count", {
            "question": "How many orders in June?",
            "tree": {"from": ["extent", ORDER], "where": [">=", ["attr", "date"], ["const", date(2026, 6, 1)]],
                     "aggregate": ["count"]}})
        return statement
    statement = db.run(annotate, attribution={"agent": "analyst"})
    statement = db.run(lambda tr: semantic(tr).accept(statement, reason="checked by hand"),
                       attribution={"agent": "carla"})
    first = operations.list_entities(db, limit=1)
    extent = {"from": ["extent", ORDER], "select": ["number", "date"], "order_by": [[["attr", "number"], "asc"]]}
    cell = operations.query(db, extent)["rows"][0]["entity"]["cell"]
    raw = {"from": ["via", ["cell", cell], "customer"]}
    total = {"from": ["extent", "acme.sales.OrderLine"], "aggregate": ["sum", ["attr", "price"]],
             "group_by": [["attr", "product"]]}
    out = {
        "list_entities": [first, operations.list_entities(db, after=first["next"]),
                          operations.list_entities(db, raw=True), operations.list_entities(db, "order")],
        "describe": [operations.describe(db, ORDER), operations.describe(db, ORDER, raw=True),
                     operations.describe(db, ORDER, baseline=True), operations.describe(db, ORDER, as_of=1)],
        "history": [operations.history(db, ORDER), operations.history(db, "acme_sales:june_count")],
        "verified_queries": [operations.verified_queries(db, ORDER), operations.verified_queries(db, ORDER, raw=True)],
        "check_answerable": [operations.check_answerable(db, ["order", "june", "won"]),
                             operations.check_answerable(db, ["order"], raw=True),
                             operations.check_answerable(db, ["order"], baseline=True)],
        "query": [operations.query(db, extent), operations.query(db, total), operations.query(db, extent, checked=True),
                  operations.query(db, {"from": ["extent", ORDER], "where": ["==", ["attr", "date"],
                                                                             ["const", "June"]]}, checked=True),
                  operations.query(db, {"verified": statement}),
                  operations.query(db, extent, baseline=True),
                  operations.query(db, raw, raw=True)],
        "check_query": [operations.check_query(db, extent), operations.check_query(db, raw, raw=True)],
        "propose": [operations.propose(db, {"kind": "example", "subject": ORDER, "value": {"en": "order 7"}},
                                       attribution={"agent": "mcp-agent"}),
                    operations.propose(db, {"kind": "example", "subject": ORDER, "value": {"en": "order 8"}},
                                       attribution={"agent": "mcp-agent"}, impact=True),
                    operations.propose(db, {"kind": "example", "subject": ORDER, "value": {"en": "order 9"}},
                                       attribution={"agent": "mcp-agent"}, impact=True, dry_run=True)],
        "impact": [operations.impact(db, db.run(lambda tr: semantic(tr).propose("verified_query", ORDER, {
            "question": "How many orders?", "tree": {"from": ["extent", ORDER], "aggregate": ["count"]}}),
            attribution={"agent": "analyst"}))],
        "whoami": [operations.whoami(db)],      # unscoped; a scoped answer is in test_semantic_scopes.py
    }
    return out


def _acting_answers() -> dict:
    """One answer of each intent tool (W4), over the acting fixture of ``test_semantic_acting``: applied, requested,
    replayed, refused and dry runs, as a scoped agent."""
    from tests.unit.test_semantic_acting import acting_database
    space = ObjectSpace(MemoryStorage(), modules_mapping=MAPPING)
    try:
        db, w = acting_database(space)
        agent, order, confirmed = w["agent"], w["orders"][0].name, w["orders"][2].name
        applied = operations.apply_intent(db, order, "bump", principal=agent, idempotency_key="k")
        return {
            "intents": [operations.intents(db, order, principal=agent),
                        operations.intents(db, {"cell": confirmed}, principal=agent)],
            "apply_intent": [applied,
                             operations.apply_intent(db, order, "bump", principal=agent, idempotency_key="k"),
                             operations.apply_intent(db, order, "cancel", {"reason": "r"}, principal=agent),
                             operations.apply_intent(db, order, "bump", principal=agent, dry_run=True),
                             operations.apply_intent(db, confirmed, "bump", principal=agent, dry_run=True)],
            "intent_requests": [operations.intent_requests(db, principal=agent)],
        }
    finally:
        space.close()


def test_every_answer_field_of_every_tool_is_classified(db):
    answers = {**_every_answer(db), **_acting_answers()}
    assert set(answers) == set(surface.TOOLS)
    for tool, found in answers.items():
        for answer in found:
            assert surface.unclassified_fields(tool, answer) == [], tool


# -- red first: planted on purpose, the guard fails -------------------------------------------------------------------

def test_a_planted_answer_field_is_unclassified_and_never_served():
    answer = {"rows": [], "explain": "", "version": {"number": 1, "ref": "x"}, "query": {}, "terms": [],
              "leaked_count": 3}
    assert surface.unclassified_fields("query", answer) == ["leaked_count"]
    with pytest.raises(ProtoUnexpectedError, match="leaked_count"):
        surface.served("query", answer)


def test_a_planted_nested_field_is_unclassified():
    answer = {"entities": [{"type_name": "T", "label": None, "meaning": None, "cells": [], "count": 1}], "next": None}
    assert surface.unclassified_fields("list_entities", answer) == ["entities[].count"]


def test_a_planted_tool_and_argument_are_unclassified():
    assert surface.unclassified_tools({"query": set(), "export_all": set()}) == ["export_all"]
    assert surface.unclassified_arguments("query", ["tree", "principal_override"]) == ["principal_override"]


def test_an_operation_that_answers_an_unclassified_field_fails_closed(db, monkeypatch, caplog):
    original = surface.TOOLS["list_entities"]["answer"]
    monkeypatch.setitem(surface.TOOLS["list_entities"], "answer",
                        {key: value for key, value in original.items() if key != "next"})
    with pytest.raises(ProtoUnexpectedError) as refused:
        operations.list_entities(db)
    assert "next" not in str(refused.value)             # the agent is told the kind only (content-free)
    assert "does not classify" in caplog.text and "next" in caplog.text   # the operator's log names the field


def test_the_table_is_consulted_at_runtime(db, monkeypatch):
    seen = []

    class Probe(surface.Unscoped):
        def serve(self, tool, path, cls, value):
            seen.append((tool, path, cls))
            return value
    monkeypatch.setattr(surface, "POLICY", Probe())
    operations.query(db, {"from": ["extent", ORDER], "aggregate": ["count"]})
    assert ("query", "rows", "scoped") in seen and ("query", "terms", "model") in seen
    assert ("query", "tree", "scoped") in seen                      # an argument goes through it too


def test_an_unscoped_caller_is_served_byte_for_byte(db):
    tree = {"from": ["extent", ORDER], "select": ["number"], "order_by": [[["attr", "number"], "asc"]]}
    assert surface.served("query", operations.query(db, tree)) == operations.query(db, tree)
    rows = operations.query(db, tree)["rows"]
    assert [row["values"]["number"] for row in rows] == [1, 2, 3, 4, 5]
