"""The MCP server of the agent interface over stdio (spec section 11; Task 7; preflight F30).

Catches: a server that does not expose the operations as tools of the same names, or whose
``describe`` answer is not the operation's JSON (label, meaning, provenance).  It needs the optional
``agent`` extra (the MCP SDK); without it the test skips with that reason.
"""
from __future__ import annotations

import asyncio
import json
import os
import sys

import pytest

mcp = pytest.importorskip("mcp", reason="the MCP SDK is the optional extra 'agent' (pip install proto_db[agent])")

from mcp import ClientSession, StdioServerParameters  # noqa: E402
from mcp.client.stdio import stdio_client  # noqa: E402

from proto_db import FileStorage, ObjectSpace  # noqa: E402
from proto_db.semantic import semantic  # noqa: E402
from tests.unit.semantic_modules import MAPPING  # noqa: E402

pytestmark = [pytest.mark.timeout(120)]

REPO = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


def _parameters(path: str, *extra: str) -> StdioServerParameters:
    return StdioServerParameters(
        command=sys.executable,
        args=["-m", "proto_db.agent", "--path", path, "--database", "acme",
              "--mapping", f"acme_sales={MAPPING['acme_sales']}", *extra],
        cwd=REPO, env=dict(os.environ, PYTHONDONTWRITEBYTECODE="1"))


async def _session_calls(path: str):
    async with stdio_client(_parameters(path)) as (read, write):
        async with ClientSession(read, write) as session:
            await session.initialize()
            tools = await session.list_tools()
            described = await session.call_tool("describe", {"type_name": "acme.sales.Order"})
            missing = await session.call_tool("describe", {"type_name": "acme.ads.Campaign"})
            listed = await session.call_tool("list_entities", {"filter": "acme.core.Company", "limit": 5})
    async with stdio_client(_parameters(path, "--raw")) as (read, write):
        async with ClientSession(read, write) as session:
            await session.initialize()
            raw = await session.call_tool("list_entities", {})
    return tools, described, missing, listed, raw


def test_mcp_server_lists_the_tools_and_answers_describe(tmp_path):
    path = str(tmp_path / "space")
    space = ObjectSpace(FileStorage(path, create=True), modules_mapping=MAPPING)
    try:
        db = space.new_database("acme")
        db.run(lambda tr: tr.install_module("acme_sales"))
        company = db.run(lambda tr: semantic(tr).create("acme.core.Company", name="ACME")).name
    finally:
        space.close()
    tools, described, missing, listed, raw = asyncio.run(_session_calls(path))
    assert sorted(tool.name for tool in tools.tools) == [
        "check_answerable", "describe", "history", "impact", "list_entities", "propose", "query", "verified_queries"]
    assert not described.isError
    order = json.loads(described.content[0].text)
    assert order["type_name"] == "acme.sales.Order" and order["meaning"].startswith("A customer's order")
    number = next(e for e in order["attributes"] if e["name"] == "number")
    assert number["provenance"] == ["acme_sales"] and number["label"] == {"und": "Number"}
    assert missing.isError and "acme.ads.Campaign" in missing.content[0].text
    assert json.loads(listed.content[0].text) == {"entities": [
        {"type_name": "acme.core.Company", "label": {"und": "Company"},
         "meaning": "The company that sells: it has customers, products and orders", "cells": [company]}],
        "next": None}
    assert json.loads(raw.content[0].text) == {"roots": [], "cells": [company], "next": None}


@pytest.mark.parametrize("raw", [False, True])
def test_a_root_of_strings_reaches_the_agent_as_a_type_only(raw):
    from proto_db import MemoryStorage
    from proto_db.agent.mcp_server import build_server
    secret = "123-45-6789"
    space = ObjectSpace(MemoryStorage(), modules_mapping=MAPPING)
    try:
        db = space.new_database("acme")
        db.run(lambda tr: tr.install_module("acme_sales"))

        def build(tr):
            tr.set_root_object("ssns", tr.new_list().append_last(secret))
            tr.set_root_object("scalar", secret)
        db.run(build)
        server = build_server(db, raw=raw)
        for tree in ({"from": ["root", "ssns"]}, {"from": ["root", "ssns"], "aggregate": ["count"]},
                     {"from": ["via", ["root", "scalar"], "org"]}):
            with pytest.raises(Exception) as refused:
                asyncio.run(server.call_tool("query", {"tree": tree}))
            message = str(refused.value)
            assert secret not in message and "the query's 'from'" in message and "a str" in message, message
    finally:
        space.close()


def test_a_corrupt_store_reaches_the_agent_by_its_kind_only_over_mcp(monkeypatch):
    from proto_db.agent.mcp_server import build_server
    from tests.unit.test_agent_operations import _corrupt_store
    marker = "SNTNL-corrupt-123-45-6789"
    first, second, db = _corrupt_store(monkeypatch, marker)
    try:
        for raw in (False, True):
            with pytest.raises(Exception) as refused:
                asyncio.run(build_server(db, raw=raw).call_tool("query", {"tree": {"from": ["via", ["cell", "holder"],
                                                                                            "t"]}}))
            message = str(refused.value)
            assert marker not in message and "SNTNL" not in message and "ProtoCorruptionError" in message, message
    finally:
        second.close()
        first.close()


async def _what_the_agent_sees(path: str, *extra: str) -> tuple:
    async with stdio_client(_parameters(path, *extra)) as (read, write):
        async with ClientSession(read, write) as session:
            started = await session.initialize()
            tools = await session.list_tools()
    return (started.serverInfo.name, started.instructions,
            sorted((tool.name, tool.description, json.dumps(tool.inputSchema, sort_keys=True)) for tool in tools.tools))


def test_both_modes_present_the_same_server_to_the_agent(tmp_path):
    """The control arm is told nothing about its arm (Task 12A ruling): the server's name, its instructions and
    every tool's name, description and input schema are the same in catalog and raw mode."""
    path = str(tmp_path / "space")
    space = ObjectSpace(FileStorage(path, create=True), modules_mapping=MAPPING)
    try:
        space.new_database("acme").run(lambda tr: tr.install_module("acme_sales"))
    finally:
        space.close()
    catalog = asyncio.run(_what_the_agent_sees(path))
    raw = asyncio.run(_what_the_agent_sees(path, "--raw"))
    assert catalog[0] == "proto_db" and len(catalog[2]) == 8
    assert raw == catalog


async def _describe_over_stdio(path: str, errlog, *extra: str) -> str:
    async with stdio_client(_parameters(path, *extra), errlog=errlog) as (read, write):
        async with ClientSession(read, write) as session:
            await session.initialize()
            answer = await session.call_tool("describe", {"type_name": "acme.sales.Order"})
    return answer.content[0].text


@pytest.mark.parametrize("log", [False, True])
def test_the_operators_log_never_reaches_the_servers_stderr(tmp_path, log):
    """Final review M4: the operator's log ('proto_db.agent', which keeps original messages) goes nowhere by
    default and to the file ``--log`` names; never to the server's stderr, which the MCP client collects."""
    path = str(tmp_path / "space")
    space = ObjectSpace(FileStorage(path, create=True), modules_mapping=MAPPING)
    try:
        db = space.new_database("acme")
        db.run(lambda tr: tr.install_module("acme_sales"))
    finally:
        space.close()
    # A server whose code for acme_sales differs from the stored catalog: describe fails and is logged.
    rc4 = "tests.unit.semantic_modules.rc4_acme_sales"
    extra = ["--mapping", f"acme_sales={rc4}"] + (["--log", str(tmp_path / "operator.log")] if log else [])
    stderr = tmp_path / "stderr.txt"
    with open(stderr, "w", encoding="utf-8") as errlog:
        answer = asyncio.run(_describe_over_stdio(path, errlog, *extra))
    assert "ProtoValidationError" in answer and "acme.sales" not in answer
    assert "could not open the semantic catalog" not in stderr.read_text(encoding="utf-8")
    if log:
        assert "could not open the semantic catalog" in (tmp_path / "operator.log").read_text(encoding="utf-8")


async def _verified_calls(path: str, vid: str):
    async with stdio_client(_parameters(path)) as (read, write):
        async with ClientSession(read, write) as session:
            await session.initialize()
            listed = await session.call_tool("verified_queries", {"type_name": "acme.sales.Order"})
            bound = await session.call_tool("query", {"tree": {"verified": vid, "parameters": {
                "since": {"date": "2026-06-15"}}}})
            missing = await session.call_tool("query", {"tree": {"verified": vid}})
            wrong = await session.call_tool("query", {"tree": {"verified": vid, "parameters": {"since": "June"}}})
    return listed, bound, missing, wrong


def test_a_parameterised_verified_query_over_stdio(tmp_path):
    """Task 22f, ruling 4: an agent lists a verified query's parameters and binds them in a reference; a missing or
    a wrong-kind value is a tool error that names the parameter and the kind, never the value."""
    from tests.support.semantic_statements import accepted
    from tests.unit.test_agent_operations import _load
    path = str(tmp_path / "space")
    space = ObjectSpace(FileStorage(path, create=True), modules_mapping=MAPPING)
    try:
        db = space.new_database("acme")
        db.run(lambda tr: tr.install_module("acme_sales"))
        company = _load(db)["company"].name
        vid = accepted(db, "verified_query", "acme.sales.Order", {
            "question": "How many orders since a date?", "parameters": {"since": "date"},
            "tree": {"from": ["via", ["cell", company], "orders"], "where": [">=", ["attr", "date"], ["param", "since"]],
                     "aggregate": ["count"]}})
    finally:
        space.close()
    listed, bound, missing, wrong = asyncio.run(_verified_calls(path, vid))
    [query] = json.loads(listed.content[0].text)
    assert query["id"] == vid and query["parameters"] == {"since": "date"}
    assert not bound.isError and json.loads(bound.content[0].text)["rows"] == [{"count": 2}]
    assert missing.isError and "needs the parameters ['since']" in missing.content[0].text
    assert wrong.isError and "'since' takes a value of the kind 'date'" in wrong.content[0].text
    assert "June" not in wrong.content[0].text


async def _empty_calls(path: str, vid: str):
    async with stdio_client(_parameters(path)) as (read, write):
        async with ClientSession(read, write) as session:
            await session.initialize()
            return [await session.call_tool("query", {"tree": {"verified": vid, "parameters": {"name": name}}})
                    for name in ("widget", "nothing")]


def test_a_verified_query_whose_parameter_matches_nothing_answers_a_decimal_over_stdio(tmp_path):
    """Task 22g, ruling 3 (D89): a decimal sum over no member is the decimal 0, a JSON string as every decimal, never
    the bare number 0."""
    from tests.support.semantic_statements import accepted
    from tests.unit.test_agent_operations import _load
    path = str(tmp_path / "space")
    space = ObjectSpace(FileStorage(path, create=True), modules_mapping=MAPPING)
    try:
        db = space.new_database("acme")
        db.run(lambda tr: tr.install_module("acme_sales"))
        company = _load(db)["company"].name
        vid = accepted(db, "verified_query", "acme.catalog.Product", {
            "question": "What is the list price of the products of a name?", "parameters": {"name": "str"},
            "tree": {"from": ["via", ["cell", company], "products"], "where": ["==", ["attr", "name"], ["param", "name"]],
                     "aggregate": ["sum", ["attr", "list_price"]]}})
    finally:
        space.close()
    found, empty = asyncio.run(_empty_calls(path, vid))
    assert not found.isError and json.loads(found.content[0].text)["rows"] == [{"sum": "10"}]
    assert not empty.isError and json.loads(empty.content[0].text)["rows"] == [{"sum": "0"}]


# -- Task 22h, ruling 6: a live server follows a module another process installs -------------------------------------

_NOTE = {"kind": "definition", "subject": "acme.sales.Order", "value": {"en": "A customer's order"}}


async def _calls_around_an_install(path: str, install, *extra: str) -> list:
    """One server session kept open: a proposal, then ``install()`` (another handle on the space installs a module),
    then describe, a query and a proposal again; each answer's text, prefixed with ERROR when the tool failed."""
    async with stdio_client(_parameters(path, *extra)) as (read, write):
        async with ClientSession(read, write) as session:
            await session.initialize()
            answers = [await session.call_tool("propose", {"statement": _NOTE})]
            install()
            for call in (("describe", {"type_name": "acme.sales.Order"}),
                         ("query", {"tree": {"from": ["extent", "acme.sales.Order"], "aggregate": ["count"]}}),
                         ("propose", {"statement": _NOTE})):
                answers.append(await session.call_tool(*call))
    return [("ERROR " if answer.isError else "") + answer.content[0].text
            + ("".join(f"\nREFUSAL {block.text}" for block in answer.content[1:]) if answer.isError else "")
            for answer in answers]


def _space_with_orders(tmp_path) -> str:
    from tests.unit.test_agent_operations import _load
    path = str(tmp_path / "space")
    space = ObjectSpace(FileStorage(path, create=True), modules_mapping=MAPPING)
    try:
        db = space.new_database("acme")
        db.run(lambda tr: tr.install_module("acme_sales"))
        _load(db)
    finally:
        space.close()
    return path


def _installer(path: str):
    """Install ``acme_delivery`` through a second handle on the space, as the application's process would."""
    def install():
        app = ObjectSpace(FileStorage(path, create=True), modules_mapping=MAPPING)
        try:
            app.open_database("acme").run(lambda tr: tr.install_module("acme_delivery"),
                                          attribution={"agent": "crm-app"})
        finally:
            app.close()
    return install


def test_a_live_server_keeps_proposing_after_another_process_installs_a_module(tmp_path):
    path = _space_with_orders(tmp_path)
    before, described, counted, after = asyncio.run(_calls_around_an_install(
        path, _installer(path), "--mapping", f"acme_delivery={MAPPING['acme_delivery']}"))
    assert not before.startswith("ERROR") and not after.startswith("ERROR"), after
    assert json.loads(after)["id"].startswith("stmt#")
    assert "acme_delivery" in described                      # the catalog of the version read, at once
    assert json.loads(counted)["rows"] == [{"count": 4}]


def test_a_live_server_that_cannot_load_a_new_module_tells_the_agent_what_to_do(tmp_path):
    path = _space_with_orders(tmp_path)
    before, described, counted, after = asyncio.run(_calls_around_an_install(path, _installer(path)))
    assert not before.startswith("ERROR")
    for answer in (described, counted, after):
        assert answer.startswith("ERROR") and "operator" in answer and "acme_delivery" in answer, answer
        assert "reload_registry" not in answer, answer
        refusal = json.loads(answer.partition("\nREFUSAL ")[2])      # D113: the shape beside the text
        assert refusal["code"] == "server.modules_unavailable" and refusal["retry"] == "later"


# -- Task 22i: history, describe as of a version (D95) ----------------------------------------------------------------

async def _history_calls(path: str, statement: str) -> tuple:
    async with stdio_client(_parameters(path)) as (read, write):
        async with ClientSession(read, write) as session:
            await session.initialize()
            meaning = await session.call_tool("history", {"subject": "acme.sales.Customer"})
            personal = await session.call_tool("history", {"subject": "acme.sales.Customer.name"})
            chain = await session.call_tool("history", {"subject": statement})
            number = json.loads(meaning.content[0].text)["statements"][0]["version"]["number"]
            old = await session.call_tool("describe", {"type_name": "acme.sales.Customer", "as_of": number})
            now = await session.call_tool("describe", {"type_name": "acme.sales.Customer"})
            value = await session.call_tool("history", {"subject": "acme.sales.Order.state=open"})
    return meaning, personal, chain, old, now, value


def test_history_and_describe_as_of_over_stdio(tmp_path):
    """Task 22i (D95): who changed a definition and why, over the real server; a statement about a personal attribute
    keeps its status and attribution and loses its content; describe reads the model as of a statement's version."""
    from tests.support.semantic_statements import MEANING
    path = str(tmp_path / "space")
    space = ObjectSpace(FileStorage(path, create=True), modules_mapping=MAPPING)
    try:
        db = space.new_database("acme")
        db.run(lambda tr: tr.install_module("acme_sales"))
        proposal = db.run(lambda tr: semantic(tr).propose("definition", "acme.sales.Customer", {"en": MEANING},
                                                          reason="finance asked"),
                          attribution={"agent": "mcp-agent", "on_behalf_of": "dana", "activity": "propose"})
        db.run(lambda tr: semantic(tr).accept(proposal, reason="agreed"), attribution={"agent": "carla"})
        secret = db.run(lambda tr: semantic(tr).propose("example", "acme.sales.Customer.name",
                                                        {"en": "Bob Marley"}), attribution={"agent": "carla"})
    finally:
        space.close()
    meaning, personal, chain, old, now, value = asyncio.run(_history_calls(path, proposal))
    entries = json.loads(meaning.content[0].text)["statements"]
    assert [(e["status"], e["attribution"]["agent"], e["reason"]) for e in entries] == [
        ("proposed", "mcp-agent", "finance asked"), ("accepted", "carla", "agreed")]
    assert entries[0]["attribution"]["on_behalf_of"] == "dana" and entries[1]["value"] == {"en": MEANING}
    [redacted] = json.loads(personal.content[0].text)["statements"]
    assert redacted["id"] == secret and redacted["redacted"]["reads"]["sensitivity"] == "personal"
    assert "Bob" not in personal.content[0].text and "value" not in redacted
    assert [e["id"] for e in json.loads(chain.content[0].text)["statements"]][0] == proposal
    assert json.loads(old.content[0].text)["meaning"] != MEANING == json.loads(now.content[0].text)["meaning"]
    assert json.loads(old.content[0].text)["version"]["number"] == entries[0]["version"]["number"]
    assert value.isError and "history of the attribute" in value.content[0].text


# -- Task 22i: the trust of an answer (D96) and value grounding (D97) --------------------------------------------------

async def _trust_calls(path: str, vid: str, tree: dict) -> tuple:
    answers = []
    for extra in ((), ("--checked",)):
        async with stdio_client(_parameters(path, *extra)) as (read, write):
            async with ClientSession(read, write) as session:
                await session.initialize()
                answers.append(await session.call_tool("query", {"tree": tree}))
                answers.append(await session.call_tool("query", {"tree": {"verified": vid}}))
                answers.append(await session.call_tool("query", {"tree": {**tree, "trust": {"basis": "verified"}}}))
                answers.append(await session.call_tool("check_answerable", {"terms": ["order", "Cancelled", "late"]}))
    async with stdio_client(_parameters(path, "--baseline")) as (read, write):
        async with ClientSession(read, write) as session:
            await session.initialize()
            answers.append(await session.call_tool("query", {"tree": tree}))
            answers.append(await session.call_tool("check_answerable", {"terms": ["Cancelled"]}))
    return tuple(answers)


def test_trust_and_grounding_over_stdio(tmp_path):
    """Task 22i (D96, D97): the server states how each answer was produced (unchecked without --checked, checked with
    it, verified for a verified query, whoever verified it), a caller cannot state it, and a declared value grounds a
    word; the baseline offers neither."""
    from tests.support.semantic_statements import accepted
    from tests.unit.test_agent_operations import _load
    path = str(tmp_path / "space")
    space = ObjectSpace(FileStorage(path, create=True), modules_mapping=MAPPING)
    try:
        db = space.new_database("acme")
        db.run(lambda tr: tr.install_module("acme_sales"))
        company = _load(db)["company"].name
        tree = {"from": ["via", ["cell", company], "orders"], "aggregate": ["count"]}
        vid = accepted(db, "verified_query", "acme.sales.Order", {"question": "How many orders?", "tree": tree},
                       attribution={"agent": "carla"})
    finally:
        space.close()
    (plain, verified, forged, words, checked, checked_verified, _, _, baseline, baseline_words) = asyncio.run(
        _trust_calls(path, vid, tree))
    trust = lambda answer: json.loads(answer.content[0].text)["trust"]
    assert trust(plain) == {"basis": "unchecked"} and trust(checked) == {"basis": "checked"}
    for answer in (verified, checked_verified):
        assert trust(answer)["basis"] == "verified" and trust(answer)["verified_query"] == vid
        assert trust(answer)["verified_by"] == {"agent": "carla"} and trust(answer)["verified_in"]["number"] > 0
    assert forged.isError and "trust" in forged.content[0].text
    grounded = json.loads(words.content[0].text)
    assert grounded["grounded"] == {"Cancelled": [{"kind": "value", "type_name": "acme.sales.Order", "name": "state",
                                                   "value": "cancelled", "values_enforced": False}]}
    assert grounded["unmatched"] == ["late"] and grounded["answerable"] is False
    assert "trust" not in json.loads(baseline.content[0].text)
    assert "grounded" not in json.loads(baseline_words.content[0].text)
