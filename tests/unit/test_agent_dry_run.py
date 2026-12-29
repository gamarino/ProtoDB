"""``dry_run`` on the agent's ``propose`` (W3 of the agent-ready system of record, step 2; D137).

Catches: a dry proposal that stores a statement or publishes a version; a dry proposal whose refusal differs from the
real call's on the same snapshot (an invalid statement, the open-proposal limit); an answer that does not name the
version it read; a dry run's refusal served to a scoped caller with what its scope does not read (W1); the argument
missing from the surface table or from the MCP tool.

Red first: ``test_a_planted_unscoped_refusal_is_seen`` serves the dry run's refusal without the caller's scope and
sees the out-of-slice entity and values reach the answer.
"""
from __future__ import annotations

import asyncio
import json
import os
import sys
from decimal import Decimal

import pytest

from proto_db import MemoryStorage, ObjectSpace
from proto_db.agent import operations, surface
from proto_db.errors import ProtoConstraintError, ProtoValidationError
from proto_db.refusals import refused
from proto_db.semantic import scopes, semantic
from tests.unit.semantic_modules import MAPPING

pytestmark = [pytest.mark.timeout(180)]

TUTORIAL = os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))),
                        "examples", "tutorial")
AGENT = {"agent": "claude", "on_behalf_of": "carla", "activity": "propose"}
DEFINITION = {"kind": "definition", "subject": "erp.Opportunity", "value": {"en": "A possible sale"}}


@pytest.fixture(autouse=True)
def tutorial_on_path():
    added = TUTORIAL not in sys.path
    if added:
        sys.path.insert(0, TUTORIAL)
    yield
    if added:
        sys.path.remove(TUTORIAL)


@pytest.fixture
def erp():
    """The ERP of chapter 16: Ann's and Bob's deals, and an assistant bound to Ann's."""
    space = ObjectSpace(MemoryStorage(), modules_mapping=MAPPING)
    try:
        db = space.new_database("erp")
        for name in ("erp_model", "erp_sales", "erp_scopes"):
            db.run(lambda tr, name=name: tr.install_module(name))

        def load(tr):
            s = semantic(tr)
            ann = s.create("erp.User", login="ann", name="Ann Lee")
            bob = s.create("erp.User", login="bob", name="Bob Ruiz")
            pat = s.create("erp.Person", name="Pat Doe", company="Globex")
            deals = [s.create("erp.Opportunity", number=n, title=f"deal {n}", amount=Decimal(100), owner=owner,
                              contact=pat) for n, owner in ((1, ann), (2, bob))]
            sales = scopes.create_role(s, "sales", ["erp.Opportunity", "erp.User", "erp.Person"])
            assistant = scopes.create_principal(s, "ann-assistant", kind="agent", roles=[sales],
                                                bindings={"owner": [ann]})
            return {"deals": deals, "assistant": assistant}
        cells = db.run(load, attribution={"agent": "loader"})
        yield db, cells
    finally:
        space.close()


def _newest(db) -> int:
    return db.history()[0].version


def _statements(db) -> list:
    tr = db.new_transaction()
    try:
        return sorted(item["id"] for item in semantic(tr)._statement_items()[0])
    finally:
        tr.abort()


def _real_refusal(db, statement, **options) -> dict:
    with pytest.raises(Exception) as caught:
        operations.propose(db, statement, attribution=AGENT, **options)
    return operations.refusal(caught.value, db=db, principal=options.get("principal"))


def test_a_dry_proposal_writes_nothing_and_names_the_version_it_read(erp):
    db, _ = erp
    version, stored = _newest(db), _statements(db)
    answer = operations.propose(db, DEFINITION, attribution=AGENT, dry_run=True)
    assert answer == {"dry_run": True, "version": answer["version"], "refusal": None}
    assert answer["version"]["number"] == version and db.snapshot_at(
        operations.snapshot_of(db, answer["version"]["ref"]).ref).version == version
    assert _newest(db) == version and _statements(db) == stored
    real = operations.propose(db, DEFINITION, attribution=AGENT)
    assert _newest(db) == version + 1 and _statements(db) == sorted([*stored, real["id"]])


@pytest.mark.parametrize("statement", [
    {"kind": "definition", "subject": "erp.Opportunity"},
    {"kind": "definition", "subject": "erp.Opportunity", "value": {"en": "x"}, "status": "accepted"},
    {"kind": "definition", "subject": "erp.Nothing", "value": {"en": "x"}},
    {"kind": "no_such_kind", "subject": "erp.Opportunity", "value": "x"},
], ids=["missing value", "a status", "unknown subject", "unknown kind"])
def test_a_dry_proposal_is_refused_as_the_real_one(erp, statement):
    db, _ = erp
    answer = operations.propose(db, statement, attribution=AGENT, dry_run=True)
    assert answer["refusal"] is not None
    assert answer["refusal"] == _real_refusal(db, statement)


def test_the_open_proposal_limit_is_counted_as_for_the_real_call(erp):
    db, _ = erp
    assert operations.propose(db, DEFINITION, attribution=AGENT, max_open=1, dry_run=True)["refusal"] is None
    operations.propose(db, DEFINITION, attribution=AGENT, max_open=1)
    answer = operations.propose(db, DEFINITION, attribution=AGENT, max_open=1, dry_run=True)
    assert answer["refusal"]["code"] == "proposal.limit"
    assert answer["refusal"] == _real_refusal(db, DEFINITION, max_open=1)


def test_a_dry_proposal_of_a_principal_answers_as_its_real_one(erp):
    db, cells = erp
    principal = cells["assistant"]
    answer = operations.propose(db, DEFINITION, attribution=AGENT, dry_run=True, principal=principal)
    assert answer["refusal"] is None and _newest(db) == answer["version"]["number"]
    bad = {"kind": "definition", "subject": "erp.Nothing", "value": {"en": "x"}}
    assert operations.propose(db, bad, attribution=AGENT, dry_run=True, principal=principal)["refusal"] == \
        _real_refusal(db, bad, principal=principal)


def _refused_on(monkeypatch, deal):
    """Make the proposal's write refused by a declared rule that names ``deal`` and a value it read."""
    def refusing(tr, statement, attribution, max_open):
        raise refused(ProtoConstraintError("The deal breaks the rule", constraint="erp.Opportunity.planted",
                                           entity=deal.name, values={"amount": Decimal(100)}), "rule.invariant")
    monkeypatch.setattr(operations, "_proposed", refusing)


def test_a_scoped_dry_run_names_nothing_out_of_the_slice(erp, monkeypatch):
    db, cells = erp
    ann_deal, bob_deal = cells["deals"]
    principal = cells["assistant"]
    _refused_on(monkeypatch, bob_deal)
    hidden = operations.propose(db, DEFINITION, attribution=AGENT, dry_run=True, principal=principal)["refusal"]
    assert hidden["code"] == "rule.invariant" and hidden["entity"] is None and hidden["values"] is None
    assert bob_deal.name not in json.dumps(hidden)
    _refused_on(monkeypatch, ann_deal)
    shown = operations.propose(db, DEFINITION, attribution=AGENT, dry_run=True, principal=principal)["refusal"]
    assert shown["entity"] == ann_deal.name and shown["values"] == {"amount": "100"}
    unscoped = operations.propose(db, DEFINITION, attribution=AGENT, dry_run=True)["refusal"]
    assert unscoped["entity"] == ann_deal.name


def test_a_planted_unscoped_refusal_is_seen(erp, monkeypatch):
    db, cells = erp
    _refused_on(monkeypatch, cells["deals"][1])
    served = operations.refusal
    monkeypatch.setattr(operations, "refusal", lambda error, *, db=None, principal=None: served(error))
    leaked = operations.propose(db, DEFINITION, attribution=AGENT, dry_run=True,
                                principal=cells["assistant"])["refusal"]
    assert leaked["entity"] == cells["deals"][1].name


def test_dry_run_is_a_boolean(erp):
    db, _ = erp
    with pytest.raises(ProtoValidationError, match="dry_run is true or false") as caught:
        operations.propose(db, DEFINITION, attribution=AGENT, dry_run="yes")
    assert operations.refusal(caught.value)["code"] == "argument.invalid"


def test_the_argument_and_the_answer_are_classified():
    assert surface.TOOLS["propose"]["arguments"]["dry_run"] == surface.MODEL
    answer = surface.TOOLS["propose"]["answer"]
    assert answer["dry_run"] == answer["version"] == surface.MODEL and answer["refusal"] is surface.REFUSAL


def _call(db, arguments):
    pytest.importorskip("mcp")
    from mcp.shared.memory import create_connected_server_and_client_session
    from proto_db.agent.mcp_server import build_server
    server = build_server(db)

    async def call():
        async with create_connected_server_and_client_session(server._mcp_server) as client:
            tools = {tool.name: tool for tool in (await client.list_tools()).tools}
            return tools, await client.call_tool("propose", arguments)
    return asyncio.run(call())


def test_the_mcp_tool_takes_dry_run(erp):
    db, _ = erp
    version, stored = _newest(db), _statements(db)
    tools, result = _call(db, {"statement": DEFINITION, "dry_run": True})
    assert "dry_run" in tools["propose"].inputSchema["properties"] and "dry_run" in tools["propose"].description
    answer = json.loads(result.content[0].text)
    assert not result.isError and answer["dry_run"] is True and answer["refusal"] is None
    assert answer["version"]["number"] == version and _newest(db) == version and _statements(db) == stored
    _, result = _call(db, {"statement": {"kind": "definition", "subject": "erp.Nothing", "value": {"en": "x"}},
                           "dry_run": True})
    assert not result.isError and json.loads(result.content[0].text)["refusal"]["code"] == "proposal.invalid"
