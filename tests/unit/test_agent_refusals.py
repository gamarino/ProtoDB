"""Refusals an agent can act on (W2 of the agent-ready system of record; D113).

Catches: a refusal of the agent interface without a named code, a hint and a retry; a raise of the agent boundary
that names no code (a new check added without one); a code used in the source that the table does not hold, or a
table code nothing raises; a declared rule's refusal (``ProtoConstraintError``) raised without its rule's code; a
hint built from stored values; the content-free guarantee of the boundary weakened (a corruption's message, or an
entity or values, reaching the agent through the new shape); the shape missing from an MCP tool error, or a second
content block added to the experiment's baseline interface; the MCP error text changed.

Red first: the planted tests run the static checks over planted source (an uncoded raise, an unknown code, an
uncoded ProtoConstraintError) and see them fail; they stay in the suite.
"""
from __future__ import annotations

import ast
import asyncio
import json
import re
from datetime import date
from decimal import Decimal
from pathlib import Path

import pytest

from proto_db import refusals
from proto_db.agent import operations
from proto_db.errors import (ProtoConflictError, ProtoConstraintError, ProtoCorruptionError, ProtoNotAuthorizedError,
                             ProtoNotSupportedError, ProtoValidationError)
from proto_db.refusals import REFUSALS, RETRIES, refusal
from proto_db.semantic import scopes, semantic
from proto_db.storage.memory import MemoryStorage
from proto_db.values import MutableObject
from proto_db.transactions import ObjectSpace
from tests.unit.semantic_modules import MAPPING
from tests.unit.test_agent_operations import CUSTOMER, ORDER, _load

pytestmark = [pytest.mark.timeout(120)]

REPO = Path(__file__).resolve().parents[2]
PACKAGE = REPO / "proto_db"
#: The modules of the agent boundary: every raise in them names its code.
BOUNDARY = [PACKAGE / "agent" / "operations.py", PACKAGE / "agent" / "mcp_server.py", PACKAGE / "agent" / "http.py"]
SHAPE = {"code", "rule", "field", "message", "hint", "entity", "values", "retry"}


# -- the table ------------------------------------------------------------------------------------------------------

def test_every_code_has_a_hint_and_a_retry():
    for code, entry in REFUSALS.items():
        assert re.fullmatch(r"[a-z_]+\.[a-z_]+", code), code
        assert not code.startswith(refusals.RESERVED_PREFIXES), code
        assert entry.retry in RETRIES, code
        assert entry.hint.strip() and entry.hint.endswith("."), code
        assert "{" not in entry.hint.replace('{"', "").replace("{\\", ""), code   # fixed text, never a template


def test_refused_takes_only_a_catalogued_code():
    with pytest.raises(ValueError, match="not a code"):
        refusals.refused(ProtoValidationError("x"), "query.no_such_code")


# -- the static checks: every raise of the agent boundary is coded --------------------------------------------------

def _coded_call(node) -> str | None:
    """The literal code of ``refused(error, "code", ...)`` or ``_refuse("code", ...)``, else ``None``."""
    if not isinstance(node, ast.Call) or not isinstance(node.func, ast.Name):
        return None
    position = {"refused": 1, "_refuse": 0}.get(node.func.id)
    if position is None or len(node.args) <= position:
        return None
    code = node.args[position]
    return code.value if isinstance(code, ast.Constant) and isinstance(code.value, str) else "<not a literal>"


def uncoded_raises(source: str, name: str = "<source>") -> list:
    """The raises of ``source`` that name no code: a raise of a new exception not built by ``refused`` or
    ``_refuse``, or of a name that the enclosing function did not assign from one of them, ``_content_free`` or
    ``_coded``.  A bare ``raise`` (a re-raise of what a handler caught) passes."""
    tree = ast.parse(source)
    out = []
    for function in [node for node in ast.walk(tree) if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))] \
            + [tree]:
        assigned = set()
        for node in ast.walk(function):
            if isinstance(node, ast.Assign) and isinstance(node.value, ast.Call) \
                    and isinstance(node.value.func, ast.Name) \
                    and node.value.func.id in ("refused", "_refuse", "_content_free", "_coded"):
                assigned.update(target.id for target in node.targets if isinstance(target, ast.Name))
        for node in ast.walk(function):
            if not isinstance(node, ast.Raise) or node.exc is None:
                continue
            if _coded_call(node.exc) is not None:
                continue
            if isinstance(node.exc, ast.Name) and node.exc.id in assigned:
                continue
            out.append(f"{name}:{node.lineno}")
    return sorted(set(out))


def test_every_raise_of_the_agent_boundary_names_its_code():
    for path in BOUNDARY:
        assert uncoded_raises(path.read_text(encoding="utf-8"), path.name) == []


def test_a_planted_uncoded_raise_is_found():
    planted = ("def check(limit):\n"
               "    if limit < 1:\n"
               "        raise ProtoValidationError('limit is positive')\n"
               "    error = ProtoValidationError('x')\n"
               "    raise error\n")
    assert uncoded_raises(planted) == ["<source>:3", "<source>:5"]
    coded = ("def check(limit):\n"
             "    if limit < 1:\n"
             "        raise _refuse('argument.invalid', 'limit is positive')\n"
             "    error = _content_free(ValueError(), 'op')\n"
             "    raise error from None\n")
    assert uncoded_raises(coded) == []


def _codes_in(path: Path) -> list:
    return [code for node in ast.walk(ast.parse(path.read_text(encoding="utf-8")))
            for code in (_coded_call(node),) if code is not None]


def test_every_code_the_source_raises_is_in_the_table_and_every_table_code_is_raised():
    used: set = set()
    for path in sorted(PACKAGE.rglob("*.py")):
        if path.name == "refusals.py" and path.parent == PACKAGE:
            continue
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for code in _codes_in(path):
            assert code in REFUSALS or code == "<not a literal>", f"{path}: {code}"
        used |= {node.value for node in ast.walk(tree)
                 if isinstance(node, ast.Constant) and isinstance(node.value, str) and node.value in REFUSALS}
    # What the table module itself names: the codes by kind and the fallback.
    named = {code for _, code in refusals._BY_KIND} | {"internal.error", refusals.FALLBACK}
    assert set(REFUSALS) - used - named == set()


def uncoded_constraint_errors(source: str, name: str = "<source>") -> list:
    """The ``ProtoConstraintError(...)`` calls of ``source`` that are not the error ``refused`` marks."""
    tree = ast.parse(source)
    wrapped = {id(node.args[0]) for node in ast.walk(tree)
               if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == "refused"
               and node.args}
    return [f"{name}:{node.lineno}" for node in ast.walk(tree)
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
            and node.func.id == "ProtoConstraintError" and id(node) not in wrapped]


def test_every_declared_rule_refusal_names_its_rule_code():
    for path in sorted(PACKAGE.rglob("*.py")):
        assert uncoded_constraint_errors(path.read_text(encoding="utf-8"), str(path.relative_to(REPO))) == []


def test_a_planted_uncoded_constraint_error_is_found():
    planted = ("raise refused(ProtoConstraintError('a'), 'rule.invariant')\n"
               "raise ProtoConstraintError('b')\n")
    assert uncoded_constraint_errors(planted) == ["<source>:2"]


# -- the shape ------------------------------------------------------------------------------------------------------

def test_an_evaluation_failure_keeps_its_message_and_gets_the_fallback_code():
    shape = refusal(ProtoValidationError("The limit is 3"))
    assert set(shape) == SHAPE
    assert shape["code"] == refusals.FALLBACK and shape["message"] == "The limit is 3"
    assert shape["hint"] == REFUSALS[refusals.FALLBACK].hint and shape["retry"] == "after_change"


def test_a_declared_rule_refusal_names_the_rule_its_entity_and_values():
    error = refusals.refused(ProtoConstraintError("over", constraint="acme.sales.Customer.limit", entity="c#1",
                                                  values={"committed": Decimal("5")}), "rule.invariant",
                             hint="Lower the order")
    shape = refusal(error)
    assert shape["code"] == "rule.invariant" and shape["rule"] == "acme.sales.Customer.limit"
    assert shape["entity"] == "c#1" and shape["values"] == {"committed": Decimal("5")}
    assert shape["hint"] == "Lower the order"                       # the rule's declared hint wins


def test_a_content_free_failure_names_its_kind_and_withholds_everything_else():
    for error, code in ((ProtoCorruptionError("bytes 0xdeadbeef of Customer 'Ann'"), "store.corrupt"),
                        (OSError("disk /secret full"), "store.unavailable"),
                        (ProtoConflictError("unit Ann"), "store.conflict"),
                        (ProtoNotAuthorizedError("key ABC"), "store.credentials_refused"),
                        (RuntimeError("Ann"), "internal.error")):
        withheld = operations._content_free(error, "query")
        shape = refusal(withheld, withheld=True)
        assert shape["code"] == code, error
        assert "Ann" not in json.dumps(shape) and "deadbeef" not in json.dumps(shape) and "ABC" not in shape["message"]
        assert shape["entity"] is None and shape["values"] is None
        assert shape["code"] != "scope.not_authorized"


# -- every refusal of the agent interface, through the boundary ----------------------------------------------------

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
    _load(database)
    return database


def _verified(db) -> str:
    value = {"question": "How many orders?", "tree": {"from": ["extent", ORDER], "aggregate": ["count"]}}
    sid = db.run(lambda tr: semantic(tr).propose("verified_query", "acme_sales:orders", value),
                 attribution={"agent": "analyst"})
    return db.run(lambda tr: semantic(tr).accept(sid), attribution={"agent": "carla"})


def _failing(monkeypatch, error):
    """Make the catalog of every operation fail with ``error`` (a failure that is not the caller's)."""
    def fail(self):
        raise error
    monkeypatch.setattr("proto_db.semantic.session.SemanticSession.catalog", fail)


def _over_budget(db):
    """A query over a budget of one record visited (D123)."""
    from proto_db.semantic.budget import evaluation_budget
    with evaluation_budget(records=1):
        return operations.query(db, {"from": ["extent", ORDER], "aggregate": ["count"]})


#: One call per code of the agent interface: ``(code, call(db, monkeypatch))``.
SCENARIOS = {
    "argument.invalid": lambda db, mp: operations.list_entities(db, limit=0),
    "argument.cursor_invalid": lambda db, mp: operations.list_entities(db, after="not a token"),
    "argument.version_unknown": lambda db, mp: operations.describe(db, ORDER, as_of=999),
    "argument.typed_value": lambda db, mp: operations.from_json({"date": "June"}),
    "argument.instant_invalid": lambda db, mp: operations.query(db, {"from": ["extent", ORDER], "valid_at": "June"}),
    "mode.not_available": lambda db, mp: operations.history(db, ORDER, raw=True),
    "model.unknown_type": lambda db, mp: operations.describe(db, "acme.sales.Invoice"),
    "model.unknown_subject": lambda db, mp: operations.history(db, "acme.sales.Invoice.total"),
    "history.value_subject": lambda db, mp: operations.history(db, f"{ORDER}.state=open"),
    "query.malformed": lambda db, mp: operations.query(db, {"from": 3}),
    "query.unknown_attribute": lambda db, mp: operations.query(
        db, {"from": ["extent", ORDER], "where": ["==", ["attr", "colour"], ["const", "red"]]}),
    "query.many_step": lambda db, mp: operations.query(
        db, {"from": ["extent", ORDER], "where": [">", ["attr", "lines", "price"], ["const", Decimal("1")]]}),
    "query.wrong_kind": lambda db, mp: operations.query(
        db, {"from": ["extent", ORDER], "where": ["==", ["attr", "date"], ["const", "June"]]}),
    "query.withheld": lambda db, mp: operations.query(
        db, {"from": ["extent", CUSTOMER], "where": ["==", ["attr", "name"], ["const", "Ann"]]}),
    "query.unknown_origin": lambda db, mp: operations.query(db, {"from": ["root", "orders"]}),
    "query.reserved_root": lambda db, mp: operations.query(db, {"from": ["root", "__semanticCatalog"]}, raw=True),
    "query.invalid": lambda db, mp: (  # an engine refusal no finer code names: the operation's own code
        mp.setattr(operations, "refuse_before_reading", lambda *a, **k: (_ for _ in ()).throw(
            ProtoValidationError("the query part 'where' asks for what the model does not allow"))),
        operations.query(db, {"from": ["extent", ORDER], "aggregate": ["count"]})),
    "verified_query.unknown": lambda db, mp: operations.query(db, {"verified": "stmt#0"}),
    "verified_query.parameters": lambda db, mp: operations.query(db, {"verified": _verified(db),
                                                                      "parameters": {"since": 1}}),
    "proposal.invalid": lambda db, mp: operations.propose(db, {"kind": "definition", "subject": ORDER},
                                                          attribution={"agent": "a"}),
    "proposal.field_not_allowed": lambda db, mp: operations.propose(
        db, {"kind": "definition", "subject": ORDER, "value": {"en": "x"}, "status": "accepted"},
        attribution={"agent": "a"}),
    "proposal.limit": lambda db, mp: [operations.propose(
        db, {"kind": "definition", "subject": ORDER, "value": {"en": f"An order {n}"}}, attribution={"agent": "a"},
        max_open=1) for n in range(2)],
    "proposal.unknown": lambda db, mp: operations.impact(db, "stmt#" + "0" * 32),
    "catalog.mismatch": lambda db, mp: (_failing(mp, ProtoValidationError("stored Ann")),
                                        operations.describe(db, ORDER)),
    "store.corrupt": lambda db, mp: (_failing(mp, ProtoCorruptionError("bytes of Ann")), operations.describe(db, ORDER)),
    "store.unavailable": lambda db, mp: (_failing(mp, OSError("/var/Ann")), operations.describe(db, ORDER)),
    "store.credentials_refused": lambda db, mp: (_failing(mp, ProtoNotAuthorizedError("Ann's key")),
                                                 operations.describe(db, ORDER)),
    "store.conflict": lambda db, mp: (_failing(mp, ProtoConflictError("Ann")), operations.describe(db, ORDER)),
    "store.not_supported": lambda db, mp: (
        mp.setattr(operations, "checked_stored_model", lambda *a: (_ for _ in ()).throw(
            ProtoNotSupportedError("The stored catalog uses a feature this revision does not read"))),
        operations.query(db, {"from": ["root", "x"]}, raw=True)),
    "internal.error": lambda db, mp: (_failing(mp, RuntimeError("Ann")), operations.describe(db, ORDER)),
    "scope.raw_refused": lambda db, mp: operations.query(db, {"from": ["root", "x"]}, raw=True,
                                                         principal=MutableObject("proto.Principal#" + "0" * 32)),
    "scope.unknown_principal": lambda db, mp: operations.describe(
        db, ORDER, principal=MutableObject("proto.Principal#" + "0" * 32)),
    "scope.unauthenticated": lambda db, mp: scopes.authenticate(db, "key-0", "not the secret"),
    "budget.exceeded": lambda db, mp: _over_budget(db),
    "intent.principal_required": lambda db, mp: operations.apply_intent(db, ORDER + "#" + "0" * 32, "confirm"),
    "evaluation.failed": lambda db, mp: (
        mp.setattr("proto_db.semantic.session.SemanticSession.describe",
                   lambda self, *a, **k: (_ for _ in ()).throw(TypeError("Ann is 42"))),
        operations.describe(db, ORDER)),
}

#: The codes no agent call reaches in this step, with where they are shown: declared rules and migrations are
#: refused to writes, which an agent does not make (step 2 opens them through intents); the server's own codes are
#: shown through the MCP server; the fallback is the library's.
NOT_AN_AGENT_CALL = {code for code in REFUSALS if code.startswith(("rule.", "migration."))} | {
    "tool.unknown", "server.modules_unavailable", refusals.FALLBACK}
#: The agent codes shown by a test beside the fixture they need.
SHOWN_ELSEWHERE = {"query.undeclared_value": "test_semantic_diagnostics.py (an enforced enumeration)",
                   # Refusals of the library's scoped session and of a transaction's principal (D116, D117): no agent
                   # call writes through a scoped session or sets an attribution's authenticated fields.
                   "scope.read_only": "test_semantic_scopes.py (a write through a scoped session)",
                   "scope.unscoped_only": "test_semantic_scopes.py (the reports of a scoped session)",
                   "scope.principal_mismatch": "test_semantic_scopes.py (two principals on one transaction)",
                   "attribution.authenticated_field": "test_semantic_scopes.py (a caller setting principal)",
                   # What the server limits beside the evaluation (D123), and the read-only storage (D124).
                   "budget.request_too_large": "test_agent_http.py (arguments over the server's size)",
                   "budget.rate_exceeded": "test_agent_http.py (calls over a key's rate)",
                   "store.read_only": "test_file_storage_read_only.py (every write path of a read-only storage)",
                   # Intents applied as a principal, requests and idempotency keys (W4; D139 to D141): they need a
                   # scoped principal whose roles open intents, and a module that declares agent modes.
                   **{code: "test_semantic_acting.py (intents, requests and idempotency keys)"
                      for code in REFUSALS if code.startswith("intent.") and code != "intent.principal_required"}}


def test_every_code_is_reached_by_an_agent_call_or_said_why_not():
    assert set(SCENARIOS) | NOT_AN_AGENT_CALL | set(SHOWN_ELSEWHERE) == set(REFUSALS)
    assert not set(SCENARIOS) & NOT_AN_AGENT_CALL


@pytest.mark.parametrize("code", sorted(SCENARIOS))
def test_each_refusal_of_the_agent_interface_carries_its_code_and_hint(db, monkeypatch, code):
    with pytest.raises(Exception) as caught:
        SCENARIOS[code](db, monkeypatch)
    shape = operations.refusal(caught.value)
    assert set(shape) == SHAPE
    assert shape["code"] == code, (shape, caught.value)
    assert shape["hint"] == REFUSALS[code].hint and shape["retry"] == REFUSALS[code].retry
    json.dumps(shape)                                               # JSON-ready
    assert "Ann" not in json.dumps(shape)                           # no stored value, through any field


def test_a_withheld_attribute_names_the_field_and_retries_never(db):
    with pytest.raises(ProtoValidationError) as caught:
        SCENARIOS["query.withheld"](db, None)
    shape = operations.refusal(caught.value)
    assert shape["field"] == "name" and shape["retry"] == "never"
    assert "personal" in shape["message"]                           # the prose stays beside the structure


def test_an_unknown_attribute_names_the_step(db):
    with pytest.raises(ProtoValidationError) as caught:
        SCENARIOS["query.unknown_attribute"](db, None)
    assert operations.refusal(caught.value)["field"] == "colour"


def test_a_failure_inside_the_evaluation_keeps_the_content_free_message(db, monkeypatch):
    with pytest.raises(ProtoValidationError) as caught:
        SCENARIOS["evaluation.failed"](db, monkeypatch)
    assert "42" not in str(caught.value) and "not reported" in str(caught.value)


# -- declared rules, through the Python API -------------------------------------------------------------------------

def test_a_required_field_refusal_names_the_field(db):
    with pytest.raises(ProtoConstraintError) as caught:
        db.run(lambda tr: semantic(tr).create(ORDER, date=date(2026, 6, 1)))
    shape = operations.refusal(caught.value)
    assert shape["code"] == "rule.required" and shape["field"] == "number"
    assert shape["rule"] == f"{ORDER}.number.required"


@pytest.fixture
def sales(space):
    database = space.new_database("sales")
    database.run(lambda tr: tr.install_module("acme_sales"))
    return database, _load(database)


def test_an_invariant_refusal_names_the_rule_entity_and_values(sales):
    db, world = sales

    def overspend(tr):
        s = semantic(tr)
        order = s.create(ORDER, number=9, date=date(2026, 6, 2), company=world["company"], customer=world["ann"])
        s.relate("acme.sales.OrderLine", order=order, product=world["widget"], quantity=Decimal("100"),
                 price=Decimal("10"))
    with pytest.raises(ProtoConstraintError) as caught:
        db.run(overspend)
    shape = operations.refusal(caught.value)
    assert shape["code"] == "rule.invariant" and shape["rule"] == caught.value.constraint
    assert shape["entity"] == world["ann"].name and shape["values"]["credit_limit"] == "100"


def test_an_intent_whose_precondition_fails_is_refused_with_its_code(sales):
    db, world = sales

    def confirm_twice(tr):
        s = semantic(tr)
        s.invoke(world["orders"][0], "confirm")
        s.invoke(world["orders"][0], "confirm")
    with pytest.raises(ProtoConstraintError) as caught:
        db.run(confirm_twice)
    assert operations.refusal(caught.value)["code"] == "rule.requires"


# -- the MCP server -------------------------------------------------------------------------------------------------

def _call(db, name, arguments, **options):
    """The result of one tool call over the protocol (an in-memory client session)."""
    pytest.importorskip("mcp")
    from mcp.shared.memory import create_connected_server_and_client_session
    from proto_db.agent.mcp_server import build_server
    server = build_server(db, **options)

    async def call():
        async with create_connected_server_and_client_session(server._mcp_server) as client:
            return await client.call_tool(name, arguments)
    return asyncio.run(call())


def test_an_mcp_tool_error_keeps_its_text_and_adds_the_shape(db):
    answer = _call(db, "describe", {"type_name": "acme.sales.Invoice"})
    assert answer.isError
    assert answer.content[0].text == ("Error executing tool describe: The semantic catalog describes no type "
                                      "'acme.sales.Invoice'; list_entities gives the types the current one describes")
    shape = json.loads(answer.content[1].text)
    assert set(shape) == SHAPE and shape["code"] == "model.unknown_type" and shape["retry"] == "after_change"


def test_an_unknown_tool_is_refused_with_a_code(db):
    answer = _call(db, "accept", {"id": "stmt#1"})
    assert answer.isError and answer.content[0].text == "Unknown tool: accept"
    assert json.loads(answer.content[1].text)["code"] == "tool.unknown"


def test_the_baseline_interface_answers_errors_as_it_did(db):
    answer = _call(db, "describe", {"type_name": "acme.sales.Invoice"}, baseline=True)
    assert answer.isError and len(answer.content) == 1


def test_an_mcp_content_free_failure_adds_a_content_free_shape(db, monkeypatch):
    _failing(monkeypatch, ProtoCorruptionError("bytes of Ann"))
    answer = _call(db, "describe", {"type_name": ORDER})
    shape = json.loads(answer.content[1].text)
    assert shape["code"] == "store.corrupt" and "Ann" not in answer.content[0].text + answer.content[1].text
