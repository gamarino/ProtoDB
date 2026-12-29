"""The agent server over Streamable HTTP and what one call may cost (W7; D122, D123, D124).

Catches: a request read as another principal than the key it presents (or as the anonymous principal when it
presents a key that does not authenticate, or a header that is not a bearer key); an anonymous principal on a server
that writes or that reads one fixed key; a server without an anonymous principal that answers a request with no key;
a write tool offered by a read-only server, or a tool of it that commits; a writable server whose proposal does not
record the presenting principal; arguments over the server's size, or calls over a key's rate, that are run; an HTTP
body over the limit that is parsed; a call whose arguments make the server open a file outside the space (path
traversal) or open any file for writing; a demonstration that one command does not start.

Red first: ``test_a_planted_file_outside_the_space_is_seen`` opens a file outside the space during a recorded call and
sees the traversal check fail.
"""
from __future__ import annotations

import asyncio
import base64
import json
import os
import shutil
import socket
import subprocess
import sys
import time
import uuid

import pytest

from proto_db import FileStorage, ObjectSpace
from proto_db.agent import http, mcp_server, operations
from proto_db.errors import ProtoDBError, ProtoValidationError
from proto_db.refusals import coded
from tests.support import demo_server
from tests.support.demo_server import Client, ToolFailed, build_demo
from tests.support.file_audit import recording

pytestmark = [pytest.mark.timeout(300)]

REPO = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
#: The tools a read-only server offers a principal: every read, and whoami.
READ_TOOLS = ["check_answerable", "describe", "history", "intent_requests", "intents", "list_entities", "query",
              "verified_queries", "whoami"]
#: The tools that write.
WRITE_TOOLS = ["apply_intent", "propose"]


@pytest.fixture(scope="module")
def demo(tmp_path_factory):
    out = str(tmp_path_factory.mktemp("demo"))
    facts = demo_server.build(out)
    return os.path.join(out, "space"), facts


@pytest.fixture
def opened(demo):
    """The demonstration's database, opened read-only, and its anonymous principal."""
    space_path, facts = demo
    space = ObjectSpace(FileStorage(space_path, read_only=True), modules_mapping=build_demo.MAPPING)
    try:
        db = space.open_database(build_demo.DATABASE)
        yield db, mcp_server.find_principal(db, build_demo.ANONYMOUS), facts
    finally:
        space.close()


def _call(server, tool: str, key=None, **arguments):
    """The tool's answer as JSON, presenting ``key``; a tool error raises the refusal's shape as ``ToolFailed``."""
    with mcp_server.presenting(key):
        try:
            result = asyncio.run(server.call_tool(tool, arguments))
        except Exception as error:      # noqa: BLE001 -- the SDK's ToolError: its cause is the refusal
            cause = error.__cause__ if error.__cause__ is not None else error
            raise ToolFailed(str(error), json.loads(mcp_server._refusal_text(cause))) from None
    content = result[0] if isinstance(result, tuple) else result
    return json.loads(content[0].text)


def _units(server, key=None) -> list:
    answer = _call(server, "query", key, tree={"from": ["extent", "erp.BusinessUnit"], "select": ["name"]})
    return sorted(row["values"]["name"] for row in answer["rows"])


# -- who reads ------------------------------------------------------------------------------------------------------

class _Request:
    def __init__(self, headers):
        self.headers = {name.lower(): value for name, value in headers.items()}


def test_the_key_a_request_presents():
    assert http.key_from(None) is None
    assert http.key_from(_Request({})) is None
    assert http.key_from(_Request({"Authorization": "Bearer key-1:secret"})) == "key-1:secret"
    assert http.key_from(_Request({"Authorization": "bearer   key-1:secret  "})) == "key-1:secret"
    for header in ("Basic a2V5OnNlY3JldA==", "Bearer", "Bearer ", "key-1:secret"):
        assert http.key_from(_Request({"Authorization": header})) == ""     # presented, and not a key


def test_each_call_reads_as_the_key_it_presents(opened):
    db, anonymous, facts = opened
    server = mcp_server.build_server(db, presented=True, read_only=True, anonymous=anonymous)
    assert _units(server) == ["North"]                                  # no key: the anonymous principal
    assert _units(server, facts["keys"]["south-analyst"]) == ["South"]
    assert _units(server, facts["keys"]["north-analyst"]) == ["North"]
    assert _call(server, "whoami", facts["keys"]["south-analyst"])["name"] == "south-analyst"
    assert _call(server, "whoami")["name"] == build_demo.ANONYMOUS
    identifier = facts["keys"]["south-analyst"].split(":")[0]
    for bad in (f"{identifier}:not-the-secret", "", "no-colon", "key-0:x"):
        with pytest.raises(ToolFailed) as caught:
            _units(server, bad)                                         # never read as anonymous
        assert caught.value.refusal["code"] == "scope.unauthenticated"
        assert caught.value.refusal["entity"] is None


def test_a_server_without_an_anonymous_principal_refuses_a_call_with_no_key(opened):
    db, _, facts = opened
    server = mcp_server.build_server(db, presented=True, read_only=True)
    with pytest.raises(ToolFailed) as caught:
        _units(server)
    assert caught.value.refusal["code"] == "scope.unauthenticated"
    assert _units(server, facts["keys"]["north-analyst"]) == ["North"]


def test_an_anonymous_principal_needs_a_read_only_server_of_presented_keys(opened):
    db, anonymous, facts = opened
    for options in ({"presented": True}, {"read_only": True}, {"read_only": True, "key": facts["keys"]["north-analyst"]}):
        with pytest.raises(ValueError) as caught:
            mcp_server.build_server(db, anonymous=anonymous, **options)
        assert coded(caught.value) == "argument.invalid"
    with pytest.raises(ValueError):
        mcp_server.build_server(db, presented=True, key=facts["keys"]["north-analyst"])
    with pytest.raises(ValueError) as caught:
        mcp_server.build_server(db, presented=True, raw=True)
    assert coded(caught.value) == "scope.raw_refused"
    with pytest.raises(ProtoValidationError) as caught:
        mcp_server.find_principal(db, "nobody")
    assert coded(caught.value) == "scope.unknown_principal"


# -- no write -------------------------------------------------------------------------------------------------------

def test_a_read_only_server_offers_no_write_tool_and_none_of_its_tools_commits(opened, monkeypatch):
    db, anonymous, facts = opened
    server = mcp_server.build_server(db, presented=True, read_only=True, anonymous=anonymous)
    offered = sorted(tool.name for tool in asyncio.run(server.list_tools()))
    assert offered == READ_TOOLS and not set(offered) & set(WRITE_TOOLS)

    def no_commit(self, *args, **kwargs):
        raise AssertionError("a tool of a read-only server committed")
    monkeypatch.setattr("proto_db.transactions.Transaction.commit", no_commit)
    calls = {"list_entities": {}, "describe": {"type_name": "erp.PriceAgreement"},
             "history": {"subject": "erp.BusinessUnit.booked_sales"}, "verified_queries": {"type_name": "erp.SalesOrder"},
             "check_answerable": {"terms": ["price", "booked sales"]}, "whoami": {}, "intent_requests": {},
             "query": {"tree": {"from": ["extent", "erp.SalesOrder"], "aggregate": ["count"]}}}
    assert sorted(calls) == sorted(set(READ_TOOLS) - {"intents"})
    for key in (None, facts["keys"]["north-analyst"]):
        for tool, arguments in calls.items():
            _call(server, tool, key, **arguments)
        with pytest.raises(ToolFailed) as caught:       # intents reads; an entity no caller reads is refused
            _call(server, "intents", key, entity="erp.SalesOrder#" + "0" * 32)
        assert caught.value.refusal["code"] == "intent.unavailable"
    for key in (None, facts["keys"]["north-analyst"]):
        for tool, arguments in (("propose", {"statement": {"kind": "example", "subject": "erp.SalesOrder",
                                                           "value": {"en": "x"}}}),
                                ("apply_intent", {"entity": "erp.SalesOrder#" + "0" * 32, "intent": "confirm"})):
            with pytest.raises(ToolFailed) as caught:
                _call(server, tool, key, **arguments)
            assert "Unknown tool" in caught.value.text


def test_a_writable_server_records_the_presenting_principal(demo, tmp_path):
    space_path, facts = demo
    copy = str(tmp_path / "space")
    shutil.copytree(space_path, copy)
    space = ObjectSpace(FileStorage(copy), modules_mapping=build_demo.MAPPING)
    try:
        db = space.open_database(build_demo.DATABASE)
        server = mcp_server.build_server(db, presented=True)
        assert "propose" in [tool.name for tool in asyncio.run(server.list_tools())]
        with pytest.raises(ToolFailed) as caught:      # a proposal is a principal's: no key, no proposal
            _call(server, "propose", statement={"kind": "example", "subject": "erp.SalesOrder", "value": {"en": "x"}})
        assert caught.value.refusal["code"] == "scope.unauthenticated"
        found = _call(server, "propose", facts["keys"]["north-analyst"],
                      statement={"kind": "example", "subject": "erp.SalesOrder", "value": {"en": "order 101"}})
        [entry] = operations.history(db, found["id"])["statements"]
        assert entry["authenticated"]["name"] == "north-analyst"
    finally:
        space.close()


# -- what a call may cost -------------------------------------------------------------------------------------------

def test_arguments_over_the_size_are_refused_before_they_run(opened):
    db, anonymous, _ = opened
    server = mcp_server.build_server(db, presented=True, read_only=True, anonymous=anonymous, max_request_bytes=200)
    assert _call(server, "check_answerable", terms=["price"])["answerable"] is True
    with pytest.raises(ToolFailed) as caught:
        _call(server, "check_answerable", terms=["price"] * 100)
    assert caught.value.refusal["code"] == "budget.request_too_large"
    assert caught.value.refusal["retry"] == "after_change"
    with pytest.raises(ValueError):
        mcp_server.build_server(db, max_request_bytes=0)


def test_calls_over_a_keys_rate_are_refused_and_other_keys_are_not(opened):
    db, anonymous, facts = opened
    server = mcp_server.build_server(db, presented=True, read_only=True, anonymous=anonymous, rate=3)
    for _ in range(3):
        _call(server, "whoami")
    with pytest.raises(ToolFailed) as caught:
        _call(server, "whoami")
    assert caught.value.refusal["code"] == "budget.rate_exceeded" and caught.value.refusal["retry"] == "later"
    assert _call(server, "whoami", facts["keys"]["north-analyst"])["name"] == "north-analyst"


def test_the_rate_is_a_sliding_minute_per_key_and_bounded_in_keys():
    now = [0.0]
    limit = mcp_server.RateLimit(2, max_keys=2, clock=lambda: now[0])
    limit.take("a")
    limit.take("a")
    with pytest.raises(ProtoDBError) as caught:
        limit.take("a")
    assert coded(caught.value) == "budget.rate_exceeded"
    limit.take("b")
    with pytest.raises(ProtoDBError):
        limit.take("c")                     # a third key while both are active: refused, not remembered
    now[0] = 60.5
    limit.take("a")                         # the minute slid: room again, and idle keys are forgotten
    limit.take("c")
    with pytest.raises(ValueError):
        mcp_server.RateLimit(0)


# -- path traversal -------------------------------------------------------------------------------------------------

_TRAVERSALS = [
    ("query", {"tree": {"from": ["cell", "../../../../etc/passwd"]}}),
    ("query", {"tree": {"from": ["via", ["cell", "erp.Product#../../../etc/passwd"], "agreements"]}}),
    ("query", {"tree": {"from": ["root", "../../etc/passwd"]}}),
    ("query", {"tree": {"from": ["extent", "../../etc/passwd"]}}),
    ("query", {"tree": {"from": ["extent", "erp.Product"], "as_of": base64.b64encode(b"../../etc/passwd").decode()}}),
    ("query", {"tree": {"from": ["extent", "erp.Product"], "as_of": "Li4vLi4vZXRjL3Bhc3N3ZA=="}}),
    ("describe", {"type_name": "/etc/passwd"}),
    ("describe", {"type_name": "erp.Product", "as_of": "../../etc/passwd"}),
    ("history", {"subject": "../../../etc/passwd"}),
    ("verified_queries", {"type_name": "..\\..\\windows\\win.ini"}),
    ("list_entities", {"filter": "../", "after": base64.b64encode(b"/etc/passwd").decode()}),
    ("check_answerable", {"terms": ["/etc/passwd", "../../space.root"]}),
]


def _forged_refs(db) -> list:
    """Version ``ref``s a client could forge: the real one with its pointer moved to a segment that is not in the
    space, and one that names a database by a path."""
    import msgpack
    from proto_db.agent.operations import _decode_ref
    real = msgpack.unpackb(_decode_ref(operations.query(db, {"from": ["extent", "erp.Product"],
                                                             "aggregate": ["count"]})["version"]["ref"]), raw=False)
    moved = {**real, "root": [uuid.uuid4().bytes, 0]}
    renamed = {**real, "db": "../../../../etc/passwd"}
    return [base64.b64encode(msgpack.packb(body, use_bin_type=True)).decode() for body in (moved, renamed)]


def test_no_call_reads_a_file_outside_the_space(demo, opened):
    space_path, _ = demo
    db, anonymous, facts = opened
    server = mcp_server.build_server(db, presented=True, read_only=True, anonymous=anonymous)
    calls = _TRAVERSALS + [("query", {"tree": {"from": ["extent", "erp.Product"], "as_of": ref}})
                           for ref in _forged_refs(db)]
    def attempt(tool, key, arguments):
        """The refusal's code of the call, or ``None`` when it answers (a listing that matches nothing)."""
        try:
            _call(server, tool, key, **arguments)
        except ToolFailed as failed:
            return failed.refusal["code"]
        return None
    for key in (None, facts["keys"]["north-analyst"]):          # warm: every module a call imports is imported
        for tool, arguments in calls:
            attempt(tool, key, arguments)
    with recording() as seen:
        for key in (None, facts["keys"]["north-analyst"]):
            for tool, arguments in calls:
                assert attempt(tool, key, arguments) not in ("internal.error", "store.corrupt"), (tool, arguments)
            _call(server, "query", key, tree={"from": ["extent", "erp.PriceAgreement"], "select": ["price"]})
    assert seen.outside(space_path) == []
    assert seen.written() == []


def test_a_planted_file_outside_the_space_is_seen(demo, tmp_path):
    space_path, _ = demo
    outside = tmp_path / "outside.txt"
    outside.write_text("x")
    with recording() as seen:
        outside.read_text()
    assert seen.outside(space_path) == [str(outside)]


# -- over HTTP ------------------------------------------------------------------------------------------------------

def test_over_http_a_request_reads_as_its_key_and_a_malformed_one_is_refused(demo):
    space_path, facts = demo
    with demo_server.running(space_path) as url:
        with Client(url) as client:
            assert client.tools() == READ_TOOLS
            assert client.call("whoami")["name"] == build_demo.ANONYMOUS
            with pytest.raises(ToolFailed) as caught:
                client.call("propose", statement={"kind": "example", "subject": "erp.SalesOrder", "value": {}})
            assert caught.value.refusal["code"] == "tool.unknown"
        with Client(url, facts["keys"]["south-analyst"]) as client:
            assert client.call("whoami")["name"] == "south-analyst"
        for headers in ({"Authorization": "Basic a2V5OnNlY3JldA=="}, {"Authorization": "Bearer key-0:guess"}):
            with Client(url, headers=headers) as client:
                with pytest.raises(ToolFailed) as caught:
                    client.call("whoami")
                assert caught.value.refusal["code"] == "scope.unauthenticated"


def test_over_http_a_body_over_the_limit_is_refused_before_it_is_parsed(demo):
    import httpx
    space_path, _ = demo
    with demo_server.running(space_path, max_request_bytes=1024) as url:
        body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                           "params": {"name": "check_answerable", "arguments": {"terms": ["x" * 100] * 400}}})
        response = httpx.post(url, content=body, headers={"Content-Type": "application/json",
                                                          "Accept": "application/json, text/event-stream"})
        assert response.status_code == 413


def _raw_get(port: int, target: str) -> bytes:
    with socket.create_connection(("127.0.0.1", port), timeout=10) as connection:
        connection.sendall(f"GET {target} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n".encode())
        received = b""
        while chunk := connection.recv(65536):
            received += chunk
    return received


def test_over_http_no_url_reads_a_file(demo):
    space_path, _ = demo
    with demo_server.running(space_path) as url:
        port = int(url.split(":")[2].split("/")[0])
        _raw_get(port, "/warm")
        with recording() as seen:
            for target in ("/../../etc/passwd", "/mcp/../../../etc/passwd", "/%2e%2e/%2e%2e/etc/passwd",
                           "/space.root", "//etc/passwd"):
                status = _raw_get(port, target).split(b"\r\n", 1)[0]
                assert b" 200 " not in status, (target, status)
        assert seen.outside(space_path) == []


@pytest.mark.parametrize("argv, says", [
    (["--anonymous", "public-reader"], "options of --http"),
    (["--allow-propose"], "options of --http"),
    (["--http", "--anonymous", "public-reader", "--allow-propose"], "drop --allow-propose"),
    (["--http", "--read-only", "--allow-propose"], "contradict"),
    (["--http", "--raw"], "neither --raw"),
    (["--http", "--baseline"], "neither --raw"),
    (["--http", "--rate", "-1"], ">= 0"),
])
def test_the_command_line_refuses_what_the_http_server_would_not_do(argv, says, capsys, monkeypatch):
    from proto_db.agent.__main__ import main
    monkeypatch.delenv("PROTODB_AGENT_KEY", raising=False)
    with pytest.raises(SystemExit) as caught:
        main(["--path", "nowhere", "--database", "erp", *argv])
    assert caught.value.code == 2 and says in capsys.readouterr().err


def test_the_command_line_refuses_a_fixed_key_over_http(capsys, monkeypatch):
    from proto_db.agent.__main__ import main
    monkeypatch.setenv("PROTODB_AGENT_KEY", "key-1:secret")
    with pytest.raises(SystemExit) as caught:
        main(["--path", "nowhere", "--database", "erp", "--http"])
    assert caught.value.code == 2 and "unset PROTODB_AGENT_KEY" in capsys.readouterr().err


# -- one command ----------------------------------------------------------------------------------------------------

def test_one_command_builds_and_starts_the_demonstration(tmp_path):
    port = demo_server.free_port()
    out = tmp_path / "demo"
    process = subprocess.Popen([sys.executable, os.path.join(REPO, "examples", "demo", "build_demo.py"), "--out",
                                str(out), "--serve", "--port", str(port)], cwd=str(tmp_path),
                               stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
                               env={key: value for key, value in os.environ.items() if key != "PROTODB_AGENT_KEY"})
    try:
        deadline = time.monotonic() + 120
        while True:
            try:
                socket.create_connection(("127.0.0.1", port), timeout=1).close()
                break
            except OSError:
                if process.poll() is not None or time.monotonic() > deadline:
                    raise AssertionError(process.communicate()[0])
                time.sleep(0.2)
        with Client(f"http://127.0.0.1:{port}/mcp") as client:
            assert client.call("whoami")["name"] == build_demo.ANONYMOUS
            assert demo_server.questions.QUESTIONS[0].ask(client.call, json.loads((out / "demo.json").read_text())) \
                == demo_server.questions.QUESTIONS[0].expected
    finally:
        process.terminate()
        process.wait(30)
