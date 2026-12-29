#!/usr/bin/env python3
"""16a. Serving an agent over HTTP

Generated from docs/tutorial/semantic-model/16a-serving-an-agent-over-http.md by ``python tests/docs/test_markdown_tutorials.py --write-scripts``:
the code below is the chapter's code blocks, verbatim and in order. After the blocks of each output the chapter
shows, ``_expect`` compares what they printed with it, so the script checks every figure the chapter shows,
exits with status 1 on the first difference, and prints "16a_serving_an_agent_over_http: OK" at the end. Edit the chapter, not this file.

Run it from anywhere: python examples/tutorial/semantic/16a_serving_an_agent_over_http.py
"""
import os as _os
import sys as _sys

_HERE = _os.path.dirname(_os.path.abspath(__file__))
_REPO = _os.path.normpath(_os.path.join(_HERE, *[_os.pardir] * 3))
_sys.path[:0] = [_REPO, _os.path.join(_REPO, "examples", "tutorial")]


class _Tee:
    """Standard output that also keeps what was printed since the last check."""

    def __init__(self, stream):
        self.stream, self.kept = stream, []

    def write(self, text):
        self.kept.append(text)
        return self.stream.write(text)

    def flush(self):
        self.stream.flush()


_sys.stdout = _Tee(_sys.stdout)


def _expect(shown):
    """Exit with status 1 unless the code since the last check printed ``shown`` (the chapter's Output)."""
    printed = "".join(_sys.stdout.kept)
    _sys.stdout.kept.clear()
    def normal(text):
        return "\n".join(line.rstrip() for line in text.strip().splitlines())
    if normal(printed) != normal(shown):
        _sys.stderr.write(f"--- the chapter shows ---\n{normal(shown)}\n--- the code printed ---\n{normal(printed)}\n")
        _sys.exit(1)


def _sample():
    """The chapter shows what the code since the last check printed as a sample of one run: not compared."""
    _sys.stdout.kept.clear()


# -- 16a-serving-an-agent-over-http.md, line 61 ----------------------------------------
import importlib.util
import os
import tempfile

import proto_db

REPO = os.path.dirname(os.path.dirname(proto_db.__file__))
spec = importlib.util.spec_from_file_location("build_demo", os.path.join(REPO, "examples", "demo", "build_demo.py"))
build_demo = importlib.util.module_from_spec(spec)
spec.loader.exec_module(build_demo)

home = tempfile.TemporaryDirectory(prefix="serving-an-agent-")
out = os.path.join(home.name, "demo")
facts = build_demo.build(out)
print(sorted(os.listdir(out)))
print(facts["database"], facts["anonymous"], sorted(facts["keys"]))
print("version before the correction:", facts["before_correction"], "current:", facts["version"])
_expect("""
['demo.json', 'keys.json', 'space']
erp public-reader ['north-analyst', 'south-analyst']
version before the correction: 8 current: 13
""")

# -- 16a-serving-an-agent-over-http.md, line 93 ----------------------------------------
import asyncio
import json

from proto_db import FileStorage, ObjectSpace
from proto_db.agent import mcp_server

space = ObjectSpace(FileStorage(os.path.join(out, "space"), read_only=True), modules_mapping=build_demo.MAPPING)
db = space.open_database("erp")
anonymous = mcp_server.find_principal(db, "public-reader")
server = mcp_server.build_server(db, presented=True, read_only=True, anonymous=anonymous)


def call(tool, key=None, **arguments):
    """The tool's answer, presenting ``key``; a refusal as its code."""
    with mcp_server.presenting(key):
        try:
            result = asyncio.run(server.call_tool(tool, arguments))
        except Exception as error:
            return {"refused": json.loads(mcp_server._refusal_text(error.__cause__ or error))["code"]}
    content = result[0] if isinstance(result, tuple) else result
    return json.loads(content[0].text)


units = {"from": ["extent", "erp.BusinessUnit"], "select": ["name"]}
print(sorted(tool.name for tool in asyncio.run(server.list_tools())))
print(call("whoami")["name"], [row["values"]["name"] for row in call("query", tree=units)["rows"]])
south = facts["keys"]["south-analyst"]
print(call("whoami", south)["name"], [row["values"]["name"] for row in call("query", south, tree=units)["rows"]])
print(call("whoami", south.split(":")[0] + ":a-guess"))
_expect("""
['check_answerable', 'describe', 'history', 'intent_requests', 'intents', 'list_entities', 'query', 'verified_queries', 'whoami']
public-reader ['North']
south-analyst ['South']
{'refused': 'scope.unauthenticated'}
""")

# -- 16a-serving-an-agent-over-http.md, line 142 ----------------------------------------
march = {"from": ["extent", "erp.PriceAgreement"], "valid_at": "2026-03-15",
         "where": ["==", ["attr", "product", "name"], ["const", "widget"]],
         "select": ["price", "valid_from"]}
print([(row["values"]["price"], row["values"]["valid_from"]) for row in call("query", tree=march)["rows"]])
_expect("""
[('24.67', '2026-01-01')]
""")

# -- 16a-serving-an-agent-over-http.md, line 160 ----------------------------------------
import socket
import threading
import time

import httpx
from mcp import ClientSession
from mcp.client.streamable_http import streamable_http_client

from proto_db.agent import http

with socket.socket() as probe:
    probe.bind(("127.0.0.1", 0))
    port = probe.getsockname()[1]
started = {}
thread = threading.Thread(target=http.serve_http, args=(os.path.join(out, "space"), "erp"), daemon=True,
                          kwargs={"port": port, "anonymous": "public-reader", "mapping": build_demo.MAPPING,
                                  "ready": lambda uvicorn_server: started.update(server=uvicorn_server)})
thread.start()
while "server" not in started:
    assert thread.is_alive(), "the server stopped before it started: see its traceback above"
    time.sleep(0.05)


async def ask(key):
    headers = {"Authorization": f"Bearer {key}"} if key else {}
    async with httpx.AsyncClient(headers=headers) as client, \
            streamable_http_client(f"http://127.0.0.1:{port}/mcp", http_client=client) as (read, write, _), \
            ClientSession(read, write) as session:
        await session.initialize()
        me = await session.call_tool("whoami", {})
        booked = await session.call_tool("query", {"tree": {"from": ["extent", "erp.BusinessUnit"],
                                                            "select": ["name", "booked_sales"]}})
        return json.loads(me.content[0].text)["name"], json.loads(booked.content[0].text)["rows"][0]["values"]

print(asyncio.run(ask(facts["keys"]["north-analyst"])))
print(asyncio.run(ask(None)))
_expect("""
('north-analyst', {'name': 'North', 'booked_sales': '1219.10'})
('public-reader', {'name': 'North', 'booked_sales': '1219.10'})
""")

# -- 16a-serving-an-agent-over-http.md, line 224 ----------------------------------------
from proto_db.agent import operations
from proto_db.semantic.budget import evaluation_budget

orders = {"from": ["extent", "erp.SalesOrder"], "aggregate": ["count"]}
try:
    with evaluation_budget(records=3):
        operations.query(db, orders)
except Exception as error:
    refusal = operations.refusal(error)
    print(refusal["code"], refusal["field"], refusal["retry"])
    print(refusal["message"])
print(operations.query(db, orders)["rows"])
_expect("""
budget.exceeded records never
the query's 'from': The call exceeded its evaluation budget of 3 records visited and was stopped before it finished; nothing it read is reported
[{'count': 8}]
""")

# -- 16a-serving-an-agent-over-http.md, line 253 ----------------------------------------
tight = mcp_server.build_server(db, presented=True, read_only=True, anonymous=anonymous,
                                budget_records=3, max_request_bytes=200, rate=3)
server, saved = tight, server
print(call("query", tree=orders))
print(call("check_answerable", terms=["price"] * 50))
print(call("whoami")["name"])
print(call("whoami"))
server = saved
_expect("""
{'refused': 'budget.exceeded'}
{'refused': 'budget.request_too_large'}
public-reader
{'refused': 'budget.rate_exceeded'}
""")

# -- 16a-serving-an-agent-over-http.md, line 283 ----------------------------------------
from proto_db.refusals import coded

storage = space.storage
print(storage.read_only)
for attempt in (lambda: storage.root_lock(), lambda: storage.push_blob(b"x"),
                lambda: db.run(lambda tr: tr.new_mutable("note", "x"))):
    try:
        attempt()
    except Exception as error:
        print(type(error).__name__, coded(error))
_expect("""
True
ProtoNotSupportedError store.read_only
ProtoNotSupportedError store.read_only
ProtoNotSupportedError store.read_only
""")

# -- 16a-serving-an-agent-over-http.md, line 308 ----------------------------------------
started["server"].should_exit = True
thread.join()
space.close()

# -- 16a-serving-an-agent-over-http.md, line 340 ----------------------------------------
south_units = {"from": ["extent", "erp.BusinessUnit"], "where": ["==", ["attr", "code"], ["const", "SOUTH"]],
               "select": ["booked_sales"]}
reopened = ObjectSpace(FileStorage(os.path.join(out, "space"), read_only=True), modules_mapping=build_demo.MAPPING)
db = reopened.open_database("erp")
anonymous = mcp_server.find_principal(db, "public-reader")
server = mcp_server.build_server(db, presented=True, read_only=True, anonymous=anonymous)
print(call("query", tree=south_units)["rows"],
      [value for value in call("whoami")["bindings"]["company"] if isinstance(value, str)])
print([row["values"] for row in call("query", south, tree=south_units)["rows"]])

server = mcp_server.build_server(db, presented=True, read_only=True, anonymous=anonymous, budget_records=4)
print("refused" in call("describe", type_name="erp.SalesOrder"), call("query", tree=orders),
      [row["values"]["name"] for row in call("query", tree=units)["rows"]])

try:
    mcp_server.build_server(db, presented=True, anonymous=anonymous)
except ValueError as error:
    print(coded(error))
reopened.close()
home.cleanup()
_expect("""
[] ['NORTH']
[{'booked_sales': '740.00'}]
False {'refused': 'budget.exceeded'} ['North']
argument.invalid
""")

print("16a_serving_an_agent_over_http: OK")
