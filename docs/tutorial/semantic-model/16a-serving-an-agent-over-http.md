# 16a. Serving an agent over HTTP

Chapter 15 started the agent server over stdio: the agent's host runs it as a child process on the machine that holds
the space. Chapter 16 put a principal behind a key. This page puts the two together for the case a newcomer
meets first: **a public endpoint that anyone may connect a chat client to**, serving one database read-only.

You will see:

* the demonstration database, built by one script on the pricing and booked-sales story of chapters 13a and 14;
* a server that reads every call as the principal of the key that call presents, and a call with no key as an
  anonymous principal the operator names;
* that server over Streamable HTTP, called by an MCP client;
* what one call may cost: a budget counted inside the evaluation, a maximum request size and a rate per key;
* a storage opened read-only, which refuses every write path;
* what this does **not** do.

## The problem

The stdio server of chapter 15 trusts its process boundary: whoever starts it chose the database, the attribution
and, since chapter 16, the one key it reads with. A public endpoint has none of that. Anyone who reaches the port
can call it, many callers share one process, and nobody can be trusted to send a small query. Four things must
hold:

1. **Each call reads as someone.** A call reads as the principal of the key it presents, checked at that call. A call
   that presents no key reads as an anonymous principal only if the operator named one. A key that does not
   authenticate is refused, and is never read as anonymous.
2. **Nothing writes.** No write tool is offered, and the storage cannot write even if a code path tried.
3. **One call cannot take the server.** A call stops when it has read too many records or run too long, and the
   refusal names the limit, not the data.
4. **No argument reaches the file system.** A cell, a type or a version reference is a name in the database, never a
   path.

## The idea, in plain words

The tools are the ones of chapter 15, built by the same `build_server`. Three options change who reads and what
a call may cost:

* `presented=True`: there is no fixed key. Each call's key comes from the call: over HTTP the header
  `Authorization: Bearer <identifier>:<secret>`, in process `mcp_server.presenting(key)`. `anonymous=` names the
  principal of a call with no key. It is allowed only on a read-only server, so no write tool is ever offered to it.
* `budget_records=`, `budget_seconds=`: the evaluation counts every record it reaches, inside the caller's slice, and
  checks the clock as it goes. Over either limit it stops and refuses with `budget.exceeded`.
* `max_request_bytes=`, `rate=`: arguments over a size are refused before they run, and a key over its calls per
  minute is refused until the minute slides.

`proto_db.agent.http.serve_http` opens the space with `FileStorage(path, read_only=True)` and serves those tools
over HTTP at `/mcp`. `python -m proto_db.agent --http` runs it. It needs the optional extra `agent-http`:

```text
pip install "proto_db[agent-http]"
```

## A simple example: the demonstration database

`examples/demo/build_demo.py` builds the demonstration. Two business units, North and South, act as companies (a
small module, `erp_demo`, slices the tutorial's ERP by unit). North's widget price was typed as 26.47, corrected to
24.67, then superseded on 1 July at 27.50. `booked_sales` was defined, redefined by the CFO and restored by the sales
director. Three principals read it: `public-reader`, the anonymous principal, and `north-analyst`, both bound to
North, and `south-analyst`, bound to South. Every value is fixed in the script, so every build answers the same.

```python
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
```

Output:

```text
['demo.json', 'keys.json', 'space']
erp public-reader ['north-analyst', 'south-analyst']
version before the correction: 8 current: 13
```

The keys are random, written to `keys.json`. No answer depends on them.

Open the space read-only and build a server of presented keys, with the anonymous principal:

```python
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
```

Output:

```text
['check_answerable', 'describe', 'history', 'intent_requests', 'intents', 'list_entities', 'query', 'verified_queries', 'whoami']
public-reader ['North']
south-analyst ['South']
{'refused': 'scope.unauthenticated'}
```

There is no `propose` and no `apply_intent`: a read-only server does not offer the tools that write. It does offer
`intents` and `intent_requests`, which only read (chapter 17 shows them). One server answers both principals, each
call inside its own slice. A wrong secret is refused. It is not read as the anonymous principal, so a guess never
falls back to a reader.

The ten questions of `docs/demo/questions.md` are asked this way. Here is the first, as anonymous: North's widget
price valid on 15 March 2026. The anonymous principal reads North's price list only, so the query needs no company.

```python
march = {"from": ["extent", "erp.PriceAgreement"], "valid_at": "2026-03-15",
         "where": ["==", ["attr", "product", "name"], ["const", "widget"]],
         "select": ["price", "valid_from"]}
print([(row["values"]["price"], row["values"]["valid_from"]) for row in call("query", tree=march)["rows"]])
```

Output:

```text
[('24.67', '2026-01-01')]
```

## A realistic example: the same server over HTTP

`serve_http` opens the space read-only and serves it with uvicorn. Here it runs in a thread, on a free port, and an
MCP client connects to it with the client of the MCP SDK, presenting North's analyst's key:

```python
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
```

Output:

```text
('north-analyst', {'name': 'North', 'booked_sales': '1219.10'})
('public-reader', {'name': 'North', 'booked_sales': '1219.10'})
```

The command line does the same, and the demonstration script builds and serves in one command:

```text
python -m proto_db.agent --http --host 127.0.0.1 --port 8000 --path out/space --database erp \
    --anonymous public-reader --mapping erp_model=erp_model ...
python examples/demo/build_demo.py --out out --serve --port 8000
```

The `Dockerfile` at the root of the repository builds the demonstration into an image and serves it the same way,
as a non-root user, over a space that user cannot write.

## What one call may cost

The server above runs with the defaults of `serve_http`: 200,000 records and 10 seconds per call, 64 KiB of
arguments, 120 calls per key per minute. The first two are the call's evaluation budget, which can also be set
around any library call, with `evaluation_budget`. Here a count of the orders, by trusted code (no principal, so every company's), may visit
three records:

```python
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
```

Output:

```text
budget.exceeded records never
the query's 'from': The call exceeded its evaluation budget of 3 records visited and was stopped before it finished; nothing it read is reported
[{'count': 8}]
```

The refusal names the budget and the step it stopped in (the query's `from`), not a record. `retry` is `never`: the same call meets the same budget, so an agent
narrows the question instead. The budget counts the records an evaluation reaches **inside the caller's slice**. A
principal's call is never charged for the records it cannot see, so a refusal does not tell it how many there are.

A server applies the budget to every tool, beside the request size and the rate:

```python
tight = mcp_server.build_server(db, presented=True, read_only=True, anonymous=anonymous,
                                budget_records=3, max_request_bytes=200, rate=3)
server, saved = tight, server
print(call("query", tree=orders))
print(call("check_answerable", terms=["price"] * 50))
print(call("whoami")["name"])
print(call("whoami"))
server = saved
```

Output:

```text
{'refused': 'budget.exceeded'}
{'refused': 'budget.request_too_large'}
public-reader
{'refused': 'budget.rate_exceeded'}
```

The anonymous principal read only North's orders, and still went over three records. The second call's arguments
were refused before they ran. The fourth call is the anonymous principal's fourth in a minute, and the rate of 3
refuses it: every call counts against the rate, a refused one too, so a caller cannot probe faster by sending calls
it knows will be refused. A rate refusal says `retry: later`, the size refusal `after_change`.

## An edge example: the storage refuses to write

The space was opened with `FileStorage(path, read_only=True)`. Everything that would write refuses, and the file
system adapter under it refuses too, so a write path missed by the storage still writes nothing:

```python
from proto_db.refusals import coded

storage = space.storage
print(storage.read_only)
for attempt in (lambda: storage.root_lock(), lambda: storage.push_blob(b"x"),
                lambda: db.run(lambda tr: tr.new_mutable("note", "x"))):
    try:
        attempt()
    except Exception as error:
        print(type(error).__name__, coded(error))
```

Output:

```text
True
ProtoNotSupportedError store.read_only
ProtoNotSupportedError store.read_only
ProtoNotSupportedError store.read_only
```

The transaction ran and its commit was refused, so the database is as it was. The server's tools never commit, and
on a read-only server no tool is offered that would.

```python
started["server"].should_exit = True
thread.join()
space.close()
```

## What this does not do

* **It does not host anything.** It is a server you run, alone or in the container. Where it runs, its TLS and its
  domain are the operator's.
* **It does not authenticate with OAuth.** A key is a credential of chapter 16, presented as a bearer token. A key
  that expires or is removed stops at the next call, because every call authenticates.
* **It does not answer two calls at once.** The tools are synchronous, so one process answers one call at a time.
  The budget bounds how long a call holds it.
* **It does not bound everything a call does.** The budget counts the evaluation. Composing the catalog and encoding
  the answer are not charged, and the clock is read when a record is reached, so a call that reaches none is
  never stopped for its time.
* **It does not limit by address.** The rate is per presented key, and anonymous calls share one. Put a proxy in
  front of a public server to limit addresses.
* **It does not let the anonymous principal write**, not even through `--allow-propose`: a server that writes
  refuses an anonymous principal when it is built.

## Exercises

1. Ask South's booked sales as the anonymous principal, and then as South's analyst. What does each get, and why is
   the first one's answer "not answerable for this caller" and not 0?
2. With a budget of 4 records, which of these calls are refused: `describe("erp.SalesOrder")`, a count of North's
   orders, the names of the business units?
3. Build a server with `anonymous=` and without `read_only=True`. What happens?

### Solutions

```python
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
```

Output:

```text
[] ['NORTH']
[{'booked_sales': '740.00'}]
False {'refused': 'budget.exceeded'} ['North']
argument.invalid
```

1. The anonymous principal is bound to North, so South's unit reads as absent: the answer is empty. Empty is not 0.
   `whoami` says what the caller is bound to, so the agent answers "not answerable for this caller". South's analyst
   reads 740.00.
2. Only the count: North has five orders. `describe` reaches no record, so it is never charged. The names of the
   units reach one record in the anonymous principal's slice, North.
3. It is refused (`argument.invalid`): a server that offers a write tool has no anonymous principal.

## What to take away

* One builder, two transports: `build_server` makes the tools, stdio or Streamable HTTP serves them, and the answers
  are the same.
* A server of presented keys reads every call as the principal of its key, authenticated at that call. A call with
  no key reads as the anonymous principal only when the operator named one and the server is read-only. A key that
  does not authenticate is refused.
* A budget is counted inside the evaluation and inside the slice. Its refusal, `budget.exceeded`, names the limit,
  says `retry: never` and reads no data. Size and rate are refused before a call runs.
* `FileStorage(path, read_only=True)` refuses every write path, twice. The public server opens its space that way.
* The demonstration (`examples/demo`), its ten questions (`docs/demo/questions.md`) and the `Dockerfile` are the
  same server, ready to try.

Next: back to the [index](README.md), or to the [glossary](glossary.md).
