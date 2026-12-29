"""The demonstration database and its HTTP server, for the tests of W7 (D122 to D125).

``build(directory)`` builds ``examples/demo/build_demo.py``'s database there and returns its facts and keys;
``running(space, **options)`` serves it with :func:`proto_db.agent.http.serve_http` on a free local port in a thread
and yields the endpoint's URL; ``Client(url, key)`` calls the tools of that endpoint as an MCP client does, one
session per client, from synchronous code.
"""
from __future__ import annotations

import asyncio
import contextlib
import importlib.util
import json
import os
import socket
import sys
import threading
import time

REPO = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
DEMO = os.path.join(REPO, "examples", "demo")


def _load(name: str, file: str):
    """The module of ``examples/demo/<file>`` under the unique name ``name`` (``examples/demo`` stays off
    ``sys.path``; ``build_demo`` puts ``examples/tutorial`` there, where the modules' code is)."""
    found = sys.modules.get(name)
    if found is None:
        spec = importlib.util.spec_from_file_location(name, os.path.join(DEMO, file))
        found = importlib.util.module_from_spec(spec)
        sys.modules[name] = found
        spec.loader.exec_module(found)
    return found


build_demo = _load("proto_db_demo_build", "build_demo.py")
questions = _load("proto_db_demo_questions", "questions.py")


def build(directory: str) -> dict:
    return build_demo.build(directory)


def free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


@contextlib.contextmanager
def running(space: str, **options):
    """Serve the demonstration's space at ``space`` (read-only, with its anonymous principal, unless ``options`` say
    otherwise) and yield its URL; the server is stopped when the block ends."""
    from proto_db.agent import http
    port = free_port()
    started: dict = {}
    options = {"read_only": True, "anonymous": build_demo.ANONYMOUS, "mapping": build_demo.MAPPING, **options}
    failure: list = []

    def run():
        try:
            http.serve_http(space, build_demo.DATABASE, port=port, ready=lambda server: started.update(server=server),
                            **options)
        except BaseException as error:      # noqa: BLE001 -- reported to the test below
            failure.append(error)
    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    deadline = time.monotonic() + 30
    while "server" not in started:
        if failure:
            raise failure[0]
        if time.monotonic() > deadline:
            raise TimeoutError("the HTTP server did not start")
        time.sleep(0.02)
    try:
        yield f"http://127.0.0.1:{port}{http.ENDPOINT}"
    finally:
        started["server"].should_exit = True
        thread.join(30)


class ToolFailed(Exception):
    """A tool answered an error: ``text`` is its first block, ``refusal`` the refusal's shape."""

    def __init__(self, text: str, refusal: dict | None):
        super().__init__(text)
        self.text, self.refusal = text, refusal


class Client:
    """An MCP client of ``url`` presenting ``key`` (``None``: no key): one task on a loop of its own, in a thread,
    owns the transport and the session (they are entered and exited in that task), and runs each call it is sent."""

    def __init__(self, url: str, key: str | None = None, headers: dict | None = None):
        self.url = url
        self.headers = dict(headers or {})
        if key is not None:
            self.headers["Authorization"] = f"Bearer {key}"
        self._loop = asyncio.new_event_loop()
        self._thread = threading.Thread(target=self._loop.run_forever, daemon=True)
        self._thread.start()
        self._ready = asyncio.run_coroutine_threadsafe(self._make_queue(), self._loop).result(10)
        self._task = asyncio.run_coroutine_threadsafe(self._own(), self._loop)
        opened = self._send(None)
        if isinstance(opened, BaseException):
            self._stop()
            raise opened

    async def _make_queue(self):
        return asyncio.Queue()

    async def _own(self):
        import httpx
        from mcp import ClientSession
        from mcp.client.streamable_http import streamable_http_client
        queue = self._ready
        try:
            async with httpx.AsyncClient(headers=self.headers, timeout=60) as http_client, \
                    streamable_http_client(self.url, http_client=http_client) as (read, write, _), \
                    ClientSession(read, write) as session:
                await session.initialize()
                _, answer = await queue.get()       # the constructor's wait: the session is open
                answer.set_result(None)
                while True:
                    work, answer = await queue.get()
                    if work is None:
                        answer.set_result(None)
                        return
                    try:
                        answer.set_result(await work(session))
                    except Exception as error:      # noqa: BLE001 -- handed to the caller
                        answer.set_result(error)
        except Exception as error:                  # noqa: BLE001 -- the opening failed: handed to the caller
            while not queue.empty():
                _, answer = queue.get_nowait()
                if not answer.done():
                    answer.set_result(error)
            self._failed = error

    def _send(self, work):
        async def put():
            answer = self._loop.create_future()
            await self._ready.put((work, answer))
            if self._task.done():
                return getattr(self, "_failed", RuntimeError("the client stopped"))
            return await answer
        return asyncio.run_coroutine_threadsafe(put(), self._loop).result(60)

    def _call(self, work):
        found = self._send(work)
        if isinstance(found, BaseException):
            raise found
        return found

    def tools(self) -> list:
        listed = self._call(lambda session: session.list_tools())
        return sorted(tool.name for tool in listed.tools)

    def raw(self, tool: str, arguments: dict):
        return self._call(lambda session: session.call_tool(tool, arguments))

    def call(self, tool: str, **arguments):
        result = self.raw(tool, arguments)
        if result.isError:
            texts = [block.text for block in result.content]
            raise ToolFailed(texts[0], json.loads(texts[1]) if len(texts) > 1 else None)
        return json.loads(result.content[0].text)

    def _stop(self):
        self._loop.call_soon_threadsafe(self._loop.stop)
        self._thread.join(10)
        if not self._thread.is_alive():
            self._loop.close()

    def close(self):
        if not self._task.done():
            self._send(None)                        # the owning task leaves its session and its transport
        self._task.result(30)
        self._stop()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
