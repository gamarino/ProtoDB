"""The agent server over Streamable HTTP (agent-ready work, W7; decisions D122 to D124).

:func:`serve_http` serves one database of a :class:`~proto_db.storage.file.FileStorage` space over the MCP Streamable
HTTP transport, beside the stdio server of :func:`proto_db.agent.mcp_server.serve`: the same tools, the same answers
and refusals, built by :func:`~proto_db.agent.mcp_server.build_server`.  One process serves one database.

Who reads (D122)
    Every call reads as a principal: the one whose credential's key the request presents, as
    ``Authorization: Bearer <identifier>:<secret>`` (:func:`key_from`), authenticated at each call, so an expired or
    removed credential stops at once.  A request that presents no key reads as the **anonymous principal** when the
    operator named one (``anonymous``: the name of a ``proto.Principal`` of the database, with the roles and bindings
    it holds there), and is refused (``scope.unauthenticated``) otherwise.  A request that presents a header that is
    not such a key is refused, never read as anonymous.  There is no unscoped HTTP server: whoever reaches the port
    reads only what a principal may.  A server with an anonymous principal must be read-only.

Read-only (D124)
    With ``read_only`` the space is opened with ``FileStorage(path, read_only=True)``, which never writes (the write
    path refuses, and its file-system adapter refuses every write), and the server offers no write tool
    (``propose``, ``apply_intent``); without it, a principal's ``propose`` and ``apply_intent`` commit as that
    principal (D117, D139).

What a call may cost (D123)
    Each call has an evaluation budget, records visited and wall time, enforced inside the evaluation
    (:mod:`proto_db.semantic.budget`); a maximum size of its arguments; and a rate per key.  The HTTP body is also
    bounded before it is parsed (the SDK's ``max_request_body_size``, which answers 413).

The MCP SDK (the optional extra ``agent``, or ``agent-http``, which names the HTTP server it runs, uvicorn) is
imported when the server is built.  The operator's log is kept off the agent's view as for stdio
(:func:`~proto_db.agent.mcp_server._operator_log`).
"""
from __future__ import annotations

from collections.abc import Mapping

from . import mcp_server, operations

__all__ = ["serve_http", "build_http_app", "key_from", "DEFAULT_BUDGET_RECORDS", "DEFAULT_BUDGET_SECONDS",
           "DEFAULT_MAX_REQUEST_BYTES", "DEFAULT_RATE", "ENDPOINT"]

#: What one call may cost on an HTTP server unless the operator says otherwise (D123): records visited, seconds of
#: evaluation, bytes of JSON arguments, calls per minute per key.
DEFAULT_BUDGET_RECORDS = 200_000
DEFAULT_BUDGET_SECONDS = 10.0
DEFAULT_MAX_REQUEST_BYTES = 64 * 1024
DEFAULT_RATE = 120
#: The path the MCP endpoint is served at.
ENDPOINT = "/mcp"
#: The body limit of an HTTP request beyond the arguments' limit: the JSON-RPC envelope around them.
_ENVELOPE_BYTES = 16 * 1024


def key_from(request) -> str | None:
    """The key a protocol ``request`` (a Starlette ``Request``) presents: the token of ``Authorization: Bearer
    <token>``; ``None`` when it has no ``Authorization`` header (no request: an in-process call presents none); ``""``
    when the header is not a bearer token, which no credential authenticates (never read as no key)."""
    if request is None:
        return None
    header = request.headers.get("authorization")
    if header is None:
        return None
    scheme, _, token = header.strip().partition(" ")
    token = token.strip()
    return token if scheme.lower() == "bearer" and token else ""


def build_http_app(db, *, read_only: bool = True, anonymous=None, budget_records: int | None = DEFAULT_BUDGET_RECORDS,
                   budget_seconds: float | None = DEFAULT_BUDGET_SECONDS,
                   max_request_bytes: int | None = DEFAULT_MAX_REQUEST_BYTES, rate: int | None = DEFAULT_RATE,
                   host: str = "127.0.0.1", port: int = 8000, endpoint: str = ENDPOINT, usage_log: str | None = None,
                   agent_name: str = "mcp-agent", on_behalf_of: str = "operator",
                   max_open_proposals: int = operations.OPEN_PROPOSALS_LIMIT, checked: bool = False):
    """``(server, app)``: the MCP server of ``db`` whose every call reads as the key its request presents
    (``build_server(presented=True)``), and its Starlette application, which serves Streamable HTTP at ``endpoint``
    (stateless, answers as JSON).  ``anonymous`` is the handle of the anonymous principal
    (:func:`~proto_db.agent.mcp_server.find_principal`) or ``None``; the limits are D123's (``None``: none)."""
    body = (max_request_bytes or DEFAULT_MAX_REQUEST_BYTES) + _ENVELOPE_BYTES
    server = mcp_server.build_server(
        db, presented=True, presented_from=key_from, read_only=read_only, anonymous=anonymous, checked=checked,
        budget_records=budget_records, budget_seconds=budget_seconds, max_request_bytes=max_request_bytes, rate=rate,
        usage_log=usage_log, agent_name=agent_name, on_behalf_of=on_behalf_of, max_open_proposals=max_open_proposals,
        host=host, port=port, streamable_http_path=endpoint, stateless_http=True, json_response=True,
        max_request_body_size=body)
    return server, server.streamable_http_app()


def serve_http(path: str, database: str, *, host: str = "127.0.0.1", port: int = 8000,
               mapping: Mapping[str, str] | None = None, read_only: bool = True, anonymous: str | None = None,
               budget_records: int | None = DEFAULT_BUDGET_RECORDS, budget_seconds: float | None = DEFAULT_BUDGET_SECONDS,
               max_request_bytes: int | None = DEFAULT_MAX_REQUEST_BYTES, rate: int | None = DEFAULT_RATE,
               log: str | None = None, usage_log: str | None = None, agent_name: str = "mcp-agent",
               on_behalf_of: str = "operator", max_open_proposals: int = operations.OPEN_PROPOSALS_LIMIT,
               checked: bool = False, endpoint: str = ENDPOINT, ready=None) -> None:
    """Serve the database ``database`` of the file space at ``path`` over Streamable HTTP at
    ``http://host:port<endpoint>`` until the process is stopped.  The space must exist; with ``read_only`` it is
    opened read-only (D124).  ``anonymous`` names the principal a request without a key reads as (``None``: such a
    request is refused).  ``ready``, when given, is called with the running ``uvicorn.Server`` once it listens (tests);
    the other arguments are :func:`build_http_app`'s and :func:`~proto_db.agent.mcp_server.serve`'s."""
    import uvicorn

    from ..storage.file import FileStorage
    from ..transactions import ObjectSpace

    with mcp_server._operator_log(log):
        storage = FileStorage(path, read_only=True) if read_only else FileStorage.open_existing(path)
        space = ObjectSpace(storage, modules_mapping=dict(mapping) if mapping else None)
        try:
            db = space.open_database(database)
            principal = None if anonymous is None else mcp_server.find_principal(db, anonymous)
            _, app = build_http_app(db, read_only=read_only, anonymous=principal, budget_records=budget_records,
                                    budget_seconds=budget_seconds, max_request_bytes=max_request_bytes, rate=rate,
                                    host=host, port=port, endpoint=endpoint, usage_log=usage_log,
                                    agent_name=agent_name, on_behalf_of=on_behalf_of,
                                    max_open_proposals=max_open_proposals, checked=checked)
            # log_config=None: uvicorn leaves the process's logging configuration alone (a server started inside
            # an application must not replace its handlers); its warnings reach the root logger, or stderr.
            server = uvicorn.Server(uvicorn.Config(app, host=host, port=port, log_level="warning", log_config=None,
                                                   access_log=False, lifespan="on"))
            if ready is not None:
                original = server.startup

                async def startup(*args, **kwargs):
                    await original(*args, **kwargs)
                    ready(server)
                server.startup = startup
            server.run()
        finally:
            space.close()
