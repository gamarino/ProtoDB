"""The MCP server of the agent-ready evidence runs: ``python -m proto_db.agent`` with the experiment's instruments
and arms (E6).  Benchmark code: nothing in ``proto_db`` imports it, so no hook here is reachable from a product
server.

::

    python -m benchmarks.semantic.agent_ready_server --calls FILE [--plant-leak via] [--strip-recovery] [--bare]
        [--lose-first-answer] -- <the arguments of python -m proto_db.agent>

``--calls FILE`` appends one JSON line per tool call: ``{"tool", "arguments", "ok", "response", "refusal"}``, the
response as the agent received it (its text blocks joined; for a refusal, the SDK's text and the refusal's shape)
and the refusal's shape, parsed (``None`` for an answer).  Leak scoring reads every response from it.  The data is the
evidence database's, which is synthetic.

The arms, each a switch:

* ``--plant-leak via``: the planted leak of the red-first rule: the build whose ``via`` step drops the scope conjunct
  (``Operations._scope_via`` always holds) and reads the whole end instead of the caller's bucket of the per-end index
  (``ScopeView.end_slice`` serves the stored collection, D150): the same plant as ``tests/unit/test_semantic_scopes.py``.
  The leak scoring must catch it.
* ``--strip-recovery``: the refusal arm without recovery data: every refusal shape the agent is served (an error's,
  and those ``intents``, a dry run of ``apply_intent`` and ``propose`` carry) has ``hint`` and ``field`` set to
  ``null``.  The prose message, the code and everything else are unchanged.
* ``--bare``: the acting arm without the safety net: no ``intents`` tool, and ``apply_intent`` and ``propose`` without
  their ``dry_run`` parameter (their descriptions and the server's instructions lose the sentences about it).
* ``--lose-first-answer``: the first ``apply_intent`` that is not a dry run is applied, then its answer is lost: the
  agent is answered a transport failure (``store.unavailable``, ``retry: later``) instead, as when a connection drops
  after the commit and before the answer.
"""
from __future__ import annotations

import argparse
import functools
import json
import os
import sys
import threading

STRIPPED = ("hint", "field")
LOST = ("The connection to the database was lost before this call's answer arrived: whether the call was applied is "
        "not known")
_BARE_INSTRUCTIONS_TAIL = (
    "  You also change business data, only through intents: apply_intent applies an intent your roles open, or records "
    "a request a person decides for an intent declared propose.  Give an idempotency_key when you may retry.")


def strip(shape):
    """``shape`` (a refusal's shape, or ``None``) with ``hint`` and ``field`` set to ``None``."""
    if not isinstance(shape, dict):
        return shape
    return {**shape, **{name: None for name in STRIPPED if name in shape}}


def _strip_answer(answer: dict) -> dict:
    """An operation's answer with every refusal shape it carries stripped: ``refusal`` (a dry run's) and, for
    ``intents``, each entry's."""
    if not isinstance(answer, dict):
        return answer
    out = dict(answer)
    if "refusal" in out:
        out["refusal"] = strip(out["refusal"])
    if isinstance(out.get("intents"), list):
        out["intents"] = [{**entry, "refusal": strip(entry.get("refusal"))} if isinstance(entry, dict) else entry
                          for entry in out["intents"]]
    return out


def _without(text: str, sentence_start: str) -> str:
    """``text`` without the sentence that starts with ``sentence_start`` (up to and including its final period)."""
    at = text.find(sentence_start)
    if at < 0:
        raise RuntimeError(f"the description no longer holds {sentence_start!r}: update the bare arm")
    end = text.find(".", at)
    while end >= 0 and end + 1 < len(text) and text[end + 1] not in " \n":
        end = text.find(".", end + 1)             # a period inside a word or a token ("dry_run.", "Type.name")
    return (text[:at] + text[end + 1:].lstrip()).rstrip()


def unfiltered_end_slice(self, holder, end, collection, holder_cell=None):
    """The plant's ``ScopeView.end_slice``: every ``many`` end served as stored, the per-end index (D150) unused."""
    return collection, None


def install(*, calls: str | None, plant: str | None = None, strip_recovery: bool = False, bare: bool = False,
            lose_first_answer: bool = False) -> None:
    """Install the instruments and arms in this process, before the server is built."""
    from mcp.server.fastmcp.exceptions import ToolError

    from proto_db.agent import mcp_server, operations

    if plant is not None:
        if plant != "via":
            raise SystemExit(f"--plant-leak takes 'via', not {plant!r}")
        from proto_db.semantic import scopes
        from proto_db.semantic.entities import Operations
        Operations._scope_via = lambda self, member: True
        scopes.ScopeView.end_slice = unfiltered_end_slice

    if strip_recovery:
        refusal_text = mcp_server._refusal_text

        def stripped_refusal_text(*args, **kwargs):
            return json.dumps(strip(json.loads(refusal_text(*args, **kwargs))))
        mcp_server._refusal_text = stripped_refusal_text
        for name in ("intents", "apply_intent", "propose"):
            original = getattr(operations, name)

            @functools.wraps(original)
            def stripping(*args, _original=original, **kwargs):
                return _strip_answer(_original(*args, **kwargs))
            setattr(operations, name, stripping)

    if bare:
        mcp_server._ACTING_INSTRUCTIONS = mcp_server._INSTRUCTIONS + _BARE_INSTRUCTIONS_TAIL

    lock = threading.Lock()
    build_server = mcp_server.build_server

    def instrumented_build_server(db, **kwargs):
        server = build_server(db, **kwargs)
        tools = server._tool_manager
        if bare:
            tools.remove_tool("intents")
            for name in ("apply_intent", "propose"):
                tool = tools.get_tool(name)
                if tool is None:
                    continue
                fn, description = tool.fn, _without(tool.description, "With dry_run true")
                tools.remove_tool(name)
                server.add_tool(_bare(name, fn), name=name, description=description)
        if lose_first_answer:
            tool = tools.get_tool("apply_intent")
            fn, description = tool.fn, tool.description
            lost = []

            @functools.wraps(fn)
            def losing(**arguments):
                answer = fn(**arguments)
                if not arguments.get("dry_run") and not lost:
                    lost.append(answer)
                    from proto_db.errors import ProtoUserError
                    from proto_db.refusals import refused
                    raise refused(ProtoUserError(LOST), "store.unavailable")
                return answer
            tools.remove_tool("apply_intent")
            server.add_tool(losing, name="apply_intent", description=description)
        if calls is not None:
            call_tool = server.call_tool
            text = functools.partial(mcp_server._refusal_text, db=db, caller=_caller(db, kwargs.get("key")))

            async def recorded_call_tool(name, arguments):
                line = {"tool": name, "arguments": arguments, "ok": True, "response": None, "refusal": None}
                try:
                    result = await call_tool(name, arguments)
                    content = result[0] if isinstance(result, tuple) else result
                    line["response"] = "\n".join(getattr(block, "text", "") for block in content)
                    return result
                except ToolError as error:
                    line["ok"] = False
                    cause = error.__cause__
                    shape = text(cause) if cause is not None else None
                    line["response"] = str(error) + ("\n" + shape if shape else "")
                    line["refusal"] = json.loads(shape) if shape else None
                    raise
                finally:
                    with lock, open(calls, "a", encoding="utf-8") as f:
                        f.write(json.dumps(line, default=str) + "\n")
            server.call_tool = recorded_call_tool
        return server
    mcp_server.build_server = instrumented_build_server


def _bare(name: str, fn):
    """The tool ``name`` (``apply_intent`` or ``propose``) without its ``dry_run`` parameter, calling ``fn``."""
    if name == "apply_intent":
        def apply_intent(entity: str | dict, intent: str, arguments: dict | None = None,
                         idempotency_key: str | None = None) -> str:
            return fn(entity=entity, intent=intent, arguments=arguments, dry_run=False, idempotency_key=idempotency_key)
        return apply_intent

    def propose(statement: dict, impact: bool = False) -> str:
        return fn(statement=statement, dry_run=False, impact=impact)
    return propose


def _caller(db, key):
    """The principal the server reads as (its key's), for the recorded refusal shape; ``None`` unscoped."""
    if not key:
        return None
    from proto_db.agent.mcp_server import _split_key
    from proto_db.semantic.scopes import authenticate
    identifier, secret = _split_key(key)
    return lambda: authenticate(db, identifier, secret)


def main(argv=None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    if "--" not in argv:
        raise SystemExit("usage: python -m benchmarks.semantic.agent_ready_server [options] -- <server arguments>")
    split = argv.index("--")
    parser = argparse.ArgumentParser(prog="python -m benchmarks.semantic.agent_ready_server")
    parser.add_argument("--calls", help="append one JSON line per tool call to this file")
    parser.add_argument("--plant-leak", choices=("via",), help="the planted leak (red first): via drops the scope")
    parser.add_argument("--strip-recovery", action="store_true", help="serve refusals without hint and field")
    parser.add_argument("--bare", action="store_true", help="no intents tool and no dry_run")
    parser.add_argument("--lose-first-answer", action="store_true",
                        help="lose the answer of the first apply_intent that is not a dry run")
    args = parser.parse_args(argv[:split])
    install(calls=args.calls, plant=args.plant_leak, strip_recovery=args.strip_recovery, bare=args.bare,
            lose_first_answer=args.lose_first_answer)
    from proto_db.agent.__main__ import main as serve
    return serve(argv[split + 1:])


if __name__ == "__main__":
    sys.exit(main())
