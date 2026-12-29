"""``python -m proto_db.agent --path P --database D [--mapping module=import.path ...] [--raw] [--checked] [--log FILE] [--usage-log FILE [--log-trees]] [--agent-name NAME] [--on-behalf-of WHO] [--max-open-proposals N] [--baseline] [--read-only] [--http [--host H] [--port P] [--anonymous NAME] [--allow-propose]] [--budget-records N] [--budget-seconds S] [--max-request-bytes N] [--rate N]``:
the MCP server of the agent interface over stdio (:func:`proto_db.agent.mcp_server.serve`) or Streamable HTTP
(:func:`proto_db.agent.http.serve_http`).

The operator's log (what the agent is not told) is discarded unless ``--log FILE`` names a file to append it
to; it never goes to the server's stderr, which the MCP client collects.

``--usage-log FILE`` appends one JSON line per tool call, ``{"tool", "request_bytes", "response_bytes"}`` (the
UTF-8 bytes of the JSON arguments and of the answer): the agent experiment's cost measures.  With ``--log-trees``
(opt-in: a tree may hold constants a user typed) a ``query`` line also holds the ``tree`` the agent sent, the
``trust`` its answer stated and the ``version`` it read, which ``python -m proto_db.agent.evaluate`` re-runs and
reports.

The model write is ``propose``; the server attributes every proposal to ``--agent-name`` acting ``--on-behalf-of``
someone (defaults ``mcp-agent`` and ``operator``), which the agent cannot change: it never accepts.  A server that
reads as a principal also offers ``intents`` and ``intent_requests`` and, unless read-only, ``apply_intent``, the one
business write: an intent the principal's roles open, applied in its slice (D139 to D141).
``--max-open-proposals N`` bounds the open proposals that attribution may hold (default 100,
``proto_db.agent.operations.OPEN_PROPOSALS_LIMIT``): one more is refused until a person accepts or withdraws one.

The key of a credential (``identifier:secret``) in the environment variable ``PROTODB_AGENT_KEY`` makes the server
read as that credential's principal (D116): only what its roles and bindings let it read, with ``whoami``; a
proposal then records the principal as its authenticated author.  The key is read from the environment, never from
the command line, which other users of the machine can list.  Without it the server reads unscoped: whoever reaches
it sees everything.

``--http [--host H] [--port P]`` serves the database over Streamable HTTP at ``http://H:P/mcp`` instead of stdio
(:func:`proto_db.agent.http.serve_http`, D122).  Every request then reads as the principal of the key it presents
(``Authorization: Bearer identifier:secret``); ``--anonymous NAME`` names the principal a request without a key reads
as (otherwise such a request is refused).  Over HTTP the space is opened read-only and no write tool is offered,
unless ``--allow-propose`` (refused with ``--anonymous``).

What one call may cost (D123): ``--budget-records N`` and ``--budget-seconds S`` (records an evaluation may visit,
seconds it may run), ``--max-request-bytes N`` (bytes of a call's JSON arguments) and ``--rate N`` (calls per minute
per key).  Each is unlimited over stdio unless given; over HTTP each has a default
(``proto_db.agent.http.DEFAULT_*``), and ``0`` makes it unlimited."""
import argparse
import os
import sys


def parse_mapping(items) -> dict:
    """``{module: import path}`` from ``--mapping module=import.path`` items."""
    out = {}
    for item in items or ():
        name, sep, path = item.partition("=")
        if not sep or not name or not path:
            raise SystemExit(f"--mapping takes module=import.path, not {item!r}")
        out[name] = path
    return out


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(prog="python -m proto_db.agent", description=__doc__.splitlines()[0])
    parser.add_argument("--path", required=True, help="the directory of the FileStorage space")
    parser.add_argument("--database", required=True, help="the database to serve")
    parser.add_argument("--mapping", action="append", metavar="MODULE=IMPORT.PATH",
                        help="where the code of a registry module is imported from (repeatable)")
    parser.add_argument("--raw", action="store_true", help="expose only the stored structure (no catalog)")
    parser.add_argument("--checked", action="store_true",
                        help="serve check_query, and let query answer diagnostics instead of rows when it finds an error")
    parser.add_argument("--log", metavar="FILE", help="append the operator's log to FILE (default: discarded; "
                                                      "never the server's stderr, which the MCP client collects)")
    parser.add_argument("--usage-log", metavar="FILE", help="append one JSON line per tool call to FILE: "
                        '{"tool", "request_bytes", "response_bytes"} (default: not measured)')
    parser.add_argument("--log-trees", action="store_true", help="with --usage-log, also log each query's tree, "
                        "the trust its answer stated and the version it read (for python -m proto_db.agent.evaluate; "
                        "a tree may hold constants a user typed)")
    parser.add_argument("--agent-name", default="mcp-agent", help="the agent the proposals are attributed to")
    parser.add_argument("--on-behalf-of", default="operator", help="who the agent acts for in the attribution")
    parser.add_argument("--max-open-proposals", type=int, default=None, metavar="N",
                        help="the open proposals (not yet accepted or withdrawn) the server's attribution may hold; one "
                        "more propose is refused until a person accepts or withdraws one (default: "
                        "proto_db.agent.operations.OPEN_PROPOSALS_LIMIT, 100)")
    parser.add_argument("--baseline", action="store_true", help="serve exactly the 2026-11-18 interface (four tools "
                        "and its describe answers; no propose, no verified_queries, no history, no trust, no "
                        "grounding): the agent experiment's baseline")
    parser.add_argument("--read-only", action="store_true", help="offer no propose and open the space read-only: "
                        "nothing an agent does through the server writes to the database")
    parser.add_argument("--http", action="store_true", help="serve Streamable HTTP at http://HOST:PORT/mcp instead "
                        "of stdio; every request reads as the key it presents (Authorization: Bearer "
                        "identifier:secret), and the space is opened read-only unless --allow-propose")
    parser.add_argument("--host", default="127.0.0.1", help="with --http, the address to listen on (default "
                        "127.0.0.1; 0.0.0.0 in a container)")
    parser.add_argument("--port", type=int, default=8000, help="with --http, the port to listen on (default 8000)")
    parser.add_argument("--anonymous", metavar="NAME", help="with --http, the proto.Principal a request without a "
                        "key reads as (its roles and bindings decide what it reads); without it such a request is "
                        "refused")
    parser.add_argument("--allow-propose", action="store_true", help="with --http, open the space writable and offer "
                        "propose and apply_intent to a principal's key (refused with --anonymous)")
    parser.add_argument("--budget-records", type=int, metavar="N", help="the records the evaluation of one call may "
                        "visit (0: unlimited)")
    parser.add_argument("--budget-seconds", type=float, metavar="S", help="the seconds the evaluation of one call may "
                        "run (0: unlimited)")
    parser.add_argument("--max-request-bytes", type=int, metavar="N", help="the bytes of a call's JSON arguments "
                        "(0: unlimited)")
    parser.add_argument("--rate", type=int, metavar="N", help="the calls per minute of one key (0: unlimited)")
    args = parser.parse_args(argv)
    for name in ("budget_records", "budget_seconds", "max_request_bytes", "rate"):
        if getattr(args, name) is not None and getattr(args, name) < 0:
            parser.error(f"--{name.replace('_', '-')} takes a number >= 0 (0: unlimited)")
    if not args.http and (args.anonymous or args.allow_propose):
        parser.error("--anonymous and --allow-propose are options of --http")
    if args.read_only and args.allow_propose:
        parser.error("--read-only and --allow-propose contradict each other: choose one")
    if args.anonymous and args.allow_propose:
        parser.error("an anonymous principal reads a server that writes nothing: drop --allow-propose")
    if args.http and (args.raw or args.baseline):
        parser.error("the HTTP server reads as each request's principal, through the model: it serves neither --raw "
                     "nor --baseline")
    if args.http and os.environ.get("PROTODB_AGENT_KEY"):
        parser.error("over --http each request presents its own key: unset PROTODB_AGENT_KEY")
    if args.max_open_proposals is not None and args.max_open_proposals < 1:
        parser.error(f"--max-open-proposals takes a positive number, not {args.max_open_proposals}")
    if os.getcwd() not in sys.path:
        sys.path.insert(0, os.getcwd())     # mapped modules import from the working directory (preflight F41)
    try:
        import mcp  # noqa: F401
    except ImportError:
        raise SystemExit("The MCP server needs the optional extra 'agent': pip install proto_db[agent]") from None
    from . import mcp_server
    from .operations import OPEN_PROPOSALS_LIMIT
    limit = OPEN_PROPOSALS_LIMIT if args.max_open_proposals is None else args.max_open_proposals
    if args.http:
        from . import http

        def limit_of(given, default):
            return default if given is None else (given or None)
        http.serve_http(args.path, args.database, host=args.host, port=args.port, mapping=parse_mapping(args.mapping),
                        read_only=not args.allow_propose, anonymous=args.anonymous,
                        budget_records=limit_of(args.budget_records, http.DEFAULT_BUDGET_RECORDS),
                        budget_seconds=limit_of(args.budget_seconds, http.DEFAULT_BUDGET_SECONDS),
                        max_request_bytes=limit_of(args.max_request_bytes, http.DEFAULT_MAX_REQUEST_BYTES),
                        rate=limit_of(args.rate, http.DEFAULT_RATE), log=args.log, usage_log=args.usage_log,
                        agent_name=args.agent_name, on_behalf_of=args.on_behalf_of, max_open_proposals=limit,
                        checked=args.checked)
        return 0
    mcp_server.serve(args.path, args.database, mapping=parse_mapping(args.mapping), raw=args.raw, checked=args.checked,
                     log=args.log, usage_log=args.usage_log, agent_name=args.agent_name,
                     on_behalf_of=args.on_behalf_of, baseline=args.baseline, log_trees=args.log_trees,
                     max_open_proposals=limit, read_only=args.read_only, key=os.environ.get("PROTODB_AGENT_KEY") or None,
                     budget_records=args.budget_records or None, budget_seconds=args.budget_seconds or None,
                     max_request_bytes=args.max_request_bytes or None, rate=args.rate or None)
    return 0


if __name__ == "__main__":
    sys.exit(main())
