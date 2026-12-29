"""``python -m proto_db.agent --path P --database D [--mapping module=import.path ...] [--raw] [--checked] [--log FILE] [--usage-log FILE [--log-trees]] [--agent-name NAME] [--on-behalf-of WHO] [--max-open-proposals N] [--baseline]``:
the MCP server of the agent interface over stdio (:func:`proto_db.agent.mcp_server.serve`).

The operator's log (what the agent is not told) is discarded unless ``--log FILE`` names a file to append it
to; it never goes to the server's stderr, which the MCP client collects.

``--usage-log FILE`` appends one JSON line per tool call, ``{"tool", "request_bytes", "response_bytes"}`` (the
UTF-8 bytes of the JSON arguments and of the answer): the agent experiment's cost measures.  With ``--log-trees``
(opt-in: a tree may hold constants a user typed) a ``query`` line also holds the ``tree`` the agent sent, the
``trust`` its answer stated and the ``version`` it read, which ``python -m proto_db.agent.evaluate`` re-runs and
reports.

The only write is ``propose``; the server attributes every proposal to ``--agent-name`` acting ``--on-behalf-of``
someone (defaults ``mcp-agent`` and ``operator``), which the agent cannot change: it never accepts.
``--max-open-proposals N`` bounds the open proposals that attribution may hold (default 100,
``proto_db.agent.operations.OPEN_PROPOSALS_LIMIT``): one more is refused until a person accepts or withdraws one.

The key of a credential (``identifier:secret``) in the environment variable ``PROTODB_AGENT_KEY`` makes the server
read as that credential's principal (D116): only what its roles and bindings let it read, with ``whoami``; a
proposal then records the principal as its authenticated author.  The key is read from the environment, never from
the command line, which other users of the machine can list.  Without it the server reads unscoped: whoever reaches
it sees everything."""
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
    parser.add_argument("--read-only", action="store_true", help="offer no propose: nothing an agent does through the "
                        "server writes to the database")
    args = parser.parse_args(argv)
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
    mcp_server.serve(args.path, args.database, mapping=parse_mapping(args.mapping), raw=args.raw, checked=args.checked,
                     log=args.log, usage_log=args.usage_log, agent_name=args.agent_name,
                     on_behalf_of=args.on_behalf_of, baseline=args.baseline, log_trees=args.log_trees,
                     max_open_proposals=limit, read_only=args.read_only, key=os.environ.get("PROTODB_AGENT_KEY") or None)
    return 0


if __name__ == "__main__":
    sys.exit(main())
