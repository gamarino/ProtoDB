"""The agent interface of the semantic model (spec section 11; Task 7).

- :mod:`proto_db.agent.operations` holds the neutral operations (``list_entities``, ``describe``,
  ``check_answerable``, ``query``, ``verified_queries``, ``propose``) and their JSON form; it imports no third-party package;
- :mod:`proto_db.agent.mcp_server` serves them as MCP tools of the same names (``serve``); it needs the
  optional extra ``agent`` (the MCP SDK), imported only when the server starts;
- ``python -m proto_db.agent --path P --database D [--mapping module=import.path ...] [--raw]`` runs the
  server over stdio;
- :mod:`proto_db.agent.http` serves the same tools over Streamable HTTP, one database per process, every call read
  as the principal of the key it presents (``python -m proto_db.agent --http``; optional extra ``agent-http``; D122);
- :mod:`proto_db.agent.evaluate` is the operator's evaluation of an agent against the model's verified queries
  (``python -m proto_db.agent.evaluate``); it is no agent tool, and is not imported here (D98).

Agents write proposals of the model (``propose``, which a person accepts) and, as a principal, apply the intents
their roles open (``apply_intent``; D139): the interface reads one version of the database at a time.
"""
from .operations import (check_answerable, describe, from_json, list_entities, propose, query, to_json,
                         verified_queries)

__all__ = ["list_entities", "describe", "check_answerable", "query", "propose", "verified_queries", "to_json",
           "from_json"]
