"""The agent surface, inventoried (W0 of the agent-ready system of record; D112).

One table, :data:`TOOLS`, classifies every argument of every agent tool and every field of every answer it gives,
and :data:`REFUSAL` the fields of a refusal (D113).  Each entry is one of three classes:

- ``scoped``: what a caller bound to slices of the data is served under the scope rule (the cells a listing names,
  its cursor, the rows of a query, the reports and notes that name entities, what a refusal says about records);
- ``model``: the catalog and its statements, the same for every caller (a description, a term, a version number);
- ``refused``: never served to a scoped caller (raw mode, whose answers read the stored structure without the
  catalog the scope rule is declared in).

The table is consulted at runtime: every operation's arguments and answer pass through :func:`served` and
:func:`arguments` (``operations._boundary``), field by field, through the policy :data:`POLICY`.  An answer field
the table does not classify never reaches an agent: :func:`served` raises ``ProtoUnexpectedError``, which the
boundary reports content-free (fail closed).  So the table cannot drift from what runs, and a test that enumerates
the registered tools and their answers fails on anything unclassified.

A table entry is a class (it covers the field's whole value) or a map that descends one level: a map's keys are the
fields of an object, the key ``"[]"`` the items of a list.  An answer that is a list is classified by its ``"[]"``.

Scopes do not exist yet.  The only policy is :class:`Unscoped`, which serves every class unchanged: a database that
declares no scope behaves as before, byte for byte.  The scope rule will be another policy, plugged in here, that
decides per class what a bound caller is served (W1).
"""
from __future__ import annotations

from collections.abc import Mapping

from ..catalog.atoms import Entity, Relationship
from ..errors import ProtoUnexpectedError

__all__ = ["SCOPED", "MODEL", "REFUSED", "CLASSES", "TOOLS", "REFUSAL", "Unscoped", "POLICY", "served",
           "served_refusal", "arguments",
           "unclassified_fields", "unclassified_arguments", "unclassified_tools"]

SCOPED, MODEL, REFUSED = "scoped", "model", "refused"
CLASSES = frozenset({SCOPED, MODEL, REFUSED})

#: The fields of a description: every field a catalog Entity or Relationship record may carry (the catalog itself),
#: and what ``describe`` adds to them.  A field the catalog gains is model by construction; an addition is listed here.
_CATALOG_FIELDS = {name: MODEL for name in (*Entity._fields, *Relationship._fields)}
_DESCRIBE = {**_CATALOG_FIELDS,
             "kind": MODEL, "migrations": MODEL, "key_level": MODEL, "conflicts": MODEL, "verbalization": MODEL,
             "verified_queries": MODEL, "version": MODEL,
             # A report samples the entities that break a rule; a note may name an exempted entity (rule_exception).
             "reports": SCOPED, "write_reports": SCOPED, "notes": SCOPED,
             # Raw mode only: counts of the stored records of a type.
             "cells": REFUSED, "records": REFUSED}

#: Every argument and every answer field of every agent tool (see the module docstring).  ``raw`` is refused for a
#: scoped caller in every tool: raw mode reads the stored structure, and scopes are declarations of the catalog.
TOOLS: dict = {
    "list_entities": {
        "arguments": {"filter": MODEL, "limit": MODEL, "after": SCOPED, "raw": REFUSED},
        "answer": {"entities": {"[]": {"type_name": MODEL, "label": MODEL, "meaning": MODEL, "cells": SCOPED}},
                   "next": SCOPED, "roots": REFUSED, "cells": REFUSED},
    },
    "describe": {
        "arguments": {"type_name": MODEL, "raw": REFUSED, "qualifiers": MODEL, "baseline": MODEL, "as_of": MODEL},
        "answer": _DESCRIBE,
    },
    "history": {
        "arguments": {"subject": MODEL, "raw": REFUSED},
        "answer": {"subject": MODEL, "version": MODEL, "statements": MODEL},
    },
    "verified_queries": {
        "arguments": {"type_name": MODEL, "raw": REFUSED},
        "answer": {"[]": MODEL},
    },
    "propose": {
        "arguments": {"statement": MODEL, "attribution": MODEL, "raw": REFUSED, "max_open": MODEL},
        "answer": {"id": MODEL},
    },
    "check_answerable": {
        "arguments": {"terms": MODEL, "raw": REFUSED, "baseline": MODEL},
        "answer": {"answerable": MODEL, "matches": MODEL, "unmatched": MODEL, "suggestions": MODEL,
                   "grounded": MODEL, "not_to_confuse_with": MODEL},
    },
    "query": {
        # A tree names cells and roots (its origins) and constants a caller compares stored values with.
        "arguments": {"tree": SCOPED, "raw": REFUSED, "checked": MODEL, "baseline": MODEL},
        "answer": {"rows": SCOPED, "explain": SCOPED, "caveats": SCOPED, "version": MODEL, "query": SCOPED,
                   "terms": MODEL, "diagnostics": MODEL, "trust": MODEL, "ok": MODEL},
    },
    "check_query": {
        "arguments": {"tree": SCOPED, "raw": REFUSED},
        "answer": {"ok": MODEL, "diagnostics": MODEL, "version": MODEL},
    },
}

#: The fields of a refusal (D113).  Its code, rule, field, hint and retry are fixed or declared text (model); what it
#: says about records (the message of an evaluation failure, the entity, the values) is served inside the slice.
REFUSAL: dict = {"code": MODEL, "rule": MODEL, "field": MODEL, "hint": MODEL, "retry": MODEL, "message": SCOPED,
                 "entity": SCOPED, "values": SCOPED}


class Unscoped:
    """The policy of a caller bound to no slice: every class is served unchanged (S5).  The scope rule is a
    subclass that decides what a bound caller is served of a ``scoped`` field and refuses a ``refused`` one."""

    def serve(self, tool: str, path: str, cls: str, value):
        """What the caller is served of the field ``path`` of ``tool``'s answer (or argument), of class ``cls``."""
        return value


#: The policy every operation consults (an unscoped caller until scopes exist).
POLICY = Unscoped()


def _walk(spec, value, path: str, out: list, serve):
    """``value`` as ``serve`` serves it, walked against ``spec``; each field ``spec`` does not classify is appended to
    ``out`` (its path) and left out."""
    if isinstance(spec, str):
        return serve(path, spec, value)
    if isinstance(value, list) and "[]" in spec:
        return [_walk(spec["[]"], item, f"{path}[]", out, serve) for item in value]
    if isinstance(value, Mapping):
        kept = {}
        for key, item in value.items():
            where = key if not path else f"{path}.{key}"
            if key not in spec:
                out.append(where)
                continue
            kept[key] = _walk(spec[key], item, where, out, serve)
        return kept
    return serve(path, MODEL, value) if value is None else _unexpected(path, out, value)


def _unexpected(path: str, out: list, value):
    """A value whose shape the table does not describe (a list where it expects an object, or the reverse)."""
    out.append(path or "<answer>")
    return value


def unclassified_fields(tool: str, answer) -> list:
    """The paths of the fields of ``answer`` that the entry of ``tool`` does not classify (``[]``: none)."""
    out: list = []
    _walk(TOOLS[tool]["answer"], answer, "", out, lambda path, cls, value: value)
    return out


def served(tool: str, answer, policy: Unscoped | None = None):
    """``answer`` as ``policy`` (default :data:`POLICY`) serves it, field by field through the table.  A field the
    table does not classify is ``ProtoUnexpectedError`` naming it: nothing unclassified reaches an agent."""
    policy = POLICY if policy is None else policy
    out: list = []
    shown = _walk(TOOLS[tool]["answer"], answer, "", out, lambda path, cls, value: policy.serve(tool, path, cls, value))
    if out:
        raise ProtoUnexpectedError(f"The answer of {tool} has fields the agent surface does not classify: {out}; "
                                   f"classify them in proto_db.agent.surface.TOOLS before they reach an agent")
    return shown


def served_refusal(shape: Mapping, policy: Unscoped | None = None) -> dict:
    """The refusal ``shape`` (D113) as ``policy`` serves it, field by field through :data:`REFUSAL`; a field it does
    not classify is ``ProtoUnexpectedError``."""
    policy = POLICY if policy is None else policy
    out: list = []
    shown = _walk(REFUSAL, shape, "", out, lambda path, cls, value: policy.serve("refusal", path, cls, value))
    if out:
        raise ProtoUnexpectedError(f"A refusal has fields the agent surface does not classify: {out}")
    return shown


def arguments(tool: str, given: Mapping, policy: Unscoped | None = None) -> dict:
    """``given`` (the arguments of a call of ``tool`` by name, ``db`` excluded) as ``policy`` serves them.  An
    argument the table does not classify is ``ProtoUnexpectedError``."""
    policy = POLICY if policy is None else policy
    spec = TOOLS[tool]["arguments"]
    missing = unclassified_arguments(tool, given)
    if missing:
        raise ProtoUnexpectedError(f"{tool} takes arguments the agent surface does not classify: {missing}")
    return {name: policy.serve(tool, name, spec[name], value) for name, value in given.items()}


def unclassified_arguments(tool: str, names) -> list:
    """The argument names of ``names`` that the entry of ``tool`` does not classify."""
    spec = TOOLS[tool]["arguments"]
    return sorted(name for name in names if name not in spec)


def unclassified_tools(names) -> list:
    """The tool names of ``names`` that the table has no entry for."""
    return sorted(name for name in names if name not in TOOLS)
