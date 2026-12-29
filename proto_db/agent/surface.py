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

Two policies decide what a caller is served.  :class:`Unscoped` (a caller without a principal) serves every class
unchanged: a database that declares no scope behaves as before, byte for byte.  :class:`Scoped` (a caller with a
principal, D116) serves a ``model`` field unchanged, never serves a ``refused`` one (raw mode is refused before
anything runs), and serves a ``scoped`` field as the scope rule made it: the operations read through a session scoped
by the principal, so the rows, the listing's cells and the counts are already inside the slice; what no scoped read
produces is withheld here, fail closed (the audit and write reports of ``describe``, which sample every slice, and its
``rule_exception`` notes, which name exempted entities).
"""
from __future__ import annotations

from collections.abc import Mapping

from ..catalog.atoms import Entity, Relationship
from ..errors import ProtoUnexpectedError

__all__ = ["SCOPED", "MODEL", "REFUSED", "CLASSES", "TOOLS", "REFUSAL", "IMPACT", "Unscoped", "Scoped", "POLICY",
           "SCOPED_POLICY", "served",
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
             # What a scoped caller may learn of other slices through the type's rules (D115): fixed by the model.
             "known_disclosures": MODEL,
             # A report samples the entities that break a rule; a note may name an exempted entity (rule_exception).
             "reports": SCOPED, "write_reports": SCOPED, "notes": SCOPED,
             # Raw mode only: counts of the stored records of a type.
             "cells": REFUSED, "records": REFUSED}

#: The fields of a refusal (D113).  Its code, rule, field, hint and retry are fixed or declared text (model); what it
#: says about records (the message of an evaluation failure, the entity, the values) is served inside the slice.
REFUSAL: dict = {"code": MODEL, "rule": MODEL, "field": MODEL, "hint": MODEL, "retry": MODEL, "message": SCOPED,
                 "entity": SCOPED, "values": SCOPED}

#: The fields of an impact report (W10, D148).  What reads only the model (the statement it reports on, the version, the
#: scope declarations and agent modes that change, the sections a scoped caller is not given) is the same for every
#: caller; the figures, the principals, whether it ran in full and what it did not run are computed inside the caller's
#: slice; the acceptance, the rules and the migrations count every slice, and a scoped caller is never served them
#: (:class:`Scoped` withholds them even if an operation produced them, fail closed).
IMPACT: dict = {"version": MODEL, "change": MODEL, "complete": SCOPED, "not_run": SCOPED, "withheld": MODEL,
                "verified_queries": SCOPED, "unchanged": SCOPED, "rules": SCOPED, "scopes": MODEL,
                "principals": SCOPED, "intents": MODEL, "migrations": SCOPED, "acceptance": SCOPED}
#: The sections of an impact report a scoped caller is never served.
_IMPACT_WITHHELD = frozenset({"acceptance", "rules", "migrations"})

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
        # A rule exception names an exempted record, and an authenticated attribution a principal (D118).
        "answer": {"subject": MODEL, "version": MODEL, "statements": SCOPED},
    },
    "verified_queries": {
        "arguments": {"type_name": MODEL, "raw": REFUSED},
        "answer": {"[]": MODEL},
    },
    "propose": {
        "arguments": {"statement": MODEL, "attribution": MODEL, "raw": REFUSED, "max_open": MODEL, "dry_run": MODEL,
                      "impact": MODEL},
        # A dry run (D137) answers the version it read and the refusal the real call would meet, a refusal's fields
        # classified as every refusal's are; with impact, the proposal's impact report (D148).
        "answer": {"id": MODEL, "dry_run": MODEL, "version": MODEL, "refusal": REFUSAL, "impact": IMPACT},
    },
    # The impact report of an open proposal (W10, D148), recomputed on every call.
    "impact": {
        "arguments": {"statement": MODEL, "raw": REFUSED},
        "answer": IMPACT,
    },
    "check_answerable": {
        "arguments": {"terms": MODEL, "raw": REFUSED, "baseline": MODEL},
        # Matched against the vocabulary of the types the caller may read (D118).
        "answer": {"answerable": SCOPED, "matches": SCOPED, "unmatched": SCOPED, "suggestions": SCOPED,
                   "grounded": SCOPED, "not_to_confuse_with": MODEL},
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
    # The intents a caller may apply to an entity it reads (W4, D139): the type's intents are the model's; whether each
    # applies, and the refusal it would meet, are computed on the record inside the caller's slice.
    "intents": {
        "arguments": {"entity": SCOPED},
        "answer": {"entity": SCOPED, "type_name": SCOPED, "version": MODEL,
                   "intents": {"[]": {"name": MODEL, "intent": MODEL, "meaning": MODEL, "parameters": MODEL,
                                      "agent": MODEL, "runs_as": MODEL, "applicable": SCOPED,
                                      "refusal": REFUSAL}}},
    },
    # The one business write of the agent interface (W4, D139 to D141): an intent the caller's roles open, applied in
    # its slice, or requested from a person.  What it answers is about records the caller reads.
    "apply_intent": {
        "arguments": {"entity": SCOPED, "intent": MODEL, "arguments": SCOPED, "dry_run": MODEL,
                      "idempotency_key": SCOPED, "attribution": MODEL},
        "answer": {"applied": SCOPED, "requested": SCOPED, "intent": MODEL, "entity": SCOPED, "request": SCOPED,
                   "version": MODEL, "reports": SCOPED, "idempotency_key": SCOPED, "replayed": SCOPED,
                   "dry_run": MODEL, "refusal": REFUSAL},
    },
    # The caller's own requests (W4, D140): records of the system module it made, its targets inside its slice.
    "intent_requests": {
        "arguments": {"status": MODEL},
        "answer": {"version": MODEL, "requests": SCOPED},
    },
    # Who the caller reads as (D116): its own principal, roles and bindings, served to itself.
    "whoami": {
        "arguments": {},
        "answer": {"principal": SCOPED, "name": SCOPED, "kind": SCOPED, "answerable": SCOPED, "credential": SCOPED,
                   "roles": SCOPED, "readable": SCOPED, "bindings": SCOPED, "unbound": SCOPED, "withheld": MODEL},
    },
}


class Unscoped:
    """The policy of a caller bound to no slice: every class is served unchanged (S5).  The scope rule is a
    subclass that decides what a bound caller is served of a ``scoped`` field and refuses a ``refused`` one."""

    def serve(self, tool: str, path: str, cls: str, value):
        """What the caller is served of the field ``path`` of ``tool``'s answer (or argument), of class ``cls``."""
        return value


#: A field a policy withholds: left out of the answer, as a field the table does not classify is never served.
_OMITTED = object()


class Scoped(Unscoped):
    """The policy of a caller with a principal (D116; see the module docstring): ``refused`` never served, the
    ``scoped`` fields no scoped read produces withheld (fail closed), everything else as the scoped operation
    answered it."""

    #: The ``scoped`` fields of a tool's answer withheld from a scoped caller, by tool.
    WITHHELD = {"describe": frozenset({"reports", "write_reports"}), "impact": _IMPACT_WITHHELD,
                "propose": frozenset(f"impact.{name}" for name in _IMPACT_WITHHELD)}
    #: The note kinds of ``describe`` withheld from a scoped caller: they name entities of any slice.
    WITHHELD_NOTES = frozenset({"rule_exception"})

    def serve(self, tool: str, path: str, cls: str, value):
        if cls == REFUSED:
            return _OMITTED
        if cls == SCOPED and path in self.WITHHELD.get(tool, ()):
            return _OMITTED
        if tool == "describe" and path == "notes" and isinstance(value, Mapping):
            kept = {subject: {kind: note for kind, note in kinds.items() if kind not in self.WITHHELD_NOTES}
                    for subject, kinds in value.items()}
            kept = {subject: kinds for subject, kinds in kept.items() if kinds}
            return kept if kept else _OMITTED
        return value


#: The policy every operation consults for an unscoped caller.
POLICY = Unscoped()
#: The policy of a caller with a principal (D116).
SCOPED_POLICY = Scoped()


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
            shown = _walk(spec[key], item, where, out, serve)
            if shown is not _OMITTED:
                kept[key] = shown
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
    served = {name: policy.serve(tool, name, spec[name], value) for name, value in given.items()}
    return {name: value for name, value in served.items() if value is not _OMITTED}


def unclassified_arguments(tool: str, names) -> list:
    """The argument names of ``names`` that the entry of ``tool`` does not classify."""
    spec = TOOLS[tool]["arguments"]
    return sorted(name for name in names if name not in spec)


def unclassified_tools(names) -> list:
    """The tool names of ``names`` that the table has no entry for."""
    return sorted(name for name in names if name not in TOOLS)
