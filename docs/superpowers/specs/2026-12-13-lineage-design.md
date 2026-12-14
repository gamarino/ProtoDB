# Lineage: identity across periods (D111)

Status: approved approach (maintainer, 2026-12-13: "opción A"). Amends D108 and D109.

## Why

An external review of D108/D109 found that `supersede` ends an identified atom and relates a successor in a new
cell, joined to its predecessor only by the relationship key. Whatever points at the January price agreement keeps
pointing at January after the July change: a quote should (it was made at that price), a "the current agreement of
this customer" reference should not. Nothing records that July succeeds January, so nothing can follow it, and the
same gap would block split and merge (one thing becoming several, several becoming one). There are no
installations yet, so the stored format can still change at the cost of the work alone.

## Decision (approach A)

Two identities joined by a **lineage link**, not one identity holding several periods.

1. **Lineage links are stored.** `supersede(atom, at, ...)` records in the same operation that the successor
   succeeds the atom: the successor's cell record holds its predecessors, the predecessor's its successors, both
   as tuples of cell handles (many-to-many, so split and merge need no new shape). The links are system data of the
   record, not elements of the type: never written by `create`/`relate`/`update`, never listed as fields, carried
   by the format.
2. **A role chooses what it follows**, with a new `binding="lineage"` beside `identity` and `version`. It is allowed only on a role whose target is an identified type with a period (refused otherwise,
   naming why). The stored value is the cell handle it was given, as for `identity`. Reading it resolves along the
   lineage (forward through successors, backward through predecessors) to the member whose period holds at the
   reading's date:
   - a session or snapshot opened with a valid-time date (`semantic(tr, valid_at=...)`) uses that date;
   - otherwise the date is now (today for a `date` period, the current UTC instant for a `datetime` one);
   - no member holding at the date resolves to nothing (`None` for a `one` end), as a lapsed fact;
   - more than one member holding at the date (only possible after a split) is refused with the candidates named,
     never a silent pick.
   `binding="identity"` keeps today's behaviour: pinned to the cell (the tutorial's quote).
3. **The session's valid time.** `semantic(tr, valid_at=d)` (and the same on snapshots) sets the date for lineage
   roles and filters what navigation returns of a `many` end whose members have a period (closes the D109 gap
   "session reads are not filtered by valid_at" for navigation; `get(handle)` of a cell still returns the cell as
   stored, since a cell is one record). A query without its own `valid_at` takes the session's.
4. **Queries.** A path step through a lineage role resolves at the query's `valid_at` (or the session's, or now),
   with the same refusal for an ambiguous lineage. The caveat `valid_time_unrestricted` is not raised by a lineage
   step that resolved at an explicit date.
5. **Reading a lineage.** `session.lineage(handle)` returns the members of the handle's lineage in order of their
   periods, each `{"entity": handle, "start": ..., "end": ..., "predecessors": (...), "successors": (...)}`; the agent
   `describe` of an entity of such a type does not change, and the MCP `query` description names the lineage
   binding.
6. **Split and merge are not built**, but the shape is theirs: a split is one predecessor with several successors
   whose periods may overlap only if the key differs; a merge, several predecessors and one successor. D111 records
   what they will need (an operation that writes the links and the partition of the roles).
7. **Format.** The lineage tuples are new record content; follow the precedent of D108/D109 for whether a format
   feature is claimed. A database with no superseded atom writes nothing new.

## Non-goals

- Converting stored relationships to identified, or giving a stored type a period (separate migration, next).
- Split and merge operations.
- Per-field periods.

## What is left to the builder

Storage keys of the links, the error texts (no decision codes in messages: `tests/unit/test_message_text.py`),
where the session date lives, and the exact shape of `lineage()` beyond the keys above.
