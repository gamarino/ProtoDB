# Relationship identity and valid time: design

Date: 2026-12-13. Source: the external review of 2026-12-13 (point 2: "decide relationship identity and valid time
before adding more surface, because both touch the format"). The maintainer asked for both, complete, unattended;
the calls below are the implementer's, recorded so they can be reviewed.

## Intent

Two gaps of the evolving semantic model, named by the review:

1. **A relationship atom has no identity.** Changing the quantity of an order line is `unrelate` plus `relate`: the
   line has no history of its own, carries no notes, and cannot take part in another relationship (a delivery line
   that refers to an order line). ER calls the missing concept an associative entity; UML an association class.
2. **Valid time is deferred (D72).** The database knows when it learned a fact (transaction time: every version is
   readable `as_of`), not when the fact was true in the world. A correction (the price was always 24.67, it was typed
   as 26.47) and a change in the world (the price is 24.67 from June) are the same `update`.

Both are decided together because valid time needs identity: a period that ends is an update of the record that
holds it, and an atom cannot be updated.

## Goals

- A relationship may declare that its atoms have identity. Such an atom lives in a cell of its own: it is updated in
  place (with every check a write of its fields makes), read `as_of` any version like an entity, carries notes, is a
  valid role target (so it takes part in other relationships), and is a row with an `entity` in every answer.
- An entity type or an identified relationship may declare a valid-time period. A query reads the world at a date
  (`valid_at`); a change in the world is a new record whose period starts when the old one's ends (`supersede`); a
  correction is an `update`, as today. A relationship key holds per period: two atoms of one key value may not have
  overlapping periods.
- Nothing stored changes meaning: a relationship that does not declare identity, and a type that declares no
  period, read and write exactly as before (byte for byte).

## Non-goals

- Converting a stored relationship to an identified one (a migration operation). An install that would make a
  stored relationship identified, or give a stored type a period, is refused while it has stored records; the
  migration is future work, named in the decision.
- Valid time per attribute (a separate period for each field). The period is the record's, as in SQL:2011
  application-time period tables: one record, one period.
- Valid time on plain atoms (non-identified relationships): refused, since their periods could never end.
- Temporal joins, period arithmetic in the expression language beyond containment, coalescing of adjacent periods.

## Anti-goals

- A second identity scheme. An identified atom's identity is a cell, as an entity's is; nothing else.
- A sum over a type with periods that silently adds every period. A query that reads such a type without `valid_at`
  carries a caveat, as a warned rule does.

## Approaches considered (identity)

1. **Cell-backed atoms, opt-in per relationship (chosen).** `__identified__ = True` on the relationship class; the
   catalog's Relationship record gains `identified` (a migrated field under `semantic_evolution`, so a record without
   it is written as before). `relate` creates a cell (`<type>#<hex>`, R260) holding the atom and puts its handle in
   each end; everything that already works for an entity cell (update, notes, as-of reads, handles as role targets,
   history of the cell) works for the atom. Cost: the code paths that assume "an end of a relationship holds atoms"
   branch on `identified`.
2. **Identity for every relationship.** Simpler model, but every stored relationship would need a migration and the
   format of every end would change: refused by "nothing stored changes meaning".
3. **An oid-based identity without a cell.** Keeps atoms inside the ends, identifies them by object id. Refused: an
   atom's oid changes on every rewrite (atoms are immutable values), so it is not an identity; notes, as-of reads and
   role targets all key on cells.

## Approaches considered (valid time)

1. **A record period, declared by `Validity` (chosen).** `__validity__ = Validity(start="valid_from",
   end="valid_to", kind="date")` (kind `date` or `datetime`) declares two stored fields, `start` required and `end`
   optional (open), half-open `[start, end)`; the catalog's entity record gains `validity` (`{"start", "end",
   "kind"}`, a migrated field). Writes check `start < end`. A query key `valid_at` (a date or a datetime of the
   declared kind) keeps the members of a type with a period whose period contains it, at every read of the tree
   (extent, `via` ends, aggregates); types without a period are unaffected. The expression operator `valid_at`
   (reserved since D72) is the predicate `["valid_at", instant]` on the record read, usable in `where`, rules and
   defined concepts. `SemanticSession.supersede(handle, at, **changes)` ends the record's period at `at` and creates
   its successor from `at` with the changes (for an identified atom, with the same roles; for an entity, a new cell
   whose `supersedes` field names the old one is NOT made: an entity's period is its existence, so `supersede` takes
   identified relationships only, and an entity's period is ended by an `update` of its end field).
2. **Per-attribute periods.** More expressive, but every field would become a list of periods: a new storage shape
   for every value. Refused for this step.
3. **Valid time in a separate history root.** A parallel store that could disagree with the records: refused, as
   D95 refused a parallel audit table.

## Design

### Identity (D108)

- Declaration: `class OrderLine(Relationship): __identified__ = True`. Composition: `identified` is inherited and may
  not be redefined by a subtype (as the key); a relationship supertype and its subtypes agree.
- Storage: an identified atom is a record of the relationship's class in its own cell. Each end that holds atoms of
  the relationship holds the cell's `MutableObject` handle instead (or the `{member, key}` entry with the handle as
  member, for an end with a maintained key).
- `relate` creates the cell; `unrelate` removes the handle from every end and removes the cell (earlier versions
  keep it); `update(atom)` rewrites the cell and re-files it in each end with a maintained key; changing a role of an
  identified atom is refused (it would move it between ends: unrelate and relate instead), changing a key field is
  checked as a relate would be.
- Checks: invariants run on create and on update (`check_atom` over the new record); keys run on update too (a
  changed key field may collide); warned and audited rules of an identified relationship are evaluated at commit
  like an entity's, since its atoms change.
- Reads: a row of an identified atom has `entity` (its cell); `extent` of an identified relationship reads its
  cells; a `Version` of it has an identity, so notes, `history`-like per-cell reads and `as_of` work.
- Role targets: a `Role`/`Relation` may target an identified relationship (refused today at runtime): its members
  are handles. A non-identified relationship stays refused as a target, with a message that names `__identified__`.
- Install: a module that makes a stored relationship identified (or no longer identified) is refused while one atom
  of it is stored ("a migration is future work"); a new relationship may be identified.
- Agent interface: `describe` states `identified`; rows carry the atom's cell.
- Migrations: `relation_to_relationship` may not target an identified relationship (its conversion builds atoms in
  ends); refused with a message.

### Valid time (D109, amends D72)

- Declaration: `__validity__ = Validity(start="valid_from", end="valid_to", kind="date")` on an entity class or an
  identified relationship class (refused elsewhere). It declares the two stored fields (an author may also declare
  them with the same kind; a different declaration is refused).
- Writes: `start` is required; `end`, when given, must be later than `start` (`ProtoConstraintError` named
  `<type>.validity`). For a relationship with a key: no two atoms of one key value with overlapping periods
  (`<type>.key`, the key check extended with the period).
- `supersede(atom, at, **changes)`: refused unless `start < at` and (`end` is open or `at < end`); writes `end = at`
  on the atom and relates a new atom with the same roles, the old fields updated by `changes`, `start = at`, `end` the
  old end. One transaction, so the key check sees both.
- Queries: tree key `valid_at` (a `date`/`datetime` constant, ISO text for an agent); with it, every member of a type
  with a period is kept only when `start <= valid_at < end` (open end: no upper bound); it composes with `as_of`
  (bitemporal: the database as it stood then, about the world at a date). Without it, a query that reads a type with
  a period carries the caveat `{"kind": "valid_time_unrestricted", "type_name"}` (once per type), so a sum over all
  periods is never presented as a figure about one moment.
- Expression operator `["valid_at", instant]`: true when the record read has a period containing `instant`; a record
  of a type without a period is refused at check time (`ProtoValidationError`), as other kind checks.
- `describe` states `validity`; the MCP `query` description states `valid_at`.

### Format

No new record type, no new format version: `identified` (Relationship) and `validity` (Entity/Relationship records)
are migrated fields of the catalog records under the feature `semantic_evolution` (format 8), absent from every record
that does not use them; the stored data uses existing value kinds (handles, dates). `docs/source/format-spec.rst`
documents both fields; conformance vectors gain one catalog record of each.

## Tests (per feature, red first)

Identity: relate/update/unrelate an identified atom; history of the atom by `as_of`; notes on it; an identified
relationship as a role target of another relationship; keys and invariants on update; extent and `via` rows with
`entity`; install refusals; non-identified behaviour unchanged (existing suite). Valid time: period checks;
`valid_at` in queries and with `as_of`; the caveat; `supersede`; temporal keys; the operator; refusals.

## Docs

`docs/decisions.md` D108, D109 (and a dated amendment on D72); CHANGELOG; the semantic model tutorial: chapter 13's
paragraph that rejects relationship identity is replaced, and a new companion page `13a-identity-and-valid-time.md`
runs both features on the ERP (order lines with identity, a price list whose prices are valid from a date: the
correction and the change in the world told apart); `docs/source/format-spec.rst`; the glossary.

## Left to the builder

Message wording; the internal factoring of the end-member branch; whether `Validity` fields are created by the
descriptor or must be declared (the descriptor creates them unless the class declares them with the same kind).
