# Changelog

All notable changes to `proto_db` are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [2.0.0rc7] - 2026-12-30

The agent-ready system of record, steps 1 and 2 (specs
`docs/superpowers/specs/2026-12-28-agent-ready-system-of-record-design.md` and
`docs/superpowers/specs/2026-12-29-agent-ready-step-2-design.md`; evidence in
`docs/kit/semantic/agent-ready-evidence.md`).

### Upgrading from 2.0.0rc6

- **`FileStorage(path)` no longer creates a space** (D129): pass `create=True` to start one. A path that holds no
  space is refused instead of opening as an empty space.
- **Format 9** (feature `agent_ready`) marks only the records that use a new field (scopes, authenticated
  attribution, intent agent modes, `runs_as="definer"`, rule hints, per-end scope indexes). Such a space cannot be
  opened by 2.0.0rc6 or earlier; a space that uses none of them is written byte for byte as before.
- **Cluster protocol 18**: every node of a cluster must run 2.0.0rc7; nodes of protocol 17 and 18 do not exchange
  messages.
- **Intents run with their caller's rights by default** (D149, amending D139): an intent whose body must read
  outside the caller's slice declares `runs_as="definer"`.


### Added

- The agent surface, inventoried (decision D112; agent-ready system of record, step 1, W0).
  `proto_db.agent.surface.TOOLS` classifies every argument and every answer field of the eight agent tools as
  `scoped`, `model` or `refused`, and `surface.REFUSAL` the fields of a refusal. Every agent operation passes its
  arguments and its answer through the table under a policy (`Unscoped` until scopes exist, which serves everything
  unchanged), so the scope rule of the next item will be applied through it; an answer field the table does not
  classify is never served (the operation fails content-free and the operator's log names the field). A test
  enumerates the registered MCP tools, their arguments and the answers of every tool in every mode.
- Refusals an agent can act on (decision D113; W2). Every refusal of the agent interface now carries a stable,
  named code for the rule that refused (`query.unknown_attribute`, `proposal.limit`, `migration.conversion_failed`,
  `rule.required`, ...), the `field` it concerns, a one-sentence `hint` on how to recover and a `retry` (`never`,
  `after_change`, `later`), from one table, `proto_db.refusals.REFUSALS`. `proto_db.agent.operations.refusal(error)`
  gives the one shape `{"code", "rule", "field", "message", "hint", "entity", "values", "retry"}`; a declared rule's
  refusal names the rule, the entity and the values it read; the refusal of a migration whose conversion fails
  (D106) lists the failing records and names `migrations.dry_run` in its hint. Failures that are not evaluation
  failures stay content-free: their code names their kind, and their entity and values are withheld. An MCP tool
  error keeps its text as the first block and adds the shape as JSON in a second block (the experiment's baseline
  answers as before). Exceptions keep their types, numeric codes and messages.
- A declared rule states its own hint (decision D114): `Invariant(..., hint="...")` is catalogued as the `hint` of
  the rule's `Constraint` record, shown by `describe`, and carried by the rule's refusal in place of the code's hint.
  Format: version 9, feature `agent_ready`, used only by a Constraint record that carries a hint (conformance vector
  step 27); a space that declares no hint is written byte for byte as before, and a reader of format 8 refuses a
  space that does. The conformance vectors of the first unknown version are now `root-version-10.bin` and
  `segment-version-10.bin`.

- Who may see what, and who answers for it (decisions D115 to D117; agent-ready system of record, step 2, W1a and
  W5; tutorial chapter 16).
  - A type declares its scope, `__scope__ = Scope(...)`: a key per dimension (`company`, `owner`; a role with an
    inverse, or a `Field(indexed=True)`), `through=` a parent role, or `shared=True`. A record with no value for a
    key is hidden unless the scope declares `absent="shared"`. A key of the type that names no scope key is refused
    at composition unless the scope declares it `unique_across_slices`; `describe` lists it under
    `known_disclosures`. A scope is inherited by subtypes and may be added by an `Extension`.
  - The system module `proto` (installed like any module, a dependency of a module that uses scopes) declares
    `proto.Principal` (a person, an agent or a service, with roles, bindings per dimension and who answers for
    it), `proto.Role` (the types it may read) and `proto.Credential` (an identifier, an expiry and the SHA-256 of a
    secret). `proto_db.semantic.scopes` creates them, issues and authenticates credentials, and rebuilds the scope
    index.
  - `semantic(tr, principal=...)` opens a session that reads through one rule at every step: a record is visible
    when a role of the principal reads its type and, for every dimension the principal is bound on that the type
    keys, its value is among the bindings. A record out of scope reads as absent in `get`, `navigate`, paths,
    aggregates (a maintained aggregate is computed in scope, never served stored), groups and origins. A scoped
    extent is served from an index (a role key's inverse, or the scope index's marker cells for a field key), so
    its cost follows the slice; `explain` states how (`scope`). Every write of a scoped session is refused
    (`scope.read_only`), as are reports and notes usage, which count every slice (`scope.unscoped_only`).
  - The agent interface takes a principal: `python -m proto_db.agent` reads a credential's key from
    `PROTODB_AGENT_KEY` and authenticates it on every call; every operation takes `principal=`. Raw mode is refused
    to a principal (`scope.raw_refused`); a new tool, `whoami`, tells the caller its principal; answers are served
    under a scoped policy of the agent surface; a refusal over a record out of scope names neither the record nor
    its values; an origin out of scope is refused as unknown.
  - A commit made through a principal (`db.run(..., principal=...)`, the agent's proposals) records the
    authenticated `principal`, `answerable` and `credential` in its attribution beside the declared fields; a
    statement item records them as `authenticated`; `history` shows them, with `agent_mismatch` when the declared
    agent differs. A caller that sets them is refused (`attribution.authenticated_field`).
  - Format: version 9, feature `agent_ready`, used only by the records that carry a scope or an authenticated field
    (conformance vector step 28); a database with no scope and no principal is written byte for byte as before.
    Cluster `PROTOCOL_VERSION` is 18.
  - The enforcement boundary: scopes hold in a session opened with a principal and in the agent interface that opens
    one. Code that opens the storage, or an unscoped session, is trusted and sees everything; nothing is refused at
    commit.
- Everything a scoped answer says is computed inside the slice (decisions D118 to D121; W1b; tutorial chapter 16).
  - A scoped read's `explain` keeps the shape of a planner query over a stored collection and drops its counts and
    estimates, which counted every slice; the check of the members a query reaches (and the agent's check of a
    planned comparison) sees only the members in scope, so a refusal never says that a hidden member exists.
  - `history`, `SemanticSession.statements()` and the notes of `describe` leave out, for a principal, the
    `rule_exception` statements that exempt a record out of its scope and every statement of their chains; a
    statement id of such a chain is refused as unknown. A history entry made by another principal shows that
    principal's cell, not its name, its credential or the mismatch with it.
  - `check_answerable` matches, for a principal, the vocabulary of the types it may read: a question about another
    type is not answerable for that caller. A `list_entities` page is served as the scoped extents are (an inverse
    or the scope index), so its cost follows the slice; its cursor only points at a cell the caller was shown. A
    verified query (a stored question and tree, never an answer) runs in the caller's scope. The agent surface now
    classifies `history.statements` and `check_answerable`'s matches as `scoped`.
  - A `shared` type is read by every principal, without a role that lists it (D121, amending D116).
  - The scope index keeps itself (D119). The commit of an install that changes a type's field scope keys builds the
    index over every stored record and logs, per key, how many records have no value and the first of them; the
    commit of a transaction that wrote cells outside a semantic operation (`set_mutable`, `new_mutable`,
    `remove_mutable`, markers included) makes their markers match their records. `rebuild_scope_index` is needed
    only for code that writes the storage without a transaction. Nothing changes for a database whose catalog
    declares no field scope key.
  - `Transaction.mutable_names_with_prefix(prefix)` reads the cell names in a prefix's range in O(log n + k), with
    its own precondition, `Unit(CELL_PREFIX, key=prefix)`: a concurrent creation or removal in the range conflicts,
    one elsewhere does not (D120). A scoped extent served by the scope index reads through it, instead of listing
    every cell name of the transaction (at 100,000 other cells: 4,056 ms before, 2.6 ms now).
- The agent server over Streamable HTTP, and what one call may cost (decisions D122 to D125; agent-ready system of
  record, step 1, W7; tutorial page 16a).
  - `proto_db.agent.http.serve_http` and `python -m proto_db.agent --http [--host H] [--port P]` serve the agent
    tools over the MCP SDK's Streamable HTTP transport at `/mcp`, one database per process, stateless, answering
    JSON. The optional extra `agent-http` names the MCP SDK and uvicorn. The core gains no dependency.
  - `build_server(presented=True)` reads every call as the principal of the key that call presents
    (`Authorization: Bearer <identifier>:<secret>` over HTTP, `mcp_server.presenting(key)` in process), authenticated
    at each call. A call with no key reads as the anonymous principal the operator names (`--anonymous NAME`,
    `mcp_server.find_principal`), allowed only on a read-only server, and is refused with `scope.unauthenticated`
    otherwise. A header that is not a bearer key is refused and never read as anonymous. The HTTP server opens its
    space read-only and offers no `propose`, unless `--allow-propose`.
  - An evaluation budget (`proto_db.semantic.budget.evaluation_budget(records=, seconds=)`): every record an
    evaluation reaches inside the caller's slice is counted, and the clock is checked as it goes. Over either limit
    the evaluation stops with `budget.exceeded` (`retry: never`, `field` `records` or `seconds`), whose message names
    the limit and no data. `build_server(budget_records=, budget_seconds=, max_request_bytes=, rate=)` applies it to
    every tool, with `budget.request_too_large` for arguments over a size and `budget.rate_exceeded` (`retry: later`)
    for a key over its calls in a sliding minute (`mcp_server.RateLimit`). Defaults over HTTP: 200,000 records,
    10 seconds, 64 KiB, 120 calls per minute; none over stdio. Without a budget the evaluation's cost is unchanged
    within the noise (+0.057 % interpreter calls on the agent experiment's 22 trees); with a budget it never spends,
    an extent of 2,000 records costs about 6 % more (`benchmarks/semantic/budget_overhead.py`).
  - `FileStorage(path, read_only=True)`: opens an existing space, never creates a file, and refuses every write
    path (`push_atom`, `push_blob`, `append_record`, `publish_root`, `root_lock`, `spill`, ...) with
    `ProtoNotSupportedError` coded `store.read_only`. Its file system adapter refuses too. The HTTP server opens its
    space this way unless `--allow-propose`, and so does the stdio server with `--read-only`.
  - The public demonstration: `examples/demo/build_demo.py --out DIR [--serve]` builds, deterministically, a
    database on the pricing and booked-sales story with two companies (the registry module `erp_demo` slices the
    tutorial's ERP by business unit), an anonymous principal and an analyst key per company.
    `docs/demo/questions.md` gives ten questions with their expected answers, and a test asks all ten through the
    MCP tools, in process and over HTTP. A `Dockerfile` builds the database into an image and serves it read-only,
    as a non-root user.
  - New refusal codes: `budget.exceeded`, `budget.request_too_large`, `budget.rate_exceeded`, `store.read_only`. The
    prefix `budget.` is no longer reserved.
- A dry run of any write (decisions D134 to D137; agent-ready system of record, step 2, W3; tutorial chapter 17).
  - `Database.dry_run(fn, *, attribution=None, principal=None)` runs `fn` in a transaction and everything its commit
    would check, in the commit's order: what the operations check, then the scope index, the audit of what the
    transaction makes stricter (an install, a promotion, the conversion of a migration it accepts), the recomputed
    aggregates, cardinality and keys, the warned and audited rules and the principal, then the build of the module
    list, the catalog and the statements, in memory on the snapshot. It answers a `proto_db.dryrun.DryRun`:
    `result`, `commits`, `refused`, `error`, `refusal` (W2's shape), `reports` (the commit report), `audits`,
    `warnings` and the `version` and `ref` it read. On the same snapshot, without a concurrent commit, the real
    commit answers the same (tested over 22 cases that cover every rule kind). A storage failure, a corruption or a
    closed space propagates: the dry run could not evaluate.
  - Nothing is published and nothing is written: the commit's two saves (the written values, the candidate maps) are
    the only steps it leaves out (`Transaction._prepare_commit(persist=False)`), and no other step writes. The bytes
    on disk, the newest version, the cells, the statements and the history are unchanged after every kind of write,
    and a dry run runs over a storage opened read-only. Nothing is consumed (no counter is allocated, no statement
    or report recorded), and no root lock, lease or commit round is taken, so a dry run never delays a real commit.
    The transaction `fn` receives says `dry_run` (the hook for W4's idempotency keys) and refuses `commit`.
  - `propose(..., dry_run=True)` in the agent interface, and the MCP tool's `dry_run` argument: every check of the
    real call, the proposal's commit dry-run, and the answer `{"dry_run": true, "version", "refusal"}`, the refusal
    served inside the caller's scope. Classified in the agent surface table.
  - A real commit's cost is unchanged. The commit microbenchmark (a root write, a cell write and a semantic update,
    in memory and on files with durability `none`; the median of five rounds of 400 commits), run twice, interleaved
    with the code before the change, in microseconds per commit, before then after: memory root 718/709 then
    686/702, cell 2,513/2,460 then 2,520/2,444, semantic 5,398/5,299 then 5,274/5,130; files root 1,086/1,084 then
    1,017/1,000, cell 3,036/3,051 then 2,883/2,897, semantic 5,873/5,786 then 5,777/5,750. Every difference is
    within the run-to-run noise.
- Agents act through intents (decisions D138 to D142; agent-ready system of record, step 2, W4; tutorial chapter 17).
  - `@intent(..., agent=...)` declares what an agent may do with an intent: `"never"` (the default), `"propose"` (an
    agent records a request a person decides) or `"allowed"` (an agent whose roles open it applies it). Catalogued as
    the Intent record's `agent` (format 9, feature `agent_ready`, conformance vector step 29), omitted at `never`, so
    a catalog whose intents state no mode is written byte for byte as before; a free field of the module fold.
  - `proto.Role` lists the intents it opens (`intents`, as `Type.intent`; `scopes.create_role(..., intents=...)`), and
    `whoami` shows them. A session opened with a principal applies them through `invoke`: the target must be a record
    it reads, the type must declare the intent, a role must open it, a principal of kind `agent` may apply only an
    `allowed` intent, the arguments may name only records it reads, and the `requires` must hold as it reads the
    target. A missing target, one out of scope and an intent no role opens are one refusal, `intent.unavailable`.
    The intent's writes, its aggregates and every rule its commit checks read all the data (what its code reads is
    the caller's, unless it declares `runs_as="definer"`: D149, below); a refusal raised while it runs is told by its
    code and hint, never by the values it read. Every other write
    of a scoped session stays refused (`scope.read_only`).
  - The agent interface gains `intents(entity)` (each intent of the type, its mode, whether the caller may apply it
    now and the refusal it would meet), `apply_intent(entity, intent, arguments, dry_run=False, idempotency_key=None)`
    (applied through `invoke` as the caller's principal, or a `proto.IntentRequest` recorded for a `propose` intent;
    the answer names the version that holds the effect and its commit report) and `intent_requests()` (the caller's
    own requests). The MCP server offers `intents` and `intent_requests` to a caller with a principal and
    `apply_intent` only when it writes: a read-only server has none. All three are classified in the surface table.
  - Requests: `proto_db.semantic.intents.accept_request` and `refuse_request` take a person; accepting applies the
    intent under the person's roles, scope and attribution with its `requires` checked again. The decision is a
    `proto.IntentDecision` in a cell named by the request, so a request is decided once and never rewritten;
    `intents.requests` lists them.
  - Idempotency keys: `apply_intent(..., idempotency_key=k)` records a `proto.IdempotencyKey` in the cell named by the
    principal and the key, in the commit that applies the intent, with the first answer and the version that committed
    it (`Transaction.stamp_version`). A retry answers the first answer (`replayed`) and applies nothing; two concurrent
    retries, in one process or on two cluster nodes, conflict as any two creations of one cell and the loser reads the
    first answer; a key reused for another call is refused (`intent.idempotency_mismatch`); a dry run reads a used key
    and never records one. Keys are kept forever.
  - New refusal codes: `intent.unavailable`, `intent.unknown`, `intent.reserved_to_people`, `intent.propose_only`,
    `intent.arguments`, `intent.idempotency_mismatch`, `intent.principal_required`, `intent.request_unknown`,
    `intent.request_closed`, `intent.person_required`, and `rule.promotion_refused` for a promotion its audit refuses
    (it answered the fallback `validation.refused`). The prefix `intent.` is no longer reserved.
  - The cost of `invoke` called directly (an unscoped session, in memory: the intent `confirm` of the demo's order,
    the median of 2,000 calls, the best of five rounds), run four times each, interleaved with the code before the
    change, in microseconds per call: before 414.8, 422.9, 422.1, 426.3; after 393.4, 418.6, 402.2, 412.8. The path
    gained one test of the session's principal; every difference is within the run-to-run noise.
- An intent declares whose rights its body runs with (decision D149, amending D139; agent-ready system of record, step
  2, M7b; tutorial chapter 17).
  - `@intent(..., runs_as=...)`: `"caller"` (the default) or `"definer"`; anything else is refused at declaration.
    Catalogued as the Intent record's `runs_as` (format 9, feature `agent_ready`, conformance vector step 30), omitted
    at `caller`, so a catalog whose intents state nothing is written byte for byte as before; a free field of the
    module fold.
  - Changed: the body of an intent a principal applies now reads in that principal's slice unless the intent declares
    `runs_as="definer"`. `intent_context().get` reads a record out of the slice as absent, the versions it gives
    navigate and evaluate in the slice, and a maintained aggregate read on the receiver is computed in the slice, so the
    body can neither read a hidden record nor copy what one holds into a record the caller reads. Its writes, the
    propagation of maintained aggregates and every check of the operation and of the commit still read every record,
    so a rule over records the caller does not read may refuse it, with the same content-free refusal as before. The
    receiver's stored references stay cell handles. An unscoped session runs every intent as before. A body that read
    across slices on purpose must now say `runs_as="definer"`; no intent of the tutorial, the demo or the test modules
    did.
  - `operations.intents` gives every intent's `runs_as`, `whoami` gives every opened intent's per role, `describe`
    lists it where it is `definer`, and the impact report lists an intent that comes to run as its definer in its
    `intents` section with `widens` (beside `runs_as_before` and `runs_as_after`), in the part charged nothing, so it is
    listed whatever the budget. Classified in the surface table.
  - The cost of `invoke` by an unscoped caller is unchanged (the demo's `Order.confirm`, in memory, one aborted
    transaction per call, the median of 2,000 calls, the best of five rounds, four runs interleaved with the code
    before the change, in microseconds per call): before 544.2, 513.4, 466.7, 481.5; after 524.4, 481.7, 507.0,
    446.7. A scoped caller's (`bump` applied by a person, 1,000 calls, three runs): before 3768.1, 3307.5, 4134.5;
    after 3724.2, 3293.6, 3627.1. Every difference is within the run-to-run noise.
- An impact report on every proposal (decisions D143 to D148; agent-ready system of record, step 2, W10; tutorial page
  17a).
  - `proto_db.semantic.impact.impact_report(db, change, *, attribution=None, records=None, seconds=None,
    principal=None)` says what a proposed change would move on the current data. `change` is the id of an open
    proposal (its acceptance is evaluated, without the acceptance policy, in a dry run that is never committed) or a
    function of a transaction (a replacement, a retraction, an install, a change of a role or a binding), evaluated as
    written. The report lists the verified queries that answer differently, with their figures before and after
    (`unchanged` names the others); the operational rules that gain offenders, with how many; the types whose scope
    changes (`became_shared`, `lost_keys`, `widens`); the principals whose visible slice widens (a type they may now
    read, or read more of) or who may apply an intent they could not; the intents whose agent mode changes (`opens`);
    the migrations it accepts, with the stored records each converts and fails on (D106's audit,
    `migrations.conversion_impact`); and `acceptance`, the commit's refusal, audits and whether it commits, from the
    dry run.
  - It is computed by one unscoped dry run on the current version, names the version it read, writes nothing and is
    never stored: asking again recomputes it.
  - It runs within the evaluation budget (`records`, `seconds`, or the budget the call holds). A figure the budget
    stops is never shown: `not_run` names each query, rule or migration it did not compute, with the reason
    (`budget` and the limit spent, `parameters`, `relationship`), and `complete` is false. The scopes, principals and
    intents read only the model and the principals, are charged nothing and are computed first, so a widening and an
    opened intent are always listed.
  - With `principal`, the report is that caller's part: figures computed in its slice under today's declarations, its
    own principal only, and no `acceptance`, `rules` or `migrations` (named in `withheld`).
  - The agent interface gains the tool `impact(statement)` (the report of an open proposal; a statement that is not an
    open proposal the caller reads is refused with the new code `proposal.unknown`) and `propose(..., impact=True)`
    (the report attached to the answer; with `dry_run`, of the proposal as given). Both are classified in the surface
    table, which withholds the three unscoped sections from a scoped caller. A verified query reaches an agent's
    report only when `verified_queries` would offer it, and a listing's figure only as a count. The MCP server offers
    `impact` where it offers `propose`, except in raw mode, which has no catalog to report on (`propose` with
    `impact` there is refused with `mode.not_available`).
  - The records an audit scans (`migrations.family_records`: promotions, installs, the conversion audit, D128's
    recomputation) are now charged to the evaluation budget of the call, when there is one (amends D123). Nothing
    changes without a budget.
  - `propose` without `impact` costs what it cost before (`benchmarks/semantic/propose_overhead.py`, 20 calls on an
    in-memory database, best of five, three interleaved runs each, in milliseconds): before 1167.8, 1080.6, 1390.2;
    after 1029.2, 1150.8, 1169.7. An acceptance: before 4304.2, 4366.9, 5044.9; after 3919.6, 4420.3, 4735.5.
- A `via` over a `many` end is served from the caller's slice of the end (decision D150; agent-ready system of record,
  M9; resolves D118's open point).
  - The per-end scope index: for every record that holds a `many` end whose members are scoped by a key (their own, or
    a parent's through `through`) and that has an inverse, one bucket cell per dimension and key value,
    `~scope-end#<holder cell>#<end>#<dimension>#<digest>`, holding the members of that value in a collection of the
    end's kind (a `Set`, or a `List` in the end's order) with the end's indexes. A scoped navigation, a `via` in a
    query or an expression, and a maintained aggregate a principal reads (computed in its slice) read the bucket of
    the caller's binding instead of the whole end, so the records they test no longer grow with the hidden slice;
    `explain` says `{"served_by": "end_index", "end", "dimension", "key"}`. Every member read is still tested by the
    rule. An end whose members' key is the end's own inverse (a salesperson's deals, keyed by owner) needs no bucket:
    a caller bound on that dimension reads it whole when the holder is in its binding and as empty otherwise, so
    another owner's maintained aggregate no longer reads that owner's records.
  - Kept in the transaction that links, unlinks, relates or unrelates a member or changes its key (along the
    `through` chain, and a reclassification); kept at commit as the scope index is (D119): an install that changes
    which ends are indexed builds every bucket, and a commit that wrote cells outside the semantic layer heals the
    buckets of the holders those cells reach. `scopes.rebuild_end_index(tr, model)` stays for code that writes the
    storage without a transaction.
  - Format: ordinary cells holding existing value kinds, written only by a database whose catalog declares scopes;
    a database without scopes is stored byte for byte as before. The bucket names are normative (format spec,
    "The per-end scope index"; conformance manifest key `scope_ends`, README step 31).
  - Not indexed (read whole and tested per member, as before): an end without an inverse, an end whose members'
    subtypes declare different scopes, a `through` role without an inverse, and an ordered end a caller reads
    through more than one bucket.
  - Measured: in M8's timing check every tree now tests the same records at 1x and 10x the hidden slice (a `via` from a
    shared customer 11 records where it tested 56 and 461; another owner's pipeline 4 where it tested 64 and 604).
    An unscoped commit costs what it cost before; a scoped commit that moves members between buckets pays for the
    rewrites, +25 to +85 % in `benchmarks/semantic/end_index_overhead.py` (about 4 to 8 ms per commit on a
    200-order customer).
- A figure over the caller's slice says so (decision D151; agent-ready system of record, M9). For a caller with a
  principal, the agent interface marks an answer whose figures range over a type the caller may not read in full
  (an aggregate, a count, a `group_by`, a maintained aggregate or computed attribute it selects, a selected `many`
  end, a verified query run by reference, and each figure of the impact report) with the caveat `{"kind":
  "computed_in_slice", "types": [...], "note": operations.SLICE_NOTE}`. The mark is decided from the query tree,
  the catalog and the principal, never from the data, so it is the same whether or not anything is hidden. An
  unscoped caller's answer is unchanged, byte for byte. The `query` and `impact` tool descriptions of a server
  started with a key say what it means ("a figure over your slice, not the whole company").

### Fixed

- `durability="flush"` no longer risks the whole space on a power loss (decision D127). It forced the root and not
  the records the root named, so after a power loss the surviving root could name records the disk never kept, and
  every version refused to open. It now forces the segment data and the new root file before the rename, and leaves
  only the rename unforced: a power loss can lose the latest commits, and the space opens at the commit before them.
  It still costs two syncs per commit. `"fsync"` and `"none"` are unchanged.
- Accepting a `change_type` (or another migration that converts records) recomputes the maintained aggregates over
  the converted type (decision D128). A conversion that changed the values (grams to kilograms) left every
  maintained total over the field summed from the old values, the backfill included, and later deltas moved it in
  the new unit. The accepting commit now computes each such aggregate from its members under the new composition and
  writes the owners whose total changed, reading them through the transaction, so a concurrent change conflicts and
  the retry recomputes.
- **Changed:** `FileStorage(path)` refuses a path that holds no space (decision D129). A missing directory, or a
  directory without `space.root` (a mistyped path, an unrelated directory, a copy that lost its root file), opened
  silently as an empty space, while `verify` refused it. It now raises `ProtoValidationError` naming the path and
  the way out, and creates nothing; `FileStorage(path, create=True)` opens the space or starts a new one there, as
  the constructor did before. Code that relied on the constructor to create a space must pass `create=True`.
  `FileStorage.open_existing` is now the same as the default open. `FileStorage(path, read_only=True)` (D124)
  likewise opens only an existing space, and `read_only=True` with `create=True` is refused: a read-only storage
  never creates a space.
- A query that names an attribute two conflicting defined concepts define is refused naming the conflict (decision
  D130): the refusal said only that the type declares no such attribute. It now names the conflicting statements and
  the ways out (replace one with a reason, or retract one), the error carries `conflicting_concept`, and
  `check_query` reports it as a `not_computed` error.
- A query without a date that reads a type through a role bound by lineage carries `valid_time_now` for it, not
  `valid_time_unrestricted` (decision D131, amending D111): that hop reads the record in force now, not every period.
- A `near[]` query that a vector index on its path cannot answer is refused naming the index and the mismatch (its
  dimension or metric against the query's), not with the advice to add a vector index; a query vector of zeros under
  the cosine metric is refused with `ProtoValidationError` (decision D132). Stored vectors of zeros are unchanged.
- The planner no longer puts a `Sort` above an index read that is already in the order asked for (decision D133):
  `where(F.amount >= 9000).order_by(F.amount)` is now `IndexRange`, not `Sort <- IndexRange`, and a `take` over it
  stops early. It applies to an ascending order on the key of the range index that answers any operator but `in`,
  under any residual filters; the rows, ties included, are those the sort gave.
- A maintained aggregate whose term or `where` reads beyond its member is refused at composition (decision D126). Such an aggregate,
  for instance `Aggregate(over="opportunities", where="contact.company == 'Globex'", sum="amount", maintained=True)`,
  was accepted, and a change of the related entity, which is not a change of any member, left its stored total
  stale, while the same aggregate unmaintained saw the change. Composition now refuses a path through a role bound
  by identity or by lineage, and an aggregate or a `via` evaluated on the member, directly or through computed
  attributes, naming the path and the two ways out (keep the value on the member, or `maintained=False`). A
  version-bound role is still read through: the version it holds never changes. This replaces D111's note that such
  an aggregate through a lineage role was not refused. No stored data changes; a model that declared one no longer
  installs. The semantic tutorial's chapter 3 shows the refusal (`examples/tutorial/erp_customer_pipeline.py`).

### Documentation

- The evidence of the agent-ready system of record (E6): `docs/kit/semantic/agent-ready-evidence.md`. The harness
  and question set are under `benchmarks/semantic/agent_ready*.py` and `questions-agent-ready.json`; the results
  are in `benchmarks/results/2026-12-30-06c926a-agent-ready/`.
  - **Leaks.** None were found: 480 agent runs over two models, and a scripted sweep of 1,428 calls over every tool
    as four callers. A planted `via` that drops the scope was caught first.
  - **Timing.** It fails for a `via` from a shared record: 8 to 13 % slower when the hidden slice grows tenfold.
    This is D118's open point, now measured and guarded by a strict-xfail test.
  - **Refusals.** Recovery with and without `hint` and `field` ties at the ceiling.
  - **Intents and dry runs.** Refused commits with and without `intents()` and `dry_run`: 5 and 14 for Haiku, 5 and
    2 for Sonnet.
  - **Idempotency.** A retry after a lost answer commits once.
  - **Independent items.** 17 of the 45 items were written by a subagent that did not build the interface.
- The semantic model tutorial's limits, after the second review round: every page says that structural rules are
  checked on writes through the semantic session (chapter 4 shows a raw write getting past them, and how to find and
  repair it); and the limits now state the absence of erasure of personal data, that an entity's `__key__` is not a
  uniqueness rule (with a recipe that holds under concurrency), that installed modules cannot change their
  declarations, and that a lineage role read without a date uses the process's clock. (The limit that a
  `change_type` leaves a maintained aggregate over the field stale was then removed by its fix, D128.)
- A third guard, `tests/docs/test_semantic_glossary.py`: the semantic tutorial's glossary is in order, and no chapter
  uses one of its terms before the chapter that teaches it (the complete tutorial's guard, adapted to a
  heading-per-term glossary). The chapters it flagged were reworded, and nine entries now name the earlier chapter
  that really teaches them (entity, relation, computed attribute, provenance, cardinality, handle, version, query
  tree, aggregate).
- A second learner review round, of the complete tutorial's chapters 6 to 11, the queries tutorial and the semantic
  tutorial's "What this does not do" sections, by four reviewers played by agents (two newcomers, two experts), is
  kept verbatim in `docs/tutorial/reviews/2026-12-second-round.md` with the disposition of each of its 490 findings.
  Checking them against the code corrected the tutorials in many places, among them: structural rules are checked on
  writes through the semantic session, not on a raw `tr.set_mutable`; a directory without `space.root` opens as an
  empty space; `flush` after a power loss can leave a space unopenable; the module load order rule; queries do not
  see inherited values; installed modules cannot change their declarations; a vector search conflicts with every
  concurrent write to its collection; a linearizable read is no guard for check-then-act; and several statements of
  the queries tutorial about absent values, ranges, plans and what a query declares. Library behaviours that
  surprised the readers are listed in the review record and stated in the chapters' limits; no library code changed.
  `docs/source/query-planner.rst` no longer says a vector search raises when the built-in index could restrict it.
- The tutorials' ERP enforces its deal stages. `examples/tutorial/erp_model.py` declares `stage` with the named,
  enforced enumeration `erp.Stage`, so a misspelt stage is refused at the write instead of being stored and counted
  in a pipeline. The chapters that discussed stages show the refusal: the complete tutorial's chapter 3 and the
  semantic tutorial's chapters 0, 1, 2a, 8, 13, 14a and 15 (an `undeclared_value` finding over the stages is now an
  error, and a query that can never match is refused). A membership's `role` stays an unnamed `Enum`, the tutorials'
  example of a list that is only described.
- The tutorials are rewritten as an immersion for a reader new to the subject, after the protoBaseST tutorials'
  example (design: `docs/superpowers/specs/2026-12-29-tutorial-immersion-design.md`). Chapters 1 to 10 of the
  complete tutorial now share one shape: the problem in the running ERP, the idea in plain words before its name, a
  simple, a realistic and an edge example, "ask the database", "the copy that drifts", exercises whose worked
  solutions run, "what this does not do" and "what to take away". No example or figure was removed.
- New pages: chapter 0, "The ideas, before the code" (eight ideas without code, each mapped to the chapter that runs
  it); a glossary of the complete tutorial (every term, the chapter that teaches it and the nearest SQL or ORM idea);
  "Coming from SQL" and "Coming from ZODB", which map another system's concepts to `proto_db`'s, with sources.
- The queries tutorial's chapters each gain "The problem", exercises with solutions that run, and "What this does not
  do"; its README a reader's path. The semantic model tutorial's chapters 0 to 14a gain "What this does not do" where
  they lacked one, and its README groups the agent chapters under their own heading.
- Two guards: `tests/docs/test_tutorial_structure.py` (the parts of each chapter, in order) and
  `tests/docs/test_tutorial_glossary.py` (no chapter uses a term before the chapter that teaches it).
- A learner review of chapters 0 to 5, by two reviewers played by agents (a SQL and ORM programmer, a ZODB
  programmer), is kept verbatim in `docs/tutorial/reviews/2026-12-complete-tutorial.md` with what was done about
  each of its 98 findings. Checking them against the code corrected the tutorial in places: the depth of an AVL tree
  of 10,000 entries (14 to 18 levels), the rule for which values may be keys, who is refused in the conflict-unit
  table (the later commit), the escalation of bulk writes to the whole collection, and a collection kept from an
  older transaction and written back, which replaces what was committed meanwhile.
- The tutorials no longer describe 2.0.0rc5 as the current release.

## [2.0.0rc6] - 2026-12-13

### Fixed

- A migration whose conversion fails on stored data is no longer accepted (decision D106, external review of
  2026-12-13). A `change_type` with a conversion of the wrong kind was accepted although its dry run reported a
  failure on every record, after which every semantic read and write of the type failed with no way back through
  the model (a migration is never retracted). The acceptance's commit now evaluates the conversion of each
  `change_type`, `attribute_to_role`, `relation_to_relationship` and `promote_note` it accepts over the stored
  records of the type family (`migrations.conversion_failures`, in `audit_transaction`) and is refused while one
  fails, naming how many and the way out. Records written concurrently in the old shape conflict the commit.

### Added

- Lineage, identity across periods (decision D111, external review of 2026-12-13; amends D108 and D109). `supersede`
  now records that the successor succeeds the atom: the successor's cell record holds its predecessors under the key
  `~predecessors`, the atom's its successors under `~successors`, each a tuple of cell handles (system data of the
  record, never a field; no other operation writes them, a correction keeps them, and `unrelate` of the last member
  of a lineage takes it out of its predecessors' successors, refused while the atom has successors). A role may
  declare `binding="lineage"` beside `identity` and `version`: a `one` end whose target has an identity and a period
  (refused otherwise at composition); it stores the handle it was given, and reading it follows the lineage, forward
  or backward, to the member whose period holds at the date read, `None` when none does, refused naming the
  candidates when several do (a split, not built yet). The date read is the session's: `semantic(source,
  valid_at=...)` (`SemanticSession.valid_at`) sets it for lineage roles, keeps, of a `many` end navigated, the members
  whose period holds then, and is the `valid_at` of a query that gives none; without it a lineage role reads now
  (today, or the current UTC instant for a period of datetimes), and `get` of a handle still reads the cell as stored.
  A query's path step or `via` through a lineage role resolves at the query's `valid_at`.
  `SemanticSession.lineage(handle)` lists a lineage in the order of its periods (`{"entity", "start", "end",
  "predecessors", "successors"}`). The MCP `query` description names the lineage binding. Format: a `Role` record
  whose `binding` is `lineage` uses `semantic_evolution` (version 8; conformance vector step 26); the links use
  existing value kinds, so a database where nothing was superseded writes nothing new (format-spec "Lineage"). The
  tutorial page 13a shows a quote whose `current` agreement follows June's change while its `agreement` stays at
  January's. Split and merge are not built.
- New entity types as data (decision D110, external review of 2026-12-13; amends D76, which refused a new type to a
  data module): `SemanticSession.declare_type(type_name, *, supertypes=(), elements=(), entity=None)` proposes a
  statement of the new kind `data_type` whose value is the Extension record of a data module declaring the type
  (supertypes, fields, computed attributes by expression, roles, rules, descriptive fields). Accepted by a person, it
  composes in the data layer, in commit order with the data extensions (a later `extend` may extend it), and its
  records are created, read, updated, queried, noted and reclassified through the session like a code type's. The
  record class is built from the catalog (`proto_db.semantic.classes.data_class`: a subclass of its supertypes'
  classes, registered under the type's name), when a session composes the catalog and when a transaction or a
  snapshot starts on a version that holds the type, so a process with no code for the type reads its records. A new
  type's own fields may be required and its own rules enforced (it has no stored records); an inverse it adds to an
  existing type is optional there. Refused: a name that is taken, perennial or the name of a class the code of the
  process registers, a supertype that is unknown, retired or a relationship, an intent, a maintained aggregate, a
  default, a record period (`validity`, a later step), and relationship types (code only). A data type is never
  retracted nor replaced; the `retire` migration retires it. Code installed later that declares the same type name
  is refused unless it states the same type (the stored catalog wins). The agent interface's `propose` takes kind
  `data_type` (value `{"supertypes", "elements", "entity"}`), and its MCP description names it; an agent never
  accepts. No new record type and no format version: format-spec "Data types" states that a type may be declared by
  the catalog alone and that another implementation builds its record type from the catalog.
- Valid time (decision D109, external review of 2026-12-13; amends D72, which had deferred it): an entity type or an
  identified relationship declares a record period with `__validity__ = Validity(start="valid_from",
  end="valid_to", kind="date")` (kind `date` or `datetime`), which gives it the two stored fields (start required,
  end optional and open while absent) unless it declares them with that kind. Writes refuse a period whose end is
  not later than its start (`<type>.validity`); a relationship key holds per period (two prices of one product in
  one list may follow each other, never overlap). `SemanticSession.supersede(atom, at, **changes)` records a change
  in the world (the atom's period ends at `at`, a successor with the same roles holds from `at`), while `update`
  stays the correction. A query takes `valid_at` (a date or a datetime; ISO text from the agent interface) and reads
  only the records whose period holds then, at every member read (extent, `via`, aggregates, nested concepts,
  maintained aggregates computed at that date), composing with `as_of`; without it, a query that reads a type with a
  period carries the caveat `valid_time_unrestricted`. The expression operator `["valid_at", instant]` (reserved
  until now) tests a record's period in `where`, rules and defined concepts. The catalog's Entity and Relationship
  records gain `validity`, written only when declared, so a catalog that does not use it is unchanged byte for byte;
  `describe` states it and the MCP `query` description names `valid_at`. An install that changes the period of a
  stored type is refused while one of its records is stored. Two conformance vectors were added (a Relationship
  record with `identified`, an Entity record with `validity`); no existing vector changed.
- Relationship identity (decision D108, external review of 2026-12-13): a relationship declared
  `__identified__ = True` keeps each atom in a cell of its own (`<type>#<hex>`, as an entity) and its ends hold the
  cell's handle. Such an atom is updated in place (`update`, with its invariants checked and its relationship key
  checked at commit; its roles are never changed), carries notes, is read as of any version, may be the target of a
  role of another relationship, is unrelated with its cell removed, and is a row with an `entity` in every answer
  (`extent`, `via`, the agent's rows). The catalog's Relationship record gains `identified`, written only when true,
  so a catalog that does not use it is unchanged byte for byte; `describe` states it. An install that changes the
  identity of a stored relationship is refused while one of its atoms is stored. Relationships that are not
  identified behave exactly as before.
- The agent experiment measures what only the evolving model gives (decision D107, external review of 2026-12-13):
  an `evolving` arm (the current interface, read-only) beside the `catalog` arm, which keeps the 2026-11-18
  interface as a data-dictionary control; an attributed history in the ERP build (`booked_sales` defined,
  redefined, an order booked, the definition reverted) and questions h01-h06 on it, answered as of a version or
  under an earlier definition. The question-set defect of the 2026-12-02 run is fixed: e10's truth is the defined
  concept `booked_sales`, and e08 and e14 say that cancelled orders count. Its run of 2026-12-13 (two models, five
  repetitions, `docs/kit/semantic/agent-experiment.md`): the evolving arm answered 135 of 135 per model, the
  catalog arm 115 (it declared h02-h05 not answerable, having no history), the raw arm 94 and 83.
- `python -m proto_db.agent --read-only` (`build_server(read_only=True)`): the current interface without `propose`,
  so nothing an agent does through the server writes to the database.

- A caveat on answers that span a definition change (issue #8, decision D105; suggested by Jan Gajowiak): a query
  tree takes `since`, the version a series started at (a `ref` or a version number), and the answer carries a
  `definition_changed` caveat for each element it reads whose definition differs between the catalog at `since` and
  the catalog it reads, with the aspects that changed, the terms that read it and the statements that changed it
  (who, when, why). `SemanticSession.query`, the agent `query` and `check_query` take it; the MCP `query`
  description states it (the experiment's baseline texts are unchanged); raw mode refuses it. Chapter 7 of the
  semantic model tutorial runs a forecast series across a redefinition.
- What a write found outlives the commit report (Task 22k, decision D99): a commit that violates a `warned` or
  `audited` rule also stores its report under the rule in the new root `__semanticWriteReports`, where it stays until
  the next commit that violates the rule or the next audit of it (`__commitReport` still describes only the commit of
  its version). `SemanticSession.write_reports()`, `describe`'s `write_reports` and a query caveat's `write_report`
  (absent when none) read it, so a caveat no longer reads `report: null` ("never audited") with nothing else while the
  database recorded a violation at write time. Screened for agents as the audit reports; the experiment's baseline
  `describe` leaves it out. `rules.query_caveats` takes the `write_reports` reader as a required argument. Format 8
  (unreleased): the `rules/space` conformance vector changes.
- Evaluation of an agent against the model's verified queries (Task 22j, decision D98): `python -m proto_db.agent.evaluate`
  (and `proto_db.agent.evaluate.evaluate`, `evaluate_files`, `verify`) scores an agent's recorded answers to an
  evaluation set (a JSON file of questions, each tied to a verified query with its parameters, or marked not
  answerable) exactly. Each case is evaluated at the version its run read, from the server's usage log; a run that
  read several versions, or a log that names none, needs `--version`, and a case evaluated at another version than
  its run read is flagged, never scored silently. The ground truth is the verified query in force at that version (a
  case follows a replacement through the statement's chain); numbers are compared as decimals, dates and cell names
  exactly, `NOT ANSWERABLE` as the agent experiment does. Each tree the agent ran is run again at that version and
  reported as giving the same result there or not (which does not prove the same definition); the report counts the
  trust of the answers used, the tool calls and the bytes the server answered, and checks itself against its inputs
  (SHA-256) and the database (`--verify`). An operator's command, never an agent tool; it writes nothing to the model
  and publishes no accuracy figure. New server flag `--log-trees` (opt-in, with `--usage-log`): a `query` line also
  holds the `tree` sent, the `trust` its answer stated and the `version` it read; the default log is unchanged. New
  `operations.snapshot_of` and `operations.version_of`. The agent experiment's scoring (`score`, the reading of a
  ground truth, the usage log) now lives in `proto_db.agent.evaluate`, which the harness imports: one definition of a
  correct answer. Tutorial page 15a.
- History for agents (Task 22i, decision D95): `operations.history(db, subject)` and the MCP tool `history` give the
  statements about an element (a type, an attribute, a role, a rule, a defined concept) or a statement's chain over
  time: what each did (`proposed`, `accepted`, `replaced`, `retracted`, `withdrawn`), its content, reason and
  evidence, whether it is in force, the version of its commit and that commit's attribution (who proposed, who
  decided). Screened as `describe` and `query` are: a statement about a personal or secret attribute, or what reads
  one, a hidden label or a verified query agents are not offered keeps its status and attribution and is redacted.
  `describe` takes `as_of` (the `ref` of a version, or a version number as history gives it) and reads the model as
  that version declared it, screened by the stricter of that version's policy and today's. Neither is offered in the
  experiment's baseline. Who wrote a statement and when are read from the statement record itself: a
  `proto_db.catalog.Statement` now holds `attribution`, a copy of its commit's attribution written by the engine
  (format 8, feature `semantic_evolution`), so `history` never walks the commits (a record written before the field
  existed is read through them, down to its own version only).
- Every query answer of the agent interface states its `trust` (Task 22i, decision D96), computed by the server:
  `verified` (with the verified query's id, who verified it and in which version, from the statement's record) for a
  verified query run by reference, resolved, screened and run on one version, the one it is in force in, `checked` when the call ran `check_query`'s diagnostics and found no error, `unchecked` otherwise. A
  caller cannot supply it. Not in the experiment's baseline.
- `check_answerable` answers `grounded` (Task 22i, decision D97): a word that equals a value an attribute declares
  ("won", a value of `stage`) is grounded to that attribute and value, with `values_enforced`, and is no longer
  `unmatched`. Only declared values are matched; stored values are never searched. Not in the experiment's baseline.

- A query that compares or computes across the kinds the catalog declares is refused before anything is read (Task
  22h, decision D93): `close_date > "2026-11-01"` (a date with a text), a `sum` of a text, `+` over a date. The
  agent's `query` refuses it whatever is stored (before, over no dated deal it answered "no rows"), naming the
  part and path of the tree, the operator, the terms and their kinds and how to write the constant (with its JSON
  spelling); a program's `SemanticSession.query` refuses it the same way (one behaviour for every consumer), and
  `check_query` and `diagnose` report it as the new diagnostic code `wrong_kind` (an error). An `in` whose list of
  constants holds another kind than its term's is judged too. Every expression the model declares keeps D28 (false),
  and so do queries over the stored structure alone and terms whose kind the catalog does not state. New:
  `semantic.kinds.query_refusals`, `semantic.diagnostics.wrong_kinds` and `refuse_wrong_kinds` (since Task 22k
  `before_reading` and `refuse_before_reading`).
- A live MCP server follows a module another process installs (Task 22h, decision D94): on the module-list mismatch
  or a module it could not load, it rebuilds its registry (`ObjectSpace.reload_registry`) and calls again, so
  `propose` keeps working without a restart once the code is where the server imports from; without the code,
  every tool tells the agent to ask the server's operator. The two registry errors now carry `listed_modules`
  (type and message unchanged). Spec Q2 (no automatic rebuild) is unchanged for applications.
- `describe` states `values_enforced` (true or false) on every field with `values` (Task 22h, decision D91): true
  for a field of an enforced enumeration, false for an unnamed `Enum` or an enumeration that is not enforced. The
  baseline `describe` leaves it out.
- A required field missing raises `ProtoConstraintError` named `<type>.<field>.required` (Task 22h, decision D92),
  like every structural rule refused at write; it is still a `ProtoValidationError`. It is now required on every
  write path by one check, which judges what the write does: `update(..., field=None)` and `create(..., field=None)`,
  accepted before, are refused, as is an intent's, a migration's or a data module's write that sets it to nil. An
  entity already stored with a nil required field stays writable (its other fields can be updated and it can be
  related to); setting the field repairs it `audit("<type>.<field>.required")` names such entities.
- The agent's `propose` refusal names the fields a proposal lacks or does not take (`'attribution'`), instead of
  ending "it states no status"; the MCP server's instructions (outside the baseline) say that an unmatched word is
  settled from what `describe` states or that part is not answered. The experiment baseline's instructions and
  tool descriptions are unchanged, byte for byte (now pinned by a test); `check_query`'s description outside the
  baseline lists `wrong_kind`.

- Every expression of the model is checked against the declared kinds when it is installed (Task 22g, decision
  D90): a computed attribute, an aggregate or a rule that applies arithmetic, `sum` or `avg` to a declared kind other
  than int or decimal (a `float` field divided, a text summed), or `and`/`or`/`not` to a value that is not a boolean,
  is refused at install (`ProtoValidationError` naming the element, why, and what to write instead); so is such a
  defined concept when proposed and such a data module's computed attribute. The kinds are those of the model in
  force: a field a `change_type` migration made decimal can be divided. Before, it installed and failed on
  every read. A comparison of two kinds keeps its meaning (false, D28) and installs. A catalog an earlier revision
  stored is not refused.
- An aggregate answers in the declared kind of its term (Task 22g, decision D89): a sum of a decimal term over no
  member is the decimal 0 (the agent interface's string `"0"`, as every decimal), not the bare int 0, ungrouped,
  grouped and through a verified query whose parameter matches nothing; a computed attribute reads in its
  expression's kind (a maintained decimal aggregate, stored as the integer 0 until a member moves it, reads as
  the decimal 0). An int sum stays an int; a sum of a decimal term over ints an earlier writer stored now answers a decimal too;
  nothing stored changes. Where the catalog does not state a term's kind (an alias, a root origin), answers are as before. New module `proto_db.semantic.kinds`: the
  kind of an expression's value from the kinds the catalog declares.
- Caveats follow the expression's dependencies (Task 22g, decision D88): a query term that reads a computed
  attribute, an aggregate or a defined concept now carries the caveats of the operational rules over what that
  expression reads, at the path of the term, in Python and through the agent interface. Before, a sum of the users'
  `pipeline` came back with no caveat while a sum of the deals' `amount` it adds up carried two. The unit warnings
  of `check_query` follow the same walk: a sum of `pipeline` warns that the unit of `amount` is not checked.
- A promoted level survives a restart, whatever the module file restates (Task 22g, decision D87): how strongly the
  model holds its data (a field's `required`, a rule's `enforced` and `level`, an end's bound, a type's `abstract`
  or `complete`, an enforced enumeration) is stored state, changed by audited promotions and accepted relaxations.
  A process whose module file states such a level as its install stored it or as the model holds it now opens the
  database with the stored level (before, restating a promoted level in the file was refused as "code that differs
  from the stored semantic catalog"); a file that states a level lower than the stored one is refused naming a
  `relax` migration, and one that states a higher level is refused naming `promote`. The stored catalog is never
  rewritten from the file.
- One audit of what a transaction makes stricter (Task 22d, decision D77): the commit of a transaction that
  changes the statements in force audits, over the stored data and the transaction's final composition, every rule
  it makes structural (`promote`, accepting a `tighten`) and every structural rule whose defined concepts it changes
  (accept, replace, retract), whatever their order; refused while a stored entity would violate one
  (`ProtoValidationError` naming the rule and the violators); its own writes are checked, and a concurrent violating
  write conflicts. `promote` and accepting a `tighten` no longer refuse when called: the commit does. Retracting a
  defined concept that a rule reads is refused, naming the rule. `describe` states every rule's `level`, structural
  included. Operational rules are not affected by a concept change: they report.
- Defined concepts (Task 22d, decision D74): a `defined_concept` that other statements describe (a `definition`, a
  label) is replaced with one `replace`: the replacement composes at the place the concept was first accepted, so the
  statements about the element keep composing onto it with the new expression (before, the composition refused the
  replacement as "not an element of the model"). A version read before the replacement still shows the old
  expression. Retracting a defined concept while statements in force describe it is refused, naming them; retract
  them first. A replaced defined concept keeps its place among the type's attributes.
- ER and UML additions (decision D84; spec section 11; format 8, feature `semantic_evolution`):
  - Multiplicity bounds: an end's cardinality may be `n..m` or `n..*` (`Relation(..., cardinality="one-to-1..20")`,
    a pair spelled `<inverse end>-to-<this end>`; `RelationTo(..., cardinality="1..*")`;
    `Role(..., inverse_cardinality=...)`), checked at commit (`ProtoConstraintError` named `Type.end.cardinality`)
    and verbalized ("from 1 to 20", "at least 3").
  - Named enumerations: `Enum(*values, name=..., enforced=..., meaning=...)` declares an `Enumeration` record
    (alias 39) shared by every field that names it; an enforced one refuses another value on every write
    (`ProtoConstraintError` named `Type.field.enumeration`). New `SemanticSession.describe_enumeration(name)`. An
    unnamed `Enum` is written as before.
  - Generalization: `__abstract__`, `__complete__` and `__disjoint_with__` refuse a direct instance (`create`,
    `relate`) and a reclassification into such a type or between disjoint types; disjointness composes
    symmetrically, and a type under two disjoint types is refused.
  - Stricter rules over stored data: an install that makes a stored type abstract or complete, gives a stored field
    an enforced enumeration or adds a lower-bounded end to a stored type is refused; the change is a `tighten`
    promotion, `SemanticSession.promote(subject, reason=..., to={"abstract": True} | {"complete": True} |
    {"cardinality": "n..m"} | {"enforced": True})`, audited over the stored data; `{"enforced": True}` on a field
    that names a described enumeration makes it structural once every stored value is a member. Accepting a declared
    `tighten` runs the same audit as `promote`. `1..*` is verbalized "one or more". Data modules declare none of the additions; the
    agent's baseline `describe` leaves them out.
  - Relationship keys (Task 21): a relationship's `__key__` (its first name a role with an inverse, then roles and
    stored fields) is unique among the atoms one owner's end holds, checked at commit on the atoms the commit adds
    (`ProtoConstraintError` named `Relationship.key`, naming the key and the owner's key, never a key value); the
    owner is read and written by the commit, so two concurrent atoms of one key conflict. An install that gives a
    stored relationship a key audits the stored owners first (refused while one holds a duplicate); a `change_type`
    of a key field is refused and a rename keeps the key. An upgrade never makes stored data stricter: a relationship
    key a catalog stored before this revision is described only (`describe(...)["key_level"] == "not_enforced"`,
    `SemanticSession.audit("Relationship.key")` reports its duplicates) until
    `SemanticSession.promote(relationship, to={"key_enforced": True}, reason=...)` audits and enforces it. New
    fields `Relationship.key_enforced` and `Module.keys_enforced` (the install writes it on a module that states a
    relationship key), each version 8; a key alone is unchanged.
  - Lifecycles (Task 21): `Field(Enum(...), transitions={state: [states]})` refuses, on every write path, an update
    from a state to a value outside its transitions (`ProtoConstraintError` named `Type.field.transitions`); a state
    that is not a key is final, a creation may set any declared value, and writing the current value is no
    transition. The lifecycle is verbalized ("Each Sales order's state changes from A to H, X or C, and from H to A
    or X; X and C are final.") and stored as the Attribute's `transitions` (version 8). A lifecycle given later needs
    no audit (it constrains changes, not stored states). Data modules declare neither; the agent's baseline
    `describe` leaves both out.
  - The ERP example (`examples/tutorial/erp_sales.py`) states them: `erp.Party` abstract and complete, disjoint
    companies and individuals, key accounts and distributors, the enforced `erp.OrderState`, an order's lines `1..*`
    and a delivery's packages `1..20`, one line per product (`erp.OrderLine.__key__ = ("order", "product")`) and the
    order's lifecycle (`{"A": ["H", "X", "C"], "H": ["A", "X"]}`). Chapter 13 of the semantic model tutorial runs
    every sample. New conformance vectors `catalog/uml-canonical.msgpack` and `catalog/enumeration-record.msgpack`
    (README step 22), `catalog/keys-lifecycles-canonical.msgpack` and `catalog/lifecycle-attribute-record.msgpack`
    (README step 23; added files).
- Notes (decision D82; spec sections 10.2, 7.3 as amended): an entity may carry values under names its type does not
  declare, in a separate namespace. `SemanticSession.note(handle, name, value)` (or `version.note(name, value)`)
  writes one (`None` removes it), `SemanticSession.notes(handle)` (`version.notes()`) reads them, and
  `SemanticSession.notes_usage(type_name=None)` counts, per type and note name, the entities that carry it. Notes
  live in the new root `__semanticNotes` (`catalog.atoms.NOTES_ROOT`: a Dictionary from entity cell name to a
  Dictionary from note name to canonical value), never in the entity's record nor in a catalog record's `ext`: a
  plain write of an undeclared name is still refused, and reading a note's name as an attribute still returns `None`
  (E5). A name the type declares is refused ("write the field"), and so is a name a subtype declares or a migration
  made perennial (E3), a name that is not an identifier and a link to an entity. The unit of a note write is the
  entity's key in the root (the root whole while it does not exist yet: two first notes conflict); a note write
  also holds the catalog as a precondition. New module `proto_db.semantic.notes`. `promote_note` migrations
  (`declare_migration("promote_note", "Type.field", conversion=None)`) of a declared stored field convert on read a
  record that lacks the field while its entity carries the note of that name, through the optional conversion (which
  reads the note under the field's name); backfill writes the field and leaves the note. `Version.note` and
  `Version.notes` are methods now: an attribute named `note` or `notes` reads as `version["note"]`. The agent
  interface shows only the description note kinds it lists (`agent.operations.AGENT_NOTE_KINDS`, fail closed), and a
  `rule_exception` note only when its rule reads no withheld attribute; entity notes are not part of it. A version a
  role binds is converted without notes on every read path, so a promoted field of a version bound before the
  promotion reads `None`. No new record type and no new format feature: the root holds Dictionaries and canonical
  values; no conformance vector changes.
- Data modules change only descriptive fields of an element that already exists (fail closed, D76): `label`,
  `help`, `meaning`, `synonyms`, `examples`, `caveats`, `group`, `order` (of a rule `meaning`, `message`); any other
  field stated must equal the composed value, so a data module can no longer add `values` or a `unit` to a code
  field, nor lower the `sensitivity` the agent interface screens by. `install_module` refuses at the call an install
  that disagrees with a data extension in force. New conformance vector
  `vectors/catalog/data-extensions-canonical.msgpack` (README step 21; added file, no format change).
- Data modules (decision D76 completed for layer 2; spec section 10.1; no format change: the value is the
  `VALUE_OR_RECORD` Extension ref of Task 9): `SemanticSession.extend(type_name, *, elements, entity=None,
  module="data")` proposes a `data_extension` statement whose value is an Extension record of the data module
  `data:<module>`, declaring fields, computed attributes (by expression, which may be given as text), roles and
  operational rules of a type the code declares, in the items of the neutral model. Accepted, it composes after the
  code modules and before every other statement, whatever the commit order (spec 4.3), by the module fold itself:
  a data element merges as a module's, subtypes inherit it, an inverse end is created on its target, and its
  `provenance` names `data:<module>` and then the statement ids. A data-declared field is written and read through
  the session like a code field (absent reads `None`); a data-declared computed attribute is evaluated from its
  expression, in reads, queries and the agent interface (whose screening of withheld attributes applies). The code
  layer (`code_entities`) excludes data extensions, so a database extended by data opens in a process with the code
  modules alone (spec 4.4). Refused (`ProtoValidationError`): a field only migrations and the composition write
  (`aliases`, `retired`, `storage`, `provenance`), an intent, a maintained aggregate, a `default`, a
  computed attribute without an expression or redefining one the code declares, a structural change of an element,
  a new type, a structural entity-level field, a new required field, a role with cardinality `one` or `1..*` at
  either end and an enforced rule (the last three are promotions, audited, spec 6.4); a name a migration made
  perennial (E3, `migrations.reused_names`) or that a statement in force gives another element. A data extension
  is never retracted nor replaced. An install of code that disagrees with a data extension in force is refused
  (`ProtoValidationError`), never reported as a corrupt database. Tutorial chapter 12's data-module samples run.
- Promotion of a rule (decisions D77 and D78 completed; no format change): `SemanticSession.promote(rule, *, reason)`
  makes an operational rule (`Type.constraint`) structural, or a stored field (`Type.attr`) required, as a `tighten`
  migration. In the calling transaction it audits the rule over the version the transaction read (outside every
  lock) and is refused with `ProtoValidationError` naming the number of violators and of exceptions in force when
  either is not zero (an exception in force in the version read counts even when the promoting transaction retracts
  it, and an exempted entity counts as a violator); otherwise it writes the migration's proposal and its acceptance in the same commit, with the
  audit report. The acceptance is subject to the acceptance policy, so an agent can propose a `tighten`
  (`declare_migration("tighten", ...)`) but never accept one, and accepting a `tighten` always runs the audit in the
  accepting transaction. The audit reads every cell of the type family through the transaction, so a violating write
  that commits first conflicts the promotion (whose retry audits again); one that commits after it conflicts on the
  catalog and its retry is refused by the structural rule; a violating write of the promoting transaction itself is
  refused at its commit. Audits now cover an entity reclassified into the rule's type from a cell named for a
  supertype. Fixed: an enforced invariant that reads a renamed or retyped element is re-checked when the value
  changes under its storage key (a write to such an element no longer skips the check).
- Declared migrations, second part (decision D78 continued; no format change): `proto_db.semantic.migrations.backfill(db,
  statement_id, *, attribution, batch=100, on_batch=None)` rewrites the records a migration still converts as
  ordinary commits of up to `batch` records, in cell-name order; each batch reads every record it rewrites through
  its transaction (a precondition), so a concurrent change conflicts the batch, which retries; its state changes
  (`backfilling`, then `complete`) are replacements the acceptance policy evaluates. It is resumable and idempotent
  and returns `{"converted", "remaining", "state"}`. A migration is moved to `complete` (by a backfill or by
  `replace`) only by a transaction that reads every cell of its type family and finds no record still in its `from`
  shape; history is never rewritten, and an earlier version keeps converting on read. `migrations.dry_run(db,
  statement_id, *, as_of=None, sample=20)` evaluates a proposed or accepted migration over a snapshot and reports
  `{"version", "converted", "failures", "sample"}`; it writes nothing. New operations: `relax` (`required` false, a
  wider cardinality of the same storage, or an enforced constraint made operational at a level), `attribute_to_role`
  (a text field of cell names becomes an optional role; the field is retired; a name of a cell that does not
  exist fails the conversion, so no dangling link is written) and `relation_to_relationship` (a
  `many` end of entities becomes the end of a relationship; its old members read as transient relationship atoms
  until a write or a backfill stores them). `SemanticSession.reclassify(handle, type_name)` changes an entity's type
  in its cell, keeping its identity, history and links, to the cell's type or a subtype of it (R260); a move that
  is not to a subtype is refused while a link designates the entity through a role that requires the narrower type. Declaring a
  `reclassify` migration is refused: a reclassification is a data write of one entity.
- Declared migrations, first part (decision D78, **format addition**): `SemanticSession.declare_migration(op,
  subject, *, to=None, conversion=None)` proposes a statement of the new kind `migration`, whose value is the new
  record `proto_db.catalog.Migration` (alias 38: `op`, `from`, `to`, `conversion`, `state`); accepting it changes
  the model, and declaring rewrites no entity. This revision builds `rename` (the old name stays as an alias, read
  always and written until the migration is `complete`), `change_type` (with a conversion, an expression that reads
  the converted attribute and constants only, whose result must be of the new kind) and `retire` (hidden from
  current reads, `describe`, `list_entities`, queries and writes; a read of it is refused naming the migration; a
  snapshot of an earlier version still sees it). A record stores each element under a storage key (the new optional
  `storage` field of an Attribute or a Role: a change of type moves the attribute to a fresh key `name~k`, so a
  change back to an earlier kind is never mistaken for an old value), and stored records are converted when read,
  by the key they hold (`proto_db.semantic.migrations.convert`: a pure, idempotent function of the stored record and
  the migration records, refused with the space root held); every semantic write writes the converted shape. An
  alias keeps resolving everywhere a name is read: catalog expressions, keys, index paths, inverses, and Python
  attribute access inside a semantic operation (a computed attribute, an invariant, an intent). Names are perennial
  (E3): an alias or a retired name is refused for a later module (a new subtype and an extension of a supertype
  included), statement or migration. Retiring an element the catalog's own declarations read is refused; a
  migration is never retracted, and a replacement only moves it to a later `state`. `describe` lists a type's
  `migrations`. A `Migration`, and an `Attribute`, `Role`, `Entity` or `Relationship` that carries `aliases`,
  `retired` or `storage`, use the format-8 feature `semantic_evolution`, so an older reader refuses them; data
  without migrations is unchanged.
  Conformance: new `vectors/catalog/migrations-canonical.msgpack` and `vectors/catalog/migration-record.msgpack`,
  over `migrations_model.json`.
- Unknown and no value (decision D83, **format addition**): `proto_db.UNKNOWN` (the value exists and is not known)
  and `proto_db.NO_VALUE` (it is known not to exist), opt-in per field with `Field(..., unknown_allowed=True)`; a
  semantic write of either to another field is refused. An absent attribute still reads `None` (R150): nothing
  changes for code that does not use them. They are stored as the tags `@unknown` and `@novalue`, valid only as the
  direct value of a record attribute; a record holding one, and an `Attribute` that carries `unknown_allowed`, use
  the format-8 feature `semantic_evolution`, so an older reader refuses them as not supported; data without them is
  unchanged. Expressions: `is_unknown` and `has_no_value`; every comparison with either value is false (`!=`
  included), a logic operand that is one counts as false, arithmetic propagates them, and `sum`, `min`, `max` and
  `avg` skip both. Queries: `order_by` sorts them last, `group_by` keeps each in its own group, and the answer adds
  the caveat `{"kind": "skipped_unknown", "skipped", "path"}` for the unknown values an aggregate skipped; the
  agent interface spells them `{"unknown": true}` and `{"no_value": true}`. Index keys read either as missing. A
  rule compared against `UNKNOWN` does not hold unless it admits it with `is_unknown`. Conformance: new
  `vectors/unknown/space/`, `values/unknown.msgpack`, `values/novalue.msgpack`, five `invalid/value-unknown-*` /
  `value-novalue-*` vectors and twenty expression cases.
- Rule levels, exceptions and commit reports (decision D77, **format addition**): an operational rule
  (`Invariant(..., enforced=False, level=...)`) is `described`, `warned` or `audited` and never refuses a commit;
  `proto_db.semantic.rules` (`LEVELS`, `effective_level`, `exempted`, `REPORT_SAMPLE`). A commit evaluates its
  `warned` and `audited` rules on the entities it writes, outside the root lock, skipping the entities a
  `rule_exception` statement exempts, and stores what they violated as the version's commit report
  (`SemanticSession.commit_report()`; the root `__commitReport`, a List of the new record
  `proto_db.catalog.ValidationReport`, alias 37, removed by the next commit that has none). The statements
  `rule_level` and `rule_exception` apply to operational rules only. **Behaviour change:** a constraint's `enforced`
  is now structural: a later module that redefines it with another value is refused (it changes only through a
  migration), and so is a later module that redefines an `enforced=False` invariant (to change its `meaning`, say)
  without restating `enforced=False`, since an omitted `enforced` means `true`: restate it. A `warned` or `audited`
  rule that reads another entity cannot be checked at commit: a module or a `rule_level` statement giving it that
  level is refused, and `describe` marks one held by another writer's catalog `not_checked`, at level `described`. A `Constraint` that carries `level` is a version-8 record (feature `semantic_evolution`); data without
  levels or reports is unchanged. Conformance: new `vectors/rules/space/` and `vectors/catalog/constraint-level.msgpack`.
- Audits, reports and caveats (decision D77, completed; **format addition**): `SemanticSession.audit(rule)` runs an
  operational rule over every stored entity of its type and subtypes and stores the report (`ValidationReport` of kind
  `audit`, about the version the audit read) under the rule in the new root `__semanticReports`; `rules.audit_at(
  snapshot, rule)` reproduces it from that version, `SemanticSession.reports()` reads the latest of each rule and
  `describe` shows them in `reports` with their versions. A query answer carries `caveats` (the rule, its level, its
  latest report and the paths of the terms) when it reads an attribute an operational rule reads; the agent
  interface drops what concerns a rule that reads a withheld attribute. `Invariant(..., examples_conforming=(),
  examples_violating=())` states records the rule must accept and refuse, which `SemanticSession.verify_model()`
  checks without the database; a `Constraint` that carries them is a version-8 record. Conformance: new
  `vectors/reports/space/` and `vectors/catalog/constraint-examples.msgpack` (additive).
- Agents write only proposals (decision D81): the MCP tool `propose` (`operations.propose`) writes a statement
  `proposed` under the attribution the server was started with (`python -m proto_db.agent --agent-name
  --on-behalf-of`), so an agent can never accept; `verified_queries(type)` lists the verified queries in force and
  `query({"verified": id})` runs one under the same screening as any query; `describe` adds a `verbalization` of the
  roles and rules (`proto_db.semantic.verbalize`, derived on every call, never stored). `--baseline` serves the
  2026-11-18 interface only, which the agent experiment's modes use.
- Queries: `group_by`, `order_by` and `limit`, and the aggregates `min`, `max` and `avg` in the query tree (rows
  `{"group": [...], <op>: value}`; a `limit` still reads every member, D73). Every question of the semantic kit's
  experiments is now one tree: `POST` and `ERP_POST` and the `post` key of `ground_truth` are removed (decision D79).
- Expressions: `/` (exact decimal, division by zero is an error), `in`, `is_missing`, and the aggregates `min`, `max`, `avg`
  (conformance case `reserved-operator-not-supported` now uses `exists`; `division-refused` became `division-int-by-int`).
- Agents: `check_query(tree)` (`proto_db.semantic.diagnostics.diagnose`, `proto_db.agent.operations.check_query`) says
  before a query runs what the catalog says about it: `mixed_units`, `undeclared_value`, `wrong_direction`,
  `many_step` and `caveat`, each with the path in the tree, the element, the catalog's statement and a repair.
  `python -m proto_db.agent --checked` serves the tool and lets `query` answer the diagnostics instead of rows when
  one is an error; the agent experiment gains mode C, `checked` (decision D80).
- Agent experiment: an ERP schema of 26 types and questions that depend on meaning (spec section 9)
  (`examples/tutorial/erp_sales.py`, `docs/kit/semantic/erp_experiment.py`, `benchmarks/semantic/questions-erp.json`).
- Agent experiment: `--schema`, `--repetitions` (default 5), `--combine`, and `python -m proto_db.agent --usage-log`
  (tool calls and context bytes counted on the server side).
- Attribution on the commit (decision D75, **format addition**): `db.run(fn, attribution={"agent": ..., "on_behalf_of":
  ..., "activity": ..., "source": ...})` and `db.new_transaction(attribution=...)` declare who makes a commit (`agent`
  required, each value a non-empty `str`, `ProtoValidationError` otherwise); `HistoryEntry.attribution`,
  `Snapshot.attribution` and `Transaction.attribution` read it back, `None` when unknown. It is stored as the new
  built-in record `proto_db.catalog.Attribution` (alias 35) referenced by the optional field
  `DatabaseRoot.attribution`. A commit without attribution writes the database root exactly as before, and older
  versions read as unknown. Declared by the writer, not authenticated.
- Format 8 and cluster protocol 17 (decision D75): the new feature `semantic_evolution` covers the evolving semantic
  model's record types (alias 35 and later). A space whose commits use it gets version-8 segments and roots, which
  2.0.0rc5 (format 7) refuses with `ProtoNotSupportedError`; a space that does not use it is unchanged. Nodes of
  protocol 16 and 17 do not exchange messages. Conformance: a new `vectors/attribution/space/`
  (`attribution_database`); the cluster message frames and `message-*` invalid vectors change with the protocol
  number, and the first unread format's invalid vectors are now `root-version-9` and `segment-version-9`.
- Statements about the model (decisions D74, D76, **format addition**): the semantic session gains `propose`,
  `accept`, `replace`, `retract`, `withdraw` and `statements`. A statement is the new built-in record
  `proto_db.catalog.Statement` (alias 36, feature `semantic_evolution`) in the root `__semanticStatements`, written
  once and closed only by a later statement that supersedes it; its commit order (`transaction`, `sequence`) is
  stored, and statements in force compose in that order, never in id order. Retracting a replacement restores the
  statement it replaced, recursively along the chain. The kind `definition` composes into `meaning` and joins the
  element's `provenance`; on an inherited element the most specific definition wins whatever the commit order, so
  a statement on the parent's element never overwrites a subtype's own statement or code redefinition. A proposal or a withdrawal writes only `__semanticStatements`, so
  it never conflicts a concurrent data write; an acceptance, a replacement or a retraction recomposes
  `__semanticCatalog` and does. `ObjectSpace(accept_policy=...)` decides who may accept, replace or retract,
  evaluated outside every lock; the default refuses a transaction without attribution or attributed
  `on_behalf_of` someone. The stored `SemanticCatalog` gains `code_entities` (the code layer, only when statements
  are in force), and loading verifies the code layer against the modules' code and the statements' composition
  against `entities`. A catalog without statements is written exactly as before. Conformance:
  `vectors/catalog/statements-canonical.msgpack` (`statements_model.json`, README step 16) and
  `vectors/catalog/statement-record-value.msgpack`; no existing vector changes.
- Statements: the kinds `scope_note`, `example`, `history_note`, `editorial_note`, `pref_label`, `alt_label`,
  `hidden_label`, `value_meaning` (subject `Type.attr=value`, a declared value), `not_to_confuse_with`, `mapping`
  (`(relation, term)`, relation `exact`, `close`, `broader` or `narrower`), `defined_concept` (a computed attribute
  `Type.name` with a free name, evaluated from its expression on read and in queries), `origin` (`entered`,
  `derived`, `imported` or `inferred`) and `verified_query` (`{"question", "tree"}` on `Type` or `module:name`)
  (decision D74). `pref_label` and `alt_label` compose into `label` and `synonyms`; a hidden label matches in
  `check_answerable` and is never shown; the other kinds are returned by `describe` under `notes`. `describe(type,
  qualifiers=...)` (semantic session and agent operation) composes the qualified statements that apply, most
  specific last. Two statements in force of one subject and kind and equal specificity (unqualified included) with
  different values are a conflict: `describe` reports it under `conflicts` and neither composes; a new value is
  stated with `replace`. An acceptance or a replacement now retires its target unless it is itself retracted (in a
  chain of replacements only the last is in force). `check_answerable` returns `not_to_confuse_with` for matched elements.
  `proto_db.semantic.statements.coverage(db, type_name)` and `SemanticSession.coverage` report, per attribute, the
  declared origin, how many entities have a value and the source of each entity's current version (a history
  walk). No format change. The ERP experiment's database states what "sales" means per business unit and what each
  order state code means.
- Verified queries take parameters (Task 22f, decision D86): a `verified_query` statement may declare
  `parameters` (`{name: value kind}`, the kinds of a `Field`'s `value_type`), and its tree reads each as
  `["param", name]`. A reference binds them, `{"verified": id, "parameters": {"since": {"date": "2026-06-15"}}}`:
  every declared parameter and no other, each value judged as a write of its kind is (`accepts_value`; an `int`
  widens into a `decimal`), a refusal naming the parameter and the kind, never the value. The bound tree is screened
  as any query. `verified_queries`, `describe` and the MCP `verified_queries` tool list the parameters; the MCP
  `query` tool takes the reference. The declaration is checked when the statement is proposed. No format change
  (the parameters live in the statement's value); not served by the experiment baseline.
- `Database.snapshot_at` takes the text form of a version reference, the `ref` that `version()` and every agent
  answer give (base64), as well as the bytes (Task 22f); text that is not base64 is a malformed reference.
- Type-wide queries (Task 22e, decision D79): a query's `from` may be `["extent", "erp.Opportunity"]`, every
  current entity of the type and of its subtypes, in cell name order (an entity reclassified into a subtype is
  found in its supertype's cell). `of_type`, `where`, `select`, the aggregates, `group_by`, `order_by`, `limit` and
  `as_of` apply as for any origin: "total revenue across all opportunities" is
  `{"from": ["extent", "erp.Opportunity"], "aggregate": ["sum", ["attr", "amount"]]}`. A term the type does not
  declare is refused before reading; `check_query`, the diagnostics and `explain` know the origin. Inside a
  transaction the extent reads the cell names and every cell of the type family, so a concurrent creation of an
  entity, or a change of one, conflicts a commit that relied on it. The agent interface screens it as any origin
  (withheld attributes are never read; an extent of a type the catalog does not describe is refused) and the MCP
  `query` description names it; raw mode refuses it (no catalog says what a type's family is).
- `SemanticSession.unrelate(atom)` and `unrelate(type_name, **roles_and_fields)` (also `intent_context().unrelate`):
  remove one relationship atom from every end that holds it, as an ordinary semantic write (the owners are
  preconditions; the commit checks lower bounds such as `1..*`). The repair path of a duplicate under a relationship
  key and of an atom that violates a rule, without a raw write (decision D84). Not available to agents. An atom read
  through a migration of its relationship (a new record) is found by the stored atom it reads.

### Changed

- The stored statements are decoded once per statements root (final review I1, decision D104): a bounded cache
  (`proto_db.semantic.statements.STATEMENTS_CACHE_SIZE`, 16 roots) keyed by the root's stored identity, so it is
  never stale; the migrations in force of a stored root are derived once as well. With 6000 proposals a program
  query went from 277 ms to 2.5 ms and an ordinary `create` commit from 566 ms to 9.7 ms on the reviewer's probe.
- The agent interface bounds the open proposals of one attribution (decision D104): `operations.propose` takes
  `max_open` (default `operations.OPEN_PROPOSALS_LIMIT`, 100), the MCP server `max_open_proposals` and its command
  line `--max-open-proposals N`. One more proposal is refused with a message that says a person makes room by
  accepting or withdrawing one. A program writing through the semantic session is not bounded.
- An agent's `describe` (the baseline's included) redacts the notes about an element `history` redacts (final
  review M1, amending D95): a note on a personal or secret attribute, a value of one or an element that reads one
  keeps its kind and becomes `{"redacted": why}`; a `Type.attr=value` subject is cut to `Type.attr`. The composed
  meaning and labels stay.
- A division in a catalog expression or a query whose quotient underflows (too small to keep its digits) is
  refused with the overflow's message, never answered as a silent zero (Task 5 review minor, final review M5).
- The package version is `2.0.0rc6.dev0` (final review M2): this tree writes format 8 and protocol 17, which the
  published 2.0.0rc5 refuses, so it no longer reports that version.
- An install or a data extension that declares an element named like a defined concept in force on the type, a
  supertype or a subtype is refused (final review C1, decision D103). Before, the module's element silently replaced
  the accepted definition for every consumer, and a structural rule reading the name became stricter over stored data
  with no audit. The message names the module, the element, the concept and its statement, and the ways out (retract
  the concept, or give the module's element another name). An install racing the acceptance is refused at its
  commit. A catalog a development build wrote with such a clash still opens and composes as before.
- A `defined_concept` statement that states qualifiers is refused (Task 22m, decision D101): queries read the model
  without qualifiers, so no query would ever compute it, while `describe` in its scope showed it as if it were in
  force. `propose`, `accept` and `replace` refuse it (the agent's `propose` too), with a message that says why and
  what to state instead: the concept without qualifiers, one concept per case under its own name when the computation
  differs, or a qualified `definition` or `scope_note` about it to scope what it means. Statements are unreleased
  (format 8), so no released catalog holds one; one written by a development build still reads, is withdrawn or
  retracted as any statement, is described in a qualified view with `not_computed` (the plain reason), a query
  that names it is refused saying that no query computes it, and `diagnose`/`check_query` answer it with the new
  error finding `not_computed` (`DIAGNOSTIC_CODES` gains it; a `checked` query stops on it). The experiment's baseline `describe` leaves the field
  out.
- A plain query carries the unit findings (Task 22m, decision D102): `SemanticSession.query` and `operations.query`
  without `checked` now carry, in `"diagnostics"` beside the rows, the `mixed_units` findings `diagnose` and
  `check_query` give for a `sum`, `min`, `max` or `avg` over an attribute with a `<dimension>:<path>` unit (an `error`
  when a group holds more than one unit, a `warning` when the unit cannot be checked): the same computation
  (`diagnostics.unit_findings`, one probing query read through the query's own session, so inside a transaction
  the finding judges its own pending writes as the rows do, and the probe's reads join its read set), never a
  refusal, so a sum across
  currencies is no longer a silent number. Nothing that answered before is refused. The experiment's baseline and raw
  mode answer as before; the non-baseline `query` tool description says so (the baseline tool texts are unchanged).
- A module file that states a rule's level after a promotion (Task 22k, amendment to D87): the rule is unchanged (the
  file restates the install's level or the model's level now, exactly), and the refusals now say so. A level between
  the two (`audited` over an install `warned` promoted to structural) has its own message, naming both acceptable
  levels, why, and the `relax` migration that would hold it; every strength refusal names both acceptable statements;
  a level change between operational levels names the `rule_level` statement, no longer `promote`.
- A comparison with a value outside a field's declared `values` is never a silent 0 (Task 22k, decision D100). Over
  enforced values (a named enumeration declared enforced) a filter that can never match, whatever is stored (it
  requires, as the `where` or one of its `and` conjuncts, an `==` with such a value or an `in` that lists only such
  values), is refused by every query before reading, a program's
  `SemanticSession.query` and the agent's `query` (`ProtoValidationError`), and `check_query` reports an error.
  Every other comparison with such a value (`!=`, an ordering, an `in` that also lists a declared value, a branch
  of an `or`, `not in`, a negated `==`) runs, and so does any comparison over values that are only described: the answer carries the
  `undeclared_value` warning in `diagnostics` (a program's answer gains that key when there is a warning), and
  `check_query`/a checked query report a warning (`ok` true) where, over described values, they reported an error.
  Nil is never an undeclared value. A `verified_query` statement is checked by the same rule when it is proposed or
  accepted, and refused with the query's own message. The experiment's baseline answers as before.
- Renamed (Task 22k): `diagnostics.refuse_wrong_kinds` is now `refuse_before_reading` (it also returns the
  warnings), and `diagnostics.wrong_kinds` is now `before_reading` (the static findings of both codes). No alias was
  kept for the old names: both were added in this unreleased cycle (Task 22h) and never released.
- The evaluation of an agent reports a ground truth its version refuses as "refused ground truth" (Task 22k,
  amendment to D98), naming the verified query, and scores no case against it; it is never counted as the agent's
  error. A case whose `parameters` do not bind to its verified query (a value of
  another kind, a parameter missing or undeclared) is reported as the case's error, naming its parameters (Task 24).
- A query over the end of a relationship answers a condition on a field a migration renamed or retyped through the
  conversion, never from an index (Task 24, D78): the planner read stored records by the query's name, so atoms
  written before the rename (an atom is never rewritten) or a field an index keeps filed under its old key were
  missed.
- To a question the database cannot answer, the evaluation's verdict depends on what the answer line holds (Task
  22k, amendment to D98): a figure the scorer reads (a number, a date or a cell name, alone or in a sentence: "The
  total is 42.", "5%") is still `answered a question the database cannot answer`; a line with no figure that is not
  the declaration, such as a decline in prose ("The model does not define churn.") or `N/A`, has the new verdict
  `neither a value nor NOT ANSWERABLE`. Still incorrect; the scorer, shared with the agent experiment's harness,
  reads no prose, and finds a figure by the same patterns it reads a value by.
- A query refuses an `attr` step, not the last, through a many end (`["attr", "opportunities", "amount"]` from
  `erp.User`) before anything is read, in `SemanticSession.query` and the agent's `query` (checked or not), with
  the text of the `many_step` diagnostic, which names the end and suggests a `via` (Task 22f, decision D80 as
  amended). It used to fail on the collection with "The attribute 'amount' is not stored in a collection", or to
  answer `[]` silently over members whose end was empty. `check_query` answers it as the `many_step` error.
- `check_query` states a unit it cannot check (Task 22f, decision D80 as amended): a `mixed_units` warning whose
  repair starts "unit not checked: " when a sum, min, max or avg reads an attribute whose unit's source reaches an
  entity and the members reach more than one (ungrouped totals included), when the source is not a path of the
  type (`currency:company` on `erp.Opportunity.amount`), or when the probe fails. Before, these passed in silence.
- Messages no longer cite decision-log entries, rulings, review items, task numbers or spec sections ("(D84)",
  "(spec section 11, R283)"; Task 22f, decision D85); they say what is wrong in words. Comments and docstrings keep
  the codes. Code that matched a message by its code must match its words. The experiment baseline's tool
  descriptions are unchanged.
- The tutorial ERP gave one name two meanings: `erp_forecast` declared `erp.KeyAccount` as a subtype of `erp.Person`
  and `erp_sales` as a subtype of `erp.Company`, so the two modules could not be installed into one database. The
  forecast's type is now `erp.KeyContact` (chapters 1 and 5 of the semantic model tutorial), and a test installs
  every tutorial module into one database (`tests/unit/test_semantic_tutorial_modules.py`).
- Declared value types are enforced (Task 22e, decision D84; format 8, feature `semantic_evolution`): a semantic write
  of a value that is not of the kind a stored field declares (`number="seven"` in an `int` field, `2.5` in a
  `decimal` one, `True` in an `int` one) is refused with `ProtoConstraintError` named `<type>.<field>.value_type`, which names the value's kind and never
  quotes a personal or secret value. nil, an unset field and the opt-in `UNKNOWN`/`NO_VALUE` stay allowed. A catalog
  stored before this revision is not made stricter by the upgrade: its fields stay described (`describe` states
  `value_type_enforced` per field) until `promote(subject, reason=..., to={"value_type_enforced": True})`, which is
  refused while a stored entity holds a value no write would accept (`"abc"` in an `int` field; the refusal says to
  rewrite it). An install that enforces a value type over stored entities audits them first, and the commit checks
  the transaction's own writes. An `int` written to a `decimal` field (or to a `float` field that holds it exactly)
  is widened losslessly and stored as the wider value, on every field with a value type, enforced or not; an `int`
  already stored there conforms. A field a data extension declares is enforced when this revision accepts the
  extension (its acceptance audits the stored entities); one accepted earlier stays described until promoted.
- Databases installed by this revision cannot be opened by 2.0.0rc5 or earlier: a semantic install that states a
  stored field writes its Module record with `value_types_enforced` (format 8), and an older writer, which would not
  enforce the value types, refuses the database instead of ignoring the rule. The marker is one per Module record
  (and one per accepted data extension); only a promotion marks an Attribute record.
- A query whose `from` path names a step the catalog does not declare (a `via` through `deals` where the
  relation is `opportunities`) is refused with `ProtoValidationError` ("the query's 'from': the type 'erp.User'
  declares no attribute or role 'deals'"), as an undeclared attribute in a term already was, in
  `SemanticSession.query` and the agent interface's `query` and `check_query` (decision D80); it used to answer as
  an empty end (`[{'count': 0}]`). `check_query` also refuses an undeclared attribute or role in a term, as `query`
  does, when none of its diagnostics is an error. New `SemanticSession.check_declared(tree)`.
- An install that adds a required field, a `one` or `1..*` end or a bound to a type with stored entities now audits
  them at `install_module` call time and is refused while one would violate it, and the commit checks the
  transaction's own entities of that type against it (decision D84; previously a new required field was checked only
  at creation, and stored entities could lack it). To add such a requirement to a type with data, declare it
  optional first, fill in the stored values, then make it required with `SemanticSession.promote`. The ERP's
  `erp_regions` declares its region optional; chapter 6 of the semantic model tutorial backfills it and promotes it
  (`erp_regions_required` is the refused first draft).
- Invariants of relationships are enforced: a structural `Invariant` declared on a `Relationship` was composed and
  described as structural but never checked (`relate(..., qty=0)` under `qty > 0` was accepted). `relate` now refuses a
  violating atom (`ProtoConstraintError` named by the rule), the commit checks every atom it adds, and an install that
  adds such an invariant to a relationship with stored atoms audits them (refused while one violates it; a concurrent
  `relate` conflicts the install). A `warned` or `audited` rule on a relationship, which no commit report checks,
  reads as `described` (`not_checked`); `audit` counts its atoms and `promote` makes it structural (decision D84).
  An upgrade never enforces such an invariant over stored atoms: one a database written by an earlier release holds
  is described as `not_enforced` until `SemanticSession.promote("Rel.rule", reason=...)` audits the stored atoms
  (refused while one violates it; remove the violators with `unrelate`). The install of this release marks what it
  enforces (`invariants_enforced` on a Module record, `atoms_enforced` on a Constraint record; format 8).
- Installs of enforced invariants over populated types are audited: an install that adds a structural (enforced)
  invariant to a type with stored entities evaluates it over them at `install_module` call time (outside every
  lock) and is refused while one violates it, naming the rule, the count and the first violator; a concurrent write
  to the type's entities conflicts the install, and the commit checks the installing transaction's own entities
  against it (decision D84; previously such an install was accepted, the model called the rule structural, and a
  stored violator remained until a write changed one of its operands). To add such a rule over data that violates
  it, install it operational (`enforced=False`, level `warned` or `audited`), fix the data, then
  `SemanticSession.promote` it. Chapter 4 of the semantic model tutorial shows the refusal and that path
  (`examples/tutorial/erp_positive_warned.py`).

## [2.0.0rc5] - 2026-11-26

**The precondition concurrency model** (decision D73; specification
`docs/superpowers/specs/2026-11-24-precondition-concurrency-model-design.md`; reference page
`docs/source/concurrency-model.rst`; tutorial `docs/source/tutorials/concurrency.rst`). **Behaviour-incompatible**:
it goes in before 2.0.0 final, in 2.0.0rc5. Conflict detection per named root, the op-log merge of unread
collections and the intents mode are replaced by one model: every operation records what it saw of its base (a
precondition over a fine unit: a key, an element, a count, a position, a cell, a root, a whole collection, an index
group or a key range) and what it changes (an intention); at commit every precondition must hold against the
current state, then the intentions are reapplied on it. Committed transactions are serializable in commit order.

- **API-visible changes** (spec section 10):

  | Change | Effect for the user |
  | --- | --- |
  | `replace=True` is removed from `set_root_object` | Assigning an unlinked collection always replaces, comparing against the base (`TypeError` for the keyword) |
  | A new collection assigned to an existing root is no longer merged | Code that relied on merging blind writes must get the root and modify it |
  | A blind `set_mutable` compares against the base | Conflicts appear where the last writer used to win |
  | `remove_mutable` of a cell deleted by someone else | A conflict instead of a no-op |
  | `root_names()` and `mutable_names()` record a read | Conflicts appear on concurrent creation or deletion of roots or cells |
  | Reading a collection root and modifying one key | No longer collides with changes to other keys |
  | `Dictionary.key_at_position(i)`, `Dictionary.position_of(k)` | New: positional access in O(log n); both record the whole collection; `position_of` of an absent key raises `ProtoValidationError` |
  | `EqualityIndex(name, key, unique=True)` | New: at most one element per key; own-view duplicate `ProtoValidationError`, concurrent duplicate `ProtoConflictError` (the retry then fails with `ProtoValidationError`) |
  | Index extractors that read the transaction | `ProtoUserError` |
  | `Dictionary.get(k)`, `HashDictionary.get(k)` | New: an alias of `get_at(k)` (same value, default and key unit) |

- **Every conflict names its unit**: `ProtoConflictError.unit` (a `proto_db.preconditions.Unit`: kind, root, key,
  index) and `ProtoConflictError.database`. `Database.run` retries as before.
- **Blind writes of roots are compared too**: `set_root_object` of a value (an integer, a record, an unlinked
  collection) and `remove_root_object` compare the root with its base value, absent included; two creators of
  one absent root conflict; `remove_root_object` of a root absent in the base conflicts with a concurrent
  creator.
- **Linked collections**: `get_root_object` on a collection root returns the transaction's own linked copy;
  its versions record their reads and intentions, and only a version assigned back to the same root of the same
  transaction publishes them. A linked collection stored anywhere else (another root, a mutable cell, an object
  attribute, inside another collection or a plain tuple, list or mapping) depends on its whole source root: any concurrent change of that root is
  a conflict. Reading a List root through a transaction now loads its root atom, as it already did for the other
  collections.
- **Collections**: Dictionary and HashDictionary keys, Set elements (`add` has no precondition), CountedSet and
  RepeatedKeysDictionary counts (composed, D26), List appends in commit order and `set_at` of base positions.
  Structural List operations, and reads or writes of positions the transaction appended or negative positions,
  take the whole list. On an indexed collection, removals of CountedSet elements and RepeatedKeysDictionary keys
  record their element or key, so indexed counters conflict on the same element or key.
- **Ranges** (R67, R68): a query answered by a `RangeIndex` range scan and `Dictionary.keys(after=k)` record a
  key range instead of the whole collection; a planner window records the range from the first key; unbounded and
  unordered reads still record the whole collection. Equality-index lookups record the group of their key.
- **Indexes under the model**: index keys are computed before the commit takes the space root and carried as
  data; no extractor runs with the root held. IVF-Flat vector indexes, custom indexes that do not opt in
  (`_keyed_reapplication`) and indexes stored in format 3 make every write take the whole collection.
- **Index creation catches up** (R69): a transaction that only adds or removes an index, and read nothing else
  of the collection, is no longer refused because the collection changed meanwhile: the pre-pass applies the
  changes to the new index, at most 3 rounds (`INDEX_CATCH_UP_ROUNDS`), then a conflict that `run` retries.
- **Commit protocol**: a preparation phase and a pre-pass against the last published root run before the space
  root is taken; under it, an unchanged root (by pointer) publishes the pre-pass candidate, otherwise only the
  changes since the pre-pass are validated (delta validation, R65) and the intentions reapplied once.
- **Escalation** (R66): more than 1024 fine preconditions or ranges on one collection root
  (`PRECONDITION_ESCALATION_LIMIT`) become a whole-collection precondition.
- **Format 7, one-way** (feature `preconditions`): every root this code publishes is version 7; segments keep the
  lowest sufficient version (no record byte changes). Software without this model can neither read nor write a
  space that holds a version-7 root; spaces of root versions 2-6 open without migration and are marked by their
  next commit. protoBaseST cannot open a version-7 space until it ports the model.
- **Cluster protocol 16**: every node validates the same way; validation and reapplication run on the building
  node under its write permission.
- **The intents mode is removed** (R53-R55): `new_transaction(intents=...)` and `run(fn, intents=...)` raise
  `TypeError`. The catalog types `Intent` and `IntentRecord` are kept; a leftover `__intentLog` root still opens
  and is dropped by the next commit to that base.
- **No user code with the space root held** (P-C): an index extractor, a Python computed attribute or an intent
  reached while the commit holds the space root raises `ProtoUnexpectedError` (an engine defect) instead of
  running.
- **Declarations are composed as plain data**: the merge of the semantic catalog under the space root never
  dispatches to module code; a Python `Computed` still takes any callable (a function, a `functools.partial`,
  a builtin, a bound method, a callable instance: carried, never called there), and a `str` subclass value
  given to a declaration (a `StrEnum` member as `sensitivity`, `cardinality`, `binding`, `on_delete`, the
  target of a `Relation`, `Role` or `RelationTo`, or an intent parameter type) is stored as the plain `str`
  it holds.
- **A `with tr:` block left by two threads**: the block's end decides and ends the transaction in one step, so
  the second thread to leave finds it ended and its exit is a no-op (it used to raise `ProtoUserError`
  "The transaction is committed" now and then).
- **Known limits** (documented in the concurrency model): hot units, traversals, no fairness among retries,
  single-threaded publication per space, escalation, catch-up rounds, coarser indexed collections, the one-way
  format upgrade. No performance figure of `docs/source/performance.rst` was re-measured under this model.

**The semantic model (MVP)**: a database that describes itself (decisions D63-D72; design
`docs/superpowers/specs/2026-11-15-semantic-model-mvp-design.md`; demo `docs/kit/semantic/README.md`). Additive:
code that uses no semantic layer keeps today's API, bytes and behaviour.

- **Format 6, feature `catalog`** (format spec, "Semantic catalog (format 6)"): eleven built-in types, aliases 24
  to 34, for the roots `__semanticCatalog` (the composed catalog, written when a module is installed and verified
  on use) and `__intentLog` (readable; no longer written, since the intents mode is removed, above). A record
  of one of them is version 6; data that uses none of them keeps version 4 or
  5, byte for byte. A reader of format 5 refuses a format-6 segment or root (`ProtoNotSupportedError`), never
  misreads it. Catalog and expression vectors join the conformance vectors.
- **Cluster protocol 15**, raised with format 6: a node of protocol 14 does not know the catalog's aliases and
  would write a version-4 header over a segment opened by a catalog record. Every node of a cluster runs the same
  protocol version.
- **`proto_db.semantic`**: entities declared as classes (`Field`, `Enum`, `Computed`, `Aggregate`, `Relation`,
  `RelationTo`, `Role`, `Relationship`, `Extension`, `Invariant`, `intent`, `Certified`) in registry modules;
  composition with provenance, the same catalog in any installation order; a neutral expression language;
  relations with inverses navigable from both ends, relationships with data, roles bound by version, maintained
  keys and aggregates, `index_by`; the semantic session `semantic(transaction or snapshot)` with `describe`,
  `query` and atomic operations. A query term naming an attribute the members' type does not declare is refused
  before anything is read, never read as missing; a row the catalog does not type, and every row over stored
  structure alone, is read by what it stores (an absent attribute is refused).
- **Reserved class attributes**: a `DBObject` subclass whose own body defines `__meaning__`, `__label__`,
  `__help__`, `__synonyms__`, `__key__`, `__certification__`, `__constraints__` or `__validity__` is a semantic
  class and needs a registry module; rc4 accepted such a class as a plain one, and now its creation is refused
  ("declares no registry module"). Python reserves `__*__` names; no other name changes meaning.
- **Semantic writes read the catalog**: a transaction's first semantic write records `__currentModules`,
  `__catalog` and `__semanticCatalog` as preconditions (their base values), so a concurrent install makes its
  commit conflict and `Database.run` retries it against the new catalog (its writes were checked against the
  catalog of its snapshot). A transaction that only reads through the session is unaffected.
- **Catalog evolution over existing entities**: a maintained aggregate a later module adds to a type with
  entities reads as computed from the relation's current members, and the first write that moves it stores it,
  seeded by that computation. A `required` field or an enforced invariant a later module adds is **not**
  checked against the entities that exist at install: it binds the operations after the install as everywhere
  (a `required` field at creation, an invariant when an operation changes its operands). Migrations are
  designed, not built.
- **Constraints**: role cardinality and enforced invariants are checked on the combined result; a violation
  raises the new `ProtoConstraintError` (a `ProtoValidationError`, never retried), which carries the rule's name,
  meaning and rendered message (`describe()`). An enforced invariant may read only its own entity.
- **A semantic object outside a registry**: an attribute it does not hold resolves through the registry of the
  database it was read from; with none current, `getattr(o, "x", None)` raises `ProtoNotSupportedError` instead
  of returning `None` (its own fields read normally).
- **`proto_db.agent`**: the agent interface, operations `list_entities`, `describe`, `check_answerable` and
  `query` over one version, JSON-ready. Personal and secret attributes are listed by `describe` and never
  returned by `query`, nor disclosed through an error or tested by a `where`, also through a path that crosses
  a record the catalog does not describe (on the safe side: an uncatalogued attribute sharing the name of a
  catalogued personal one is withheld too). A role or a cell written outside the semantic layer that holds
  another type than the catalog declares refuses every agent query that reaches it (`ProtoCorruptionError`,
  content-free), never serves or tests what it holds. A raw mode exposes the stored structure only (the agent
  experiment's control group: it sees the stored type and attribute names, not their meaning); it withholds
  what the stored catalog marks personal or secret without needing the modules' code, and a catalog it cannot
  decode or check makes it refuse, never serve everything. Sensitivity is today's policy: a query with `as_of`
  withholds what the version read or the current version withholds. Agents never write.
- **Agent queries refuse the two silent empty answers** (spec section 11, R283): in both modes, a comparison
  the agent wrote between present values of different kinds (a date with a text, a number with a text) and a
  `root` or `cell` origin absent from the version read raise `ProtoValidationError` (naming the kinds, or the
  origin) where the expression language answers false or no members. Int and decimal stay comparable; MISSING and
  nil keep their meaning; origins are checked on the query before evaluation. Constraints, derived fields (also
  those read during an agent query), maintained aggregates, the session's own `query` and the conformance vectors
  are unchanged.
  `python -m proto_db.agent --path P --database D [--raw] [--log FILE]` serves the operations as MCP tools
  over stdio; the operator's log (the original messages the agent is not told) goes to `--log FILE` or
  nowhere, never to the server's stderr, which the MCP client collects. `python -m proto_db.agent.step6`
  writes the expected output of the protoBaseST step.
- **New optional extra `agent`**: `pip install proto_db[agent]` installs the MCP SDK, pinned
  `mcp>=1.30.0,<2` (the tested 1.x line). It is imported only when the server starts; `import proto_db.agent`
  needs nothing beyond the core.
- New public read accessors: `iter_root_names(after=)` and `iter_mutable_names(after=)` on `Snapshot` and
  `HistoryEntry`, and `Dictionary.keys(after=)`: name-ordered cursors that never sort every name.
- The demo (`docs/kit/semantic/semantic_demo.py`: six steps, one command, checking itself), the concurrency
  experiment (`benchmarks/semantic/credit_experiment.py`, in `docs/source/performance.rst`) and the agent
  experiment's harness and questions (`benchmarks/semantic/agent_experiment.py`; results pending,
  `docs/kit/semantic/agent-experiment.md`).

**Tutorials** (`docs/tutorial/`, Markdown, on one modelled ERP): the complete tutorial (eleven chapters, from a
first database to a cluster, with concurrency under the precondition model as its headline chapter), the queries
tutorial (`docs/tutorial/queries/`, seven chapters, from building queries to measured pitfalls) and the semantic
model tutorial (`docs/tutorial/semantic-model/`, seven chapters, from declaring a model to as-of reads). Every
code block runs in `tests/docs/test_markdown_tutorials.py`, and each chapter is also a self-checking script
under `examples/tutorial/`, run by `tests/integration/test_examples.py`; `docs/source/tutorials/complete.rst`
points to them from the documentation site.

### Fixed (defects of 2.0.0rc4; candidates for a backport)

- **Concurrent installs in one space**: an older registry rebind landing after a newer one left the database
  bound to an older module list, so the next transaction failed with a registry mismatch. The database's binding
  now moves only forward in the order of its versions, so concurrent installs never move it back.
- **Publish-then-rebind window**: a transaction that started between an install's publish and its rebind got a
  registry mismatch, depending on timing. The space adopts the list being committed under the root lock before
  the publish, and a transaction whose snapshot lists an adopted list binds to it (design guide, "The runtime
  registry").

## [2.0.0rc4] - 2026-11-15

- A read on a cluster owner after its term lease expired, but before the lease was released, no longer asks its
  peers with a timeout of 0 s: only a read inside a commit is capped, at what remains of the commit's write
  permission and of any lease the node holds (on any node, also one that holds no term lease); every other read waits the full `fetch_timeout`.
  A read of a record whose segment the object store does not hold yet, while some peer did not answer the page
  request in time, now raises `ProtoUnexpectedError` (the record is unavailable) instead of `ProtoCorruptionError`;
  `ProtoCorruptionError` stays for a record that every peer answered it lacks (each peer counted once, however
  often its reply arrives; a peer that answered corrupt bytes, one with no storage attached, one whose space
  closed while it served the request, or one still attaching its storage (for a commit query), counts as not
  heard, and a corrupt answer no longer ends the page request: the members not heard yet are asked again while
  the wait lasts), or
  whose stored copy is wrong. The cases of a member that cannot tell travel as a new optional reply field,
  `unknown`, on `fetched` and `commit_info` (part of protocol 14). A
  commit whose base read fails with `ProtoUnexpectedError` after its write permission expired, nothing having
  been sent and its local tier not failed, raises `ProtoConflictError`, which `Database.run` retries. A failed
  read of the base a round must first re-commit no longer ends the permission with an unknown outcome, since
  nothing was sent (D46 amendment, rulings R212, R230-R233, R234L-R236L, R240L-R242L and R243L-R245L).
- A cluster owner whose lease renewal was refused by a majority no longer renews again once per round trip
  until its lease ends (GitHub issue #1). When a majority refused the term for good (it promised or granted a
  higher term), the owner stops renewing, refuses its queued permission requests with `ending`, lets an
  outstanding permission end, and releases its lease (new stat `terms_fenced`); after any other renewal that
  fails, including one a silent member leaves unanswered, it waits for the refusals' `remaining`, at least
  `request_timeout / 4`, before renewing again (D50 amendment, rulings R149 and R149a).
- **The runtime registry** (format 5; decision D62; tutorial `docs/source/tutorials/extensible-models.rst`, design
  chapter `docs/source/design-guide/registry.rst`). Additive: a `DBObject` without parents, in a database that
  never installs a module, keeps today's API, bytes and behaviour, with one breaking change for code that
  stored a field named `parents` (below).
  - `DBObject` gains parents (`DBObject(parents=(...))`, `o.parents`, `o.with_parents(...)`): other `DBObject`s or
    registry names (non-empty `str`), persisted as the atom envelope key `"p"`, the format-5 feature `parents`; an
    object without parents writes the format-4 record byte for byte. `parents` and `with_parents` are no longer
    field names. A record written before that holds a field of either name still loads, keeps the field
    readable (`o["parents"]`) and `with_` carries it over unchanged: it is never refused (ruling R157).
  - **Breaking change: the keyword `parents=` now sets resolution parents.** `DBObject(parents=...)` and
    `tr.new_object(parents=...)` used to store a field named `parents`; they now set the object's parents
    (ruling R158). A tuple or list of `DBObject`s and non-empty strings is accepted silently: the new object then
    inherits every attribute it does not set from those objects (`kid.surname` returns the mother's), has no
    field `parents` (`has_defined_attr("parents")` is False), and an index on `parents` finds nothing. Any other
    value (a single string or object, a dict, a list holding numbers) is refused with `ProtoValidationError`, as
    are `o.with_(parents=...)` and the keyword `with_parents=` in the constructor and in `with_`. **Migration:**
    before upgrading, rename such a field in the code that writes it (for example to `parent_records`); records
    already stored keep their field and load unchanged (R157), and `o["parents"]` reads it.
  - Resolution (`proto_db.resolution`): `o.x` and `o["x"]` read own attributes, then the C3 linearization of the
    parents, registry names included (their extension chains, newest module first); a miss is still `None`
    (R150), and `"x" in o` tells an inherited or explicit `None` from a miss. `o["oid"]`, `o["with_"]` and the
    other API names raise `ProtoAttributeNameError` (new, exported from `proto_db`), a `ProtoValidationError`
    that is also a `KeyError`, so a mapping-first consumer such as a Django template (`{{ obj.oid }}` tries
    `obj["oid"]` first) falls back to attribute access as it did when `DBObject` was not subscriptable. `DBObject` now defines `__getitem__`, `__contains__`,
    `__setitem__` and `__delitem__` (both raise `ProtoUserError`), and sets `__iter__ = None` (it stays
    non-iterable). A mixin listed after `DBObject` in a subclass's bases no longer provides any of these, and
    `%`-formatting with a `DBObject` as the mapping (`"%(n)s" % o`) now formats instead of raising `TypeError`.
    `has_defined_attr`, index keys and query paths read own attributes only, as before.
  - Modules (`proto_db.registry`): `module(name, depends=...)` and `@handle.extends(registry_name, parents=...)`
    declare extensions whose plain functions are methods and whose other attributes are canonical data
    defaults; a property, staticmethod, classmethod, callable instance, lambda, nested class or a default holding
    a database object is refused at import (`ProtoValidationError`). `self._super()` reaches the next definition
    with the same `self` (a miss is `None`; refused outside a registry method and in generators, allowed in
    coroutine methods). A method wrapped by a `functools.wraps` decorator is indexed by the function it wraps, so
    one decorator may wrap many methods and `_super()` works in the wrapped body. A `DBObject` subclass whose
    Python member hides a definition of a registry name its objects reach is refused (`ProtoValidationError`) at
    the first resolution of such an object through that registry, including `name in o` and `o[name]` of the
    member; plain attribute access of the member involves no resolution. A registry name no module
    extends is an empty node; `Registry.unknown_names` lists such
    names. Registry module names are process-global (one name, one Python module per process). A lookup made by a
    module's import-time code through the registry of a database that lists that module raises
    `ModulesBeingImported` (a `ProtoUserError`) and caches nothing; an import-time commit still succeeds.
  - `Transaction.install_module`, `installed_modules`, `registry`, `catalog_object` and `set_catalog_object`
    (`installed_modules` and `catalog_object` never enter the read set; `get_root_object` of a registry root
    does, so a concurrent install makes that transaction conflict);
    the roots `__currentModules` and `__catalog` (format-5 feature `registry`, built-in type aliases 22 and 23),
    merged add-if-absent at commit, so concurrent installs never conflict with each other. Installing is
    permanent. The module `base` (`proto_db.modules.base`, with `read_data_file`) is installed first,
    implicitly, and is the last parent of every registry name. A persisted list that does not start with `base`
    (another writer's) is read as if `base` preceded it, and the next install writes it with `base` first;
    `format-spec.rst` states it normatively (writers SHOULD put `base` first, readers MUST treat it as first). Catalog updates follow normal conflict rules
    (the first updater wins) and reach only objects created after them.
  - The load order is a function of the set of installed modules (rulings R253-R257): `base` first, then each
    module after the modules it depends on, ties broken by module name in code-point order (no locale). The
    persisted list's order is the install history only, so two databases that installed the same modules in
    different orders, or whose concurrent installs committed in either order, compose the same registry (same
    chains, parents unions, linearizations and results); `format-spec.rst` states it normatively (MUST). The
    process cache shares one registry per set of modules, and a space's fallback treats two orders of one set as
    one list.
  - `ObjectSpace(modules_mapping=..., modules_allowed=...)` and `ObjectSpace.reload_registry(database_name)`,
    which invalidates every registry of that database cached in the space (later snapshots and installing
    transactions build fresh too). When
    another process installs a module, a space bound to the older list raises `ProtoValidationError` at the
    next registry lookup inside one of its transactions on the new list (no automatic rebuild; a snapshot
    resolves with its own version's list and never mismatches).
    A loaded object resolved outside any block keeps using the space's bound list until a transaction of the
    space has seen the new list, and then raises the same mismatch. A listed module that cannot be imported
    raises `ProtoNotSupportedError` at the first lookup that needs it, and is remembered until
    `reload_registry`; a failed reload is not remembered, so the next lookup tries the import once more. As-of
    reads (`with snapshot:`) resolve with the modules of their version. A transaction or reader of a database that
    lists no modules resolves with no registry (a lookup that reaches a registry name raises "needs a
    registry"), never through another database's modules; the space's single-list fallback applies only when
    no reader of the space is current.
  - Format: `FORMAT_VERSION` 5 (`FEATURE_VERSIONS`: `parents`, `registry`); a space that uses neither keeps
    writing version 4, and a reader of format 4 refuses version-5 segments and roots with
    `ProtoNotSupportedError`. The cluster `PROTOCOL_VERSION` is 14, and an acceptor log that holds a root of
    format 5 has log format 3. `remove_root_object` refuses `__` roots, which only the registry writes. The
    conformance vectors gained `parents/` and `registry/`; `format-spec.rst` publishes the additions, and states
    that symbol references were measured and deferred (`docs/superpowers/2026-11-14-symbol-measurement.md`).
- `proto_db.__version__` reports the package version; in 2.0.0rc3 it still said `2.0.0.dev0`.
- `CloudStorage.publish_root` reports a write refused by its precondition as `ProtoConflictError`, which
  `Database.run` retries, when the object store declares that its refusals are definitive
  (`refusals_are_definitive`: nothing below it re-sends a conditional write). `GCSObjectStore` declares it with any
  client (its writes pass `retry=None`); `S3ObjectStore` declares it with the client it builds, and with a
  client passed in only when that client is configured for one attempt in total. Before, such a refusal was reported as `ProtoOutcomeUnknownError` when
  another instance had published more than `root_history` roots before the read-back, although nothing of
  ours could have been applied (seen as an intermittent CI failure of two instances sharing a counter). Other
  stores keep the unknown outcome, and the read-back still runs first, so a write that did land is reported as
  applied (D43 amendment, ruling R147a).
- A cluster commit that started while the node was ending a write permission kept for a retry (D50 "held
  retries": its hold timer expired, or `Database.run` returned instead of retrying) no longer fails with
  `ProtoUserError("Node ... already holds a write permission")`, a misuse error that `Database.run` does not
  retry. The commit now waits until that permission is finished and then asks for a new one; the wait counts
  against the permit timeout and ends, like the permit's own wait, with `ProtoTimeoutError` (ruling R148).
  `ClusterCoordinator.acquire_timeout` exposes the default permit timeout.
- `S3ObjectStore` builds its client with one attempt in total (`retries={"total_max_attempts": 1}`). botocore
  reads the former `max_attempts=1` as one retry, so a conditional `PutObject` could be sent twice.
- Documented a Python 3.14 hazard (concurrency model, "Interrupts and signal handlers on Python 3.14"): an
  exception from a signal handler, such as `KeyboardInterrupt`, can leave a `proto_db` lock held, so a
  process interrupted inside `proto_db` code should end rather than keep using the space.
- Tests: pytest-timeout ends a run that overruns by stopping the process (`timeout_method = "thread"`) rather
  than raising in the main thread, which on 3.14 could leak a lock and left test threads running into the
  next tests (CI-314); `test_pager_stability` stops its threads and bounds its writers.
- Tests: the two pipelined-permit tests that bounded the abandoned terms
  (`test_permits_overlap_the_predecessors_durability`, `test_p5_a_proposal_base_is_never_re_proposed`) no
  longer count an abandonment that timing explains: an owner timer (R82), or rule O5 after a send-reserve
  refusal (R121) of that very permission, which a permit that waited in the owner's queue gets under CPU load.
  Every other abandonment still fails them; plant `o5_none_unrefused` checks it.
- Tests: the P1 power-loss schedules of `test_cluster_pipelined_permits` no longer report an unavailable read
  as lost history. Under CPU load a read after the power cut failed with `ProtoUnexpectedError` ("store
  unreachable") while two members held the record in their local files: the peer fetch timed out
  (`fetch_timeout`, 75 ms there) and the schedule keeps the object store in outage. Reads failing with exactly
  that type are now retried for up to 15 s (scaled in stress mode); a record that no member holds still fails
  them (plant `p1_catch_up`). Every read check also compares the length of `history()` with the commits
  acknowledged before it (plant `history_truncated`). A schedule that did not form is rebuilt in a fresh
  cluster: A's round ended before it proposed; A's term ended after the term's first root, or k opened a new
  term (`False` cases: the voters then hold an older term's root, the `True` schedule, which the planted V2 rule
  loses; the product's V2' refuses k+1 there); B's permission was not issued on A's proposal; B's round sent
  nothing a voter may accept; or B, whose permission on k had run out, was acknowledged on another base. The
  records-nowhere scenario is rebuilt when n2's term ended right after its commit, when A's proposal never
  reached n2, or when B committed under a later permission, and it now runs with a 1.8 s lease, so that the
  owner's delayed permit still arrives valid. Every run that reaches the power cut still goes through the reads
  and their checks, a rebuilt one included (plants `p1_catch_up_missed`, `p1_conflict_after_root_stage`,
  `nowhere_false_ack`). A schedule that never forms raises a setup error, which the strict xfails of the planted
  cases no longer accept: they expect the read check's failure only (plant `p1_setup_never_forms`). The `False`
  cases wait until every voter holds the term's first root, the premise of their claim. No product change.
- Tests: the two compaction checks of `test_owner_locks` held on ext4, where a freed inode number is
  reused; they now keep the original file open and compare with `os.path.samestat`.

## [2.0.0rc3] - 2026-11-13

The first release candidate published on PyPI.
- Python 3.12 is the minimum (D61): on 3.11, comparing deeply nested tuples counts against the recursion
  limit, so a value near `MAX_VALUE_DEPTH` could raise a bare `RecursionError`. `pip` refuses to
  install it on 3.11 (`requires-python >=3.12`).
- Test suite: process-wide object counts replaced by per-test counts, a stress mode for the cluster tests
  (`PROTO_STRESS`, safety asserts only), and fixes to tests that failed in a clean export or under load.
- CI: a test matrix over 3.12, 3.13, 3.14 and 3.14t, and a `sphinx-build -W` documentation job.
- Benchmarks: a 10^7-object inventory and the periodic cluster stress task, with result files under
  `benchmarks/results/`.

## [2.0.0] - unreleased

`proto_db` 2.0 is a complete rebuild of the 0.1 code base under the design principles of
`docs/design-principles.md`: everything stored is immutable, a transaction is an explicit object, and
every safety argument holds under arbitrary delay and loss. There are no 0.1 data or API to preserve.
The design is `docs/superpowers/specs/2026-11-01-protodb-v2-design.md`; every decision is in
`docs/decisions.md` (D1-D62).

### Added
- **One value model** with a total order across types (`1 == 1.0 == Decimal(1)`, `True != 1`), used by
  collections, indexes and queries identically (D2, D3); frozen `list` and `dict` values (D25).
- **Atoms** with stable identity (`oid`), lazy thread-safe loading and msgpack serialisation (D10, D18, D21).
- **Collections**, all persistent AVL trees and all indexable: `List`, `Dictionary` (key-ordered),
  `HashDictionary`, `RepeatedKeysDictionary`, `Set`, `CountedSet`, and `DBObject` records (D8, D20-D27).
- **Index framework**: `Index` base class with a documented hook contract, `KeySpec` (paths, the element,
  registered extractors), `EqualityIndex`, `RangeIndex` and `VectorIndex` (exact, IVF-Flat, optional HNSW),
  every mutator of every collection keeping its indexes current, and a reusable index contract
  (`tests/contracts/index_contract.py`) for new kinds (D22, D29, D30, D39).
- **Query layer**: expression terms, physical plans, one cost-based planner that never drops a predicate, a
  LINQ front end (`from_collection`, `F`, `Agg`), explicit `PythonFilter` nodes, `explain()`, a query result
  cache keyed by pointers, and `Pager`s with portable tokens over snapshots (D28, D36-D38, D56).
- **Transactions**: snapshot isolation with read-set validation (absent roots included), `Database.run` with
  bounded exponential back-off and jitter, per-key and per-element merge of unread collection roots,
  `MutableObject` cells, group commit, `Database.history()` and read-only `Snapshot`s of any past version,
  `ProtoOutcomeUnknownError` for commits whose outcome cannot be proved (D9, D11, D32-D35, D52).
- **Storage v2**: `MemoryStorage`; `FileStorage` with append-only CRC-checked segments, atomic root
  publication and `fsync` per commit by default (`durability="flush"` and `"none"` are explicit opt-outs);
  `CloudStorage` over S3 or Google Cloud Storage with data strictly before root and a conditional root write;
  `TieredStorage` (D4, D6, D19, D43, D46, D51).
- **Cluster**: several writer processes through a peer coordinator (majority lease, write permissions, commit
  by majority acknowledgement, bounded replication, learners, fencing), with the object store written after
  the commit point (D44-D46, D50, D54, D55). `ObjectSpace.sync()` is a durability barrier; a barrier commit is
  the linearizable read path (it adds a permanent database version per read).
- **Decoded-atom cache** shared by the transactions and threads of a space, by pointer, bounded on loaded
  atoms, with counters (`ObjectSpace.atom_cache_stats()`) that expose a thrashing working set (D53).
- **Runtime services**: `parallel_scan` and `parallel_filter` (real speedup on free-threaded CPython),
  `FSM`; **interop**: `to_arrow`, `to_parquet`, `scan_parquet` (D40-D42).
- **Free-threading**: tested on CPython 3.14t with the GIL disabled and with the GIL.
- **Performance suite** (`python -m benchmarks`): self-verifying benchmarks, with results by workload
  profile in `docs/source/performance.rst` (D49).
- **Documentation**: a rewritten Sphinx site (concepts, design pages, ten executable tutorials, API
  reference) and a test that runs every tutorial code block (`tests/docs/test_tutorials.py`).
- A single exception hierarchy rooted at `ProtoDBError` (D12), and a static check that forbids swallowed
  exceptions and test-aware code in `proto_db/` (D16).

### Changed
- The public API is the set of names in `proto_db.__all__`, resolved lazily: `import proto_db` imports no
  submodule or optional dependency and starts no thread (D47).
- Dictionaries are key-ordered AVL trees (O(log n)), not a binary search over a positional list (D8).
- A conflict raises `ProtoConflictError` and the caller retries; merging applies only to roots the transaction
  did not read and only by replaying recorded operations, never by inferring intent from value types (D9, D33).
- Strings are stored inline; the global `Literal` catalog is gone (D7).
- Python floor 3.12 (D61; was 3.11 under D14); CI targets 3.12-3.14 and 3.14t. `six` and `wrapt` are no longer
  dependencies (D14).
- The package is split into subpackages: `core`, `storage`, `collections`, `indexing`, `query`, `cluster`,
  `runtime`, `interop` (D15; the spec's `indexes` became `indexing`).

- Storage format 4 (D58): exact tokens are canonical encodings, datetimes in an IANA zone are stored as their
  UTC instant, map keys follow an explicit conflict rule, and the class of a built-in subclass is not persisted
  (a `str` or `int` `Enum` is stored and read back as its value). Formats 2 and 3 are still read. Migration
  cost: a key-group or vector index written by format 3 is rebuilt from its collection at the collection's
  first change, inside that write transaction (an ivf_flat index retrains, an hnsw graph is rebuilt). A
  format-3 map keyed by a zone datetime or by repeated NaNs is read as written but refused when written again
  until the application converts those keys.
- Polyglot freeze (D59, Task 10.P): a record of a type this process has no class for (another language's
  type) loads as an `OpaqueAtom` that keeps its fields readable and is never rewritten, instead of raising
  `ProtoCorruptionError`; root names starting with `__` are reserved for the format (`ProtoValidationError`);
  the attribute-name errors explain the accessor rule. `python -m proto_db.tools.verify <dir>` decodes and
  validates a whole file-storage space and dumps it in the conformance notation. The format specification
  gains "Format stability" (the freeze point, the additive `@sym` and registry), "Atoms of unknown types",
  the accessor rule and "A minimal external writer"; `tests/conformance/vectors.sha256` pins the vectors.
  After the pre-tag review: a reference to an opaque atom may name its type differently from the record's
  `t` (an alias only the owner knows) and keeps the name it was referenced by; writers write the lowest
  sufficient format version (`WRITE_FORMAT_VERSION`, separate from the highest read, `FORMAT_VERSION`); the
  verifier also reports non-canonical encodings and exits 2 only for an unreadable root; a field named like a
  metaclass attribute (`mro`) is readable; a `date` or `timedelta` subclass is stored from its base fields,
  never its `__reduce__`.
- Format-3 data misfiled by built-in subclasses: format 3 wrote a `(str, Enum)` member (on every Python
  version) or a subclass overriding `__str__`, `__float__` or `__bytes__` through that conversion
  (`"Color.RED"`) but filed it by its base value (`"red"`). Collections holding such values cannot find them,
  and a key-ordered Dictionary also loses other keys. `collection.validate()` now detects it
  (`ProtoMisfiledError`, a `ProtoCorruptionError`) and `tx.set_root_object(name, collection.rebuilt())`
  repairs it (entries refiled, indexes rebuilt; one key with two different values is refused, never dropped).
- IVF-Flat training no longer depends on the members' oids (R128, 012db7f): a bulk build of the same vectors
  with the same `seed` gives the same centroids and the same answers, in any order (an index grown by inserts
  still trains on the members present at each retrain threshold, which depends on the insertion order). An `ivf_flat` index built before 012db7f
  keeps its persisted centroids until it retrains; at its next retrain (or rebuild) it gets different
  centroids than that same data gave before, and stable ones from then on. No format change.

### Deprecated
- The 0.1 exception names `ProtoBaseException`, `ProtoValidationException`, `ProtoUserException`,
  `ProtoCorruptionException`, `ProtoNotSupportedException`, `ProtoNotAuthorizedException`,
  `ProtoUnexpectedException` and `ProtoLockingException`: aliases of the `Proto*Error` classes, removed in 2.1
  (D12).

### Removed
- The 0.1 implementation (`common`, `db_access`, the 0.1 storages, collections, queries, LINQ, vectors,
  `parallel`, `fsm`, `arrow_bridge`, `hybrid_executor`, `exceptions`) and its test suite `proto_db/tests/`
  (D47, D48; dropped tests: `docs/legacy/dropped-tests.md`). UDP voting is gone from the cloud storages (D5).

### Fixed
- Saving a chain of unsaved versions built in one transaction (the `previous` pattern) no longer raises
  `RecursionError` past about 150 links; 10,000 versions save in one commit, and the verifier describes them
  (R128).
- Nested values: `proto_db` no longer writes values it cannot read back (B12, D60). The codec, `canonical()`,
  the map-key, order-key, hash and equality helpers and the verifier walked values by recursion, so a value
  past about 330 nested lists could be written but raised a bare `RecursionError` when read in a fresh
  process (`verify` exited 1), and the limit moved with the Python stack in use. They now go on with an
  explicit stack past 12 levels, and the format has a normative limit, `MAX_VALUE_DEPTH` = 1022 MessagePack
  containers per value (format spec, "Value nesting depth"): a writer refuses a deeper value with
  `ProtoValidationError` naming the field, a reader refuses deeper data with `ProtoCorruptionError`, at the
  same count. No format version change (no conforming writer could produce deeper data); the encoded bytes
  are unchanged. `proto_db` now requires msgpack 1.2.0 or later, the first release whose packer nests the 1024
  containers a record at the limit needs, and refuses to import with an older one. The limit binds collection
  and index nodes too: a Set, CountedSet, HashDictionary or RepeatedKeysDictionary, and an index (whose member
  keys nest an unorderable element about four times deeper: 254 nested lists, 169 nested maps), refuse an
  element they cannot store when it is added, naming the collection or the index and the effective limit,
  never later at commit. The query result cache, `explain()` and `to_arrow` work at any depth too.
  **Readers must accept records 1024 containers deep**: an implementation that stops at 509 levels is not
  conforming from rc2.

Defects of the 0.1 code base found by the 2026-11-01 review, none of which survives the rebuild: integer
values merged as `+1` and special cases for keys named `counter` and `k`; commits that were not durable;
indexes lost on the first write; queries that silently returned empty or partial results; about 280 broad
`except` handlers hiding errors; two writers appending to one segment.

### Known limitations
- No `proto_db.tools.inspect` browser (the spec's section 6 named one); the formats are specified in
  `docs/source/format-spec.rst`, `python -m proto_db.tools.verify` checks and dumps a space, and the operations
  tutorial shows both.
- No online-backup call; see the operations tutorial for what a copy of an open space contains.
- Cluster fairness for eight or more contending writer processes, and for hot-key read-modify-write
  transactions, is not guaranteed (open defect D-LIVE-2).
- A read-only linearizable read (`read_barrier`) is proposed in the D46 amendment but not implemented; the
  barrier commit is the supported path.
- On Python 3.14 an exception from a signal handler (Ctrl-C) can leave a `proto_db` lock held, and the process
  can then hang; end the process after such an interrupt. An interpreter defect (CPython gh-148874, fixed in
  3.15, not in 3.14); 3.12 and 3.13 are not affected. See the concurrency model.

## Before 2.0

Entries from the 0.1 line, kept as written. They describe code that 2.0 removed.

### Added (0.1 line, unreleased)
- Optional parallel scanning module (proto_db.parallel) with adaptive chunking and a simple work-stealing scheduler.
- Metrics hooks for per-worker and global stats (chunk latencies, steals, queue depths).
- parallel_scan helper for easy opt-in usage without altering existing query code.
- Documentation: user guide (Parallel Scans), API reference, and ADR.
- Unit tests for adaptive chunking, work-stealing behavior, cancellation, and fallback correctness.

### Changed
- Attribute access style: migrated docs/tests/examples to prefer dot notation; clarified DBObject semantics and dynamic getattr in README.

## [0.1.0] - 2023

### Added

#### Google Cloud Storage Support

- Added `GoogleCloudClient` as an implementation of `CloudStorageClient` for Google Cloud Storage
- Ensured that `CloudBlockProvider`, `CloudFileStorage`, and `CloudClusterFileStorage` work with both `S3Client` and
  `GoogleCloudClient`
- Added comprehensive test suites for Google Cloud Storage integration
- Added usage examples for Google Cloud Storage in documentation

#### Multiple Serialization Formats Support

- Added a format indicator after the size header to specify the serialization format
- Added support for JSON UTF-8 (the original format) and MessagePack (a new efficient binary format)
- Maintained backward compatibility with existing data
- Added new methods to support the new formats:
    - `push_atom(atom: dict, format_type: int = FORMAT_JSON_UTF8) -> Future[AtomPointer]`
    - `push_atom_msgpack(atom: dict) -> Future[AtomPointer]`
    - `push_bytes(data: bytes, format_type: int = FORMAT_RAW_BINARY) -> Future[tuple[uuid.UUID, int]]`
    - `push_bytes_msgpack(data: dict) -> Future[tuple[uuid.UUID, int]]`

#### PyPI Package Support

- Created `pyproject.toml` with package metadata, dependencies, and build system information
- Added MIT License file
- Created `MANIFEST.in` to include non-Python files in the package distribution
- Added `test_install.py` script to test the local installation of the package
- Created `PYPI_UPLOAD.md` with documentation on how to build and upload the package to PyPI
- Updated README.md with installation instructions and license information

#### Advanced Storage Options Documentation

- Added comprehensive documentation for `ClusterFileStorage` and `CloudFileStorage`
- Updated `__init__.py` to expose the advanced storage options
- Added detailed use cases for the advanced storage options

### Fixed

#### CloudFileStorage Test Hanging Issue

- Added an `uploader_running` flag to control the background uploader thread
- Modified the `_background_uploader` method to check both the `state` and the `uploader_running` flag
- Updated the `close` method to properly stop the background uploader thread and wait for it to finish
- Added test verification to ensure the uploader thread is properly stopped

### Changed

- Completed the implementation of `S3Client` by adding missing abstract methods:
    - `_init_client`: Initializes the S3 client using boto3 or falls back to a mock implementation
    - `get_object`: Gets an object from S3
    - `put_object`: Puts an object to S3
    - `list_objects`: Lists objects in S3
    - `delete_object`: Deletes an object from S3