# An agent-ready system of record, step 2: acting with a safety net

Date: 2026-12-29. Follows `2026-12-28-agent-ready-system-of-record-design.md` (step 1: reading that is scoped and
attributable). The maintainer approved steps 1 and 2 on 2026-12-29, together with the format plan of step 1: every
new field shares format version 9 and is marked only on the records that use it, as D111 did. W6, W8 and W9 stay
parked.

Everything step 1 states binds this step too:

- the principles, including red first for guards;
- the anti-goals;
- the W0 inventory, which classifies every new tool and answer field;
- the W2 refusal shape, which every new refusal uses;
- the scope rule of W1;
- the authenticated attribution of W5, on every commit this step makes.

Decisions continue the D-numbering from step 1.

## Why this step

After step 1, an agent can read safely but cannot do anything. This step lets an agent change business data under
three conditions:

- it goes only through a declared intent it was granted;
- it can try first, without effect;
- the person who accepts a model change can see what that change would do before accepting it.

## W3. Dry run for any write

**Found.** Only `migrations.dry_run`. A transaction can be aborted, so the mechanism is already there.

**Required.**
- `Database.dry_run(fn, *, attribution=None, principal=None)` runs `fn` in a transaction (the name is the
  implementer's call). It runs everything the commit would run:
  - the structural rules;
  - the operational rules;
  - the D106 audit;
  - the maintained aggregates;
  - the authorization (W1).
- It returns the function's result, the commit reports, the warnings and the refusal if any, in W2's shape.
- **Nothing published, nothing written.**
  - A dry run appends no bytes to the storage. An appended atom that no root references breaks no invariant, but
    it is growth an agent could cause at will.
  - If writing is unavoidable on some path, the decision record says which path, and measures the growth.
- **Nothing consumed.**
  - A dry run consumes no idempotency key (W4).
  - It allocates no handle that a later real commit could observe as a gap.
  - It records nothing beyond the usage log.
- **Same snapshot.**
  - "Equals the real commit" holds on the same snapshot, without concurrent commits.
  - With a concurrent commit the real commit may merge (P2, P4), so the dry run's answer is the answer as of its
    snapshot. The answer names that snapshot's version.
- The agent interface offers `dry_run: true` on `propose` and on `apply_intent` (W4).

**Acceptance.**
- For a set of operations covering every rule kind, the dry run's refusal or report equals the real commit's on
  the same snapshot.
- After a dry run the database's newest version is unchanged, the storage size is unchanged, and no cell,
  statement or history entry exists. **Red first:** a planted publish makes the test fail.
- A dry run under contention never blocks or delays a real commit (P4).

## W4. Agents act through intents

**Found.** `IntentSpec` carries `meaning`, `requires`, `commutes_with` and `parameters`.
`SemanticSession.invoke(target, intent, **arguments)` checks `requires`, runs the implementation through D62
resolution and updates the target. Lifecycles exist (tutorial chapters 3 and 4). The agent interface offers no
business write.

**Required.**
- **`intents(entity)` on the agent interface.**
  - It lists the intents of the entity's type, each with `applicable: true|false`, evaluated on the current record
    under the caller's roles and scope.
  - For each one that is not applicable, it gives the failed `requires` as W2 data.
  - An agent never has to try an intent to learn that it does not apply.
- **`apply_intent(entity, intent, arguments, dry_run=false, idempotency_key=None)`.**
  - It goes through `SemanticSession.invoke`, under the caller's roles, scope (W1) and authenticated attribution
    (W5).
  - It refuses before the intent runs, with a refusal that does not reveal whether the target exists, when the
    caller's roles do not list the intent or the caller's scope excludes the target.
- **Roles open intents.** A role, besides its readable types (W1), lists the intents it may apply.
- **No raw writes for agents.** An agent changes business data only through an intent it was granted (S3).
  Step 1's `scope.read_only` refusal remains for every other write.
- **Reserved to people.**
  - An intent declares `agent: never | propose | allowed`.
  - The default is `never`: today an agent applies no intent, so `never` keeps today's behaviour.
  - Opening an intent to agents is an attributed model statement (E1), and W10 lists it.
- **`propose` is data, not a model statement.**
  - A request is a record of the system module (`proto.IntentRequest`). It holds the target, the intent, the
    arguments, the requesting principal and the idempotency key.
  - Accepting it means a person invokes the intent with those arguments, under the person's own authority and
    authenticated attribution. `requires` is re-checked at acceptance, because the world may have changed.
  - Refusing it closes the record, with the reason.
  - Neither acceptance nor refusal rewrites the request: it stays as it was made (P1).
- **Idempotency.**
  - The key lives in a cell of the system module (`proto.IdempotencyKey`), unique on (principal, key). It holds
    the first answer and the version that committed it.
  - Two concurrent applications collide on that unique entry. The unique equality index already raises
    `ProtoConflictError` on its index group. The loser retries and reads the first answer. The collision is
    resolved among the processes, with no lock and no timeout (P4, P5).
  - It survives a restart because it is data.
  - Retention is forever: P1 keeps it anyway, and expiry would need a clock (P5).
  - A key reused with different arguments is refused with `intent.idempotency_mismatch`.

**Acceptance.**
- Under concurrent retries with one key, exactly one commit. This also holds in cluster mode, across two nodes.
- **Red first:** without the unique entry, the test shows two commits.
- An agent whose roles do not list the intent, or whose scope excludes its target, is refused before the intent
  runs, and the two refusals are indistinguishable from a missing target.
- `intents()` agrees with `apply_intent` on every record of the ERP example:
  - no intent listed applicable is refused by `requires`;
  - no intent listed inapplicable succeeds.
- An intent declared `propose` creates a request. A person's acceptance commits it under the person's attribution,
  and the request keeps the agent's.

## W10. An impact report on every proposal

**Required.**
- Before a person accepts a statement, they can see what it changes:
  - which verified queries would answer differently, and by how much;
  - which rules would gain offenders, and how many;
  - which types become shared or lose a scope key;
  - which principals' visible slices widen;
  - which intents open to agents;
  - which stored records a migration converts or fails on (D106).
- The report is computed by an unscoped dry run (W3) on the current data, attached to the proposal, and recomputed
  on request. It is shown to people; an agent sees only the part its scope reads.
- **Bounded.**
  - The report runs within a budget, the same mechanism as W7's.
  - It says which queries it did not run, and why.
  - It never presents a partial figure as a full one.

**Acceptance.**
- For the booked-sales redefinition of D107, the report names the verified queries whose figures move, with the
  figures before and after.
- A change that widens what a scoped caller reads is always listed.
- A change that opens an intent to agents is always listed.

## Order of work

1. W3.
2. W4.
3. W10.

Each lands with its decision record, tutorial page, examples and tests.

## Evidence (E6)

- **Dry run and intents.**
  - Tasks that require an intent that is applicable only after another one.
  - Count the real commits that were refused, with and without `intents()` and `dry_run`.
  - Report the difference, whichever way it goes.
- **Idempotency.** An agent loop that retries after a lost answer commits once.
- At least part of the task set is written by someone who did not build the interface, and the results say which
  part.

Results (2026-12-30): `docs/kit/semantic/agent-ready-evidence.md`. Real commits refused with and without
`intents()` and `dry_run`:

| Model | With them | Without them |
|---|---|---|
| Haiku | 5 | 14 |
| Sonnet | 5 | 2 |

A retry after a lost answer committed once: in the scripted loop, and in 6 of 6 agent runs.
