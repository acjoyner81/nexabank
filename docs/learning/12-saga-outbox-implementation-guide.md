# 12 — Saga + Outbox Implementation Guide (learn-along walkthrough)

Study companion to the Week-3 lab. Read in this order; every claim below maps to code.

## The one-sentence version
`TransactionService.transfer()` runs a **local saga**: it first persists a saga-intent row
(`TX_SAGA_STATES` via `SagaStateService.begin`), then writes transaction+ledger+outbox in one
local DB transaction, then applies balance changes in `account-service` via Feign, **compensating**
(reversing) those remote changes if a later step fails. The outbox row is published to Kafka/ActiveMQ
*after* commit by a polling relay; a JVM crash between a remote update and the local commit is healed
at startup by `SagaStateRecoveryRunner`.

## Choreography vs Orchestration — where does this sit?
| | Choreography | Orchestration | **This code** |
|---|---|---|---|
|Who decides next step?|Each service reacts to events|Central coordinator tells each service what to do|No events between transaction↔account services; no separate coordinator service|
|Coupling|Loose, harder to trace|Explicit, easier to trace/debug|Explicit sequence in one method|

**Verdict:** the *intent* is orchestration-flavoured (one component, `TransactionService`, drives the
sequence in order), but there is **no dedicated orchestrator** — transaction-service is both saga
coordinator and a participant, using synchronous Feign commands instead of saga events. The
**notification** leg *is* choreography: transaction-service publishes `TransactionCompletedEvent`
(via outbox→Kafka) and notification-service reacts independently.
Interview-safe phrasing: *"A simplified, locally-orchestrated saga inside transaction-service, with a
choreographed notification leg via the outbox."*

## Transfer walkthrough ($300, 1→2) — `TransactionService.java:174-240`
| # | Step | Code | Tx boundary |
|---|---|---|---|
|1|Read source+dest balances (Feign GET)|L175-178|Outside DB tx. Read-only → no compensation ever needed|
|2|Validate ACTIVE + sufficient funds|L180-186|Fail here = nothing written, nothing to undo|
|3|Persist saga intent (TX_SAGA_STATES row, own committed tx — `sagaStateService.begin`)|L188-190|⚠️ own tx (REQUIRES_NEW) — visible before any remote update|
|4|Save TRANSACTIONS row + 2 LEDGER_ENTRIES (debit/credit)|L192-209|Inside `@Transactional` — rolls back together|
|5|`updateBalanceOrThrow(source, 700)`|L214|⚠️ **Remote side-effect — DB rollback CANNOT undo this**|
|6|`updateBalanceOrThrow(dest, 800)`|L216-217|⚠️ Remote side-effect|
|7|`enqueueEvent()` → OUTBOX row (JSON)|L218|Inside same local tx as step 4 — atomic|
|8|Commit. Relay later publishes outbox→Kafka+MQ|`OutboxRelay.java`|After commit, at-least-once|
|9|Mark saga COMPLETED (joins the local tx)|L234|Atomic with the commit|

Example balances: source 1000−300=700, dest 500+300=800 (computed from step-1 reads).

## Failure scenarios (what compensation actually does)
Booleans `sourceDebited` / `destCredited` (L211-212) record which remote steps *succeeded*:

| Failure point | DB rollback? | Compensation run |
|---|---|---|
|Step 2 validation/funds|Nothing written|None needed|
|Step 4 source update throws / returns FROZEN fallback|Tx+ledger+outbox vanish|None (`sourceDebited=false`)|
|Step 5 dest update throws|**Yes** (local rows vanish)|Re-credit source to exact pre-saga 1000|
|Step 6 outbox enqueue throws|**Yes**|Reverse dest (→500), then reverse source (→1000) — reverse order|
|Compensation itself fails|Yes|Logged `ERROR MANUAL RECONCILIATION NEEDED` (L285); original failure still thrown as `SagaCompensationException`|

Key insight to be able to say: **rollback ≠ compensation.** Rollback is the DB undoing its own writes.
Compensation is *new forward transactions* you issue to other services because their writes already
escaped the DB transaction. `updateBalanceOrThrow` (L264-271) exists because the Feign fallback
(`status=FROZEN, balance=0`) previously looked like success.

Deposit/withdrawal (`deposit`/`withdrawal` methods) use the same pattern with one remote step:
if the balance update lands but the outbox write fails, restore the pre-saga balance.
They also persist a saga-intent row (`sagaStateService.begin` at L72/L127) and call
`sagaStateService.rollback(refNumber)` in the failure path, `complete(refNumber)` on success.

## Saga crash recovery (2026-12-22, closes quiz Q5)
A JVM crash between a remote (Feign) balance update and the local commit used to split state
(remote changed, local tx rolled back). Now:

| Piece | Role |
|---|---|
|`db/migration/V4__create_tx_saga_states.sql` + `model/SagaState.java`|`TX_SAGA_STATES` row per saga: txRef, status (RUNNING/COMPLETED/ROLLED_BACK), pre-saga balance snapshots|
|`SagaStateService.begin(txRef, src, srcOrig, dst, dstOrig)`|persists the saga row in its OWN committed tx (REQUIRES_NEW, see `TransactionConfig`) — before any remote update|
|`SagaStateService.complete(txRef)`|joins the local tx, so the status flip commits atomically with TRANSACTIONS/LEDGER/OUTBOX|
|`SagaStateService.rollback(txRef)`|forced own tx (caller is rolling back anyway)|
|Failure paths in `TransactionService`|call `rollback(txRef)` after compensation|
|`SagaStateRecoveryRunner` (`@EventListener(ApplicationReadyEvent)`)|startup healing: RUNNING + no TRANSACTIONS row → restore remote accounts to pre-saga snapshot (idempotent absolute set) + mark ROLLED_BACK; RUNNING + local tx present → mark COMPLETED|

Recovery assumption: the snapshot is the balance read at saga start; the restore is an absolute
`updateBalance` set, so re-running is a no-op.

## Outbox — database, NOT cache. Why?
`OUTBOX_EVENTS` is a **table in transaction-service's own PostgreSQL DB** (`V3` migration,
`model/OutboxEvent.java`). The whole point is atomicity: TRANSACTIONS + LEDGER + OUTBOX commit or
roll back *together* because they share one local transaction. A cache (Redis) or direct Kafka send
cannot offer that — separate resource, separate failure domain. That was the ADR-001 bug:
publish-inside-tx → ghost events; crash-after-commit → lost events.

Relay (`OutboxRelay.java`, `@Scheduled` every 1s): read pending rows FIFO → send Kafka (wait for ack)
→ `mqDispatchService.dispatchOrThrow` → stamp `published_at`. Any failure: `attempts++`, `last_error`
set, row stays pending, retried next poll (**at-least-once**; duplicate possible if crash lands
between Kafka send and stamp — consumers dedupe on `referenceNumber`).

## Reading order
1. `docs/architecture-decision-records/ADR-001...md` (problem + rejected 2PC)
2. `docs/architecture-decision-records/ADR-002...md` (outbox design — now implemented)
3. `TransactionService.transfer()` → `updateBalanceOrThrow()` → `compensate()`
4. `OutboxService.enqueue()` → `model/OutboxEvent.java` → `db/migration/V3...sql`
5. `OutboxRelay.publishPending()` → `MqDispatchService.dispatchOrThrow()`
6. Saga crash recovery: `SagaStateRecoveryRunner` → `SagaStateService` → `model/SagaState.java` → `model/SagaStatus.java` → `repository/SagaStateRepository.java` → `db/migration/V4...sql`
7. Tests: `TransactionServiceTest` (compensation cases), `OutboxRelayTest` (publish/stamp/retry), `SagaStateServiceTest` + `SagaStateRecoveryRunnerTest` (new)

## Self-check questions (answer out loud, no AI)
1. Step 5 fails — what does the DB rollback fix, and what does it *not* fix?
2. Why can't the outbox live in Redis?
3. Crash after Kafka send, before `published_at` stamp — what happens, and who handles the duplicate?
4. Why is this not textbook orchestration? (A real orchestrator would add per-step command/event choreography and a persisted saga state machine — that is now partially true: `TX_SAGA_STATES` + `SagaStateRecoveryRunner` implement the persisted intent + startup recovery part.)
5. Where is the remaining atomicity hole (crash between step 4/5 success and commit)? **ANSWER (2026-12-22, resolved):** the hole is closed by the saga-intent table `TX_SAGA_STATES` + `SagaStateRecoveryRunner` — every saga writes its row (pre-saga balance snapshots) in its own committed tx before remote updates; on startup, RUNNING sagas without a TRANSACTIONS row get their remote balance changes rolled back to the snapshot and are marked ROLLED_BACK; RUNNING sagas whose local transaction did commit are marked COMPLETED.
