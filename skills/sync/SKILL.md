---
name: sync
description: "Use this skill for @k2b/sync v6 — NATS-native distributed sync primitives for TypeScript/Bun: queue, topic, job, pump, scheduler, mutex, ephemeral, objectStore, retry. Use when code imports from `@k2b/sync` or `@k2b/sync/retry`, or when building features that need: durable work queues with at-least-once delivery + DLQ + idempotency + partitioned per-key ordering, retained event logs with live broadcast / cursor replay / durable named consumers, durable background jobs with bounded fan-out, checkpointed backfills/imports (pump), broker-durable cron scheduling that survives full app downtime, KV CAS locks with fencing, TTL presence/registries with watch + resync, streamed internal artifacts with ObjectRefs, or abort-aware local retries. Also use for migrating v5 (Redis) code to v6 (NATS hard cut, no browser runtime, no ratelimit)."
---

# @k2b/sync — v6 (NATS-native)

One package, one runtime: Bun/Node on NATS 2.14+ with JetStream. There is no Redis, no browser parity package, and no rate limiter in v6. The only browser-safe subpath is `@k2b/sync/retry`.

## Core pattern

```ts
import { connect } from "@nats-io/transport-node";
import { createSync } from "@k2b/sync";

const connection = await connect({ servers: [...] }); // caller-owned; Sync reads no ENV
const sync = createSync({ connection, namespace: "prod", application: "mailer" });

const emails = sync.queue<Email>({ id: "emails" });   // declaration only, no I/O
await sync.ready();                                    // provision + drift-check, fails loudly

// ... work ...

await sync.drain({ timeoutMs: 30_000 });               // Sync's workers/readers
await connection.drain();                              // then the caller's connection
```

- One Sync instance per process; primitives are declared through it.
- `namespace` isolates deployments; `application` is ownership metadata (default resource owner). A different application opening a shared resource must pass the same `owner` explicitly.
- Redeclaring an existing resource with a different config throws `ResourceDriftError` (nothing is mutated). Same identity + different config in one process throws before I/O.

## Non-negotiable semantics

- Everything durable is **at-least-once** — handlers/sinks must be idempotent. Late acks after redelivery settle idempotently; they are not detectable as stale.
- `concurrency` = local handlers per worker handle per process. `delivery.maxInFlight` = global NATS MaxAckPending per durable consumer across all pods. Never confuse them.
- Idempotency keys dedupe only within `dedupeWindowMs` (default 2 min), scoped per tenant. Permanent uniqueness belongs in the application database.
- Ordering exists only in partitioned queues (`ordering: { mode: "partitioned", partitions: N }`, requires `orderingKey`, serial per partition, partition count caps global in-flight).
- Payloads are JSON, limited locally (128 KiB default envelope; 4 KiB ephemeral). Large artifacts go through `sync.objectStore()` explicitly — Sync never auto-offloads; pass the returned `ObjectRef` in job/queue payloads.
- Queue/job limits are a reservation: JetStream reserves `maxBytes x replicas` per stream (work and DLQ). The default is 7 days and 256 messages at the payload limit (33 MiB at 128 KiB); size DLQs with `deadLetterRetention.maxBytes`. At the limit `whenFull: "discard_oldest"` (default) silently drops the oldest pending work; `whenFull: "reject"` fails the producer with `StoreFullError` and disallows `delayMs`/`at`; job continuations need free room too (plain ones fail like handler errors, coalesced ones wait). Streams created by 6.x without `retention` drift on `max_bytes`, and `terminalRetentionMs: 0` now throws: see the README's "Upgrading from 6.x".
- `tenantId` defaults to `"default"` and is a logical namespace, not a security boundary. Topic reads filter it on the server, so per-entity logs use ONE topic with `tenantId = entityId`, never a topic per entity: every topic reserves `(retention.maxBytes + deadLetterRetention.maxBytes) x replicas` against the JetStream account. Retire legacy per-entity topics with `sync.listTopics({ idPrefix })` + `topic.destroy()` after their events are captured.
- Lossless topic logs opt into `whenFull: "reject"` (`StoreFullError`) and omit `retention.maxAgeMs` (no expiry). After durable snapshots commit, `topic.prune({ through })` removes only the inclusive stream prefix through the minimum covered cursor of ALL documents; a missing snapshot contributes zero. The application owns this watermark and must fence restores/lifecycle changes. Never prune one tenant's snapshot cursor on a shared topic. A stalled snapshot intentionally holds back pruning and can block writes at the limit. Timeouts retain an unknown publish outcome.

## Choosing a primitive

| Need | Use |
|---|---|
| Background tasks with idempotent submission | `job` (queue + required key + onError policy + `submitMany` fan-out) |
| Raw durable work, manual settlement | `queue` (`process()` auto-settles; `reader()` for manual ack/retry/deadLetter) |
| Event log: replay, independent cursors, competing group consumers | `topic` (`live` / `replay` / `follow` / `process({ consumer })`) |
| Browser cache invalidation fan-out | `topic.live()` (best-effort broadcast, then read source of truth) |
| Finite backfill/import/reindex with checkpoints | `pump` (KV truth, per-item checkpoints, `reconcile()`) |
| Cron that survives full app downtime | `scheduler` (broker-side NATS message schedules, `misfire: "latest" \| "all"`, `runNow`) |
| Short critical section / leader-ish work | `mutex` (KV CAS lease + monotonic `fence` bigint) |
| Presence / service registry / transient KV | `ephemeral` (per-key TTL, `snapshot` + `watch({ after })`, explicit `resync_required`) |
| Shared bounded artifacts for parallel work | `objectStore` (streaming, digest, retention; refs don't pin) |
| Local retries with backoff | `retry` from `@k2b/sync/retry` |

## Failure-path cheatsheet

- Queue/job/topic handler throws → nak with `backoffMs[attempt-1]` → after `maxAttempts` → DLQ. Queue/job use `deadLetters.list/requeue/delete`; admin inspection uses bounded `page({ limit, cursor })` with `{ entries, nextCursor }` and direct `get({ messageId, streamSequence })`. Pages are oldest-first and sequence cursors survive deletions; topic uses `list/get/delete` and opt-in consumer-only `replay` through the original idempotent handler. Job `onError` can force `{ action: "retry", delayMs }` or `{ action: "dead_letter", reason }`; a throwing onError retries (never accidentally acks).
- Process dies → redelivery after `ackWaitMs` on another pod. Long handlers call `heartbeat()`.
- Topic cursor below retention → `RetentionGapError` (re-snapshot); cursor from another topic → `CursorMismatchError`. On a shared topic the window is shared: persist `head()` (read before `latestCursor({ tenantId })`) as the tenant's cursor once its events are applied, so idle tenants do not fall below the window.
- Ephemeral watch behind history → one `resync_required` event, then the iterator ends.
- Pump startup reconciliation beyond one subject page emits `handler_error` (`detail.phase: "startup_reconcile"`) and starts the worker for retained wake-ups. Explicit `reconcile()` still throws `SubjectIndexOverflowError`; reduce retained runs to restore lost-wake-up recovery.
- `sync.drain()` timeout → handler signals abort, unfinished deliveries are naked for other pods.
- `sync.drain()` while a worker runs → calls to existing resources still work; `process()`, `reader()`, new `live`/`follow`/`watch`/hub subscriptions, new declarations, and `ready()` throw `SyncLifecycleError`. After the last worker, or once drain aborts the handlers, calls to existing resources throw it too.
- `worker.stop()` → no new pulls, but work already received still runs, so a handler can begin shortly after it. Close what handlers need only after `drain()`.
- Errors to catch by name: `ResourceDriftError`, `PayloadTooLargeError`, `ObjectTooLargeError`, `BatchSubmitError` (has `accepted`/`duplicates`), `StaleDeliveryError`, `SnapshotOverflowError`, `SubjectIndexOverflowError` (KV listing exceeds one server page; split the resource or narrow the tenant).
- Scheduler weekdays accept Sunday as `0` or `7`, including lists, ascending ranges and steps. Sync normalizes only weekday segments containing a value or range endpoint of `7` for NATS and keeps the original stored cron. Descending ranges and malformed segments throw `SyncUsageError` before writes. `get()`/`list()` return invalid stored definitions with `configurationError` and no `nextRunAt`, so callers can correct or delete them without losing the rest of the list.

## Diagnostics

`sync.health()` (sync, for health endpoints), `await sync.resources()` (sanitized live summaries incl. DLQ depth), `sync.events()` / `observe` callback (bounded structured events; observers can never block or alter transport work).

## Testing against a real cluster

The repo ships `compose.nats.yml` (persistent 3-node NATS 2.14 on ports 14222-14224). `bun run test` (parallel files) and `bun run test:serial` (fault tests that restart nodes — never run concurrently with other suites). Tests use a unique `namespace` per run for isolation.

## References

- `references/api.md` — full v6 API surface per primitive with examples.
- Repo `MIGRATION.md` — v5 → v6 hard-cut mapping (modules → `createSync`, removed browser/ratelimit, changed semantics).
