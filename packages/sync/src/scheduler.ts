import { AckPolicy, DeliverPolicy, DiscardPolicy, JetStreamApiCodes, JetStreamApiError, RetentionPolicy } from "@nats-io/jetstream";
import type { JsMsg, StoredMsg } from "@nats-io/jetstream";
import { headers as natsHeaders } from "@nats-io/nats-core";
import type { KV } from "@nats-io/kv";
import { assertValidTimeZone, nextCronTimestamp, normalizeCronForBroker } from "./cron.ts";
import { decodeJson, encodeJson } from "./codec.ts";
import type { JsonValue } from "./codec.ts";
import { confirmedAck, emitRun, runPullLoop, settleSuccess } from "./consume.ts";
import { ConflictError, NotFoundError, SyncUsageError, asError } from "./errors.ts";
import { isCasConflict, kvPurge, kvReadAuthoritative, kvSubjectKeys } from "./kv.ts";
import { assertName, consumerName, resourceIdentity, streamName, subjectRoot, subjectToken, decodeSubjectToken } from "./naming.ts";
import { ensureConsumer, ensureKv, ensureStream, setConsumerPause, toStorageType } from "./resources.ts";
import type { ProvisionContext } from "./resources.ts";
import type { SyncRuntime } from "./runtime.ts";
import { backoffDelayMs, millis, nanos, resolveDelivery } from "./types.ts";
import type { DeliveryConfig, MessageMeta } from "./types.ts";
import { createWorkerRuntime } from "./worker.ts";
import type { ProcessOptions, Worker, WorkerRuntime } from "./worker.ts";

// ==========================
// Types
// ==========================

export type SchedulerConfig = {
  id: string;
  owner?: string;
  /** Handler delivery policy. `maxInFlight` is ignored: schedules execute serially (one in-flight tick per schedule). */
  delivery?: DeliveryConfig;
  replicas?: number;
  /**
   * Tick retention. Global size limits are deliberately not configurable:
   * with discard-old they would eventually evict the broker-side schedule
   * definitions themselves and silently stop the clock (server-verified).
   */
  retention?: {
    /** How long accepted ticks stay retained. Default 7 days. */
    maxAgeMs?: number;
    /** Retained ticks/manual runs per schedule. Default 10_000. */
    maxTicksPerSchedule?: number;
  };
};

export type ScheduleContext = {
  scheduleId: string;
  runId: string;
  runNumber: number;
  slot: Date;
  trigger: "schedule" | "manual";
  attempt: number;
  signal: AbortSignal;
  heartbeat(): Promise<void>;
};

export type ScheduleDefinition = {
  id: string;
  /** Five-field cron: minute hour day month weekday (0-7, Sunday is 0 or 7; ascending ranges). */
  cron: string;
  timezone?: string;
  misfire?: "latest" | "all";
  meta?: MessageMeta;
  process(context: ScheduleContext): Promise<void>;
};

export type ScheduleInfo = {
  id: string;
  cron: string;
  timezone: string;
  misfire: "latest" | "all";
  /** Omitted if a stored definition's cron or time zone cannot be evaluated. */
  nextRunAt?: Date;
  /** Per-definition validation failure; get/list still return the stored definition. */
  configurationError?: string;
  runNumber: number;
  failureCount: number;
  /** Message of the most recent terminally failed run; cleared by the next success. */
  lastError?: string;
  lastRunId?: string;
  lastCompletedAt?: Date;
  /** True when THIS process has a handler registered (process-local view). */
  handlerAvailable: boolean;
  createdAt: Date;
  updatedAt: Date;
  meta?: MessageMeta;
};

export type Scheduler = {
  ready(): Promise<void>;
  /** Retry on ConflictError only if the schedule is still wanted; broker failures reject. */
  create(config: ScheduleDefinition): Promise<{ created: boolean; updated: boolean }>;
  /** Serve locally created schedules. Like every process(), returns a Worker. */
  process(options?: ProcessOptions): Promise<Worker>;
  /**
   * Remove the local handler and all broker state for this schedule, even
   * when its definition is already absent. Returns whether a definition existed.
   * Cleanup failures reject; retry to finish. A concurrent update can reject
   * with ConflictError and must be retried if deletion is still intended.
   * In-flight writes retry the original revision within the NATS API timeout.
   */
  delete(input: { id: string }): Promise<boolean>;
  /**
   * Durably accept a manual run. Repeating the same requestId within the
   * stream's duplicate window (120 s) is deduplicated to the same run; beyond
   * the window a repeated requestId is accepted again (at-least-once —
   * consumers needing permanent uniqueness enforce it in their own store).
   */
  runNow(input: { id: string; requestId: string }): Promise<{ runId: string }>;
  /**
   * Wait until a specific run (from runNow) has settled terminally. Resolves
   * `{ completed: true, error? }` when the run finished (error set when it
   * dead-ended), or `{ completed: false }` on timeout — the run stays
   * accepted and will still execute.
   */
  awaitRun(input: { id: string; runId: string; timeoutMs?: number }): Promise<{ completed: boolean; error?: string }>;
  /** Pause execution of one schedule (ticks keep accruing; misfire policy applies on resume). */
  pause(input: { id: string; untilMs?: number }): Promise<{ paused: boolean; pauseUntil?: Date }>;
  resume(input: { id: string }): Promise<{ paused: boolean }>;
  get(input: { id: string }): Promise<ScheduleInfo | null>;
  list(): Promise<ScheduleInfo[]>;
};

type DefRecord = {
  id: string;
  cron: string;
  timezone: string;
  misfire: "latest" | "all";
  meta?: MessageMeta;
  createdAt: string;
  updatedAt: string;
};

type RunRecord = {
  runNumber: number;
  lastRun: string;
  failureCount: number;
  lastError?: string;
  lastRunId?: string;
  lastCompletedAt?: string;
};

const isConsumerMissing = (error: unknown): boolean =>
  error instanceof JetStreamApiError && error.code === JetStreamApiCodes.ConsumerNotFound;

// ==========================
// Scheduler factory
// ==========================

export const createScheduler = (runtime: SyncRuntime, config: SchedulerConfig): Scheduler => {
  const identity = resourceIdentity(runtime.namespace, "scheduler", config.id);
  const owner = config.owner ?? runtime.application;
  const delivery = resolveDelivery(config.delivery);
  const retentionMaxAgeMs = config.retention?.maxAgeMs ?? 7 * 24 * 60 * 60 * 1_000;
  const maxTicksPerSchedule = config.retention?.maxTicksPerSchedule ?? 10_000;
  if (!Number.isSafeInteger(retentionMaxAgeMs) || retentionMaxAgeMs <= 0) {
    throw new RangeError("retention.maxAgeMs must be a positive integer");
  }
  if (!Number.isSafeInteger(maxTicksPerSchedule) || maxTicksPerSchedule <= 0) {
    throw new RangeError("retention.maxTicksPerSchedule must be a positive integer");
  }
  const replicas = config.replicas ?? runtime.defaults.replicas;
  const storage = toStorageType(runtime.defaults.storage);
  const stream = streamName(identity);
  const bucket = `S6_SK_${identity.hash}`;
  const root = subjectRoot(identity);
  const label = `scheduler ${config.id}`;

  const schedSubject = (id: string): string => `${root}.sched.${subjectToken(id, "schedule id")}`;
  const tickSubject = (id: string): string => `${root}.tick.${subjectToken(id, "schedule id")}`;
  const manualSubject = (id: string): string => `${root}.run.${subjectToken(id, "schedule id")}`;

  /** Locally registered schedules (handler + definition). */
  const registry = new Map<string, ScheduleDefinition & { timezone: string; misfire: "latest" | "all" }>();
  /** Active workers so create() can attach loops to already started workers. */
  const activeWorkers = new Set<{ wr: WorkerRuntime; served: Set<string> }>();

  let kv: KV | null = null;

  const declaration = runtime.declare({
    identity,
    owner,
    // maxInFlight is ignored (serial per schedule) and excluded so it can
    // never cause declaration conflicts without having an effect.
    configKey: JSON.stringify([
      "scheduler",
      config.id,
      owner,
      { ackWaitMs: delivery.ackWaitMs, maxAttempts: delivery.maxAttempts, backoffMs: delivery.backoffMs },
      { maxAgeMs: retentionMaxAgeMs, maxTicksPerSchedule },
    ]),
    natsNames: [stream, `KV_${bucket}`],
    provision: async (ctx: ProvisionContext) => {
      await ensureStream(ctx, identity, owner, {
        name: stream,
        subjects: [`${root}.sched.*`, `${root}.tick.*`, `${root}.run.*`, `${root}.cancel`],
        retention: RetentionPolicy.Limits,
        discard: DiscardPolicy.Old,
        storage,
        num_replicas: replicas,
        // Ticks age out; schedule messages survive via Nats-TTL: never.
        // Bounds are per subject: global max_msgs/max_bytes with discard-old
        // would evict the oldest messages — the schedule definitions — and
        // silently stop the broker clock (server-verified).
        max_age: nanos(retentionMaxAgeMs),
        max_bytes: -1,
        max_msgs: -1,
        max_msgs_per_subject: maxTicksPerSchedule,
        max_msg_size: -1,
        duplicate_window: nanos(120_000),
        allow_msg_schedules: true,
        allow_msg_ttl: true,
        allow_rollup_hdrs: true,
      });
      kv = await ensureKv(ctx, identity, owner, bucket, {
        history: 1,
        replicas,
        storage,
        markerTTL: 1_000,
      });
    },
    summary: async (ctx: ProvisionContext) => {
      const info = await ctx.jsm.streams.info(stream, { subjects_filter: `${root}.sched.*` });
      const status = await (kv ?? (await ctx.kvm.open(bucket))).status();
      return {
        schedules: Object.keys(info.state.subjects ?? {}).length,
        messages: info.state.messages,
        kvEntries: status.values,
      } satisfies Record<string, JsonValue>;
    },
  });

  const getKv = async (): Promise<KV> => {
    await declaration.ready();
    if (kv === null) {
      const ctx = await runtime.context();
      kv = await ctx.kvm.open(bucket);
    }
    return kv;
  };

  const defKey = (id: string): string => `def.${subjectToken(id, "schedule id")}`;
  const runKey = (id: string): string => `run.${subjectToken(id, "schedule id")}`;

  const readState = async (key: string) => {
    await getKv();
    const ctx = await runtime.context();
    for (let attempt = 0; ; attempt++) {
      try { return await kvReadAuthoritative(ctx, bucket, key); }
      catch (error) {
        // A newly placed R3 bucket may not yet answer leader reads. One
        // retry is bounded by the client's normal request timeout per read.
        if (attempt > 0 || !/timeout|jetstream is not enabled|no responders/i.test(asError(error).message)) throw error;
        await Bun.sleep(150);
      }
    }
  };

  const loadDef = async (id: string, authoritative = false): Promise<{ record: DefRecord; revision: number } | null> => {
    if (authoritative) {
      const { data, revision } = await readState(defKey(id));
      return data === null ? null : { record: decodeJson<DefRecord>(data), revision };
    }
    const store = await getKv();
    // Direct reads serve inspection and fast execution checks. Confirm a
    // missing result with the leader before any destructive decision.
    for (let attempt = 0; ; attempt++) {
      try {
        const entry = await store.get(defKey(id));
        if (entry === null || entry.operation !== "PUT") return null;
        return { record: decodeJson<DefRecord>(entry.value), revision: entry.revision };
      } catch (error) {
        if (attempt >= 4 || !/no responders/i.test(asError(error).message)) throw error;
        await Bun.sleep(150);
      }
    }
  };

  const loadRun = async (id: string): Promise<RunRecord> => {
    const store = await getKv();
    const entry = await store.get(runKey(id));
    if (entry === null || entry.operation !== "PUT") return { runNumber: 0, lastRun: "", failureCount: 0 };
    return decodeJson<RunRecord>(entry.value);
  };

  const saveRun = async (id: string, mutate: (record: RunRecord) => void): Promise<RunRecord> => {
    const store = await getKv();
    for (let attempt = 0; attempt < 10; attempt++) {
      const entry = await store.get(runKey(id));
      const record =
        entry === null || entry.operation !== "PUT"
          ? { runNumber: 0, lastRun: "", failureCount: 0 }
          : decodeJson<RunRecord>(entry.value);
      mutate(record);
      const bytes = encodeJson(label, record, 4_096);
      try {
        if (entry === null || entry.operation !== "PUT") await store.create(runKey(id), bytes);
        else await store.update(runKey(id), bytes, entry.revision);
        return record;
      } catch (error) {
        if (!/wrong last sequence|already exists/i.test(asError(error).message)) throw error;
      }
    }
    throw new Error(`${label}: run record for ${id} is contended`);
  };

  /**
   * Publish (or replace, via per-subject rollup) the broker-side schedule
   * message, then verify the newest retained schedule message really carries
   * this (or a newer) definition revision: with per-subject rollup the last
   * write wins, so a delayed publish of an older revision could otherwise
   * silently reinstate a stale schedule.
   */
  const publishScheduleMessage = async (record: DefRecord, revision: number, attempt: number): Promise<number> => {
    const ctx = await runtime.context();
    const hdrs = natsHeaders();
    // The schedule message must outlive the stream's tick retention.
    hdrs.set("Nats-TTL", "never");
    const ack = await ctx.js.publish(
      schedSubject(record.id),
      encodeJson(label, { scheduleId: record.id, trigger: "schedule", revision }, 16 * 1024),
      {
        headers: hdrs,
        msgID: `sched.${subjectToken(record.id, "schedule id")}.${revision}.${attempt}`,
        schedule: {
          // NATS uses six-field cron; Sync's public contract stays five-field.
          specification: { cron: `0 ${normalizeCronForBroker(record.cron)}` },
          target: tickSubject(record.id),
          timezone: record.timezone,
          rollup: "sub",
        },
      },
    );
    return ack.seq;
  };

  const deleteScheduleMessage = async (sequence: number): Promise<void> => {
    const ctx = await runtime.context();
    try { await ctx.jsm.streams.deleteMessage(stream, sequence); }
    catch (error) {
      // Concurrent deletes and schedule rollups can already have removed it.
      if (!(error instanceof JetStreamApiError) || ![10043, 10057].includes(error.code)) throw error;
      // 10043 means sequence not found; 10057 wraps deletion failures.
      // Confirm either response, so a storage failure cannot hide a clock.
      if (await ctx.jsm.streams.getMessage(stream, { seq: sequence }) !== null) throw error;
    }
  };

  /**
   * Publish (via per-subject rollup) the broker-side schedule message and
   * converge: last-write-wins means a delayed publish of an OLDER definition
   * can land after a newer one, so the loop compares the retained message
   * against the current KV head and republishes the head until they match.
   */
  const publishSchedule = async (record: DefRecord, revision: number): Promise<void> => {
    const ctx = await runtime.context();
    const subject = schedSubject(record.id);
    let current = { record, revision };
    for (let attempt = 0; attempt < 5; attempt++) {
      const publishedSequence = await publishScheduleMessage(current.record, current.revision, attempt);
      const last = await ctx.jsm.streams.getMessage(stream, { last_by_subj: subject }).catch(() => null);
      const retained = last === null ? -1 : (decodeJson<{ revision?: number }>(last.data).revision ?? -1);
      const head = await loadDef(record.id, true);
      if (head === null) {
        // A publish can finish after deletion's cutoff. Remove only this
        // publication, never a later create's schedule on the same subject.
        await deleteScheduleMessage(publishedSequence);
        throw new ConflictError(`${label}: schedule ${record.id} was deleted during create; retry create`);
      }
      if (retained >= head.revision) return;
      current = head; // a newer definition exists or the rollup lost — publish the head
    }
    throw new Error(`${label}: schedule ${record.id} could not be republished consistently`);
  };

  // ==========================
  // Public operations
  // ==========================

  const create: Scheduler["create"] = async (definition) => {
    runtime.assertActive();
    assertName(definition.id, "schedule id");
    const timezone = definition.timezone ?? "UTC";
    assertValidTimeZone(timezone);
    const misfire = definition.misfire ?? "latest";
    try {
      nextCronTimestamp(definition.cron, timezone, Date.now());
    } catch (error) {
      throw new SyncUsageError(`invalid cron for schedule ${definition.id}: ${asError(error).message}`);
    }
    await declaration.ready();

    const store = await getKv();
    const existing = await loadDef(definition.id, true);
    const now = new Date().toISOString();
    const record: DefRecord = {
      id: definition.id,
      cron: definition.cron,
      timezone,
      misfire,
      ...(definition.meta !== undefined ? { meta: definition.meta } : {}),
      createdAt: existing?.record.createdAt ?? now,
      updatedAt: now,
    };
    const unchanged =
      existing !== null &&
      existing.record.cron === record.cron &&
      existing.record.timezone === record.timezone &&
      existing.record.misfire === record.misfire &&
      JSON.stringify(existing.record.meta ?? null) === JSON.stringify(record.meta ?? null);

    let revision: number | null = null;
    // The result flags reflect what THIS call actually did — a racer that
    // loses the KV create reports neither created nor updated.
    let didCreate = false;
    let didUpdate = false;
    for (let attempt = 0; attempt < 10 && revision === null; attempt++) {
      try {
        const current = attempt === 0 ? existing : await loadDef(definition.id, true);
        if (current === null) {
          revision = await store.create(defKey(definition.id), encodeJson(label, record, 16 * 1024));
          didCreate = true;
        } else if (unchanged || JSON.stringify({ cron: current.record.cron, timezone: current.record.timezone, misfire: current.record.misfire, meta: current.record.meta ?? null }) === JSON.stringify({ cron: record.cron, timezone: record.timezone, misfire: record.misfire, meta: record.meta ?? null })) {
          revision = current.revision;
        } else {
          record.createdAt = current.record.createdAt;
          revision = await store.update(defKey(definition.id), encodeJson(label, record, 16 * 1024), current.revision);
          didUpdate = true;
        }
      } catch (error) {
        // Two pods creating/updating the same schedule concurrently is normal
        // (CAS conflicts), and a freshly created R3 bucket may briefly have no
        // direct-get responders — reload and retry instead of surfacing raw
        // transport errors.
        if (!/wrong last sequence|already exists|no responders/i.test(asError(error).message)) throw error;
        await Bun.sleep(100);
      }
    }
    if (revision === null) throw new Error(`${label}: schedule ${definition.id} is contended`);
    // Always republish: self-heals a lost schedule message; the stable message
    // ID plus per-subject rollup make this idempotent.
    await publishSchedule(record, revision);

    registry.set(definition.id, { ...definition, timezone, misfire });
    for (const active of activeWorkers) attachLoop(active, definition.id);
    return { created: didCreate, updated: didUpdate };
  };

  const deleteScheduleConsumer = async (scheduleId: string, preserveRecreated = true): Promise<void> => {
    const ctx = await runtime.context();
    const deadline = performance.now() + (ctx.jsm.getOptions().timeout ?? 0);
    for (;;) {
      if (preserveRecreated && await loadDef(scheduleId, true) !== null) return;
      let failure: unknown;
      try {
        await ctx.jsm.consumers.delete(stream, consumerName(identity, scheduleId));
      } catch (error) {
        failure = error;
      }
      // DELETE may miss an in-flight clustered assignment that INFO can
      // already see, or its successful reply may be lost. Confirm absence.
      try { await ctx.jsm.consumers.info(stream, consumerName(identity, scheduleId)); }
      catch (error) {
        if (isConsumerMissing(error)) return;
        throw failure ?? error;
      }
      if (failure !== undefined && !isConsumerMissing(failure)) throw failure;
      if (performance.now() >= deadline) throw failure ?? new Error(`${label}: consumer deletion was not confirmed`);
      await Bun.sleep(25);
    }
  };

  const deleteSchedule: Scheduler["delete"] = async (input) => {
    runtime.assertActive();
    await declaration.ready();
    const ctx = await runtime.context();
    await getKv();
    // Deleted state reads as absent with or without a marker, so correctness
    // does not depend on this TTL. It only bounds how long a marker takes part
    // in a concurrent create()'s CAS race; a permanent marker would fill the
    // definition index list() reads (#28).
    const markerTtl = `${Math.max(1, Math.ceil((ctx.jsm.getOptions().timeout ?? 5_000) / 1_000))}s`;
    // Bound every purge before reading the definition: a create that starts
    // after an absent-definition read owns newer messages and must survive.
    const firstSequence = (await ctx.jsm.streams.info(stream)).state.last_seq;
    const registered = registry.get(input.id);
    const run = await readState(runKey(input.id));
    const existing = await loadDef(input.id, true);
    if (existing !== null) {
      const deadline = performance.now() + (ctx.jsm.getOptions().timeout ?? 0);
      for (;;) {
        try {
          await kvPurge(ctx, bucket, defKey(input.id), existing.revision, markerTtl);
          break;
        } catch (error) {
          if (!isCasConflict(error)) throw error;
          const head = await loadDef(input.id, true);
          if (head === null) break; // Another delete finished the same work.
          if (head.revision !== existing.revision) {
            throw new ConflictError(`${label}: schedule ${input.id} changed during delete; retry delete`);
          }
          // NATS can reject a second conditional write before the first one
          // commits. Retry only our original revision, within the API timeout;
          // never adopt a concurrent update or recreation for deletion.
          if (performance.now() >= deadline) {
            throw new ConflictError(`${label}: schedule ${input.id} is contended; retry delete`);
          }
          await Bun.sleep(25);
        }
      }
    } else {
      // A deleted definition can still leave a marker, also a TTL-less one
      // from an older release. Replace it, CAS on its revision, with an
      // expiring marker so repeating delete() shrinks the index too.
      const marker = await readState(defKey(input.id));
      if (marker.data === null && marker.revision > 0) {
        try { await kvPurge(ctx, bucket, defKey(input.id), marker.revision, markerTtl); }
        catch (error) { if (!isCasConflict(error)) throw error; }
      }
    }
    if (registry.get(input.id) === registered) registry.delete(input.id);
    // Remove the old clock first; otherwise a final tick could land after
    // our work cutoff. Keep any clock owned by a concurrent recreation.
    const clockSequence = (await ctx.jsm.streams.info(stream)).state.last_seq;
    const clockHead = await loadDef(input.id, true);
    const clockCutoff = clockHead === null ? clockSequence : firstSequence;
    // NATS 2.14.0/1 treat filtered seq:1 purges as unbounded.
    if (clockCutoff > 0) await ctx.jsm.streams.purge(stream, { filter: schedSubject(input.id), seq: clockCutoff + 1 });
    const workSequence = (await ctx.jsm.streams.info(stream)).state.last_seq;
    const workHead = await loadDef(input.id, true);
    const workCutoff = workHead === null ? workSequence : firstSequence;
    if (workCutoff > 0) {
      for (const filter of [tickSubject(input.id), manualSubject(input.id)]) {
        await ctx.jsm.streams.purge(stream, { filter, seq: workCutoff + 1 });
      }
    }
    // Also replaces a run-state marker (revision > 0) with an expiring one.
    if (run.revision > 0) {
      try { await kvPurge(ctx, bucket, runKey(input.id), run.revision, markerTtl); }
      catch (error) { if (!isCasConflict(error)) throw error; }
    }
    // A filtered purge can advance a consumer past retained new work. Reset
    // it even after recreation: recovery uses DeliverPolicy.All to replay it.
    await deleteScheduleConsumer(input.id, false);
    return existing !== null;
  };

  const runNow: Scheduler["runNow"] = async (input) => {
    runtime.assertActive();
    assertName(input.requestId, "requestId");
    await declaration.ready();
    // Confirm a missing direct read with the leader before rejecting.
    const existing = (await loadDef(input.id)) ?? (await loadDef(input.id, true));
    if (existing === null) throw new NotFoundError(`schedule ${input.id} does not exist`);
    const ctx = await runtime.context();
    const runId = `${input.id}:manual:${input.requestId}`;
    await ctx.js.publish(
      manualSubject(input.id),
      encodeJson(label, { scheduleId: input.id, trigger: "manual", requestId: input.requestId }, 16 * 1024),
      { msgID: `manual.${subjectToken(input.id, "schedule id")}.${subjectToken(input.requestId, "requestId")}` },
    );
    // Durably accepted — not started, not completed.
    return { runId };
  };

  const toInfo = async (record: DefRecord): Promise<ScheduleInfo> => {
    const run = await loadRun(record.id);
    let nextRunAt: Date | undefined;
    let configurationError: string | undefined;
    try { nextRunAt = new Date(nextCronTimestamp(record.cron, record.timezone, Date.now())); }
    catch (error) { configurationError = asError(error).message; }
    return {
      id: record.id,
      cron: record.cron,
      timezone: record.timezone,
      misfire: record.misfire,
      ...(nextRunAt !== undefined ? { nextRunAt } : {}),
      ...(configurationError !== undefined ? { configurationError } : {}),
      runNumber: run.runNumber,
      failureCount: run.failureCount,
      ...(run.lastError !== undefined ? { lastError: run.lastError } : {}),
      ...(run.lastRunId !== undefined ? { lastRunId: run.lastRunId } : {}),
      ...(run.lastCompletedAt !== undefined ? { lastCompletedAt: new Date(run.lastCompletedAt) } : {}),
      handlerAvailable: registry.has(record.id),
      createdAt: new Date(record.createdAt),
      updatedAt: new Date(record.updatedAt),
      ...(record.meta !== undefined ? { meta: record.meta } : {}),
    };
  };

  const get: Scheduler["get"] = async (input) => {
    runtime.assertActive();
    const existing = await loadDef(input.id);
    return existing === null ? null : toInfo(existing.record);
  };

  const list: Scheduler["list"] = async () => {
    runtime.assertActive();
    await getKv();
    const infos: ScheduleInfo[] = [];
    const ctx = await runtime.context();
    for await (const rawKey of kvSubjectKeys(runtime.nc, ctx, bucket, "def.>")) {
      const id = decodeSubjectToken(rawKey.slice("def.".length));
      const existing = await loadDef(id, true);
      if (existing !== null) infos.push(await toInfo(existing.record));
    }
    return infos.toSorted((a, b) => a.id.localeCompare(b.id));
  };

  // ==========================
  // Tick execution
  // ==========================

  const handleTick = async (scheduleId: string, msg: JsMsg, signal: AbortSignal): Promise<void> => {
    const definition = registry.get(scheduleId);
    let existing = await loadDef(scheduleId, definition === undefined);
    if (existing === null && definition !== undefined) existing = await loadDef(scheduleId, true);
    if (existing === null) {
      msg.term();
      return;
    }
    if (definition === undefined) {
      // An outstanding pull on a departing handle can receive work for a
      // recreated schedule. Leave it for a replica with a registered handler.
      msg.nak();
      return;
    }
    let payload: { trigger?: string; requestId?: string };
    try {
      payload = decodeJson(msg.data);
    } catch {
      msg.term();
      return;
    }
    const trigger: "schedule" | "manual" = payload.trigger === "manual" ? "manual" : "schedule";
    const slot = new Date(millis(msg.info.timestampNanos));

    const attempt = msg.info.deliveryCount;
    if (attempt > delivery.maxAttempts) {
      // Crash boundary: the handler exhausted its attempts across process
      // deaths; count the failure and drop the slot.
      await saveRun(scheduleId, (r) => {
        r.failureCount += 1;
        r.lastError = "attempts exhausted across process restarts";
        r.lastCompletedAt = new Date().toISOString();
      });
      await confirmedAck(msg, label).catch(() => {});
      return;
    }

    // Misfire "latest": a scheduled tick with a newer tick behind it on the
    // same subject is a stale slot — skip it explicitly. The newest retained
    // tick always executes, so accepted latest work is never lost.
    if (trigger === "schedule" && existing.record.misfire === "latest") {
      const ctx = await runtime.context();
      let last: StoredMsg | null;
      try {
        last = await ctx.jsm.streams.getMessage(stream, { last_by_subj: tickSubject(scheduleId) });
      } catch {
        // "Execute only the newest slot" needs the lookup; retry shortly
        // instead of guessing and executing a possibly stale slot.
        msg.nak(2_000);
        return;
      }
      if (last !== null && last.seq > msg.seq) {
        runtime.events.emit({
          type: "schedule_misfire",
          resource: config.id,
          kind: "scheduler",
          detail: { scheduleId, skippedSlot: slot.toISOString() },
        });
        await confirmedAck(msg, label).catch(() => {});
        return;
      }
    }

    const runIdentity = trigger === "manual" ? `m:${payload.requestId}` : `s:${slot.toISOString()}`;
    const runId = trigger === "manual" ? `${scheduleId}:manual:${payload.requestId}` : `${scheduleId}:${slot.toISOString()}`;
    // Duplicate delivery of the same slot reuses its run number.
    const run = await loadRun(scheduleId);
    const runNumber =
      run.lastRun === runIdentity
        ? run.runNumber
        : (await saveRun(scheduleId, (r) => {
            if (r.lastRun !== runIdentity) {
              r.runNumber += 1;
              r.lastRun = runIdentity;
            }
          })).runNumber;

    runtime.events.emit({
      type: "schedule_tick",
      resource: config.id,
      kind: "scheduler",
      detail: { scheduleId, runId, runNumber, trigger, attempt },
    });
    const settled = emitRun(runtime.events, config.id, "scheduler", { id: runId, key: scheduleId, attempt });
    try {
      await definition.process({
        scheduleId,
        runId,
        runNumber,
        slot,
        trigger,
        attempt,
        signal,
        heartbeat: async () => {
          msg.working();
        },
      });
    } catch (error) {
      if (signal.aborted) {
        msg.nak();
        return;
      }
      const err = asError(error);
      runtime.events.emit({ type: "handler_error", resource: config.id, kind: "scheduler", error: err.message });
      if (attempt >= delivery.maxAttempts) {
        settled("dead_letter");
        await saveRun(scheduleId, (r) => {
          r.failureCount += 1;
          r.lastError = err.message.slice(0, 2_048);
          r.lastRunId = runId;
          r.lastCompletedAt = new Date().toISOString();
        });
        await confirmedAck(msg, label).catch(() => {});
      } else {
        settled("retry");
        msg.nak(backoffDelayMs(delivery, attempt));
      }
      return;
    }
    settled("success");
    // Completion bookkeeping BEFORE the ack: a crash in between redelivers
    // and repeats the (idempotent) write.
    await saveRun(scheduleId, (r) => {
      r.lastRunId = runId;
      r.lastCompletedAt = new Date().toISOString();
      delete r.lastError;
    });
    // Success settles outside the failure logic: an unconfirmable ack means
    // the delivery was superseded — never a handler failure.
    await settleSuccess(msg, label, runtime.events, "scheduler");
  };

  const attachLoop = (active: { wr: WorkerRuntime; served: Set<string> }, scheduleId: string): void => {
    if (active.served.has(scheduleId) || active.wr.stopping) return;
    active.served.add(scheduleId);
    const durable = consumerName(identity, scheduleId);
    let unverified = true;
    const cleanup = { pending: false };
    const setup = async (): Promise<void> => {
      await runPullLoop(
        active.wr,
        async () => {
          const ctx = await runtime.context();
          // Keep this flag on ANY failed provisioning/verification attempt,
          // even if the consumer now exists. Also preserves startup drift checks.
          if (unverified) {
            if (!await ensureDefinedScheduleConsumer(scheduleId, cleanup)) return null;
            unverified = false;
          }
          try {
            return await ctx.js.consumers.get(stream, durable);
          } catch (error) {
            if (!isConsumerMissing(error)) throw error;
            unverified = true;
            return null;
          }
        },
        async (msg, signal) => {
          try {
            await handleTick(scheduleId, msg, signal);
          } catch (error) {
            runtime.events.emit({ type: "handler_error", resource: config.id, kind: "scheduler", error: asError(error).message });
            msg.nak(5_000);
          }
        },
        {
          events: runtime.events,
          resource: config.id,
          // Stop serving deleted schedules; re-create() re-attaches.
          shouldStop: () => !registry.has(scheduleId),
          maxBatch: 1,
          pollExpiresMs: 1_500,
        },
      );
      active.served.delete(scheduleId);
      if (!active.wr.stopping && registry.has(scheduleId)) attachLoop(active, scheduleId);
    };
    setup().catch((error) => {
      runtime.events.emit({ type: "handler_error", resource: config.id, kind: "scheduler", error: asError(error).message });
      active.served.delete(scheduleId);
      // A transient provisioning failure must not permanently disable the
      // schedule on this worker.
      const timer = setTimeout(() => {
        if (!active.wr.stopping && registry.has(scheduleId)) attachLoop(active, scheduleId);
      }, 5_000);
      timer.unref?.();
    });
  };

  const process: Scheduler["process"] = async (options = {}) => {
    runtime.assertActive();
    await declaration.ready();
    const wr = createWorkerRuntime(options, {
      onFinished: () => {
        runtime.unregisterWorker(wr);
        activeWorkers.delete(active);
      },
    });
    const active = { wr, served: new Set<string>() };
    runtime.registerWorker(wr);
    activeWorkers.add(active);
    runtime.events.emit({ type: "worker_started", resource: config.id, kind: "scheduler" });
    for (const scheduleId of registry.keys()) attachLoop(active, scheduleId);
    return wr.worker;
  };

  /** The per-schedule serial consumer (also created lazily by process()). */
  const ensureScheduleConsumer = async (scheduleId: string): Promise<void> => {
    const ctx = await runtime.context();
    await ensureConsumer(ctx, stream, {
      durable_name: consumerName(identity, scheduleId),
      ack_policy: AckPolicy.Explicit,
      filter_subjects: [tickSubject(scheduleId), manualSubject(scheduleId)],
      ack_wait: nanos(delivery.ackWaitMs),
      // No max_deliver: the client-side attempt guard bounds handler runs
      // and unbounded redelivery keeps failure accounting crash-safe.
      // Serial execution per schedule: no overlapping runs.
      max_ack_pending: 1,
      deliver_policy: DeliverPolicy.All,
    });
  };

  /** Shared guard for startup, recovery, pause and resume. */
  const ensureDefinedScheduleConsumer = async (scheduleId: string, cleanup = { pending: false }): Promise<boolean> => {
    try {
      if (await loadDef(scheduleId, true) === null) {
        if (cleanup.pending) await deleteScheduleConsumer(scheduleId);
        cleanup.pending = false;
        return false;
      }
      cleanup.pending = true;
      await ensureScheduleConsumer(scheduleId);
      if (await loadDef(scheduleId, true) === null) {
        await deleteScheduleConsumer(scheduleId);
        cleanup.pending = false;
        return false;
      }
      cleanup.pending = false;
      return true;
    } catch (error) {
      // Cleanup stays inside the pull reservation, so drain waits for it even
      // when provisioning or verification fails while the worker is stopping.
      if (cleanup.pending && await loadDef(scheduleId, true) === null) {
        await deleteScheduleConsumer(scheduleId);
        cleanup.pending = false;
      }
      throw error;
    }
  };

  const awaitRun: Scheduler["awaitRun"] = async (input) => {
    runtime.assertActive();
    const deadline = Date.now() + (input.timeoutMs ?? 30_000);
    while (Date.now() < deadline) {
      const run = await loadRun(input.id);
      if (run.lastRunId === input.runId && run.lastCompletedAt !== undefined) {
        return { completed: true, ...(run.lastError !== undefined ? { error: run.lastError } : {}) };
      }
      await Bun.sleep(250);
    }
    return { completed: false };
  };

  const pause: Scheduler["pause"] = async (input) => {
    runtime.assertActive();
    if (!await ensureDefinedScheduleConsumer(input.id)) throw new NotFoundError(`schedule ${input.id} does not exist`);
    const ctx = await runtime.context();
    const until = new Date(Date.now() + (input.untilMs ?? 365 * 24 * 60 * 60 * 1_000));
    const result = await setConsumerPause(ctx.jsm, stream, consumerName(identity, input.id), until, Boolean(runtime.nc.info?.cluster));
    return { paused: result.paused, ...(result.pause_until !== undefined ? { pauseUntil: new Date(result.pause_until) } : {}) };
  };

  const resume: Scheduler["resume"] = async (input) => {
    runtime.assertActive();
    if (!await ensureDefinedScheduleConsumer(input.id)) throw new NotFoundError(`schedule ${input.id} does not exist`);
    const ctx = await runtime.context();
    const result = await setConsumerPause(ctx.jsm, stream, consumerName(identity, input.id), new Date(0), Boolean(runtime.nc.info?.cluster));
    return { paused: result.paused };
  };

  return {
    ready: () => declaration.ready(),
    create,
    process,
    delete: deleteSchedule,
    runNow,
    awaitRun,
    pause,
    resume,
    get,
    list,
  };
};
