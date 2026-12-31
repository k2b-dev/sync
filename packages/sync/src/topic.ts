import { AckPolicy, DeliverPolicy, DiscardPolicy, JetStreamApiError, RetentionPolicy } from "@nats-io/jetstream";
import type { Consumer, ConsumerMessages, JsMsg } from "@nats-io/jetstream";
import { NoRespondersError, headers as natsHeaders } from "@nats-io/nats-core";
import { decodeEnvelope, encodeEnvelope, extNumber, extString } from "./codec.ts";
import type { Envelope, JsonValue } from "./codec.ts";
import { confirmedAck, emitRun, isNoResponders, readStreamOrdered, runPullLoop, settleSuccess } from "./consume.ts";
import { ConflictError, CursorMismatchError, NotFoundError, RetentionGapError, StoreFullError, SyncUsageError, asError } from "./errors.ts";
import { assertName, resourceIdentity, streamName, dlqStreamName, consumerName, subjectRoot, subjectToken, assertSubjectLength } from "./naming.ts";
import type { ResourceIdentity } from "./naming.ts";
import { ensureConsumer, ensureStream, setConsumerPause, toStorageType } from "./resources.ts";
import type { ProvisionContext } from "./resources.ts";
import type { SyncRuntime } from "./runtime.ts";
import {
  DEFAULT_DEDUPE_WINDOW_MS,
  DEFAULT_MESSAGE_PAYLOAD_BYTES,
  DLQ_HEADROOM_BYTES,
  DEFAULT_TENANT,
  assertRetention,
  backoffDelayMs,
  nanos,
  resolveDelivery,
} from "./types.ts";
import type { DeliveryConfig, MessageMeta, PublishReceipt, RetentionConfig } from "./types.ts";
import { createMutex } from "./mutex.ts";
import { createWorkerRuntime } from "./worker.ts";
import type { ProcessOptions, Worker } from "./worker.ts";

// ==========================
// Types
// ==========================

export type TopicConfig = {
  id: string;
  owner?: string;
  /** Omit maxAgeMs to disable age expiry; maxBytes remains required. */
  retention: Omit<RetentionConfig, "maxAgeMs"> & { maxAgeMs?: number };
  /** Default discard_oldest evicts old events; reject preserves them and throws StoreFullError. */
  whenFull?: "discard_oldest" | "reject";
  /**
   * Limits of the consumer dead-letter stream. Each field defaults to the
   * matching `retention` value. JetStream reserves `maxBytes` per stream, so a
   * topic whose consumers rarely fail can keep this much smaller than the log.
   */
  deadLetterRetention?: { maxAgeMs?: number; maxBytes?: number };
  dedupeWindowMs?: number;
  maxPayloadBytes?: number;
  replicas?: number;
};

/** A topic that exists on the broker, as listed by `sync.listTopics()`. */
export type TopicInventoryEntry = {
  id: string;
  owner: string;
  messages: number;
  bytes: number;
  /** Configured byte limit of the event stream. */
  maxBytes: number;
  replicas: number;
  firstSequence: number;
  lastSequence: number;
  /** Time of the newest retained event; null when the stream retains none. */
  lastPublishedAt: Date | null;
  createdAt: Date;
};

/** Opaque, resource-bound cursor: identifies this topic and a stream sequence. */
export type TopicCursor = string;

export type TopicEvent<T> = {
  data: T;
  eventId: string;
  cursor: TopicCursor;
  /** Stream sequence behind `cursor` — monotonic per topic, safe to persist and compare numerically. */
  sequence: number;
  tenantId: string;
  orderingKey?: string;
  publishedAt: Date;
  meta?: MessageMeta;
};

export type TopicLiveEvent<T> = Omit<TopicEvent<T>, "cursor" | "sequence">;

export type TopicPublish<T> = {
  data: T;
  tenantId?: string;
  idempotencyKey?: string;
  orderingKey?: string;
  meta?: MessageMeta;
  /**
   * Optimistic concurrency: the publish succeeds only while the given cursor
   * is still the tenant's latest event. `null` means "no events currently
   * retained" — with retention limits that can also match a tenant whose
   * history aged out. On a lost race the publish throws ConflictError and
   * nothing is written — re-read, rebase, retry.
   */
  expectedAfter?: TopicCursor | null;
};

export type TopicBatchEvent<T> = {
  data: T;
  orderingKey?: string;
  meta?: MessageMeta;
};

export type TopicHub<T> = {
  /**
   * Tail the topic from `after` (or live-only when omitted). Catch-up events
   * come from a replay, then the shared live tail continues seamlessly. A
   * subscriber that falls more than `bufferLimit` events behind is ended with
   * RetentionGapError (resumeAfter = last delivered cursor) — resubscribe.
   */
  subscribe(options?: {
    after?: TopicCursor;
    bufferLimit?: number;
    signal?: AbortSignal;
  }): AsyncIterable<TopicEvent<T>>;
  /** Stop the shared follower, end every subscriber, and forget the hub (later subscribe() throws). */
  close(): void;
};

export type TopicProcessOptions = ProcessOptions & {
  consumer: string;
  /** Allow operator recovery through this same idempotent handler. */
  recoverDeadLetters?: boolean;
  tenantId?: string;
  delivery?: DeliveryConfig;
  start?: "earliest" | "latest" | { after: TopicCursor };
};

export type TopicDeadLetter<T> = {
  /** Stable DLQ stream sequence, distinct for each failed consumer. */
  messageId: string;
  eventId: string;
  consumer: string;
  tenantId: string;
  data: T;
  attempts: number;
  failedAt: Date;
  reason: string;
  error?: string;
  /** Absent for historical/undecodable entries: never fabricate a cursor. */
  event?: TopicEvent<T>;
  replayAvailable: boolean;
};

export type TopicDeadLetterStore<T> = {
  list(options?: { limit?: number; after?: string }): Promise<TopicDeadLetter<T>[]>;
  get(input: { messageId: string }): Promise<TopicDeadLetter<T> | null>;
  delete(input: { messageId: string }): Promise<boolean>;
  /** Direct consumer-only recovery; no publish or new event. Effects remain at-least-once. */
  replay(input: {
    messageId: string;
    consumer: string;
    tenantId: string;
    /** Defaults to 30s; maximum 120s. Aborted/noncooperative handlers retain the entry. */
    timeoutMs?: number;
    signal?: AbortSignal;
  }): Promise<{ messageId: string; eventId: string; consumer: string; completed: true }>;
};

type Recovery = {
  available(): boolean;
  run(event: TopicEvent<unknown>, signal: AbortSignal): Promise<void>;
};
/** Shared by handles for the same topic inside one runtime. */
export type TopicRecoveries = Map<string, Set<Recovery>>;

export type Topic<T> = {
  deadLetters: TopicDeadLetterStore<T>;
  ready(): Promise<void>;
  publish(input: TopicPublish<T>): Promise<PublishReceipt & { eventId: string; cursor: TopicCursor }>;
  /**
   * Atomically append several events for one tenant — with `expectedAfter`
   * this is an optimistic event-sourcing append: all events land or none do.
   * Batch events carry no dedupe ids (NATS batches exclude message ids).
   */
  publishBatch(input: {
    tenantId?: string;
    events: TopicBatchEvent<T>[];
    expectedAfter?: TopicCursor | null;
  }): Promise<{ lastSequence: number; count: number; cursor: TopicCursor; eventIds: string[] }>;
  /**
   * In-process fanout hub: ONE shared follow() feeds any number of local
   * subscribers, each with its own cursor. Built for per-connection tails
   * (WebSocket/SSE) where a follow() per connection would stream the whole
   * topic once per client. One hub per tenant per topic handle: repeated
   * calls return the same hub until close(). The shared follower runs only
   * while subscribers exist and is torn down when the last one leaves.
   */
  hub(options?: { tenantId?: string }): TopicHub<T>;
  /** Stream sequence of a cursor issued by this topic (CursorMismatchError otherwise). */
  cursorSequence(cursor: TopicCursor): number;
  /** Cursor for a stream sequence of this topic (e.g. one persisted from `TopicEvent.sequence`). */
  cursorAt(sequence: number): TopicCursor;
  /** Pause delivery for one named durable consumer — global, all pods. */
  pauseConsumer(input: { consumer: string; tenantId?: string; untilMs?: number }): Promise<{ paused: boolean; pauseUntil?: Date }>;
  resumeConsumer(input: { consumer: string; tenantId?: string }): Promise<{ paused: boolean }>;
  latestCursor(options?: { tenantId?: string }): Promise<TopicCursor | null>;
  /** Cursor of the newest assigned sequence across ALL tenants (one stream lookup); cursorAt(0) when empty. */
  head(): Promise<TopicCursor>;
  /**
   * Delete events of ALL tenants through this inclusive persisted watermark.
   * The caller must commit covering snapshots first and pass their minimum
   * cursor (including idle tenants); Sync cannot verify external persistence.
   * Idempotent: retry after a crash. Never removes events above through.
   */
  prune(input: { through: TopicCursor }): Promise<{ purged: number }>;
  live(options?: { tenantId?: string; signal?: AbortSignal }): AsyncIterable<TopicLiveEvent<T>>;
  replay(options?: {
    tenantId?: string;
    after?: TopicCursor;
    until?: TopicCursor;
    signal?: AbortSignal;
  }): AsyncIterable<TopicEvent<T>>;
  follow(options?: { tenantId?: string; after?: TopicCursor; signal?: AbortSignal }): AsyncIterable<TopicEvent<T>>;
  /**
   * Irreversibly delete this topic's event and dead-letter streams (with their
   * consumers) without provisioning anything. Retires every handle of this
   * declaration in the process; declare the topic again to recreate it.
   * `destroyed` is false when neither stream existed.
   */
  destroy(): Promise<{ destroyed: boolean }>;
  process(
    options: TopicProcessOptions,
    handler: (event: TopicEvent<T> & { attempt: number; signal: AbortSignal }) => Promise<void>,
  ): Promise<Worker>;
};

// ==========================
// Cursor encoding
// ==========================

const cursorOf = (identity: ResourceIdentity, seq: number): TopicCursor => `s6t.${identity.subjectHash}.${seq}`;

const gapError = (identity: ResourceIdentity, requestedSeq: number, firstRetainedSeq: number): RetentionGapError =>
  new RetentionGapError(
    cursorOf(identity, requestedSeq),
    cursorOf(identity, firstRetainedSeq),
    // `after` is exclusive: resuming must include the first retained event.
    cursorOf(identity, Math.max(0, firstRetainedSeq - 1)),
  );

/** next() that resolves "idle" after idleMs while keeping the pending pull alive across races. */
const withIdleTimeout = (
  iterator: AsyncIterator<JsMsg>,
): ((idleMs: number) => Promise<IteratorResult<JsMsg> | "idle">) => {
  let pending: Promise<IteratorResult<JsMsg>> | null = null;
  return async (idleMs) => {
    pending ??= iterator.next();
    const winner = await Promise.race([pending, Bun.sleep(idleMs).then(() => "idle" as const)]);
    if (winner !== "idle") pending = null;
    return winner;
  };
};

const parseCursor = (identity: ResourceIdentity, cursor: TopicCursor, label: string): number => {
  const parts = cursor.split(".");
  const seq = Number(parts[2]);
  if (parts.length !== 3 || parts[0] !== "s6t" || !Number.isSafeInteger(seq) || seq < 0) {
    throw new CursorMismatchError(`${label} is not a valid topic cursor: ${cursor}`);
  }
  if (parts[1] !== identity.subjectHash) {
    throw new CursorMismatchError(`${label} was issued by a different topic resource`);
  }
  return seq;
};

// ==========================
// Topic factory
// ==========================

export const createTopic = <T>(
  runtime: SyncRuntime,
  config: TopicConfig,
  recoveries: TopicRecoveries = new Map(),
  onProcess: () => void = () => {},
  onDestroy: () => void = () => {},
): Topic<T> => {
  const identity = resourceIdentity(runtime.namespace, "topic", config.id);
  const owner = config.owner ?? runtime.application;
  const retention = {
    // Reuse the positive-limit validation; only omission maps to NATS's zero
    // (unlimited age). Explicit zero remains an invalid age, as elsewhere.
    ...assertRetention({ ...config.retention, maxAgeMs: config.retention.maxAgeMs ?? 1 }),
    maxAgeMs: config.retention.maxAgeMs ?? 0,
  };
  const whenFull = config.whenFull ?? "discard_oldest";
  if (whenFull !== "discard_oldest" && whenFull !== "reject") {
    throw new RangeError('whenFull must be "discard_oldest" or "reject"');
  }
  const dedupeWindowMs = config.dedupeWindowMs ?? DEFAULT_DEDUPE_WINDOW_MS;
  const maxPayloadBytes = config.maxPayloadBytes ?? DEFAULT_MESSAGE_PAYLOAD_BYTES;
  const deadLetterMaxAgeMs = config.deadLetterRetention?.maxAgeMs ?? config.retention.maxAgeMs;
  const deadLetterRetention = {
    ...assertRetention({
      maxAgeMs: deadLetterMaxAgeMs ?? 1,
      maxBytes: config.deadLetterRetention?.maxBytes ?? retention.maxBytes,
    }),
    maxAgeMs: deadLetterMaxAgeMs ?? 0,
  };
  if (config.deadLetterRetention?.maxBytes !== undefined && deadLetterRetention.maxBytes < maxPayloadBytes + DLQ_HEADROOM_BYTES) {
    throw new RangeError(
      `deadLetterRetention.maxBytes must hold at least one dead letter (${maxPayloadBytes + DLQ_HEADROOM_BYTES} bytes)`,
    );
  }
  const replicas = config.replicas ?? runtime.defaults.replicas;
  const storage = toStorageType(runtime.defaults.storage);

  const stream = streamName(identity);
  const dlqStream = dlqStreamName(identity);
  const root = subjectRoot(identity);
  const label = `topic ${config.id}`;
  const eventSubject = (tenantId: string): string => {
    const subject = `${root}.t.${subjectToken(tenantId, "tenantId")}.event`;
    assertSubjectLength(subject);
    return subject;
  };
  const dlqSubject = (consumer: string): string => `${root}.dlq.${subjectToken(consumer, "consumer")}`;

  const declaration = runtime.declare({
    identity,
    owner,
    configKey: JSON.stringify(["topic", config.id, owner, retention, whenFull, deadLetterRetention, dedupeWindowMs, maxPayloadBytes, replicas]),
    natsNames: [stream, dlqStream],
    maxMessageBytes: maxPayloadBytes + DLQ_HEADROOM_BYTES,
    provision: async (ctx: ProvisionContext) => {
      await ensureStream(ctx, identity, owner, {
        name: stream,
        subjects: [`${root}.t.*.event`],
        retention: RetentionPolicy.Limits,
        discard: whenFull === "reject" ? DiscardPolicy.New : DiscardPolicy.Old,
        storage,
        num_replicas: replicas,
        max_age: nanos(retention.maxAgeMs),
        max_bytes: retention.maxBytes,
        max_msgs: retention.maxMessages ?? -1,
        max_msg_size: -1,
        duplicate_window: nanos(dedupeWindowMs),
        allow_atomic: true,
      });
      await ensureStream(ctx, identity, owner, {
        name: dlqStream,
        subjects: [`${root}.dlq.>`],
        retention: RetentionPolicy.Limits,
        discard: DiscardPolicy.Old,
        storage,
        num_replicas: replicas,
        max_age: nanos(deadLetterRetention.maxAgeMs),
        max_bytes: deadLetterRetention.maxBytes,
        max_msgs: -1,
        max_msg_size: -1,
        duplicate_window: nanos(dedupeWindowMs),
      });
    },
    summary: async (ctx: ProvisionContext) => {
      const info = await ctx.jsm.streams.info(stream);
      const dlq = await ctx.jsm.streams.info(dlqStream);
      return {
        messages: info.state.messages,
        bytes: info.state.bytes,
        firstSequence: info.state.first_seq,
        lastSequence: info.state.last_seq,
        consumers: info.state.consumer_count,
        deadLetters: dlq.state.messages,
      } satisfies Record<string, JsonValue>;
    },
  });

  let destroyed = false;
  const ensureReady = async (): Promise<void> => {
    if (destroyed) throw new SyncUsageError(`topic ${config.id} was destroyed; declare it again to recreate it`);
    await declaration.ready();
  };

  const destroy: Topic<T>["destroy"] = async () => {
    runtime.assertActive();
    destroyed = true;
    // Forget the declaration first: a later global ready() must never
    // re-provision the retired streams.
    declaration.retire();
    onDestroy();
    const ctx = await runtime.context();
    let removed = false;
    for (const name of [stream, dlqStream]) {
      const info = await ctx.jsm.streams.info(name).catch((error: unknown) => {
        if (/stream not found/i.test(asError(error).message)) return null;
        throw error;
      });
      if (info === null) continue;
      if (info.config.metadata?.["sync.identity_sha256"] !== identity.identitySha256) {
        throw new SyncUsageError(`topic ${config.id}: ${name} is not this topic's stream; refusing to delete it`);
      }
      removed = (await ctx.jsm.streams.delete(name)) || removed;
    }
    return { destroyed: removed };
  };

  const toEvent = (envelope: Envelope, seq: number): TopicEvent<T> => ({
    data: envelope.data as T,
    eventId: extString(envelope, "eventId") ?? String(seq),
    cursor: cursorOf(identity, seq),
    sequence: seq,
    tenantId: envelope.tenantId,
    orderingKey: envelope.orderingKey,
    publishedAt: new Date(envelope.publishedAt),
    meta: envelope.meta,
  });

  const publish: Topic<T>["publish"] = async (input) => {
    runtime.assertActive();
    await ensureReady();
    const tenantId = input.tenantId ?? DEFAULT_TENANT;
    const messageId = input.idempotencyKey
      ? `k.${subjectToken(tenantId, "tenantId")}.${subjectToken(input.idempotencyKey, "idempotencyKey")}`
      : crypto.randomUUID();
    const envelope: Envelope = {
      v: 6,
      data: input.data,
      tenantId,
      publishedAt: new Date().toISOString(),
      ...(input.orderingKey !== undefined ? { orderingKey: input.orderingKey } : {}),
      ...(input.meta !== undefined ? { meta: input.meta } : {}),
      ext: { eventId: messageId },
    };
    const bytes = encodeEnvelope(`topic ${config.id}`, envelope, maxPayloadBytes);
    const ctx = await runtime.context();
    const subject = eventSubject(tenantId);
    let expectation: { last_subject_sequence: number } | null = null;
    if (input.expectedAfter !== undefined) {
      expectation = {
        last_subject_sequence: input.expectedAfter === null ? 0 : parseCursor(identity, input.expectedAfter, "expectedAfter"),
      };
    }
    let ack;
    try {
      ack = await ctx.js.publish(subject, bytes, {
        msgID: messageId,
        ...(expectation !== null ? { expect: { lastSubjectSequence: expectation.last_subject_sequence } } : {}),
      });
    } catch (error) {
      const full = storeFull(error);
      if (full !== null) throw full;
      if (expectation !== null && /wrong last sequence/i.test(asError(error).message)) {
        throw new ConflictError(
          `topic ${config.id}: expectedAfter no longer matches the tenant's latest event — re-read and retry`,
        );
      }
      throw error;
    }
    return {
      messageId,
      streamSequence: ack.seq,
      duplicate: ack.duplicate,
      eventId: messageId,
      cursor: cursorOf(identity, ack.seq),
    };
  };

  const latestCursor: Topic<T>["latestCursor"] = async (options = {}) => {
    await ensureReady();
    const ctx = await runtime.context();
    // getMessage maps "no message found" to null in NATS.js 3.4.
    const msg = await ctx.jsm.streams.getMessage(stream, {
      last_by_subj: eventSubject(options.tenantId ?? DEFAULT_TENANT),
    });
    return msg === null ? null : cursorOf(identity, msg.seq);
  };

  const head: Topic<T>["head"] = async () => {
    await ensureReady();
    const ctx = await runtime.context();
    return cursorOf(identity, (await ctx.jsm.streams.info(stream)).state.last_seq);
  };

  const prune: Topic<T>["prune"] = async ({ through }) => {
    runtime.assertActive();
    const sequence = parseCursor(identity, through, "through");
    if (!Number.isSafeInteger(sequence + 1)) throw new RangeError("through must leave room for an exclusive sequence");
    await ensureReady();
    const ctx = await runtime.context();
    const state = (await ctx.jsm.streams.info(stream)).state;
    if (sequence > state.last_seq) throw new SyncUsageError(`topic ${config.id}: through is beyond the stream head`);
    if (sequence === 0) return { purged: 0 };
    // NATS seq is exclusive. Never use an unbounded purge, even at the head:
    // another producer can append between the head read and this request.
    const result = await ctx.jsm.streams.purge(stream, { seq: sequence + 1 });
    return { purged: result.purged };
  };

  const storeFull = (cause: unknown): StoreFullError | null => {
    if (whenFull !== "reject") return null;
    let limit: "maxBytes" | "maxMessages" | undefined;
    if (cause instanceof JetStreamApiError && cause.code === 10077) {
      if (/maximum bytes exceeded/i.test(cause.message)) limit = "maxBytes";
      if (/maximum messages exceeded/i.test(cause.message)) limit = "maxMessages";
    }
    if (limit === undefined) return null;
    const error = new StoreFullError(`topic ${config.id} is full (retention.${limit} reached); the events were not accepted`);
    error.cause = cause;
    return error;
  };

  const live: Topic<T>["live"] = (options = {}) => {
    const tenantId = options.tenantId ?? DEFAULT_TENANT;
    return {
      [Symbol.asyncIterator]: () => liveIterator(tenantId, options.signal),
    };
  };

  async function* liveIterator(tenantId: string, signal?: AbortSignal): AsyncGenerator<TopicLiveEvent<T>> {
    runtime.assertNotDraining();
    await ensureReady();
    if (signal?.aborted) return;
    const sub = runtime.nc.subscribe(eventSubject(tenantId));
    runtime.registerLiveSubscription(sub);
    const onAbort = (): void => {
      sub.unsubscribe();
    };
    signal?.addEventListener("abort", onAbort, { once: true });
    if (signal?.aborted) onAbort();
    try {
      for await (const msg of sub) {
        let envelope: Envelope;
        try {
          envelope = decodeEnvelope(msg.data);
        } catch {
          continue;
        }
        // Foreign v6-shaped messages without a Sync event identity are skipped
        // rather than being given a fabricated per-listener id.
        const eventId = envelope.ext?.eventId;
        if (typeof eventId !== "string") continue;
        yield {
          data: envelope.data as T,
          eventId,
          tenantId: envelope.tenantId,
          orderingKey: envelope.orderingKey,
          publishedAt: new Date(envelope.publishedAt),
          meta: envelope.meta,
        };
      }
    } finally {
      signal?.removeEventListener("abort", onAbort);
      runtime.unregisterLiveSubscription(sub);
      if (!sub.isClosed()) sub.unsubscribe();
    }
  }

  /**
   * Durable-log read shared by replay() and follow(). The consumer filters on
   * the tenant's subject on the server, so a tenant read never streams other
   * tenants' events. Other tenants' sequences sit between two of this
   * tenant's events, so contiguity no longer proves completeness. A limits
   * stream only ever loses its front (age, bytes, message count), so
   * completeness is proven against the retained window instead: every
   * delivered batch that skips sequences is checked against the stream's
   * first sequence before it is yielded. While the tenant is idle, a watchdog
   * advances the proven position to the stream head once the consumer has
   * nothing pending, so an idle reader does not fall behind the window just
   * because other tenants wrote.
   */
  async function* logIterator(options: {
    tenantId: string;
    after?: TopicCursor;
    until?: TopicCursor;
    follow: boolean;
    signal?: AbortSignal;
  }): AsyncGenerator<TopicEvent<T>> {
    if (options.follow) runtime.assertNotDraining();
    else runtime.assertActive();
    await ensureReady();
    if (options.signal?.aborted) return;
    const ctx = await runtime.context();
    const subject = eventSubject(options.tenantId);
    const state = (await ctx.jsm.streams.info(stream)).state;

    const afterSeq = options.after === undefined ? null : parseCursor(identity, options.after, "after");
    // Removed sequences after the cursor may have belonged to this tenant;
    // Sync cannot tell, so any removal past the cursor is reported.
    if (afterSeq !== null && afterSeq + 1 < state.first_seq) {
      throw gapError(identity, afterSeq + 1, state.first_seq);
    }
    // A brand-new stream reports first_seq 0; the first real sequence is 1.
    const startSeq = afterSeq === null ? Math.max(state.first_seq, 1) : afterSeq + 1;
    let target = Number.POSITIVE_INFINITY;
    if (!options.follow) {
      const untilSeq = options.until === undefined ? state.last_seq : parseCursor(identity, options.until, "until");
      // getMessage maps "no message found" to null in NATS.js 3.4.
      const latest = await ctx.jsm.streams.getMessage(stream, { last_by_subj: subject });
      target = latest === null ? 0 : Math.min(untilSeq, latest.seq);
      if (target < startSeq) return;
    }

    // After a pull 503 (a new consumer's pull subject not routed yet, or a
    // leader change) consume() only re-pulls after two missed heartbeats,
    // 30 s by default (#32). Reopen at once from the next undelivered
    // sequence instead, and retry a 503 while creating that consumer the
    // same way, backing off from 25 ms to 250 ms. Give up when no message or
    // idle check succeeded for one NATS API timeout.
    let resumeSeq = startSeq;
    let noResponders: Error | undefined;
    let retryUntil: number | undefined;
    let delayMs = 25;
    const backoff = async (cause: Error): Promise<void> => {
      const now = performance.now();
      retryUntil ??= now + (ctx.jsm.getOptions().timeout ?? 5_000);
      if (now + delayMs >= retryUntil) throw new Error(`topic ${config.id}: no responders for its read consumer`, { cause });
      await Bun.sleep(delayMs);
      delayMs = Math.min(delayMs * 2, 250);
    };
    // Resolves null when the signal aborts before the consumer runs.
    const open = async (): Promise<{ consumer: Consumer; messages: ConsumerMessages } | null> => {
      for (;;) {
        if (options.signal?.aborted) return null;
        let consumer: Consumer | undefined;
        try {
          consumer = await ctx.js.consumers.get(stream, {
            filter_subjects: [subject],
            deliver_policy: resumeSeq <= 1 ? DeliverPolicy.All : DeliverPolicy.StartSequence,
            ...(resumeSeq > 1 ? { opt_start_seq: resumeSeq } : {}),
          });
          const opened = await consumer.consume({ max_messages: 256 });
          // The abort listener only reaches the consumer that ran when it fired.
          if (options.signal?.aborted) {
            opened.stop();
            void consumer.delete().catch(() => {});
            return null;
          }
          void (async () => {
            for await (const status of opened.status()) {
              if (status.type !== "no_responders") continue;
              noResponders = new NoRespondersError(`$JS.API.CONSUMER.MSG.NEXT.${stream}`);
              opened.stop();
              return;
            }
          })().catch(() => {});
          return { consumer, messages: opened };
        } catch (error) {
          if (!isNoResponders(error)) throw error;
          void consumer?.delete().catch(() => {});
          await backoff(asError(error));
        }
      }
    };
    const first = await open();
    if (first === null) return;
    let { consumer, messages } = first;
    const onAbort = (): void => messages.stop();
    options.signal?.addEventListener("abort", onAbort, { once: true });
    if (options.signal?.aborted) onAbort();
    // Every tenant event at or below `proven` was delivered or never existed.
    // Without a cursor the caller asked for "earliest available": the first
    // delivered event (or an idle scan) fixes the baseline instead.
    let proven: number | null = afterSeq;
    const verify = async (through: number): Promise<void> => {
      const first = (await ctx.jsm.streams.info(stream)).state.first_seq;
      if (proven !== null && first > proven + 1) throw gapError(identity, proven + 1, first);
      proven = Math.max(proven ?? 0, through);
    };
    let next = withIdleTimeout(messages[Symbol.asyncIterator]());
    try {
      while (true) {
        const winner = await next(5_000);
        if (winner === "idle") {
          if (options.signal?.aborted) return;
          retryUntil = undefined;
          delayMs = 25;
          // Read the head BEFORE the consumer's pending count: every event at
          // or below that head was stored before the count was taken.
          const current = (await ctx.jsm.streams.info(stream)).state;
          // A caught-up filtered consumer also covers other tenants' events.
          // Advance that proof before checking the window: a safe prefix prune
          // can move first_seq past our last tenant event while we are idle.
          if ((await consumer.info()).num_pending === 0) proven = Math.max(proven ?? 0, current.last_seq);
          if (proven !== null && current.first_seq > proven + 1) throw gapError(identity, proven + 1, current.first_seq);
          continue;
        }
        if (winner.done === true) {
          if (noResponders === undefined || options.signal?.aborted) return;
          await backoff(noResponders);
          noResponders = undefined;
          // Fire-and-forget: the old consumer is stopped, and an ordered
          // consumer the delete misses expires after its inactivity threshold.
          void consumer.delete().catch(() => {});
          const reopened = await open();
          if (reopened === null) return;
          ({ consumer, messages } = reopened);
          next = withIdleTimeout(messages[Symbol.asyncIterator]());
          continue;
        }
        // Drain what is already buffered so one window check covers the batch.
        const batch: JsMsg[] = [winner.value];
        while (batch.length < 256 && messages.getPending() > 0) {
          const buffered = await next(0);
          if (buffered === "idle" || buffered.done === true) break;
          batch.push(buffered.value);
        }
        resumeSeq = batch[batch.length - 1]!.seq + 1;
        retryUntil = undefined;
        delayMs = 25;
        const inRange = batch.filter((msg) => msg.seq <= target);
        if (inRange.length > 0) {
          const last = inRange[inRange.length - 1]!.seq;
          if (proven === null) proven = inRange[0]!.seq - 1;
          const contiguous = inRange.every((msg, index) => msg.seq === proven! + 1 + index);
          if (contiguous) proven = last;
          else await verify(last);
          for (const msg of inRange) {
            let envelope: Envelope | null = null;
            try {
              envelope = decodeEnvelope(msg.data);
            } catch {
              envelope = null;
            }
            if (envelope !== null && envelope.tenantId === options.tenantId) {
              yield toEvent(envelope, msg.seq);
            }
          }
        }
        if (!options.follow && (inRange.length < batch.length || batch[batch.length - 1]!.seq >= target)) return;
      }
    } finally {
      options.signal?.removeEventListener("abort", onAbort);
      messages.stop();
      // Ordered consumers are ephemeral with a 5-minute inactivity threshold;
      // per-connection replays/tails must not leave thousands of them behind.
      void consumer.delete().catch(() => {});
    }
  }

  const replay: Topic<T>["replay"] = (options = {}) => ({
    [Symbol.asyncIterator]: () =>
      logIterator({
        tenantId: options.tenantId ?? DEFAULT_TENANT,
        after: options.after,
        until: options.until,
        follow: false,
        signal: options.signal,
      }),
  });

  const follow: Topic<T>["follow"] = (options = {}) => ({
    [Symbol.asyncIterator]: () =>
      logIterator({
        tenantId: options.tenantId ?? DEFAULT_TENANT,
        after: options.after,
        follow: true,
        signal: options.signal,
      }),
  });

  const recoveryKey = (consumer: string, tenantId: string) => JSON.stringify([consumer, tenantId]);
  const recoveryMutex = () => createMutex(runtime, {
    id: `topic-recovery:${identity.subjectHash}`, owner, replicas,
    ttlMs: 30_000, retry: { maxAttempts: 1 },
  });

  const process: Topic<T>["process"] = async (options, handler) => {
    runtime.assertNotDraining();
    assertName(options.consumer, "consumer");
    await ensureReady();
    const ctx = await runtime.context();
    const delivery = resolveDelivery(options.delivery);
    const tenantId = options.tenantId ?? DEFAULT_TENANT;
    // JSON-encoding keeps ("a.b", "c") and ("a", "b.c") distinct.
    const durable = consumerName(identity, JSON.stringify([options.consumer, tenantId]));
    const start = options.start ?? "earliest";
    const startSeq = typeof start === "object" ? parseCursor(identity, start.after, "start.after") + 1 : null;
    if (startSeq !== null) {
      // A cursor below the retained window must fail like replay/follow do —
      // a fresh durable would otherwise silently skip to the first retained
      // event. Only relevant while the consumer does not exist yet; an
      // existing durable resumes from its own progress.
      const existing = await ctx.jsm.consumers.info(stream, durable).catch(() => null);
      if (existing === null) {
        const state = (await ctx.jsm.streams.info(stream)).state;
        if (startSeq < state.first_seq) throw gapError(identity, startSeq, state.first_seq);
      }
    }

    await ensureConsumer(ctx, stream, {
      durable_name: durable,
      ack_policy: AckPolicy.Explicit,
      filter_subject: eventSubject(tenantId),
      ack_wait: nanos(delivery.ackWaitMs),
      // No max_deliver: the client-side attempt guard bounds handler runs and
      // unbounded redelivery keeps the DLQ transfer crash-safe.
      max_ack_pending: delivery.maxInFlight,
      deliver_policy:
        startSeq !== null ? DeliverPolicy.StartSequence : start === "latest" ? DeliverPolicy.New : DeliverPolicy.All,
      ...(startSeq !== null ? { opt_start_seq: startSeq } : {}),
    });

    if (options.recoverDeadLetters) await recoveryMutex().ready();
    let recovery: Recovery | undefined;
    const key = recoveryKey(options.consumer, tenantId);
    const wr = createWorkerRuntime(options, { onFinished: () => {
      runtime.unregisterWorker(wr);
      if (recovery) {
        const entries = recoveries.get(key);
        entries?.delete(recovery);
        if (entries?.size === 0) recoveries.delete(key);
      }
    } });
    if (options.recoverDeadLetters) {
      recovery = {
        available: () => !wr.stopping,
        run: async (event, signal) => {
          while (wr.reserve(1) !== 1) {
            signal.throwIfAborted();
            if (wr.stopping) throw new ConflictError("topic recovery worker is stopping");
            await new Promise<void>((resolve, reject) => {
              const onAbort = () => reject(signal.reason);
              signal.addEventListener("abort", onAbort, { once: true });
              void wr.waitForSlot().then(() => {
                signal.removeEventListener("abort", onAbort);
                resolve();
              });
              if (signal.aborted) onAbort();
            });
          }
          if (signal.aborted) { wr.releaseReserved(1); signal.throwIfAborted(); }
          return new Promise<void>((resolve, reject) => {
            wr.track(async (workerSignal) => {
              try {
                const handlerSignal = AbortSignal.any([signal, workerSignal]);
                await handler({ ...event, data: event.data as T, attempt: 1, signal: handlerSignal });
                handlerSignal.throwIfAborted();
                resolve();
              } catch (error) { reject(error); }
            }, { fromReservation: true });
          });
        },
      };
      const entries = recoveries.get(key) ?? new Set<Recovery>();
      entries.add(recovery);
      recoveries.set(key, entries);
    }
    runtime.registerWorker(wr);
    onProcess();
    runtime.events.emit({ type: "worker_started", resource: config.id, kind: "topic" });

    const deadLetter = async (msg: JsMsg, envelope: Envelope | null, reason: string, error?: string): Promise<void> => {
      const eventId = extString(envelope, "eventId") ?? `seq-${msg.seq}`;
      const dlqEnvelope: Envelope = {
        v: 6,
        data: envelope?.data ?? null,
        tenantId: envelope?.tenantId ?? tenantId,
        publishedAt: new Date().toISOString(),
        ...(envelope?.meta !== undefined ? { meta: envelope.meta } : {}),
        ...(envelope?.orderingKey !== undefined ? { orderingKey: envelope.orderingKey } : {}),
        ext: {
          eventId,
          ...(envelope !== null ? {
            originalSequence: msg.seq,
            originalPublishedAt: envelope.publishedAt,
          } : {}),
          consumer: options.consumer,
          attempts: msg.info.deliveryCount,
          reason,
          ...(error !== undefined ? { error: error.slice(0, 2_048) } : {}),
        },
      };
      // Headroom: the transfer adds bookkeeping on top of the original payload
      // and must never be the reason an event cannot be dead-lettered.
      const bytes = encodeEnvelope(`topic ${config.id} dlq`, dlqEnvelope, maxPayloadBytes + DLQ_HEADROOM_BYTES);
      await ctx.js.publish(dlqSubject(options.consumer), bytes, {
        msgID: `dlq.${subjectToken(options.consumer, "consumer")}.${subjectToken(tenantId, "tenantId")}.${eventId}`,
      });
      await confirmedAck(msg, label).catch(() => {});
      runtime.events.emit({
        type: "dead_letter",
        resource: config.id,
        kind: "topic",
        detail: { consumer: options.consumer, eventId, reason },
      });
    };

    const onMessage = async (msg: JsMsg, signal: AbortSignal): Promise<void> => {
      let envelope: Envelope;
      try {
        envelope = decodeEnvelope(msg.data);
      } catch (error) {
        await deadLetter(msg, null, "invalid envelope", asError(error).message);
        return;
      }
      const attempt = msg.info.deliveryCount;
      if (attempt > delivery.maxAttempts) {
        await deadLetter(msg, envelope, "max attempts exhausted");
        return;
      }
      const settled = emitRun(runtime.events, config.id, "topic", {
        id: extString(envelope, "eventId") ?? String(msg.seq),
        key: options.consumer,
        attempt,
      });
      try {
        await handler({ ...toEvent(envelope, msg.seq), attempt, signal });
      } catch (error) {
        if (signal.aborted) {
          msg.nak();
          return;
        }
        const err = asError(error);
        runtime.events.emit({ type: "handler_error", resource: config.id, kind: "topic", error: err.message });
        if (attempt >= delivery.maxAttempts) {
          settled("dead_letter");
          await deadLetter(msg, envelope, "max attempts exhausted", err.message);
        } else {
          settled("retry");
          msg.nak(backoffDelayMs(delivery, attempt));
          runtime.events.emit({
            type: "redelivery",
            resource: config.id,
            kind: "topic",
            detail: { consumer: options.consumer, attempt },
          });
        }
        return;
      }
      settled("success");
      // Success settles outside the failure logic: an unconfirmable ack means
      // the delivery was superseded — never a handler failure.
      await settleSuccess(msg, label, runtime.events, "topic");
    };

    const getConsumer = (): Promise<Consumer> => ctx.js.consumers.get(stream, durable);
    runPullLoop(wr, getConsumer, onMessage, { events: runtime.events, resource: config.id }).finally(() => {
      runtime.events.emit({ type: "worker_stopped", resource: config.id, kind: "topic" });
    });
    return wr.worker;
  };

  const publishBatch: Topic<T>["publishBatch"] = async (input) => {
    runtime.assertActive();
    await ensureReady();
    if (input.events.length === 0 || input.events.length > 1_000) {
      throw new SyncUsageError("publishBatch takes 1 to 1000 events");
    }
    const tenantId = input.tenantId ?? DEFAULT_TENANT;
    const subject = eventSubject(tenantId);
    const ctx = await runtime.context();
    const eventIds = input.events.map(() => crypto.randomUUID());
    const encoded = input.events.map((event, index) =>
      encodeEnvelope(`topic ${config.id}`, {
        v: 6,
        data: event.data,
        tenantId,
        publishedAt: new Date().toISOString(),
        ...(event.orderingKey !== undefined ? { orderingKey: event.orderingKey } : {}),
        ...(event.meta !== undefined ? { meta: event.meta } : {}),
        ext: { eventId: eventIds[index]! },
      }, maxPayloadBytes),
    );
    const expect =
      input.expectedAfter !== undefined
        ? {
            lastSubjectSequence:
              input.expectedAfter === null ? 0 : parseCursor(identity, input.expectedAfter, "expectedAfter"),
            lastSubjectSequenceSubject: subject,
          }
        : undefined;
    try {
      if (encoded.length === 1) {
        const ack = await ctx.js.publish(subject, encoded[0]!, {
          ...(expect !== undefined ? { expect: { lastSubjectSequence: expect.lastSubjectSequence } } : {}),
        });
        return { lastSequence: ack.seq, count: 1, cursor: cursorOf(identity, ack.seq), eventIds };
      }
      // The expectation rides on the first staged message; the atomic commit
      // persists all events or none.
      const batch = await ctx.js.startBatch(subject, encoded[0]!, expect !== undefined ? { expect } : {});
      for (const bytes of encoded.slice(1, -1)) batch.add(subject, bytes);
      // NATS.js 3.4's batch.commit() drops server errors before parsing them.
      // Commit the same public batch protocol through publish(), which keeps
      // the actual refusal (including byte overhead) and unknown outcomes.
      const headers = natsHeaders();
      headers.set("Nats-Batch-Id", batch.id);
      headers.set("Nats-Batch-Sequence", String(batch.count + 1));
      headers.set("Nats-Batch-Commit", "1");
      const ack = await ctx.js.publish(subject, encoded[encoded.length - 1]!, { headers });
      return { lastSequence: ack.seq, count: encoded.length, cursor: cursorOf(identity, ack.seq), eventIds };
    } catch (error) {
      const full = storeFull(error);
      if (full !== null) throw full;
      if (/atomic publish is disabled/i.test(asError(error).message)) {
        throw new SyncUsageError(`topic ${config.id}: the stream predates atomic batches (allow_atomic off); recreate it`);
      }
      if (expect !== undefined && /wrong last sequence/i.test(asError(error).message)) {
        throw new ConflictError(
          `topic ${config.id}: expectedAfter no longer matches the tenant's latest event — re-read and retry`,
        );
      }
      throw error;
    }
  };

  const pauseConsumer: Topic<T>["pauseConsumer"] = async (input) => {
    runtime.assertActive();
    assertName(input.consumer, "consumer");
    await ensureReady();
    const ctx = await runtime.context();
    const durable = consumerName(identity, JSON.stringify([input.consumer, input.tenantId ?? DEFAULT_TENANT]));
    const until = new Date(Date.now() + (input.untilMs ?? 365 * 24 * 60 * 60 * 1_000));
    try {
      const result = await setConsumerPause(ctx.jsm, stream, durable, until, Boolean(runtime.nc.info?.cluster));
      return { paused: result.paused, ...(result.pause_until !== undefined ? { pauseUntil: new Date(result.pause_until) } : {}) };
    } catch (error) {
      if (/consumer not found/i.test(asError(error).message)) {
        throw new NotFoundError(`topic ${config.id}: consumer ${input.consumer} has not been created yet (no process() ran)`);
      }
      throw error;
    }
  };

  const resumeConsumer: Topic<T>["resumeConsumer"] = async (input) => {
    runtime.assertActive();
    assertName(input.consumer, "consumer");
    await ensureReady();
    const ctx = await runtime.context();
    const durable = consumerName(identity, JSON.stringify([input.consumer, input.tenantId ?? DEFAULT_TENANT]));
    try {
      const result = await setConsumerPause(ctx.jsm, stream, durable, new Date(0), Boolean(runtime.nc.info?.cluster));
      return { paused: result.paused };
    } catch (error) {
      if (/consumer not found/i.test(asError(error).message)) {
        throw new NotFoundError(`topic ${config.id}: consumer ${input.consumer} has not been created yet (no process() ran)`);
      }
      throw error;
    }
  };

  const deadLetterSequence = (messageId: string): number => {
    const sequence = Number(messageId);
    if (!Number.isSafeInteger(sequence) || sequence < 1 || String(sequence) !== messageId) {
      throw new SyncUsageError("topic dead letter messageId must be a positive stream sequence");
    }
    return sequence;
  };
  const recoveryFor = (consumer: string, tenantId: string) =>
    [...(recoveries.get(recoveryKey(consumer, tenantId)) ?? [])].find((entry) => entry.available());
  const toDeadLetter = (sequence: number, envelope: Envelope): TopicDeadLetter<T> => {
    const consumer = extString(envelope, "consumer") ?? "";
    const eventId = extString(envelope, "eventId") ?? "";
    const originalSequence = extNumber(envelope, "originalSequence");
    const originalPublishedAt = extString(envelope, "originalPublishedAt");
    const event = originalSequence !== undefined && Number.isSafeInteger(originalSequence) && originalSequence > 0 &&
      originalPublishedAt !== undefined && Number.isFinite(Date.parse(originalPublishedAt)) && eventId !== ""
      ? toEvent({ ...envelope, publishedAt: originalPublishedAt }, originalSequence) : undefined;
    return {
      messageId: String(sequence), eventId, consumer, tenantId: envelope.tenantId,
      data: envelope.data as T, attempts: extNumber(envelope, "attempts") ?? 0,
      failedAt: new Date(envelope.publishedAt), reason: extString(envelope, "reason") ?? "unknown",
      ...(extString(envelope, "error") !== undefined ? { error: extString(envelope, "error") } : {}),
      ...(event !== undefined ? { event } : {}),
      replayAvailable: event !== undefined && recoveryFor(consumer, envelope.tenantId) !== undefined,
    };
  };
  const deadLetters: TopicDeadLetterStore<T> = {
    list: async (options = {}) => {
      await ensureReady();
      const limit = options.limit ?? 100;
      if (!Number.isSafeInteger(limit) || limit < 1 || limit > 1_000) throw new SyncUsageError("topic DLQ limit must be between 1 and 1000");
      const start = options.after === undefined ? 1 : deadLetterSequence(options.after) + 1;
      const ctx = await runtime.context();
      const state = (await ctx.jsm.streams.info(dlqStream)).state;
      if (state.messages === 0 || start > state.last_seq) return [];
      const entries: TopicDeadLetter<T>[] = [];
      for await (const msg of readStreamOrdered(ctx, dlqStream, start, { max_messages: limit, expires: 1_000 })) {
        entries.push(toDeadLetter(msg.seq, decodeEnvelope(msg.data)));
        if (entries.length >= limit) break;
      }
      return entries;
    },
    get: async ({ messageId }) => {
      const sequence = deadLetterSequence(messageId);
      await ensureReady();
      const ctx = await runtime.context();
      const msg = await ctx.jsm.streams.getMessage(dlqStream, { seq: sequence });
      return msg === null ? null : toDeadLetter(msg.seq, decodeEnvelope(msg.data));
    },
    delete: async ({ messageId }) => {
      const sequence = deadLetterSequence(messageId);
      await ensureReady();
      const ctx = await runtime.context();
      return ctx.jsm.streams.deleteMessage(dlqStream, sequence);
    },
    replay: async (input) => {
      runtime.assertActive();
      deadLetterSequence(input.messageId);
      const timeoutMs = input.timeoutMs ?? 30_000;
      if (!Number.isSafeInteger(timeoutMs) || timeoutMs < 1 || timeoutMs > 120_000) throw new SyncUsageError("topic recovery timeoutMs must be between 1 and 120000");
      const initial = await deadLetters.get(input);
      if (initial === null) throw new NotFoundError("topic dead letter not found");
      if (initial.consumer !== input.consumer || initial.tenantId !== input.tenantId) throw new ConflictError("topic dead letter consumer or tenant mismatch");
      const recovery = recoveryFor(input.consumer, input.tenantId);
      if (initial.event === undefined || recovery === undefined) throw new SyncUsageError("topic dead letter has no recoverable original event or active recovery handler");
      const controller = new AbortController();
      const signal = AbortSignal.any([controller.signal, ...(input.signal ? [input.signal] : [])]);
      signal.throwIfAborted();
      const mutex = recoveryMutex();
      const lock = await mutex.acquire({ resource: input.messageId, signal });
      if (lock === null) throw new ConflictError("topic dead letter recovery is already active");
      let timer: ReturnType<typeof setTimeout> | undefined;
      let renewal: ReturnType<typeof setTimeout> | undefined;
      let settled = false;
      const renew = async (): Promise<void> => {
        if (settled) return;
        try {
          if (!await mutex.extend(lock)) {
            controller.abort(new ConflictError("topic recovery lease lost; entry retained"));
            return;
          }
        } catch (error) { controller.abort(error); return; }
        if (!settled) renewal = setTimeout(() => { void renew(); }, 10_000);
      };
      renewal = setTimeout(() => { void renew(); }, 10_000);
      const run = (async () => {
        try {
          const entry = await deadLetters.get(input);
          if (entry === null) throw new NotFoundError("topic dead letter not found");
          signal.throwIfAborted();
          await recovery.run(initial.event!, signal);
          signal.throwIfAborted();
          await deadLetters.delete(input);
          return { messageId: input.messageId, eventId: initial.eventId, consumer: input.consumer, completed: true as const };
        } finally {
          settled = true;
          clearTimeout(timer);
          clearTimeout(renewal);
          await mutex.release(lock).catch(() => {});
        }
      })();
      const aborted = new Promise<never>((_, reject) => {
        const onAbort = () => reject(signal.reason);
        signal.addEventListener("abort", onAbort, { once: true });
        void run.finally(() => signal.removeEventListener("abort", onAbort)).catch(() => {});
        timer = setTimeout(() => controller.abort(new Error("topic recovery timed out; entry retained until handler settles")), timeoutMs);
        if (signal.aborted) onAbort();
      });
      return Promise.race([run, aborted]);
    },
  };

  const hubs = new Map<string, TopicHub<T>>();

  const hub: Topic<T>["hub"] = (hubOptions = {}) => {
    const tenantId = hubOptions.tenantId ?? DEFAULT_TENANT;
    const existing = hubs.get(tenantId);
    if (existing !== undefined) return existing;
    type Sub = {
      buffer: TopicEvent<T>[];
      limit: number;
      lastSeq: number;
      overflowed: boolean;
      failed: Error | null;
      notify: (() => void) | null;
      done: boolean;
    };
    /** One shared follow() run: started by the first subscriber, torn down by the last. */
    type Follower = {
      controller: AbortController;
      /** Sequence the live tail is anchored at; catch-up replays end exactly here. */
      headSeq: number;
      headKnown: Promise<void>;
      failure: Error | null;
    };
    const subs = new Set<Sub>();
    let follower: Follower | null = null;
    let closed = false;

    const wake = (sub: Sub): void => {
      sub.notify?.();
      sub.notify = null;
    };

    const startFollower = (): Follower => {
      const controller = new AbortController();
      const headKnown = Promise.withResolvers<void>();
      const run: Follower = { controller, headSeq: 0, headKnown: headKnown.promise, failure: null };
      (async () => {
        try {
          // The shared tail starts at the current head: history is served per
          // subscriber via replay, never through the live buffer.
          const head = await latestCursor({ tenantId });
          if (head !== null) run.headSeq = parseCursor(identity, head, "cursor");
          headKnown.resolve();
          for await (const event of follow({ tenantId, ...(head !== null ? { after: head } : {}), signal: controller.signal })) {
            run.headSeq = parseCursor(identity, event.cursor, "cursor");
            for (const sub of subs) {
              if (sub.done) continue;
              if (sub.buffer.length >= sub.limit) {
                // Slow subscriber: end it explicitly instead of buffering
                // without bound — it resubscribes from its last cursor.
                sub.overflowed = true;
                wake(sub);
                continue;
              }
              sub.buffer.push(event);
              wake(sub);
            }
          }
        } catch (error) {
          run.failure = asError(error);
          headKnown.resolve();
          for (const sub of subs) {
            sub.failed = run.failure;
            wake(sub);
          }
        } finally {
          // This run is over (failure, teardown, or close): the next subscriber
          // starts a fresh follower instead of waiting on a dead one.
          if (follower === run) follower = null;
          for (const sub of subs) wake(sub);
        }
      })();
      return run;
    };

    const subscribe: TopicHub<T>["subscribe"] = (options = {}) => ({
      [Symbol.asyncIterator]: () => subscriber(options),
    });

    async function* subscriber(options: {
      after?: TopicCursor;
      bufferLimit?: number;
      signal?: AbortSignal;
    }): AsyncGenerator<TopicEvent<T>> {
      runtime.assertNotDraining();
      if (closed) throw new SyncUsageError(`topic ${config.id}: hub for tenant ${tenantId} is closed`);
      if (options.signal?.aborted) return;
      const afterSeq = options.after === undefined ? null : parseCursor(identity, options.after, "after");
      const sub: Sub = {
        buffer: [],
        limit: options.bufferLimit ?? 1_024,
        lastSeq: 0,
        overflowed: false,
        failed: null,
        notify: null,
        done: false,
      };
      // Register BEFORE the catch-up replay so no event can fall between the
      // replay head and the live tail; duplicates are dropped by sequence.
      subs.add(sub);
      const run = follower ?? (follower = startFollower());
      const onAbort = (): void => {
        sub.done = true;
        wake(sub);
      };
      options.signal?.addEventListener("abort", onAbort, { once: true });
      try {
        // Replaying exactly up to the follower's anchor closes the gap a
        // concurrent publish could open between an independent replay head
        // and the tail start.
        await run.headKnown;
        if (sub.failed !== null || run.failure !== null) throw sub.failed ?? run.failure;
        if (closed || sub.done) return;
        // Cursor subscribers own everything up to their cursor; live-only
        // subscribers own everything up to the anchor (buffered for others).
        sub.lastSeq = afterSeq ?? run.headSeq;
        if (afterSeq !== null && afterSeq < run.headSeq) {
          for await (const event of replay({ tenantId, after: options.after!, until: cursorOf(identity, run.headSeq) })) {
            sub.lastSeq = parseCursor(identity, event.cursor, "cursor");
            yield event;
          }
        }
        while (!sub.done) {
          if (sub.failed !== null) throw sub.failed;
          if (closed) return;
          if (sub.overflowed) {
            throw new RetentionGapError(
              cursorOf(identity, sub.lastSeq + 1),
              cursorOf(identity, sub.lastSeq + 1),
              cursorOf(identity, sub.lastSeq),
            );
          }
          const event = sub.buffer.shift();
          if (event === undefined) {
            await new Promise<void>((resolve) => {
              sub.notify = resolve;
            });
            continue;
          }
          const seq = parseCursor(identity, event.cursor, "cursor");
          if (seq <= sub.lastSeq) continue; // replay/live overlap
          sub.lastSeq = seq;
          yield event;
        }
      } finally {
        sub.done = true;
        subs.delete(sub);
        options.signal?.removeEventListener("abort", onAbort);
        // The last subscriber leaving ends the shared follower: an idle hub
        // must not keep a whole-topic consumer alive for the process lifetime.
        if (subs.size === 0 && follower === run) {
          follower = null;
          run.controller.abort();
        }
      }
    }

    const created: TopicHub<T> = {
      subscribe,
      close: () => {
        closed = true;
        if (hubs.get(tenantId) === created) hubs.delete(tenantId);
        follower?.controller.abort();
        follower = null;
        for (const sub of subs) {
          sub.done = true;
          wake(sub);
        }
      },
    };
    hubs.set(tenantId, created);
    return created;
  };

  const cursorSequence: Topic<T>["cursorSequence"] = (cursor) => parseCursor(identity, cursor, "cursor");

  const cursorAt: Topic<T>["cursorAt"] = (sequence) => {
    if (!Number.isSafeInteger(sequence) || sequence < 0) throw new RangeError("sequence must be a non-negative integer");
    return cursorOf(identity, sequence);
  };

  return {
    deadLetters,
    destroy,
    ready: () => ensureReady(),
    publish,
    publishBatch,
    latestCursor,
    head,
    prune,
    live,
    replay,
    follow,
    process,
    hub,
    cursorSequence,
    cursorAt,
    pauseConsumer,
    resumeConsumer,
  };
};

// ==========================
// Broker inventory
// ==========================

/**
 * Topics of this namespace that exist on the broker, read from stream
 * metadata. Never provisions or declares anything. Only the event stream of a
 * topic is listed; its dead-letter stream shares the identity.
 */
export async function* listTopics(
  runtime: SyncRuntime,
  options: { idPrefix?: string; signal?: AbortSignal } = {},
): AsyncGenerator<TopicInventoryEntry> {
  runtime.assertActive();
  const ctx = await runtime.context();
  const nsToken = resourceIdentity(runtime.namespace, "topic", "inventory").subjectNsHash;
  // The server narrows the list to topic event streams of this namespace.
  for await (const info of await ctx.jsm.streams.list(`sync.v6.${nsToken}.topic.*.t.*.event`)) {
    options.signal?.throwIfAborted();
    const metadata = info.config.metadata;
    const id = metadata?.["sync.id"];
    if (
      metadata?.["sync.managed"] !== "true" ||
      metadata["sync.namespace"] !== runtime.namespace ||
      metadata["sync.kind"] !== "topic" ||
      id === undefined ||
      !id.startsWith(options.idPrefix ?? "") ||
      info.config.name !== streamName(resourceIdentity(runtime.namespace, "topic", id))
    ) {
      continue;
    }
    yield {
      id,
      owner: metadata["sync.owner"] ?? "",
      messages: info.state.messages,
      bytes: info.state.bytes,
      maxBytes: info.config.max_bytes,
      replicas: info.config.num_replicas,
      firstSequence: info.state.first_seq,
      lastSequence: info.state.last_seq,
      lastPublishedAt: info.state.messages > 0 ? new Date(info.state.last_ts) : null,
      createdAt: new Date(info.created),
    };
  }
}
