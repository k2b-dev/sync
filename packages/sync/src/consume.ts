import { DeliverPolicy, JetStreamError } from "@nats-io/jetstream";
import type { Consumer, ConsumerMessages, JsMsg } from "@nats-io/jetstream";
import { NoRespondersError } from "@nats-io/nats-core";
import type { EventHub } from "./events.ts";
import { StaleDeliveryError, asError } from "./errors.ts";
import type { ProvisionContext } from "./resources.ts";
import type { WorkerRuntime } from "./worker.ts";

// ==========================
// Transient pull failures
// ==========================

/**
 * A 503 "no responders": a pull status, or a JetStream API request that found
 * no responder. NATS sends it while a new consumer's pull subject is not
 * routed yet or a leader moves. consume() recovers from a pull 503, but
 * fetch() ends with it as an error (#20).
 */
export const isNoResponders = (error: unknown): boolean => {
  for (let cause: unknown = error; cause instanceof Error; cause = cause.cause) {
    if (cause instanceof NoRespondersError) return true;
    if (cause instanceof JetStreamError && "code" in cause && cause.code === 503) return true;
  }
  return false;
};

/**
 * Read a stream from startSeq through short-lived ordered consumers until
 * the last pending message or an empty fetch. After a 503 while creating the
 * consumer or pulling, continue after the last yielded message in a new
 * consumer, backing off from 25 ms to 250 ms; fail only when no message
 * arrived for one NATS API timeout. Breaking out of the loop deletes the
 * consumer.
 */
export async function* readStreamOrdered(
  ctx: Pick<ProvisionContext, "js" | "jsm">,
  stream: string,
  startSeq: number,
  fetch: { max_messages: number; expires: number },
): AsyncGenerator<JsMsg> {
  let next = startSeq;
  let retryUntil: number | undefined;
  let delayMs = 25;
  for (;;) {
    let consumer: Consumer | undefined;
    try {
      consumer = await ctx.js.consumers.get(stream, { deliver_policy: DeliverPolicy.StartSequence, opt_start_seq: next });
      for (;;) {
        const batch = await consumer.fetch(fetch);
        let delivered = 0;
        try {
          for await (const msg of batch) {
            delivered += 1;
            next = msg.seq + 1;
            retryUntil = undefined;
            delayMs = 25;
            yield msg;
            if (msg.info.pending === 0) return;
          }
        } finally { batch.stop(); }
        // Also covers entries deleted after the caller read stream state.
        if (delivered === 0) return;
      }
    } catch (error) {
      if (!isNoResponders(error)) throw error;
      const now = performance.now();
      retryUntil ??= now + (ctx.jsm.getOptions().timeout ?? 5_000);
      if (now + delayMs >= retryUntil) throw error;
    } finally {
      await consumer?.delete().catch(() => {});
    }
    await Bun.sleep(delayMs);
    delayMs = Math.min(delayMs * 2, 250);
  }
}

// ==========================
// Shared pull loop
// ==========================

/** Longest wait for the server to confirm the end of a pull. */
const END_PULL_TIMEOUT_MS = 1_000;
/** A pull is this old before it ends, so that work that was already waiting has arrived. */
const PULL_SETTLE_MS = 250;

/**
 * End a pull without losing what is already on its way. stop() drops the
 * subscription at once, and with it every delivery that is still in flight.
 * A drained subscription takes those in until the server has confirmed the
 * unsubscribe, and then ends the iterator. The server itself takes back,
 * uncounted, what it had not sent by then.
 *
 * In a cluster the unsubscribe takes a moment from the client's node to the
 * consumer's leader. What the leader sends in that moment is dropped between
 * the nodes, and only ackWait brings it back; NATS cannot cancel a pull. Work
 * that was waiting when the pull began would hit that moment most often, so a
 * young pull first gets time to receive it. What remains is a message that is
 * published within about a millisecond of the stop.
 */
const endPull = (batch: ConsumerMessages): void => {
  const sub = "sub" in batch ? batch.sub : undefined;
  if (typeof sub !== "object" || sub === null || !("drain" in sub) || typeof sub.drain !== "function") {
    batch.stop();
    return;
  }
  // Bounded: no confirmation arrives while disconnected.
  const timer = setTimeout(() => batch.stop(), END_PULL_TIMEOUT_MS);
  Promise.resolve(sub.drain()).catch(() => batch.stop());
  void batch.closed().finally(() => clearTimeout(timer));
};

/** End a pull for a stop. `pulledAt` is the performance.now() of the fetch. */
const endSettledPull = (batch: ConsumerMessages, pulledAt: number): void => {
  const timer = setTimeout(() => endPull(batch), Math.max(0, pulledAt + PULL_SETTLE_MS - performance.now()));
  void batch.closed().finally(() => clearTimeout(timer));
};

/**
 * Pulls messages for exactly the currently free local handler slots. Slots are
 * reserved before each fetch so several loops sharing one worker runtime
 * (partitions, schedules) can never oversubscribe `concurrency`, and unclaimed
 * work stays on the server for other pods. A stopping worker therefore has a
 * slot for everything it still receives, and handles it like any other work.
 */
export const runPullLoop = async (
  wr: WorkerRuntime,
  getConsumer: () => Promise<Consumer | null>,
  onMessage: (msg: JsMsg, signal: AbortSignal) => Promise<void>,
  options: {
    events: EventHub;
    resource: string;
    shouldStop?: () => boolean;
    /**
     * Upper bound per fetch. Loops over MaxAckPending=1 consumers (partitions,
     * schedules) use 1 so one loop can never hog the shared slot pool while
     * long-polling its own subject.
     */
    maxBatch?: number;
    /**
     * Fetch long-poll duration. Contending 1-slot loops use a short poll so a
     * reserved slot rotates to other partitions quickly when idle. Minimum
     * 1000 (NATS). Default 5000.
     */
    pollExpiresMs?: number;
  },
): Promise<void> => {
  // One stop hook for the loop's lifetime; re-pointed at the current batch.
  let currentBatch: ConsumerMessages | null = null;
  let pulledAt = 0;
  wr.stopped.then(() => {
    if (currentBatch !== null) endSettledPull(currentBatch, pulledAt);
  });
  // After a reconnect the client asks for the full number again, although a
  // part has arrived: more than there are slots. End the pull before that; the
  // next one asks for the slots that are free.
  const onReconnect = (): void => {
    if (currentBatch !== null) endPull(currentBatch);
  };

  while (!wr.stopping && !(options.shouldStop?.() ?? false)) {
    const granted = wr.reserve(Math.min(wr.freeSlots(), options.maxBatch ?? Number.POSITIVE_INFINITY));
    if (granted <= 0) {
      await wr.waitForSlot();
      continue;
    }
    let started = 0;
    try {
      const consumer = await getConsumer();
      if (consumer === null) {
        // A schedule can be absent on the broker while its handler remains
        // registered on another replica. Rotate slots like an empty poll,
        // without reporting expected absence as a transport failure.
        await Promise.race([Bun.sleep(options.pollExpiresMs ?? 5_000), wr.stopped]);
      } else if (!wr.stopping) {
        const batch = await consumer.fetch({ max_messages: granted, expires: Math.max(options.pollExpiresMs ?? 5_000, 1_000) });
        currentBatch = batch;
        pulledAt = performance.now();
        wr.reconnectHooks.add(onReconnect);
        // stop() may have fired while the fetch call was in flight — the
        // one-shot stop hook saw currentBatch === null then.
        if (wr.stopping) endSettledPull(batch, pulledAt);
        for await (const msg of batch) {
          if (wr.aborting) break; // comes back after ackWait
          started += 1;
          wr.track(
            (signal) =>
              onMessage(msg, signal).catch((error) => {
                // Settlement code itself failed (e.g. claim store unavailable):
                // surface it and hand the delivery back with a short backoff
                // instead of holding it silently until ackWait or redelivering
                // in a hot loop. nak() is a no-op after an ack.
                options.events.emit({
                  type: "handler_error",
                  resource: options.resource,
                  error: `delivery ${msg.seq}: ${asError(error).message}`,
                });
                msg.nak(1_000);
              }),
            { fromReservation: true },
          );
          if (started === granted) break; // only a safeguard: no surplus arrives, see onReconnect
        }
      }
    } catch (error) {
      if (wr.stopping) return;
      options.events.emit({
        type: "handler_error",
        resource: options.resource,
        error: `pull loop: ${asError(error).message}`,
      });
      // Transient transport/consumer failure: back off briefly and retry.
      await Promise.race([Bun.sleep(1_000), wr.stopped]);
    } finally {
      currentBatch = null;
      wr.reconnectHooks.delete(onReconnect);
      wr.releaseReserved(granted - started);
    }
    if (started === 0) {
      // Fairness: an empty poll must not synchronously re-grab the freed slot
      // before contending loops (other partitions/schedules) get to run.
      await Promise.race([Bun.sleep(10 + Math.floor(Math.random() * 40)), wr.stopped]);
    }
  }
};

// ==========================
// Confirmed settlement helpers
// ==========================

/** Confirmed ack; throws StaleDeliveryError when NATS no longer accepts the token. */
export const confirmedAck = async (msg: JsMsg, resource: string): Promise<void> => {
  try {
    const accepted = await msg.ackAck();
    if (!accepted) throw new StaleDeliveryError(`${resource}: delivery ${msg.seq} was already settled or expired`);
  } catch (error) {
    if (error instanceof StaleDeliveryError) throw error;
    throw new StaleDeliveryError(`${resource}: ack for delivery ${msg.seq} failed: ${asError(error).message}`);
  }
};

/**
 * Settle a successful handler run. An ack that cannot be confirmed means the
 * delivery was superseded (redelivered elsewhere or the consumer changed) —
 * that is at-least-once noise, never a handler failure: it must not trigger
 * retry policies or dead-lettering for work that completed.
 */
export const settleSuccess = async (
  msg: JsMsg,
  resource: string,
  events: EventHub,
  kind: string,
): Promise<void> => {
  try {
    await confirmedAck(msg, resource);
  } catch (error) {
    events.emit({
      type: "redelivery",
      resource,
      kind,
      detail: { stale: true },
      error: asError(error).message,
    });
  }
};

// ==========================
// Per-run lifecycle events
// ==========================

export type SettleStatus = "success" | "retry" | "dead_letter";

/** Bracket a handler run with started/settled events (status + durationMs). */
export const emitRun = (
  events: EventHub,
  resource: string,
  kind: string,
  detail: { id: string; key?: string; attempt: number },
): ((status: SettleStatus) => void) => {
  events.emit({ type: "handler_started", resource, kind, detail: { ...detail } });
  const startedAt = Date.now();
  return (status) => {
    events.emit({
      type: "handler_settled",
      resource,
      kind,
      detail: { ...detail, status, durationMs: Date.now() - startedAt },
    });
  };
};
