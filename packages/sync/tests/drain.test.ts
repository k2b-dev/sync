import { afterAll, beforeAll, describe, expect, test } from "bun:test";
import { jetstreamManager } from "@nats-io/jetstream";
import type { NatsConnection } from "@nats-io/nats-core";
import { createSync } from "../src/sync.ts";
import { connectToCluster } from "./cluster.ts";
import { cleanupNamespaces, testNamespace, waitFor } from "./helpers.ts";

const namespace = testNamespace();
let nc: NatsConnection;

beforeAll(async () => { nc = await connectToCluster({ name: "drain" }); });
afterAll(async () => {
  try { await cleanupNamespaces(nc, [namespace]); }
  finally { await nc.close(); }
});

const instance = () => createSync({ connection: nc, namespace, application: "tests" });

describe("sync.drain() and calls to existing resources", () => {
  for (const coalesce of [true, false]) {
    test(`a running handler can send, lock and resubmit (coalesce: ${coalesce})`, async () => {
      const sync = instance();
      const suffix = coalesce ? "coalesced" : "plain";
      // One attempt only: a refused call would dead-letter the job.
      const job = sync.job<number>({ id: `running-${suffix}`, delivery: { maxAttempts: 1 } });
      const queue = sync.queue<string>({ id: `sent-${suffix}` });
      const mutex = sync.mutex({ id: `lock-${suffix}` });
      await sync.ready();
      const entered = Promise.withResolvers<void>();
      const release = Promise.withResolvers<void>();
      await job.process({}, async (context) => {
        entered.resolve();
        await release.promise;
        await queue.send({ data: "from the handler" });
        expect(await mutex.withLock({ resource: "r" }, async () => "locked")).toBe("locked");
        context.resubmit({ input: 2 });
      });
      await job.submit({ key: "k", input: 1, coalesce });
      await entered.promise;
      const drained = sync.drain({ timeoutMs: 10_000 });
      expect(sync.health().state).toBe("draining");
      release.resolve();
      expect(await drained).toEqual({ completed: 1, aborted: 0, timedOut: false });

      const later = instance();
      try {
        const inputs: number[] = [];
        const sent: string[] = [];
        const laterJob = later.job<number>({ id: `running-${suffix}`, delivery: { maxAttempts: 1 } });
        await laterJob.process({}, async ({ input }) => { inputs.push(input); });
        await later.queue<string>({ id: `sent-${suffix}` }).process({}, async ({ data }) => { sent.push(data); });
        await waitFor(() => inputs.length > 0 && sent.length > 0);
        expect({ inputs, sent }).toEqual({ inputs: [2], sent: ["from the handler"] });
        expect(await laterJob.deadLetters.list()).toEqual([]);
      } finally { await later.drain(); }
    }, 30_000);
  }

  test("workers, readers, declarations and ready() are refused as soon as drain begins", async () => {
    const sync = instance();
    const queue = sync.queue<number>({ id: "busy" });
    const idle = sync.queue<number>({ id: "idle" });
    const others = {
      job: sync.job<number>({ id: "idle" }),
      topic: sync.topic<number>({ id: "idle", retention: { maxAgeMs: 3_600_000, maxBytes: 1024 ** 2 } }),
      scheduler: sync.scheduler({ id: "idle" }),
      pump: sync.pump<number, number, { key: string }>({
        id: "idle", pull: async () => ({ items: [], nextCursor: null }), dispatch: async () => {},
      }),
    };
    await sync.ready();
    const jsm = await jetstreamManager(nc);
    const consumers = async (): Promise<number> => {
      let count = 0;
      for await (const { config, state } of jsm.streams.list()) {
        if (config.metadata?.["sync.namespace"] === namespace && config.metadata["sync.id"] === "idle") count += state.consumer_count;
      }
      return count;
    };
    const entered = Promise.withResolvers<void>();
    const release = Promise.withResolvers<void>();
    await queue.process({}, async () => { entered.resolve(); await release.promise; });
    await queue.send({ data: 1 });
    await entered.promise;
    const drained = sync.drain({ timeoutMs: 10_000 });
    try {
      await expect(idle.process({}, async () => {})).rejects.toThrow("draining");
      await expect(others.job.process({}, async () => {})).rejects.toThrow("draining");
      await expect(others.topic.process({ consumer: "c" }, async () => {})).rejects.toThrow("draining");
      await expect(others.scheduler.process()).rejects.toThrow("draining");
      await expect(others.pump.process()).rejects.toThrow("draining");
      await expect(idle.reader()).rejects.toThrow("draining");
      await expect(sync.ready()).rejects.toThrow("draining");
      expect(() => sync.queue({ id: "new" })).toThrow("draining");
      expect(await consumers()).toBe(0);
      // The rule is about the process, not about who calls.
      await idle.send({ data: 1 });
    } finally { release.resolve(); }
    await drained;
    await expect(idle.send({ data: 2 })).rejects.toThrow("stopped");
  }, 30_000);

  test("without a worker, drain refuses calls at once", async () => {
    const sync = instance();
    const queue = sync.queue<number>({ id: "no-worker" });
    await sync.ready();
    const drained = sync.drain();
    await expect(queue.send({ data: 1 })).rejects.toThrow("draining");
    await drained;
  }, 30_000);

  test("a handler that ignores its abort is refused once drain has given up", async () => {
    const sync = instance();
    const queue = sync.queue<number>({ id: "stubborn" });
    const target = sync.queue<number>({ id: "stubborn-target" });
    await sync.ready();
    const entered = Promise.withResolvers<void>();
    const release = Promise.withResolvers<void>();
    const late = Promise.withResolvers<unknown>();
    await queue.process({}, async () => {
      entered.resolve();
      await release.promise;
      late.resolve(await target.send({ data: 1 }).catch((error: unknown) => error));
    });
    await queue.send({ data: 1 });
    await entered.promise;
    expect(await sync.drain({ timeoutMs: 50 })).toEqual({ completed: 0, aborted: 1, timedOut: true });
    release.resolve();
    expect(await late.promise).toMatchObject({ message: expect.stringContaining("stopped") });
  }, 30_000);
});
