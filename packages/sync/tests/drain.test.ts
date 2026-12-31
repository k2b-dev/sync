import { afterAll, beforeAll, describe, expect, spyOn, test } from "bun:test";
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

  test("live subscriptions are refused as soon as drain begins, one-time reads are not", async () => {
    const sync = instance();
    const queue = sync.queue<number>({ id: "busy-reads" });
    const topic = sync.topic<number>({ id: "reads", retention: { maxAgeMs: 3_600_000, maxBytes: 1024 ** 2 } });
    const ephemeral = sync.ephemeral<number>({ id: "reads", ttlMs: 60_000 });
    const objects = sync.objectStore({ id: "reads", retention: { maxAgeMs: 3_600_000, maxBytes: 1024 ** 2 }, maxObjectBytes: 1024 });
    await sync.ready();
    await topic.publish({ data: 1 });
    const entered = Promise.withResolvers<void>();
    const release = Promise.withResolvers<void>();
    await queue.process({}, async () => { entered.resolve(); await release.promise; });
    await queue.send({ data: 1 });
    await entered.promise;
    const drained = sync.drain({ timeoutMs: 10_000 });
    const signal = AbortSignal.timeout(2_000);
    try {
      const subscriptions: Record<string, AsyncIterable<unknown>> = {
        live: topic.live({ signal }),
        follow: topic.follow({ signal }),
        hub: topic.hub().subscribe({ signal }),
        ephemeral: ephemeral.watch({ signal }),
        objects: objects.watch({ signal }),
      };
      const refused: Record<string, string> = {};
      await Promise.all(Object.entries(subscriptions).map(async ([name, events]) => {
        try {
          for await (const _ of events) break;
          refused[name] = "not refused";
        } catch (error) { refused[name] = error instanceof Error ? error.name : String(error); }
      }));
      expect(refused).toEqual(Object.fromEntries(Object.keys(subscriptions).map((name) => [name, "SyncLifecycleError"])));

      const replayed: number[] = [];
      for await (const { data } of topic.replay()) replayed.push(data);
      expect(replayed).toEqual([1]);
      expect((await ephemeral.snapshot()).entries).toEqual([]);
      for await (const _ of objects.list()) throw new Error("the store is empty");
    } finally { release.resolve(); }
    await drained;
  }, 30_000);

  test("without a worker, drain refuses calls at once", async () => {
    const sync = instance();
    const queue = sync.queue<number>({ id: "no-worker" });
    await sync.ready();
    const drained = sync.drain();
    await expect(queue.send({ data: 1 })).rejects.toThrow("draining");
    await drained;
  }, 30_000);

  test("an aborted handler is refused at the moment of its abort", async () => {
    const sync = instance();
    const queue = sync.queue<number>({ id: "aborted" });
    const target = sync.queue<number>({ id: "aborted-target" });
    await sync.ready();
    const entered = Promise.withResolvers<void>();
    let state: string | undefined;
    let answer: unknown;
    await queue.process({}, async ({ signal }) => {
      entered.resolve();
      await new Promise<void>((resolve) => { signal.addEventListener("abort", () => resolve(), { once: true }); });
      state = sync.health().state;
      answer = await target.send({ data: 1 }).catch((error: unknown) => error);
    });
    await queue.send({ data: 1 });
    await entered.promise;
    await sync.drain({ timeoutMs: 50 });
    expect(state).toBe("draining");
    expect(answer).toMatchObject({ name: "SyncLifecycleError" });
  }, 30_000);

  test("workers that reach the same deadline are all refused from the first abort on", async () => {
    const sync = instance();
    const queues = ["first", "second"].map((id) => sync.queue<number>({ id: `deadline-${id}` }));
    const target = sync.queue<number>({ id: "deadline-target" });
    await sync.ready();
    const answers: unknown[] = [];
    await Promise.all(queues.map(async (queue) => {
      const entered = Promise.withResolvers<void>();
      await queue.process({}, async ({ signal }) => {
        entered.resolve();
        await new Promise<void>((resolve) => { signal.addEventListener("abort", () => resolve(), { once: true }); });
        answers.push(await target.send({ data: 1 }).then(() => "sent", (error: unknown) => error));
      });
      await queue.send({ data: 1 });
      await entered.promise;
    }));
    expect((await sync.drain({ timeoutMs: 100 })).timedOut).toBe(true);
    expect(answers).toMatchObject([{ name: "SyncLifecycleError" }, { name: "SyncLifecycleError" }]);
  }, 30_000);

  for (const timeouts of [[50, 10_000], [10_000, 50]]) {
    test(`two drains at once keep the earlier deadline (${timeouts.join(", then ")} ms)`, async () => {
      const sync = instance();
      const queue = sync.queue<number>({ id: `twice-${timeouts[0]}` });
      const target = sync.queue<number>({ id: "twice-target" });
      await sync.ready();
      const entered = Promise.withResolvers<void>();
      let answer: unknown;
      await queue.process({}, async ({ signal }) => {
        entered.resolve();
        await new Promise<void>((resolve) => { signal.addEventListener("abort", () => resolve(), { once: true }); });
        answer = await target.send({ data: 1 }).then(() => "sent", (error: unknown) => error);
      });
      await queue.send({ data: 1 });
      await entered.promise;
      const results = await Promise.all(timeouts.map((timeoutMs) => sync.drain({ timeoutMs })));
      expect(results.map(({ timedOut }) => timedOut)).toEqual([true, true]);
      expect(answer).toMatchObject({ name: "SyncLifecycleError" });
    }, 30_000);
  }

  test("a worker's own drain that gave up on an open pull is no timeout of sync.drain()", async () => {
    const sync = instance();
    const worker = await sync.queue<number>({ id: "own-drain" }).process({}, async () => {});
    const own = worker.drain({ timeoutMs: 0 }); // gives up at once on the slot reserved for the pull
    expect(await sync.drain({ timeoutMs: 10_000 })).toEqual({ completed: 0, aborted: 0, timedOut: false });
    await own;
  }, 30_000);

  test("a drain with nothing to wait for has not timed out, even with timeoutMs 0", async () => {
    const sync = instance();
    await sync.ready();
    const clock = spyOn(Date, "now").mockReturnValue(Date.now());
    try { expect((await sync.drain({ timeoutMs: 0 })).timedOut).toBe(false); }
    finally { clock.mockRestore(); }
  }, 30_000);

  test("drain reports a timeout even if the aborted handler settles at once", async () => {
    const sync = instance();
    const queue = sync.queue<number>({ id: "settles-at-once" });
    const entered = Promise.withResolvers<void>();
    await queue.process({}, async ({ signal }) => {
      entered.resolve();
      await new Promise<void>((resolve) => { signal.addEventListener("abort", () => resolve(), { once: true }); });
      throw new Error("aborted");
    });
    await queue.send({ data: 1 });
    await entered.promise;
    // The clock stands still at the deadline, as if everything after it took no time.
    const begin = Date.now();
    const clock = spyOn(Date, "now").mockReturnValue(begin);
    try {
      const drained = sync.drain({ timeoutMs: 50 });
      clock.mockReturnValue(begin + 50);
      expect((await drained).timedOut).toBe(true);
    } finally { clock.mockRestore(); }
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
