import { afterAll, beforeAll, describe, expect, test } from "bun:test";
import { connect as tcpConnect, createServer } from "node:net";
import type { AddressInfo, Socket } from "node:net";
import { jetstreamManager } from "@nats-io/jetstream";
import type { NatsConnection } from "@nats-io/nats-core";
import { createSync } from "../src/sync.ts";
import type { Sync } from "../src/sync.ts";
import type { DrainResult } from "../src/runtime.ts";
import type { ProcessOptions, Worker } from "../src/worker.ts";
import { connectToCluster } from "./cluster.ts";
import { cleanupNamespaces, testNamespace, waitFor } from "./helpers.ts";

// A stopping worker handles everything it still receives (k2b-dev/cloud#7446).
// Every ackWait here is far beyond the test timeout, so a message that it
// drops is never seen again.
const ACK_WAIT_MS = 300_000;

const namespace = testNamespace();
let nc: NatsConnection;
let sync: Sync;

beforeAll(async () => {
  nc = await connectToCluster({ name: "stop-received" });
  sync = createSync({ connection: nc, namespace, application: "tests" });
});

afterAll(async () => {
  try { await sync.drain({ timeoutMs: 2_000 }); }
  finally {
    try { await cleanupNamespaces(nc, [namespace]); }
    finally { await nc.close(); }
  }
});

/**
 * A TCP proxy in front of one node. While it holds, everything the server
 * sends stays "on the wire": sent by the server, not received by the client.
 */
const holdingProxy = async () => {
  const node = new URL(process.env.SYNC_TEST_SERVERS?.split(",")[0] ?? "nats://127.0.0.1:14222");
  const sockets = new Set<Socket>();
  let held: Buffer[] | null = null;
  let armed = false;
  let unsubscribed = false;
  let client: Socket | undefined;
  let gate: PromiseWithResolvers<void> | null = null;
  const server = createServer(async (downstream) => {
    downstream.on("error", () => {});
    await gate?.promise;
    const upstream = tcpConnect(Number(node.port), node.hostname);
    client = downstream;
    for (const socket of [downstream, upstream]) {
      sockets.add(socket);
      socket.on("error", () => {});
      socket.on("close", () => { downstream.destroy(); upstream.destroy(); });
    }
    downstream.pipe(upstream);
    downstream.on("data", (data) => { if (data.includes("UNSUB ")) unsubscribed = true; });
    upstream.on("data", (data) => {
      // A JetStream delivery carries its ack subject as reply.
      if (armed && held === null && data.includes("$JS.ACK.")) { held = []; unsubscribed = false; }
      if (held === null) downstream.write(data); else held.push(data);
    });
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  return {
    url: `nats://127.0.0.1:${(server.address() as AddressInfo).port}`,
    hold: () => { held ??= []; unsubscribed = false; },
    /** Break the connection. The next one gets through only after restore(). */
    cut: () => {
      gate = Promise.withResolvers();
      unsubscribed = false;
      for (const socket of sockets) socket.destroy();
      sockets.clear();
    },
    restore: () => { gate?.resolve(); gate = null; },
    /** Hold from the first delivery on. */
    holdFromDelivery: () => { armed = true; },
    holds: () => held !== null,
    /** Whether the client has ended its pull since it was held or cut. */
    sawUnsubscribe: () => unsubscribed,
    release: () => {
      for (const data of held ?? []) client?.write(data);
      held = null;
      armed = false;
    },
    close: () => {
      gate?.resolve();
      for (const socket of sockets) socket.destroy();
      server.close();
    },
  };
};

type Moment = "received" | "on the wire";

/**
 * Run a worker on its own connection and stop it exactly when it has a
 * delivery it has not begun. Returns after drain, flush, and close, like an
 * application that shuts down.
 */
const stopAt = async (
  moment: Moment,
  start: (sync: Sync, options: ProcessOptions) => Promise<Worker>,
  timeoutMs = 10_000,
): Promise<DrainResult> => {
  const proxy = await holdingProxy();
  const connection = await connectToCluster({ name: "stopping-worker", servers: [proxy.url] });
  const stop = new AbortController();
  try {
    if (moment === "received") {
      // Stop in the same tick in which the client hands the delivery over.
      onDelivery(connection, () => {}, () => stop.abort());
    } else {
      proxy.holdFromDelivery();
    }
    const stopping = createSync({ connection, namespace, application: "tests" });
    await start(stopping, { signal: stop.signal });
    if (moment === "on the wire") {
      await waitFor(proxy.holds);
      stop.abort();
    }
    await waitFor(() => stop.signal.aborted);
    const drained = stopping.drain({ timeoutMs });
    if (moment === "on the wire") {
      // The client has ended its pull before the delivery reaches it.
      await waitFor(proxy.sawUnsubscribe);
      proxy.release();
    }
    const result = await drained;
    await connection.drain();
    return result;
  } finally {
    await connection.close();
    proxy.close();
  }
};

/** Runs hooks around the moment in which the client hands a JetStream delivery to its subscriber. */
const onDelivery = (connection: NatsConnection, before: () => void, after: () => void): void => {
  const subscribe = connection.subscribe.bind(connection);
  connection.subscribe = (subject, options) => {
    const callback = options?.callback;
    if (callback === undefined) return subscribe(subject, options);
    return subscribe(subject, {
      ...options,
      callback: (error, msg) => {
        const delivery = msg.reply?.startsWith("$JS.ACK.") === true;
        if (delivery) before();
        callback(error, msg);
        if (delivery) after();
      },
    });
  };
};

/** Work of the resource that is waiting or not acknowledged. */
const openWork = async (id: string): Promise<number> => {
  const jsm = await jetstreamManager(nc);
  let open = 0;
  for await (const { config } of jsm.streams.list()) {
    if (config.metadata?.["sync.namespace"] !== namespace || config.metadata["sync.id"] !== id) continue;
    for await (const consumer of jsm.consumers.list(config.name)) open += consumer.num_pending + consumer.num_ack_pending;
  }
  return open;
};

type Run = { attempt?: number };
type Subject = {
  submit: (sync: Sync) => Promise<unknown>;
  process: (sync: Sync, options: ProcessOptions, runs: Run[]) => Promise<Worker>;
  /** Dead letters or failures of the work. */
  failures: (sync: Sync) => Promise<number>;
};

const delivery = { ackWaitMs: ACK_WAIT_MS, maxAttempts: 1 };
const subjects: Record<string, (id: string) => Subject> = {
  queue: (id) => {
    const queue = (s: Sync) => s.queue<number>({ id, delivery });
    return {
      submit: (s) => queue(s).send({ data: 1 }),
      process: (s, options, runs) => queue(s).process(options, async ({ attempt }) => { runs.push({ attempt }); }),
      failures: async (s) => (await queue(s).deadLetters.list()).length,
    };
  },
  "partitioned queue": (id) => {
    const queue = (s: Sync) => s.queue<number>({ id, delivery, ordering: { mode: "partitioned", partitions: 1 } });
    return {
      submit: (s) => queue(s).send({ data: 1, orderingKey: "a" }),
      process: (s, options, runs) => queue(s).process(options, async ({ attempt }) => { runs.push({ attempt }); }),
      failures: async (s) => (await queue(s).deadLetters.list()).length,
    };
  },
  "coalesced job": (id) => {
    const job = (s: Sync) => s.job<number>({ id, delivery });
    return {
      submit: (s) => job(s).submit({ key: "k", input: 1, coalesce: true }),
      process: (s, options, runs) => job(s).process(options, async ({ attempt }) => { runs.push({ attempt }); }),
      failures: async (s) => (await job(s).deadLetters.list()).length,
    };
  },
  topic: (id) => {
    const topic = (s: Sync) => s.topic<number>({ id, retention: { maxAgeMs: 3_600_000, maxBytes: 1024 ** 2 } });
    return {
      submit: (s) => topic(s).publish({ data: 1 }),
      process: (s, options, runs) =>
        topic(s).process({ ...options, consumer: "c", delivery }, async ({ attempt }) => { runs.push({ attempt }); }),
      failures: async (s) => (await topic(s).deadLetters.list()).length,
    };
  },
  scheduler: (id) => {
    const scheduler = async (s: Sync, runs: Run[]) => {
      const handle = s.scheduler({ id, delivery });
      await handle.create({ id: "task", cron: "0 0 1 1 *", process: async ({ attempt }) => { runs.push({ attempt }); } });
      return handle;
    };
    return {
      submit: async (s) => (await scheduler(s, [])).runNow({ id: "task", requestId: "r" }),
      process: async (s, options, runs) => (await scheduler(s, runs)).process(options),
      failures: async (s) => (await s.scheduler({ id, delivery }).get({ id: "task" }))!.failureCount,
    };
  },
  pump: (id) => {
    const pump = (s: Sync, runs: Run[] = []) => s.pump<number, number, { key: string }>({
      id,
      leaseMs: ACK_WAIT_MS,
      pull: async () => ({ items: [{ key: "item" }], nextCursor: null }),
      dispatch: async () => { runs.push({}); },
    });
    return {
      submit: (s) => pump(s).start({ key: "run", input: 1 }),
      process: (s, options, runs) => pump(s, runs).process(options),
      failures: async (s) => (await pump(s).get({ key: "run" }))!.status === "completed" ? 0 : 1,
    };
  },
};

describe("a worker that stops with a delivery it has not begun", () => {
  for (const [name, create] of Object.entries(subjects)) {
    for (const moment of ["received", "on the wire"] as const) {
      test(`${name}, ${moment}: runs it once before drain ends`, async () => {
        const id = `${name}-${moment}`.replaceAll(" ", "-");
        const subject = create(id);
        await subject.submit(sync);
        const runs: Run[] = [];
        const result = await stopAt(moment, (stopping, options) => subject.process(stopping, options, runs));
        expect(runs).toEqual([name === "pump" ? {} : { attempt: 1 }]);
        expect(result).toMatchObject({ aborted: 0, timedOut: false });
        expect(await subject.failures(sync)).toBe(0);

        const again: Run[] = [];
        const next = await subject.process(sync, {}, again);
        try {
          await waitFor(async () => (await openWork(id)) === 0);
          expect(again).toEqual([]);
        } finally { await next.drain(); }
      }, 30_000);
    }
  }

  test("two workers that stop together each run their own", async () => {
    const config = { id: "together", delivery };
    const queue = sync.queue<number>(config);
    await queue.sendBatch([1, 2].map((data) => ({ data })));
    const runs: number[] = [];
    await Promise.all([1, 2].map(() => stopAt("on the wire", (stopping, options) =>
      stopping.queue<number>(config).process(options, async ({ data, attempt }) => {
        expect(attempt).toBe(1);
        runs.push(data);
      }))));
    expect(runs.toSorted()).toEqual([1, 2]);
    expect(await queue.deadLetters.list()).toEqual([]);
    expect(await openWork(config.id)).toBe(0);
  }, 30_000);

  for (const begins of ["before the stop", "while stopping"]) {
    test(`a handler that begins ${begins} and outlives drain is aborted and counts as one attempt`, async () => {
      const config = { id: `outlives-${begins.replaceAll(" ", "-")}`, delivery: { ackWaitMs: ACK_WAIT_MS, maxAttempts: 2 } };
      const queue = sync.queue<number>(config);
      await queue.send({ data: 1 });
      const attempts: number[] = [];
      const begun = Promise.withResolvers<void>();
      const untilAborted = async ({ attempt, signal }: { attempt: number; signal: AbortSignal }): Promise<void> => {
        attempts.push(attempt);
        begun.resolve();
        await new Promise<void>((resolve) => { signal.addEventListener("abort", () => resolve(), { once: true }); });
        throw new Error("aborted");
      };
      let result: DrainResult;
      if (begins === "while stopping") {
        result = await stopAt("on the wire", (stopping, options) => stopping.queue<number>(config).process(options, untilAborted), 1_500);
      } else {
        const stopping = createSync({ connection: nc, namespace, application: "tests" });
        await stopping.queue<number>(config).process({}, untilAborted);
        await begun.promise;
        result = await stopping.drain({ timeoutMs: 200 });
      }
      expect(attempts).toEqual([1]);
      expect(result.timedOut).toBe(true);
      const next = await queue.process({}, async ({ attempt }) => { attempts.push(attempt); });
      try {
        await waitFor(() => attempts.length === 2);
        expect(attempts).toEqual([1, 2]);
        expect(await queue.deadLetters.list()).toEqual([]);
      } finally { await next.drain(); }
    }, 30_000);
  }

  test("a delivery that arrives after drain has aborted starts no handler", async () => {
    const config = { id: "too-late", delivery };
    await sync.queue<number>(config).send({ data: 1 });
    const runs: number[] = [];
    // Drain gives up after 1 ms; the delivery arrives when the pull has ended, about 250 ms later.
    const result = await stopAt("on the wire", (stopping, options) =>
      stopping.queue<number>(config).process(options, async ({ data }) => { runs.push(data); }), 1);
    expect(result).toEqual({ completed: 0, aborted: 0, timedOut: true });
    expect(runs).toEqual([]);
    expect(await openWork(config.id)).toBe(1);
  }, 30_000);

  for (const name of ["coalesced job", "scheduler"]) {
    test(`${name}: starts no handler when drain gives up during the lookup before it`, async () => {
      const subject = subjects[name]!(`lookup-${name}`.replaceAll(" ", "-"));
      await subject.submit(sync);
      const proxy = await holdingProxy();
      const connection = await connectToCluster({ name: "stopping-worker", servers: [proxy.url] });
      const runs: Run[] = [];
      try {
        const delivered = Promise.withResolvers<void>();
        // The delivery arrives, but no answer to the lookups that follow it.
        onDelivery(connection, proxy.hold, delivered.resolve);
        const stopping = createSync({ connection, namespace, application: "tests" });
        const worker = await subject.process(stopping, {}, runs);
        await delivered.promise;
        await stopping.drain({ timeoutMs: 1 });
        expect(worker.active).toBe(1); // the lookup is still open
        proxy.release();
        await waitFor(() => worker.active === 0);
        expect(runs).toEqual([]);
      } finally {
        await connection.close();
        proxy.close();
      }
    }, 30_000);
  }

  test("the order per key stays", async () => {
    const config = { id: "ordered", delivery, ordering: { mode: "partitioned" as const, partitions: 1 } };
    const queue = sync.queue<number>(config);
    for (const data of [1, 2, 3]) await queue.send({ data, orderingKey: "a" });
    const seen: number[] = [];
    await stopAt("on the wire", (stopping, options) =>
      stopping.queue<number>(config).process({ ...options, concurrency: 3 }, async ({ data }) => { seen.push(data); }));
    expect(seen).toEqual([1]);
    const next = await queue.process({ concurrency: 3 }, async ({ data }) => { seen.push(data); });
    try {
      await waitFor(() => seen.length === 3);
      expect(seen).toEqual([1, 2, 3]);
    } finally { await next.drain(); }
  }, 30_000);

  test("never more handlers than concurrency", async () => {
    const config = { id: "concurrency", delivery };
    const queue = sync.queue<number>(config);
    await queue.sendBatch([1, 2, 3, 4, 5].map((data) => ({ data })));
    const seen: number[] = [];
    let running = 0;
    let peak = 0;
    await stopAt("on the wire", (stopping, options) =>
      stopping.queue<number>(config).process({ ...options, concurrency: 2 }, async ({ data }) => {
        seen.push(data);
        peak = Math.max(peak, ++running);
        await Bun.sleep(100);
        running -= 1;
      }));
    expect({ seen: seen.toSorted(), peak }).toEqual({ seen: [1, 2], peak: 2 });
    expect(await openWork(config.id)).toBe(3);
  }, 30_000);

  for (const stops of [false, true]) {
    test(`a reconnect during a partly delivered pull keeps to concurrency and loses nothing (${stops ? "stopping" : "running"})`, async () => {
      const config = { id: `reconnect-${stops}`, delivery };
      const queue = sync.queue<number>(config);
      await queue.send({ data: 1 });
      const proxy = await holdingProxy();
      const connection = await connectToCluster({ name: "reconnecting-worker", servers: [proxy.url] });
      const reconnected = Promise.withResolvers<void>();
      void (async () => {
        for await (const { type } of connection.status()) if (type === "reconnect") reconnected.resolve();
      })();
      const seen: { data: number; attempt: number }[] = [];
      const begun = Promise.withResolvers<void>();
      const release = Promise.withResolvers<void>();
      let running = 0;
      let peak = 0;
      try {
        const worker = createSync({ connection, namespace, application: "tests" });
        const working = worker.queue<number>(config);
        await worker.ready();
        await Bun.sleep(400); // the client dials at most every 350 ms; from here on at once
        await working.process({ concurrency: 2 }, async ({ data, attempt }) => {
          seen.push({ data, attempt });
          peak = Math.max(peak, ++running);
          begun.resolve();
          await release.promise;
          running -= 1;
        });
        await begun.promise;
        const stopped = stops ? worker.drain({ timeoutMs: 10_000 }) : undefined;
        proxy.cut();
        await queue.sendBatch([2, 3].map((data) => ({ data })));
        proxy.restore();
        await reconnected.promise;
        await waitFor(stops ? proxy.sawUnsubscribe : () => seen.length >= 2);
        // Everything the server has sent by now has arrived after this.
        await openWork(config.id);
        await connection.flush();
        expect(peak).toBeLessThanOrEqual(2);
        release.resolve();
        if (!stops) await waitFor(() => seen.length === 3);
        // A slot that is counted wrong would keep drain waiting.
        expect(await (stopped ?? worker.drain({ timeoutMs: 3_000 }))).toMatchObject({ aborted: 0, timedOut: false });
        const next = await queue.process({}, async ({ data, attempt }) => { seen.push({ data, attempt }); });
        try {
          await waitFor(async () => (await openWork(config.id)) === 0);
        } finally { await next.drain(); }
        expect(seen.toSorted((a, b) => a.data - b.data)).toEqual([1, 2, 3].map((data) => ({ data, attempt: 1 })));
        expect(await queue.deadLetters.list()).toEqual([]);
      } finally {
        release.resolve();
        await connection.close();
        proxy.close();
      }
    }, 30_000);
  }

  test("a handler that begins during sync.drain() can send, lock and resubmit", async () => {
    const config = { id: "uses-sync", delivery };
    const job = sync.job<number>(config);
    const sent = sync.queue<string>({ id: "uses-sync-sent" });
    await job.submit({ key: "k", input: 1, coalesce: true });
    let begun = false;
    await stopAt("on the wire", async (stopping, options) => {
      const queue = stopping.queue<string>({ id: "uses-sync-sent" });
      const mutex = stopping.mutex({ id: "uses-sync-lock" });
      const stoppingJob = stopping.job<number>(config);
      await stopping.ready();
      return stoppingJob.process(options, async (context) => {
        begun = true;
        expect(stopping.health().state).toBe("draining");
        await queue.send({ data: "from the handler" });
        expect(await mutex.withLock({ resource: "r" }, async () => "locked")).toBe("locked");
        context.resubmit({ input: 2 });
      });
    });
    expect(begun).toBe(true);
    expect(await job.deadLetters.list()).toEqual([]);
    const inputs: number[] = [];
    const messages: string[] = [];
    const next = [
      await job.process({}, async ({ input }) => { inputs.push(input); }),
      await sent.process({}, async ({ data }) => { messages.push(data); }),
    ];
    try {
      await waitFor(() => inputs.length > 0 && messages.length > 0);
      expect({ inputs, messages }).toEqual({ inputs: [2], messages: ["from the handler"] });
    } finally { await Promise.all(next.map((worker) => worker.drain())); }
  }, 30_000);
});
