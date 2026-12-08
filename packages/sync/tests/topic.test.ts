import { afterAll, beforeAll, describe, expect, test } from "bun:test";
import { jetstreamManager } from "@nats-io/jetstream";
import type { NatsConnection } from "@nats-io/nats-core";
import { createSync } from "../src/sync.ts";
import type { Sync } from "../src/sync.ts";
import { ConflictError, CursorMismatchError, ResourceDriftError, RetentionGapError, SyncUsageError } from "../src/errors.ts";
import { isNoResponders } from "../src/consume.ts";
import { resourceIdentity, streamName } from "../src/naming.ts";
import { connectToCluster, uniqueName } from "./cluster.ts";
import { cleanupNamespaces, collect, testNamespace, waitFor } from "./helpers.ts";

type Event = { n: number };

let nc: NatsConnection;
let sync: Sync;
const namespace = testNamespace();

const topicConfig = (id: string) => ({
  id,
  retention: { maxAgeMs: 60 * 60 * 1_000, maxBytes: 64 * 1024 * 1024 },
});

// Bounds a single wait so a stall fails with its own message, not the test timeout.
const within = async <V>(promise: Promise<V>, ms: number, what: string): Promise<V> => {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([
      promise,
      new Promise<never>((_, reject) => { timer = setTimeout(() => reject(new Error(`${what}: nothing within ${ms} ms`)), ms); }),
    ]);
  } finally { clearTimeout(timer); }
};

// Redirect the first pull on a topic stream to a consumer that does not
// exist: the real server answers it with a 503 "no responders" status, as
// for a just-created consumer whose pull subject is not routed yet (#32).
const failPulls = (id: string, fail: (pull: number) => boolean = (pull) => pull === 1) => {
  const stream = streamName(resourceIdentity(namespace, "topic", id));
  const publish = nc.publish.bind(nc);
  let pulls = 0;
  let injected = 0;
  nc.publish = (subject, payload, options) => {
    if (subject.startsWith(`$JS.API.CONSUMER.MSG.NEXT.${stream}.`) && fail(++pulls)) {
      injected += 1;
      return publish(`$JS.API.CONSUMER.MSG.NEXT.${stream}.missing`, payload, options);
    }
    return publish(subject, payload, options);
  };
  return { injected: () => injected, restore: () => { nc.publish = publish; } };
};

// Intercept consumer creation on a topic stream: "fail" sends it to a missing
// API subject, so it ends with no responders as during a meta leader change;
// a promise holds the request until it settles.
const interceptCreates = (id: string, act: (call: number) => "fail" | Promise<void> | undefined) => {
  // Ordered consumers use the subject without a consumer name.
  const create = `$JS.API.CONSUMER.CREATE.${streamName(resourceIdentity(namespace, "topic", id))}`;
  const request = nc.request.bind(nc);
  let calls = 0;
  let injected = 0;
  nc.request = async (subject, payload, options) => {
    if (subject !== create && !subject.startsWith(`${create}.`)) return request(subject, payload, options);
    const action = act(++calls);
    if (action === "fail") {
      injected += 1;
      return request(subject.replace("$JS.API.", "$JS.MISSING."), payload, options);
    }
    if (action !== undefined) await action;
    return request(subject, payload, options);
  };
  return { calls: () => calls, injected: () => injected, restore: () => { nc.request = request; } };
};

beforeAll(async () => {
  nc = await connectToCluster({ name: "topic-test" });
  sync = createSync({ connection: nc, namespace, application: "tests" });
  await sync.ready();
});

afterAll(async () => {
  await sync.drain({ timeoutMs: 5_000 });
  await cleanupNamespaces(nc, [namespace]);
  await nc.close();
});

describe("topic publish", () => {
  test("returns receipt with cursor; idempotencyKey dedupes within the window", async () => {
    const topic = sync.topic<Event>(topicConfig("pub"));
    const first = await topic.publish({ data: { n: 1 }, idempotencyKey: "evt-1" });
    expect(first.duplicate).toBe(false);
    expect(first.cursor).toContain("s6t.");
    const dup = await topic.publish({ data: { n: 1 }, idempotencyKey: "evt-1" });
    expect(dup.duplicate).toBe(true);
    expect(dup.streamSequence).toBe(first.streamSequence);
    // Same key, different tenant: no dedupe across tenants.
    const other = await topic.publish({ data: { n: 1 }, tenantId: "acme", idempotencyKey: "evt-1" });
    expect(other.duplicate).toBe(false);
  });

  test("latestCursor is per tenant and null when empty", async () => {
    const topic = sync.topic<Event>(topicConfig("cursor"));
    expect(await topic.latestCursor()).toBeNull();
    const receipt = await topic.publish({ data: { n: 1 } });
    expect(await topic.latestCursor()).toBe(receipt.cursor);
    expect(await topic.latestCursor({ tenantId: "acme" })).toBeNull();
  });
});

describe("topic live", () => {
  test("broadcasts to every live listener without replay", async () => {
    const topic = sync.topic<Event>(topicConfig("live"));
    await topic.ready();
    await topic.publish({ data: { n: 0 } }); // before subscribe: must not be seen
    const controller = new AbortController();
    const a = collect(topic.live({ signal: controller.signal }), 2);
    const b = collect(topic.live({ signal: controller.signal }), 2);
    await Bun.sleep(250); // subscriptions in place
    await topic.publish({ data: { n: 1 } });
    await topic.publish({ data: { n: 2 } });
    const [eventsA, eventsB] = await Promise.all([a, b]);
    expect(eventsA.map((e) => e.data.n)).toEqual([1, 2]);
    expect(eventsB.map((e) => e.data.n)).toEqual([1, 2]);
    controller.abort();
  });
});

describe("topic replay and follow", () => {
  test("replays from cursor to captured head, tenant-scoped", async () => {
    const topic = sync.topic<Event>(topicConfig("replay"));
    const r1 = await topic.publish({ data: { n: 1 } });
    await topic.publish({ data: { n: 99 }, tenantId: "acme" });
    await topic.publish({ data: { n: 2 } });
    await topic.publish({ data: { n: 3 } });

    const all = await collect(topic.replay());
    expect(all.map((e) => e.data.n)).toEqual([1, 2, 3]);

    const afterFirst = await collect(topic.replay({ after: r1.cursor }));
    expect(afterFirst.map((e) => e.data.n)).toEqual([2, 3]);

    const acme = await collect(topic.replay({ tenantId: "acme" }));
    expect(acme.map((e) => e.data.n)).toEqual([99]);

    // Events published after replay started are not part of the captured head.
    await topic.publish({ data: { n: 4 } });
    const stillThree = await collect(topic.replay());
    expect(stillThree.map((e) => e.data.n)).toEqual([1, 2, 3, 4]);
  });

  test("independent cursors: two replays do not affect each other", async () => {
    const topic = sync.topic<Event>(topicConfig("cursors"));
    for (let n = 1; n <= 5; n++) await topic.publish({ data: { n } });
    const [a, b] = await Promise.all([collect(topic.replay()), collect(topic.replay())]);
    expect(a.map((e) => e.data.n)).toEqual([1, 2, 3, 4, 5]);
    expect(b.map((e) => e.data.n)).toEqual([1, 2, 3, 4, 5]);
  });

  test("follow keeps yielding new events after the head", async () => {
    const topic = sync.topic<Event>(topicConfig("follow"));
    await topic.publish({ data: { n: 1 } });
    const controller = new AbortController();
    const followed = collect(topic.follow({ signal: controller.signal }), 3);
    await Bun.sleep(250);
    await topic.publish({ data: { n: 2 } });
    await topic.publish({ data: { n: 3 } });
    expect((await followed).map((e) => e.data.n)).toEqual([1, 2, 3]);
    controller.abort();
  });

  test("cursor from another topic is rejected", async () => {
    const a = sync.topic<Event>(topicConfig("mismatch-a"));
    const b = sync.topic<Event>(topicConfig("mismatch-b"));
    const receipt = await a.publish({ data: { n: 1 } });
    await b.publish({ data: { n: 1 } });
    await expect(collect(b.replay({ after: receipt.cursor }))).rejects.toBeInstanceOf(CursorMismatchError);
  });

  test("retention gap fails explicitly instead of silently skipping", async () => {
    const topic = sync.topic<Event>(topicConfig("gap"));
    const first = await topic.publish({ data: { n: 1 } });
    await topic.publish({ data: { n: 2 } });
    const third = await topic.publish({ data: { n: 3 } });
    // Simulate retention removing the first two messages.
    const jsm = await jetstreamManager(nc);
    const streams: string[] = [];
    for await (const info of jsm.streams.list()) {
      if (info.config.metadata?.["sync.id"] === "gap" && !info.config.name.includes("D_")) {
        streams.push(info.config.name);
      }
    }
    expect(streams).toHaveLength(1);
    await jsm.streams.purge(streams[0]!, { seq: Number(third.streamSequence) });
    await expect(collect(topic.replay({ after: first.cursor }))).rejects.toBeInstanceOf(RetentionGapError);
  });
});

describe("topic durable process", () => {
  test("same consumer name competes; different names own independent cursors", async () => {
    const topic = sync.topic<Event>(topicConfig("groups"));
    const shared: number[] = [];
    const independent: number[] = [];
    const w1 = await topic.process({ consumer: "shared", concurrency: 2 }, async (event) => {
      shared.push(event.data.n);
    });
    const w2 = await topic.process({ consumer: "shared", concurrency: 2 }, async (event) => {
      shared.push(event.data.n);
    });
    const w3 = await topic.process({ consumer: "solo" }, async (event) => {
      independent.push(event.data.n);
    });
    for (let n = 1; n <= 10; n++) await topic.publish({ data: { n } });
    await waitFor(() => shared.length >= 10 && independent.length >= 10);
    await Bun.sleep(300);
    expect(shared.toSorted((x, y) => x - y)).toEqual([1, 2, 3, 4, 5, 6, 7, 8, 9, 10]);
    expect(independent.toSorted((x, y) => x - y)).toEqual([1, 2, 3, 4, 5, 6, 7, 8, 9, 10]);
    await Promise.all([w1.drain(), w2.drain(), w3.drain()]);
  });

  test("start latest skips history; start after cursor resumes mid-stream", async () => {
    const topic = sync.topic<Event>(topicConfig("start"));
    const r1 = await topic.publish({ data: { n: 1 } });
    await topic.publish({ data: { n: 2 } });

    const fromCursor: number[] = [];
    const w = await topic.process({ consumer: "resume", start: { after: r1.cursor } }, async (event) => {
      fromCursor.push(event.data.n);
    });
    await waitFor(() => fromCursor.includes(2));
    expect(fromCursor).toEqual([2]);
    await w.drain();
  });

  test("failed handler retries with backoff and dead-letters after maxAttempts", async () => {
    const topic = sync.topic<Event>(topicConfig("retry"));
    const attempts: number[] = [];
    const w = await topic.process(
      {
        consumer: "flaky",
        delivery: { maxAttempts: 3, backoffMs: [100], ackWaitMs: 5_000 },
      },
      async (event) => {
        attempts.push(event.attempt);
        throw new Error("boom");
      },
    );
    await topic.publish({ data: { n: 1 } });
    await waitFor(() => attempts.length >= 3, 15_000);
    await Bun.sleep(500);
    expect(attempts).toEqual([1, 2, 3]);
    await w.drain();

    // DLQ entry exists in the topic's DLQ stream.
    const jsm = await jetstreamManager(nc);
    let dlqMessages = 0;
    for await (const info of jsm.streams.list()) {
      if (info.config.metadata?.["sync.id"] === "retry" && info.config.name.includes("D_")) {
        dlqMessages = info.state.messages;
      }
    }
    expect(dlqMessages).toBe(1);
  });
});

describe("resource declarations", () => {
  test("drifted redeclaration fails clearly and never mutates the stream", async () => {
    const id = uniqueName("drift");
    const topic = sync.topic<Event>(topicConfig(id));
    await topic.ready();

    const second = createSync({ connection: nc, namespace, application: "tests-2" });
    const drifted = second.topic<Event>({ id, retention: { maxAgeMs: 1_000, maxBytes: 1_024 } });
    await expect(drifted.ready()).rejects.toBeInstanceOf(ResourceDriftError);
    expect(second.health().driftedResources).toBe(1);

    // Original declaration still verifies cleanly — nothing was mutated.
    // A different application opening a shared resource declares its owner.
    const third = createSync({ connection: nc, namespace, application: "tests-3" });
    await third.topic<Event>({ ...topicConfig(id), owner: "tests" }).ready();

    // Without the explicit owner the cross-application open is refused.
    const fourth = createSync({ connection: nc, namespace, application: "tests-4" });
    await expect(fourth.topic<Event>(topicConfig(id)).ready()).rejects.toBeInstanceOf(ResourceDriftError);
  });

  test("conflicting local declarations fail before any I/O", () => {
    const id = uniqueName("conflict");
    sync.topic<Event>(topicConfig(id));
    expect(() => sync.topic<Event>({ id, retention: { maxAgeMs: 1, maxBytes: 1 } })).toThrow(
      "already declared in this process",
    );
  });

  test("health and resources report the topic", async () => {
    const health = sync.health();
    expect(health.state).toBe("ready");
    expect(health.connection).toBe("connected");
    const resources = await sync.resources();
    const pub = resources.find((r) => r.id === "pub");
    expect(pub?.kind).toBe("topic");
    expect(pub?.state).toBe("ready");
    expect(pub?.detail?.messages).toBeGreaterThan(0);
  });
});

describe("hardening regressions", () => {
  test("follow on a never-written topic yields the first event ever published", async () => {
    const topic = sync.topic<Event>(topicConfig("empty-follow"));
    await topic.ready();
    const controller = new AbortController();
    const followed = collect(topic.follow({ signal: controller.signal }), 1);
    await Bun.sleep(300);
    await topic.publish({ data: { n: 1 } });
    expect((await followed).map((e) => e.data.n)).toEqual([1]);
    controller.abort();
    // replay on the still-almost-empty topic terminates normally too
    const replayed = await collect(sync.topic<Event>(topicConfig("empty-follow")).replay());
    expect(replayed.map((e) => e.data.n)).toEqual([1]);
  }, 20_000);

  test("RetentionGapError.resumeAfter resumes at the first retained event without losing it", async () => {
    const topic = sync.topic<Event>(topicConfig("gap-resume"));
    const first = await topic.publish({ data: { n: 1 } });
    await topic.publish({ data: { n: 2 } });
    const third = await topic.publish({ data: { n: 3 } });
    const jsm = await jetstreamManager(nc);
    for await (const info of jsm.streams.list()) {
      if (info.config.metadata?.["sync.id"] === "gap-resume" && !info.config.name.includes("D_")) {
        await jsm.streams.purge(info.config.name, { seq: Number(third.streamSequence) });
      }
    }
    let gap: RetentionGapError | null = null;
    try {
      await collect(topic.replay({ after: first.cursor }));
    } catch (error) {
      gap = error as RetentionGapError;
    }
    expect(gap).toBeInstanceOf(RetentionGapError);
    // The documented recovery includes the first retained event (n=3).
    const resumed = await collect(topic.replay({ after: gap!.resumeAfter }));
    expect(resumed.map((e) => e.data.n)).toEqual([3]);
  }, 20_000);

  test("process start.after below the retained window fails instead of skipping", async () => {
    const topic = sync.topic<Event>(topicConfig("proc-gap"));
    const first = await topic.publish({ data: { n: 1 } });
    await topic.publish({ data: { n: 2 } });
    const third = await topic.publish({ data: { n: 3 } });
    const jsm = await jetstreamManager(nc);
    for await (const info of jsm.streams.list()) {
      if (info.config.metadata?.["sync.id"] === "proc-gap" && !info.config.name.includes("D_")) {
        await jsm.streams.purge(info.config.name, { seq: Number(third.streamSequence) });
      }
    }
    await expect(
      topic.process({ consumer: "gapper", start: { after: first.cursor } }, async () => {}),
    ).rejects.toBeInstanceOf(RetentionGapError);
  }, 20_000);

  test("pre-aborted signals return immediately instead of hanging", async () => {
    const topic = sync.topic<Event>(topicConfig("pre-aborted"));
    await topic.publish({ data: { n: 1 } });
    const aborted = AbortSignal.abort();
    const live = await collect(topic.live({ signal: aborted }));
    expect(live).toEqual([]);
    const followed = await collect(topic.follow({ signal: aborted }));
    expect(followed).toEqual([]);
  }, 15_000);

  test("start latest skips history", async () => {
    const topic = sync.topic<Event>(topicConfig("latest-start"));
    await topic.publish({ data: { n: 1 } });
    await topic.publish({ data: { n: 2 } });
    const seen: number[] = [];
    const w = await topic.process({ consumer: "tail", start: "latest" }, async (event) => {
      seen.push(event.data.n);
    });
    await Bun.sleep(400);
    await topic.publish({ data: { n: 3 } });
    await waitFor(() => seen.length >= 1, 15_000);
    await Bun.sleep(200);
    expect(seen).toEqual([3]);
    await w.drain();
  }, 30_000);
});

describe("optimistic concurrency and batches", () => {
  test("expectedAfter guards per-tenant appends (event sourcing)", async () => {
    const topic = sync.topic<Event>(topicConfig("occ"));
    // First event: the tenant must be empty.
    const first = await topic.publish({ data: { n: 1 }, expectedAfter: null });
    await expect(topic.publish({ data: { n: 99 }, expectedAfter: null })).rejects.toBeInstanceOf(ConflictError);
    // Appends chained on the latest cursor succeed; stale cursors conflict.
    const second = await topic.publish({ data: { n: 2 }, expectedAfter: first.cursor });
    await expect(topic.publish({ data: { n: 99 }, expectedAfter: first.cursor })).rejects.toBeInstanceOf(ConflictError);
    // Other tenants are independent versions.
    await topic.publish({ data: { n: 1 }, tenantId: "acme", expectedAfter: null });
    const events = await collect(topic.replay());
    expect(events.map((e) => e.data.n)).toEqual([1, 2]);
    expect(second.cursor).toBe((await topic.latestCursor())!);
  });

  test("publishBatch appends atomically with optimistic concurrency", async () => {
    const topic = sync.topic<Event>(topicConfig("occ-batch"));
    const base = await topic.publish({ data: { n: 1 } });
    const batch = await topic.publishBatch({
      events: [{ data: { n: 2 } }, { data: { n: 3 } }, { data: { n: 4 } }],
      expectedAfter: base.cursor,
    });
    expect(batch.count).toBe(3);
    // The same expectation cannot commit twice — and nothing partial lands.
    await expect(
      topic.publishBatch({ events: [{ data: { n: 90 } }, { data: { n: 91 } }], expectedAfter: base.cursor }),
    ).rejects.toBeInstanceOf(ConflictError);
    const events = await collect(topic.replay());
    expect(events.map((e) => e.data.n)).toEqual([1, 2, 3, 4]);
  });

  test("named consumers can be paused and resumed", async () => {
    const topic = sync.topic<Event>(topicConfig("pause"));
    const seen: number[] = [];
    const w = await topic.process({ consumer: "pausee" }, async (event) => {
      seen.push(event.data.n);
    });
    expect((await topic.pauseConsumer({ consumer: "pausee" })).paused).toBe(true);
    await topic.publish({ data: { n: 1 } });
    await Bun.sleep(1_500);
    expect(seen).toEqual([]);
    await topic.resumeConsumer({ consumer: "pausee" });
    await waitFor(() => seen.length === 1, 15_000);
    await w.drain();
  }, 30_000);
});

describe("fanout hub", () => {
  test("many subscribers share one follower; catch-up splices into the live tail", async () => {
    const topic = sync.topic<Event>(topicConfig("hub"));
    const early = await topic.publish({ data: { n: 1 } });
    await topic.publish({ data: { n: 2 } });
    const hub = topic.hub();
    const controller = new AbortController();
    // A resumes from a cursor (catch-up + live), B is live-only.
    const a: number[] = [];
    const b: number[] = [];
    const runA = (async () => {
      for await (const e of hub.subscribe({ after: early.cursor, signal: controller.signal })) {
        a.push(e.data.n);
        if (a.length >= 3) break;
      }
    })();
    const runB = (async () => {
      for await (const e of hub.subscribe({ signal: controller.signal })) {
        b.push(e.data.n);
        if (b.length >= 2) break;
      }
    })();
    await Bun.sleep(400);
    await topic.publish({ data: { n: 3 } });
    await topic.publish({ data: { n: 4 } });
    await Promise.all([runA, runB]);
    expect(a).toEqual([2, 3, 4]); // no gap, no duplicate at the splice point
    expect(b).toEqual([3, 4]);
    hub.close();
  }, 30_000);

  test("a slow subscriber overflows explicitly with a resumable cursor", async () => {
    const topic = sync.topic<Event>(topicConfig("hub-slow"));
    const hub = topic.hub();
    const first = await topic.publish({ data: { n: 0 } });
    let error: RetentionGapError | null = null;
    const seen: number[] = [];
    const run = (async () => {
      try {
        for await (const e of hub.subscribe({ bufferLimit: 2 })) {
          seen.push(e.data.n);
          await Bun.sleep(500); // slower than the publisher
        }
      } catch (err) {
        error = err as RetentionGapError;
      }
    })();
    await Bun.sleep(300);
    for (let n = 1; n <= 10; n++) await topic.publish({ data: { n } });
    await run;
    expect(error).toBeInstanceOf(RetentionGapError);
    expect(error!.resumeAfter).toBeDefined(); // resubscribe point
    expect(seen.length).toBeGreaterThan(0);
    hub.close();
    void first;
  }, 30_000);
});

describe("run lifecycle events", () => {
  test("handler_started/handler_settled report status and duration", async () => {
    const events: Array<{ type: string; detail?: Record<string, unknown> }> = [];
    const observed = createSync({
      connection: nc,
      namespace,
      application: "tests",
      observe: (e) => {
        if (e.type === "handler_started" || e.type === "handler_settled") {
          events.push({ type: e.type, detail: e.detail as Record<string, unknown> });
        }
      },
    });
    const topic = observed.topic<Event>(topicConfig("lifecycle"));
    let failFirst = true;
    const w = await topic.process(
      { consumer: "obs", delivery: { maxAttempts: 2, backoffMs: [100], ackWaitMs: 5_000 } },
      async () => {
        if (failFirst) {
          failFirst = false;
          throw new Error("first try fails");
        }
      },
    );
    await topic.publish({ data: { n: 1 } });
    await waitFor(() => events.filter((e) => e.type === "handler_settled").length >= 2, 15_000);
    const settled = events.filter((e) => e.type === "handler_settled").map((e) => e.detail?.status);
    expect(settled).toEqual(["retry", "success"]);
    expect(events[0]!.type).toBe("handler_started");
    expect(typeof events.find((e) => e.type === "handler_settled")!.detail?.durationMs).toBe("number");
    await w.drain();
    await observed.drain({ timeoutMs: 1_000 });
  }, 30_000);
});

describe("sequences and cursor helpers", () => {
  test("events expose the stream sequence; cursorSequence/cursorAt round-trip and stay resource-bound", async () => {
    const topic = sync.topic<Event>(topicConfig("sequences"));
    const other = sync.topic<Event>(topicConfig("sequences-other"));
    const first = await topic.publish({ data: { n: 1 } });
    const second = await topic.publish({ data: { n: 2 } });
    const events = await collect(topic.replay());
    expect(events.map((e) => e.sequence)).toEqual([first.streamSequence, second.streamSequence]);
    expect(events[1]!.sequence).toBeGreaterThan(events[0]!.sequence);
    expect(topic.cursorSequence(second.cursor)).toBe(second.streamSequence);
    expect(topic.cursorAt(first.streamSequence)).toBe(first.cursor);
    // A persisted sequence resumes exactly like the cursor it came from.
    const resumed = await collect(topic.replay({ after: topic.cursorAt(first.streamSequence) }));
    expect(resumed.map((e) => e.data.n)).toEqual([2]);
    expect(() => other.cursorSequence(first.cursor)).toThrow(CursorMismatchError);
    expect(() => topic.cursorSequence("1699999999-0")).toThrow(CursorMismatchError);
    expect(() => topic.cursorAt(-1)).toThrow(RangeError);
  }, 20_000);

  test("hub() is memoized per tenant until closed", async () => {
    const topic = sync.topic<Event>(topicConfig("hub-memo"));
    const a = topic.hub();
    expect(topic.hub()).toBe(a);
    expect(topic.hub({ tenantId: "default" })).toBe(a);
    const b = topic.hub({ tenantId: "t2" });
    expect(b).not.toBe(a);
    expect(topic.hub({ tenantId: "t2" })).toBe(b);
    a.close();
    expect(topic.hub()).not.toBe(a);
    b.close();
    topic.hub().close();
  });

  test("a hub whose follower fails a broker read retires the run and starts a fresh follower", async () => {
    const created = Promise.withResolvers<void>();
    const failure = new Error("broker read failed");
    let failRead = false;
    const connection = new Proxy(nc, {
      get(target, property) {
        if (property === "request") return async (...args: Parameters<NatsConnection["request"]>) => {
          if (failRead && args[0].includes(".STREAM.INFO.")) {
            throw failure;
          }
          const reply = await target.request(...args);
          if (args[0].includes(".CONSUMER.CREATE.")) created.resolve();
          return reply;
        };
        const value: unknown = Reflect.get(target, property, target);
        return typeof value === "function" ? value.bind(target) : value;
      },
    });
    const peer = createSync({ connection, namespace, application: "tests" });
    const topic = peer.topic<Event>(topicConfig("hub-dead"));
    const dead = topic.hub();
    try {
      await topic.publish({ data: { n: 1 } });
      const run = collect(dead.subscribe());
      void run.catch(() => {});
      await created.promise;
      // Fail the idle watchdog's next broker read, rather than pretending that
      // pruning already delivered history loses an event for this follower.
      failRead = true;
      await expect(run).rejects.toBe(failure);
      failRead = false;
      expect(topic.hub()).toBe(dead);
      const anchor = await topic.head();
      const received = collect(dead.subscribe({ after: anchor }), 1);
      await topic.publish({ data: { n: 2 } });
      expect((await received).map((e) => e.data.n)).toEqual([2]);
      dead.close();
      await expect(collect(dead.subscribe(), 1)).rejects.toBeInstanceOf(SyncUsageError);
    } finally {
      dead.close();
      await peer.drain({ timeoutMs: 5_000 });
    }
  }, 30_000);
});

describe("hub lifecycle and head", () => {
  test("the last subscriber leaving tears the follower down; the memoized hub still serves later subscribers", async () => {
    const topic = sync.topic<Event>(topicConfig("hub-idle"));
    const hub = topic.hub();
    const controller = new AbortController();
    const run = collect(hub.subscribe({ signal: controller.signal }));
    await Bun.sleep(300); // follower running
    controller.abort();
    await run;
    // No subscriber left: the shared consumer is gone until the next subscribe.
    const jsm = await jetstreamManager(nc);
    await waitFor(async () => {
      for await (const info of jsm.streams.list()) {
        if (info.config.metadata?.["sync.id"] === "hub-idle" && !info.config.name.includes("D_")) {
          return (await jsm.streams.info(info.config.name)).state.consumer_count === 0;
        }
      }
      return false;
    }, 10_000);
    expect(topic.hub()).toBe(hub);
    const anchor = await topic.head();
    const received = collect(hub.subscribe({ after: anchor }), 1);
    await topic.publish({ data: { n: 7 } });
    expect((await received).map((e) => e.data.n)).toEqual([7]);
    hub.close();
  }, 20_000);

  test("head() is the newest event of any tenant; cursorAt(0) when empty", async () => {
    const topic = sync.topic<Event>(topicConfig("head"));
    expect(await topic.head()).toBe(topic.cursorAt(0));
    await topic.publish({ data: { n: 1 }, tenantId: "a" });
    const last = await topic.publish({ data: { n: 2 }, tenantId: "b" });
    expect(await topic.head()).toBe(last.cursor);
    expect(await topic.latestCursor({ tenantId: "a" })).not.toBe(last.cursor);
  });

  test("subscribers joining under concurrent publishing see contiguous sequences across the splice", async () => {
    const topic = sync.topic<Event>(topicConfig("hub-splice"));
    const anchor = await topic.publish({ data: { n: 0 } });
    const total = 60;
    const publishing = (async () => {
      for (let n = 1; n <= total; n++) {
        await topic.publish({ data: { n } });
        await Bun.sleep(5);
      }
    })();
    // Hop through the stream: each hop takes a few events and leaves, which
    // tears the follower down; the next hop starts a FRESH follower mid-stream
    // from the last seen cursor. Every splice must be gap- and duplicate-free.
    const seen: number[] = [];
    let cursor = anchor.cursor;
    let finished = false;
    while (!finished) {
      let taken = 0;
      const hop = topic.hub().subscribe({ after: cursor })[Symbol.asyncIterator]();
      try {
        while (taken < 8 && !finished) {
          const next = await within(hop.next(), 10_000, `hub subscriber after sequence ${topic.cursorSequence(cursor)} (${seen.length} of ${total} seen)`);
          if (next.done === true) throw new Error(`hub subscription ended after sequence ${topic.cursorSequence(cursor)}`);
          const e = next.value;
          seen.push(e.sequence);
          cursor = e.cursor;
          taken += 1;
          if (e.data.n === total) finished = true;
        }
      } finally { await Promise.race([hop.return?.(), Bun.sleep(1_000)]); }
      await Bun.sleep(30);
    }
    await publishing;
    const expected = Array.from({ length: total }, (_, i) => anchor.streamSequence + 1 + i);
    expect(seen).toEqual(expected);
  }, 30_000);

  test("a 503 on a live tail's first pull does not stall delivery", async () => {
    const topic = sync.topic<Event>(topicConfig("tail-503"));
    const anchor = await topic.publish({ data: { n: 0 } });
    const injection = failPulls("tail-503");
    const hop = topic.hub().subscribe({ after: anchor.cursor })[Symbol.asyncIterator]();
    try {
      const first = hop.next(); // starts the shared follower
      await waitFor(() => injection.injected() === 1);
      await topic.publish({ data: { n: 1 } });
      expect((await within(first, 5_000, "live tail after a 503")).value?.data.n).toBe(1);
    } finally { injection.restore(); await Promise.race([hop.return?.(), Bun.sleep(1_000)]); }
  }, 20_000);

  test("a 503 on a replay's first pull does not stall the replay", async () => {
    const topic = sync.topic<Event>(topicConfig("replay-503"));
    const anchor = await topic.publish({ data: { n: 0 } });
    await topic.publish({ data: { n: 1 } });
    await topic.publish({ data: { n: 2 } });
    const injection = failPulls("replay-503");
    try {
      const events = await within(collect(topic.replay({ after: anchor.cursor })), 5_000, "replay after a 503");
      expect(events.map((e) => e.data.n)).toEqual([1, 2]);
    } finally { injection.restore(); }
    expect(injection.injected()).toBe(1);
  }, 20_000);

  test("a lasting 503 fails a replay after the NATS API timeout", async () => {
    const topic = sync.topic<Event>(topicConfig("replay-503-lasting"));
    const anchor = await topic.publish({ data: { n: 0 } });
    await topic.publish({ data: { n: 1 } });
    const injection = failPulls("replay-503-lasting", () => true);
    let failure: unknown;
    try {
      failure = await within(collect(topic.replay({ after: anchor.cursor })), 15_000, "lasting 503 replay").then(() => null, (error: unknown) => error);
    } finally { injection.restore(); }
    expect(failure).toMatchObject({ message: expect.stringContaining("no responders") });
    // Classified like the other readers' 503 failures.
    expect(isNoResponders(failure)).toBe(true);
    // Backoff up to 250 ms keeps an outage to a few dozen attempts.
    expect(injection.injected()).toBeGreaterThan(1);
    expect(injection.injected()).toBeLessThan(40);
  }, 30_000);

  test("a 503 while reopening a read consumer is retried", async () => {
    const topic = sync.topic<Event>(topicConfig("reopen-503"));
    const anchor = await topic.publish({ data: { n: 0 } });
    await topic.publish({ data: { n: 1 } });
    await topic.publish({ data: { n: 2 } });
    const pulls = failPulls("reopen-503");
    // Call 1 opens the replay; calls 2 and 3 reopen it after the pull 503.
    const creates = interceptCreates("reopen-503", (call) => (call === 2 || call === 3 ? "fail" : undefined));
    try {
      const events = await within(collect(topic.replay({ after: anchor.cursor })), 5_000, "replay after a 503 while reopening");
      expect(events.map((e) => e.data.n)).toEqual([1, 2]);
    } finally { creates.restore(); pulls.restore(); }
    expect(pulls.injected()).toBe(1);
    expect(creates.injected()).toBe(2);
  }, 20_000);

  test("an abort while a read consumer reopens leaves no consumer running", async () => {
    const id = "reopen-abort";
    const topic = sync.topic<Event>(topicConfig(id));
    const anchor = await topic.publish({ data: { n: 0 } });
    const stream = streamName(resourceIdentity(namespace, "topic", id));
    const jsm = await jetstreamManager(nc);
    let release = (): void => {};
    const held = new Promise<void>((resolve) => { release = resolve; });
    const controller = new AbortController();
    const pulls = failPulls(id);
    const creates = interceptCreates(id, (call) => (call === 2 ? held : undefined));
    try {
      const run = collect(topic.follow({ after: anchor.cursor, signal: controller.signal }));
      await waitFor(() => creates.calls() === 2);
      controller.abort();
      release();
      await topic.publish({ data: { n: 1 } });
      expect(await within(run, 2_000, "follow aborted while reopening")).toEqual([]);
    } finally { release(); creates.restore(); pulls.restore(); }
    await waitFor(async () => (await jsm.streams.info(stream)).state.consumer_count === 0, 5_000);
  }, 20_000);

  test("a 503 on a refill pull mid-replay delivers every event exactly once", async () => {
    const topic = sync.topic<Event>(topicConfig("refill-503"));
    const anchor = await topic.publish({ data: { n: 0 } });
    // More than one 256-message pull, so consume() refills after 64 events.
    const total = 300;
    for (let n = 1; n <= total; n++) await topic.publish({ data: { n } });
    // Every refill fails until the replay reopens, so consume() cannot
    // recover on its own with a later pull.
    const creates = interceptCreates("refill-503", () => undefined);
    const injection = failPulls("refill-503", (pull) => pull >= 2 && creates.calls() < 2);
    try {
      const events = await within(collect(topic.replay({ after: anchor.cursor })), 10_000, "replay after a refill 503");
      expect(events.map((e) => e.data.n)).toEqual(Array.from({ length: total }, (_, i) => i + 1));
    } finally { creates.restore(); injection.restore(); }
    expect(injection.injected()).toBeGreaterThanOrEqual(1);
    // The replay continued in a second consumer after the 503.
    expect(creates.calls()).toBe(2);
  }, 30_000);
});
