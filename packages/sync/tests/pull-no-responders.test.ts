import { afterAll, beforeAll, describe, expect, test } from "bun:test";
import { jetstream, jetstreamManager } from "@nats-io/jetstream";
import type { NatsConnection } from "@nats-io/nats-core";
import { createSync } from "../src/sync.ts";
import type { Sync } from "../src/sync.ts";
import { dlqStreamName, resourceIdentity, streamName } from "../src/naming.ts";
import { connectToCluster, uniqueName } from "./cluster.ts";
import { cleanupNamespaces, testNamespace, waitFor } from "./helpers.ts";

// fetch() ends with a 503 "no responders" status while a new consumer's pull
// subject is not routed yet or its leader moves; consume() recovers (#20).
// Redirecting a pull to a consumer that does not exist makes the real server
// answer that pull with exactly this status.
const injectNoResponders = (nc: NatsConnection, stream: string, fail: (pull: number) => boolean) => {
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

// A JetStream API request without a responder, as during a meta leader change.
const injectApiNoResponders = (nc: NatsConnection, prefix: string, fail: (call: number) => boolean) => {
  const request = nc.request.bind(nc);
  let calls = 0;
  let injected = 0;
  nc.request = (subject, payload, options) => {
    if (subject.startsWith(prefix) && fail(++calls)) {
      injected += 1;
      return request(`${subject}.missing`.replace("$JS.API.", "$JS.MISSING."), payload, options);
    }
    return request(subject, payload, options);
  };
  return { injected: () => injected, restore: () => { nc.request = request; } };
};

// A pull the server rejects for another reason (400 Bad Request).
const injectBadPull = (nc: NatsConnection, stream: string) => {
  const publish = nc.publish.bind(nc);
  let injected = 0;
  nc.publish = (subject, payload, options) => {
    if (subject.startsWith(`$JS.API.CONSUMER.MSG.NEXT.${stream}.`)) {
      injected += 1;
      return publish(subject, "{", options);
    }
    return publish(subject, payload, options);
  };
  return { injected: () => injected, restore: () => { nc.publish = publish; } };
};

const consumers = async (stream: string): Promise<number> =>
  (await (await jetstreamManager(nc)).streams.info(stream)).state.consumer_count;

const namespace = testNamespace();
let nc: NatsConnection;
let sync: Sync;

beforeAll(async () => {
  nc = await connectToCluster({ name: "pull-no-responders" });
  sync = createSync({ connection: nc, namespace, application: "tests" });
});

afterAll(async () => {
  try { await sync.drain({ timeoutMs: 2_000 }); }
  finally {
    try { await cleanupNamespaces(nc, [namespace]); }
    finally { await nc.close(); }
  }
});

const deadJob = async (id: string) => {
  const jobs = sync.job<{ value: string }>({ id, delivery: { maxAttempts: 1 } });
  const worker = await jobs.process({}, async () => { throw new Error("expected failure"); });
  for (const value of ["a", "b", "c"]) await jobs.submit({ key: value, input: { value } });
  const jsm = await jetstreamManager(nc);
  const stream = dlqStreamName(resourceIdentity(namespace, "job", id));
  // Observe the broker, not the readers under test.
  await waitFor(async () => (await jsm.streams.info(stream)).state.messages === 3);
  await worker.drain();
  return { jobs, stream };
};

describe("a transient 503 on a pull", () => {
  test("an ordered read resumes after the last yielded message", async () => {
    const jsm = await jetstreamManager(nc);
    const stream = uniqueName("NORESP");
    await jsm.streams.add({ name: stream, subjects: [`${stream}.>`], num_replicas: 3 });
    try {
      const js = jetstream(nc);
      for (let n = 1; n <= 3; n++) await js.publish(`${stream}.x`, String(n));
      const injection = injectNoResponders(nc, stream, (pull) => pull === 2);
      const seen: number[] = [];
      const { readStreamOrdered } = await import("../src/consume.ts");
      try {
        for await (const msg of readStreamOrdered({ js, jsm }, stream, 1, { max_messages: 1, expires: 1_000 })) seen.push(msg.seq);
      } finally { injection.restore(); }
      expect(injection.injected()).toBe(1);
      expect(seen).toEqual([1, 2, 3]);
      expect(await consumers(stream)).toBe(0);
    } finally { await jsm.streams.delete(stream); }
  }, 20_000);

  test("job dead-letter list, page and requeue do not fail", async () => {
    const { jobs, stream } = await deadJob("dlq-503");
    for (const read of [
      async () => expect(await jobs.deadLetters.list()).toHaveLength(3),
      async () => {
        const page = await jobs.deadLetters.page({ limit: 2 });
        expect(page.entries).toHaveLength(2);
        expect(page.nextCursor).not.toBeNull();
      },
    ]) {
      const injection = injectNoResponders(nc, stream, (pull) => pull === 1);
      try { await read(); }
      finally { injection.restore(); }
      expect(injection.injected()).toBe(1);
    }
    const [entry] = await jobs.deadLetters.list();
    const injection = injectNoResponders(nc, stream, (pull) => pull === 1);
    try { expect((await jobs.deadLetters.requeue({ messageId: entry!.messageId, idempotencyKey: "after-503" })).duplicate).toBe(false); }
    finally { injection.restore(); }
    expect(injection.injected()).toBe(1);
    expect(await consumers(stream)).toBe(0);
  }, 30_000);

  test("a 503 while creating the read consumer is retried", async () => {
    const { jobs, stream } = await deadJob("dlq-503-create");
    const injection = injectApiNoResponders(nc, `$JS.API.CONSUMER.CREATE.${stream}`, (call) => call === 1);
    try { expect(await jobs.deadLetters.list()).toHaveLength(3); }
    finally { injection.restore(); }
    expect(injection.injected()).toBe(1);
    expect(await consumers(stream)).toBe(0);
  }, 30_000);

  test("another pull error still fails at once", async () => {
    const { jobs, stream } = await deadJob("dlq-400");
    const injection = injectBadPull(nc, stream);
    try { await expect(jobs.deadLetters.list()).rejects.toThrow(/bad request/i); }
    finally { injection.restore(); }
    expect(injection.injected()).toBe(1);
    expect(await consumers(stream)).toBe(0);
  }, 30_000);

  test("topic dead-letter list does not fail", async () => {
    const topic = sync.topic<number>({ id: "dlq-503", retention: { maxAgeMs: 600_000, maxBytes: 1_000_000 } });
    const worker = await topic.process({ consumer: "sink", delivery: { maxAttempts: 1, ackWaitMs: 1_000 } }, async () => { throw new Error("expected failure"); });
    await topic.publish({ data: 1 });
    const jsm = await jetstreamManager(nc);
    const stream = dlqStreamName(resourceIdentity(namespace, "topic", "dlq-503"));
    await waitFor(async () => (await jsm.streams.info(stream)).state.messages === 1);
    await worker.drain();
    const injection = injectNoResponders(nc, stream, (pull) => pull === 1);
    try { expect(await topic.deadLetters.list()).toHaveLength(1); }
    finally { injection.restore(); }
    expect(injection.injected()).toBe(1);
    expect(await consumers(stream)).toBe(0);
  }, 30_000);

  test("a queue reader retries within its wait budget", async () => {
    const queue = sync.queue<{ n: number }>({ id: "reader-503" });
    await queue.send({ data: { n: 1 } });
    const reader = await queue.reader();
    const injection = injectNoResponders(nc, streamName(resourceIdentity(namespace, "queue", "reader-503")), (pull) => pull === 1);
    try {
      const delivery = await reader.receive({ waitMs: 5_000 });
      expect(delivery?.data).toEqual({ n: 1 });
      await delivery!.ack();
    } finally { injection.restore(); await reader.close(); }
    expect(injection.injected()).toBe(1);
  }, 30_000);

  test("a queue reader reports a lasting 503 instead of an idle queue", async () => {
    const queue = sync.queue<{ n: number }>({ id: "reader-503-lasting" });
    await queue.send({ data: { n: 1 } });
    const reader = await queue.reader();
    const injection = injectNoResponders(nc, streamName(resourceIdentity(namespace, "queue", "reader-503-lasting")), () => true);
    try { await expect(reader.receive({ waitMs: 1_500 })).rejects.toThrow("no responders"); }
    finally { injection.restore(); await reader.close(); }
    expect(injection.injected()).toBeGreaterThan(1);
  }, 30_000);

  test("a lasting 503 still fails after the NATS API timeout", async () => {
    const { jobs, stream } = await deadJob("dlq-503-lasting");
    const injection = injectNoResponders(nc, stream, () => true);
    const started = performance.now();
    try { await expect(jobs.deadLetters.list()).rejects.toThrow("no responders"); }
    finally { injection.restore(); }
    expect(injection.injected()).toBeGreaterThan(1);
    // Backoff up to 250 ms keeps an outage to a few dozen attempts.
    expect(injection.injected()).toBeLessThan(40);
    expect(performance.now() - started).toBeLessThan(15_000);
    expect(await consumers(stream)).toBe(0);
  }, 30_000);
});
