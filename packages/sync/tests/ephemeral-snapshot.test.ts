import { expect, spyOn, test } from "bun:test";
import { jetstream, jetstreamManager } from "@nats-io/jetstream";
import type { ConsumerInfo, StreamInfo } from "@nats-io/jetstream";
import { headers } from "@nats-io/nats-core";
import type { Payload } from "@nats-io/nats-core";
import type { EphemeralConfig } from "../src/ephemeral.ts";
import { SnapshotSubjectLimitError, SnapshotTimeoutError } from "../index.ts";
import { createSync } from "../src/sync.ts";
import { kvBucketName, resourceIdentity, subjectToken } from "../src/naming.ts";
import { connectToCluster } from "./cluster.ts";
import { cleanupNamespaces, testNamespace, waitFor } from "./helpers.ts";

const requestText = (payload: Payload | undefined): string => typeof payload === "string" ? payload : new TextDecoder().decode(payload);

const snapshotFixture = async (config: Partial<Pick<EphemeralConfig, "ttlMs" | "history" | "maxEntries">>) => {
  const namespace = testNamespace();
  const nc = await connectToCluster();
  const sync = createSync({ connection: nc, namespace, application: "snapshot-test" });
  const registry = sync.ephemeral<number>({ id: "snapshot", ttlMs: 180_000, ...config });
  const bucket = kvBucketName(resourceIdentity(namespace, "ephemeral", "snapshot"));
  const subject = (key: string) => `$KV.${bucket}.t.${subjectToken("default", "tenantId")}.k.${subjectToken(key, "key")}`;
  return { namespace, nc, sync, registry, bucket, subject };
};

const withSnapshot = async (
  config: Partial<Pick<EphemeralConfig, "ttlMs" | "history" | "maxEntries">>,
  run: (fixture: Awaited<ReturnType<typeof snapshotFixture>>) => Promise<void>,
) => {
  const f = await snapshotFixture(config);
  try { await run(f); }
  finally {
    try { await f.sync.drain({ timeoutMs: 2_000 }); }
    finally {
      try { await cleanupNamespaces(f.nc, [f.namespace]); }
      finally { await f.nc.close(); }
    }
  }
};

// Observe the exact revision through every cluster connection before asserting
// tombstone semantics. Publish acknowledgement alone does not catch followers up.
const replicated = async (f: Pick<Awaited<ReturnType<typeof snapshotFixture>>, "bucket" | "subject">, key: string, revision: number) => {
  const servers = process.env.SYNC_TEST_SERVERS?.split(",") ?? ["nats://127.0.0.1:14222", "nats://127.0.0.1:14223", "nats://127.0.0.1:14224"];
  for (const server of servers) {
    const nc = await connectToCluster({ servers: [server] });
    try {
      const jsm = await jetstreamManager(nc);
      await waitFor(async () => (await jsm.direct.getMessage(`KV_${f.bucket}`, { last_by_subj: f.subject(key) }))?.seq === revision);
    } finally { await nc.close(); }
  }
};

test.each(["creation", "delivery", "info"] as const)("snapshot retains multiple live keys when the %s pending count ends replay early", async (stage) => {
  const namespace = testNamespace();
  const nc = await connectToCluster();
  const sync = createSync({ connection: nc, namespace, application: "snapshot-test" });
  const registry = sync.ephemeral<number>({ id: "refresh", ttlMs: 180_000 });
  const request = nc.request.bind(nc);
  const subscribe = nc.subscribe.bind(nc);
  let indexed = false;
  let deliveredZero = false;
  let refreshed = false;
  let poisoned = false;
  try {
    await registry.upsert({ key: "capabilities/a", value: 1 });
    await registry.upsert({ key: "capabilities/b", value: 2 });
    nc.subscribe = (subject, options) => {
      const callback = options?.callback;
      if (callback === undefined) return subscribe(subject, options);
      return subscribe(subject, { ...options, callback: (error, message) => {
        if (error === null && message.reply?.startsWith("$JS.ACK.")) {
          // INFO can report zero before any replay delivery reaches the
          // iterator. Hold those deliveries to reproduce that ordering exactly.
          if (stage === "info") return;
          deliveredZero = true;
          const parts = message.reply.split(".");
          parts[parts.length - 1] = "0";
          // Simulate the broker ending a partial replay while another
          // physical key remains. Keep the real message and its payload.
          callback(error, new Proxy(message, { get: (target, property) => property === "reply" ? parts.join(".") : Reflect.get(target, property, target) }));
        } else callback(error, message);
      } });
    };
    nc.request = async (target, payload, options) => {
      const response = await request(target, payload, options);
      if (target.includes(".STREAM.INFO.KV_") && requestText(payload).includes("subjects_filter")) indexed = true;
      if (!refreshed && (target.includes(".CONSUMER.CREATE.") || indexed)) {
        refreshed = true;
        expect(await registry.touch({ key: "capabilities/a" })).toBeTrue();
      }
      if ((stage === "creation" && target.includes(".CONSUMER.CREATE.")) ||
        (stage === "info" && target.includes(".CONSUMER.INFO."))) {
        poisoned = true;
        const info = response.json<ConsumerInfo>();
        Object.defineProperty(response, "data", { value: new TextEncoder().encode(JSON.stringify({ ...info, num_pending: 0 })) });
      }
      return response;
    };
    const snapshot = await registry.snapshot();
    expect(refreshed).toBeTrue();
    expect(indexed || deliveredZero || poisoned).toBeTrue();
    const bucket = kvBucketName(resourceIdentity(namespace, "ephemeral", "refresh"));
    const jsm = await jetstreamManager(nc);
    const retained = await jsm.streams.getMessage(`KV_${bucket}`, {
      last_by_subj: `$KV.${bucket}.t.${subjectToken("default", "tenantId")}.k.${subjectToken("capabilities/a", "key")}`,
    });
    expect(retained?.string()).toBe("1");
    expect(snapshot.entries.map(({ key, value }) => ({ key, value })).toSorted((a, b) => a.key.localeCompare(b.key))).toEqual([
      { key: "capabilities/a", value: 1 }, { key: "capabilities/b", value: 2 },
    ]);
  } finally {
    nc.request = request;
    nc.subscribe = subscribe;
    try { await sync.drain({ timeoutMs: 2_000 }); }
    finally {
      try { await cleanupNamespaces(nc, [namespace]); }
      finally { await nc.close(); }
    }
  }
}, 10_000);

test("continuous refresh keeps exactly one live key within a one-entry snapshot bound", async () => {
  const namespace = testNamespace();
  const nc = await connectToCluster();
  const sync = createSync({ connection: nc, namespace, application: "snapshot-test" });
  const registry = sync.ephemeral<number>({ id: "hot", ttlMs: 180_000, maxEntries: 1 });
  let writing = true;
  let acknowledged = 0;
  let writer = Promise.resolve();
  try {
    await registry.upsert({ key: "capabilities/test", value: 0 });
    writer = (async () => {
      for (let revision = 1; writing && revision <= 10_000; revision++) {
        await registry.upsert({ key: "capabilities/test", value: revision });
        acknowledged = revision;
      }
    })();
    // The finally block observes the writer's failure after stopping it.
    void writer.catch(() => {});
    for (let iteration = 0; iteration < 200; iteration++) {
      const snapshot = await registry.snapshot();
      expect(snapshot.entries.map((entry) => entry.key)).toEqual(["capabilities/test"]);
    }
    expect(acknowledged).toBeGreaterThan(0);
  } finally {
    writing = false;
    try { await writer; }
    finally {
      try { await sync.drain({ timeoutMs: 2_000 }); }
      finally {
        try { await cleanupNamespaces(nc, [namespace]); }
        finally { await nc.close(); }
      }
    }
  }
}, 30_000);

test("snapshot scopes keys and omits tombstones with retained revision history", async () => {
  const namespace = testNamespace();
  const nc = await connectToCluster();
  const sync = createSync({ connection: nc, namespace, application: "snapshot-test" });
  const registry = sync.ephemeral<number>({ id: "history", ttlMs: 180_000, history: 3, maxEntries: 1 });
  try {
    await registry.upsert({ key: "capabilities/live", value: 1 });
    const live = await registry.upsert({ key: "capabilities/live", value: 2 });
    await registry.upsert({ key: "capabilities/deleted", value: 3 });
    await registry.delete({ key: "capabilities/deleted" });
    await registry.upsert({ key: "outside/prefix", value: 4 });
    await registry.upsert({ tenantId: "acme", key: "capabilities/tenant", value: 5 });
    const bucket = kvBucketName(resourceIdentity(namespace, "ephemeral", "history"));
    const subject = (key: string) => `$KV.${bucket}.t.${subjectToken("default", "tenantId")}.k.${subjectToken(key, "key")}`;
    const jsm = await jetstreamManager(nc);
    const tombstone = await jsm.streams.getMessage(`KV_${bucket}`, { last_by_subj: subject("capabilities/deleted") });
    if (tombstone === null) throw new Error("expected the deleted key tombstone");
    await replicated({ bucket, subject }, "capabilities/live", Number(live.revision));
    await replicated({ bucket, subject }, "capabilities/deleted", tombstone.seq);
    const snapshot = await registry.snapshot({ prefix: "capabilities/" });
    expect(snapshot.entries.map(({ key, value }) => ({ key, value }))).toEqual([{ key: "capabilities/live", value: 2 }]);
    const tenant = await registry.snapshot({ tenantId: "acme", prefix: "capabilities/" });
    expect(tenant.entries.map(({ key, value }) => ({ key, value }))).toEqual([{ key: "capabilities/tenant", value: 5 }]);
    expect((await registry.snapshot({ tenantId: "empty" })).entries).toEqual([]);
  } finally {
    try { await sync.drain({ timeoutMs: 2_000 }); }
    finally {
      try { await cleanupNamespaces(nc, [namespace]); }
      finally { await nc.close(); }
    }
  }
}, 10_000);

test("duplicate refresh deliveries count as one live snapshot entry", () => withSnapshot({ maxEntries: 1 }, async (f) => {
  await f.registry.upsert({ key: "live", value: 1 });
  const request = f.nc.request.bind(f.nc);
  const subscribe = f.nc.subscribe.bind(f.nc);
  let first = true;
  let refresh = Promise.resolve();
  f.nc.subscribe = (subject, options) => {
    const callback = options?.callback;
    if (callback === undefined) return subscribe(subject, options);
    return subscribe(subject, { ...options, callback: (error, message) => {
      if (first && error === null && message.reply?.startsWith("$JS.ACK.")) {
        first = false;
        const parts = message.reply.split(".");
        parts[parts.length - 1] = "1";
        callback(error, new Proxy(message, { get: (target, property) => property === "reply" ? parts.join(".") : Reflect.get(target, property, target) }));
        // Acknowledge a real second revision before allowing replay to end.
        refresh = f.registry.touch({ key: "live" }).then((touched) => { expect(touched).toBeTrue(); });
        void refresh.catch(() => {});
      } else callback(error, message);
    } });
  };
  f.nc.request = async (target, payload, options) => {
    const response = await request(target, payload, options);
    if (target.includes(".STREAM.INFO.KV_") && requestText(payload).includes("subjects_filter")) {
      expect(await f.registry.touch({ key: "live" })).toBeTrue();
    }
    return response;
  };
  try { expect((await f.registry.snapshot()).entries.map((entry) => entry.key)).toEqual(["live"]); }
  finally {
    try { await refresh; }
    finally { f.nc.request = request; f.nc.subscribe = subscribe; }
  }
}), 10_000);

test("TTL MaxAge markers do not consume the live snapshot bound", () => withSnapshot({ maxEntries: 2, history: 3 }, async (f) => {
  await f.registry.upsert({ key: "expired-a", value: 1 });
  await f.registry.upsert({ key: "expired-b", value: 2 });
  await f.registry.upsert({ key: "live", value: 3 });
  const js = jetstream(f.nc);
  for (const key of ["expired-a", "expired-b"]) {
    // The exact empty record emitted by NATS expiry, deliberately without
    // KV-Operation. No wall-clock delay stands in for an observed marker.
    const hdrs = headers();
    hdrs.set("Nats-Marker-Reason", "MaxAge");
    hdrs.set("Nats-Rollup", "sub");
    const ack = await js.publish(f.subject(key), new Uint8Array(), { headers: hdrs });
    await replicated(f, key, ack.seq);
  }
  const jsm = await jetstreamManager(f.nc);
  const marker = await jsm.streams.getMessage(`KV_${f.bucket}`, { last_by_subj: f.subject("expired-a") });
  expect(marker?.header.get("Nats-Marker-Reason")).toBe("MaxAge");
  expect(marker?.header.get("KV-Operation")).toBe("");
  expect((await f.registry.snapshot()).entries.map(({ key, value }) => ({ key, value }))).toEqual([{ key: "live", value: 3 }]);
}), 10_000);

test("deletion after enumeration is dropped before enforcing the snapshot bound", () => withSnapshot({ maxEntries: 1 }, async (f) => {
  await f.registry.upsert({ key: "deleted", value: 1 });
  await f.registry.upsert({ key: "live", value: 2 });
  const request = f.nc.request.bind(f.nc);
  let deleted = false;
  f.nc.request = async (target, payload, options) => {
    const response = await request(target, payload, options);
    if (!deleted && target.includes(".STREAM.INFO.KV_") && requestText(payload).includes("subjects_filter")) {
      deleted = true;
      expect(await f.registry.delete({ key: "deleted" })).toBeTrue();
      const jsm = await jetstreamManager(f.nc);
      const tombstone = await jsm.streams.getMessage(`KV_${f.bucket}`, { last_by_subj: f.subject("deleted") });
      if (tombstone === null) throw new Error("expected the deleted key tombstone");
      await replicated(f, "deleted", tombstone.seq);
    }
    return response;
  };
  try {
    expect((await f.registry.snapshot()).entries.map((entry) => entry.key)).toEqual(["live"]);
    expect(deleted).toBeTrue();
  } finally { f.nc.request = request; }
}), 10_000);

test.each([100_000, 100_001])("snapshot bounds the first physical subject total at one page (%d)", (total) => withSnapshot({ maxEntries: 2 }, async (f) => {
  await f.registry.upsert({ key: "a", value: 1 });
  const request = f.nc.request.bind(f.nc);
  let indexed = 0;
  let values = 0;
  f.nc.request = async (target, payload, options) => {
    if (target.includes(".DIRECT.GET.")) values++;
    const response = await request(target, payload, options);
    if (target.includes(".STREAM.INFO.KV_") && requestText(payload).includes("subjects_filter")) {
      indexed++;
      const info = response.json<StreamInfo>();
      Object.defineProperty(response, "data", { value: new TextEncoder().encode(JSON.stringify({ ...info, total, state: { ...info.state, subjects: indexed === 1 ? info.state.subjects : {} } })) });
    }
    return response;
  };
  try {
    if (total === 100_000) expect((await f.registry.snapshot()).entries.map((entry) => entry.key)).toEqual(["a"]);
    else {
      const error = await f.registry.snapshot().catch((error: unknown) => error);
      expect(error).toBeInstanceOf(SnapshotSubjectLimitError);
      if (!(error instanceof SnapshotSubjectLimitError)) throw error;
      expect(error.maxSubjects).toBe(100_000);
      expect(error.actualSubjects).toBe(100_001);
      expect(values).toBe(0);
    }
    expect(indexed).toBe(1);
  } finally { f.nc.request = request; }
}), 10_000);

const missingResponse = <M extends { headers?: unknown }>(response: M): M => new Proxy(response, {
  get: (target, property) => property === "headers" ? headers(404, "Message Not Found") : Reflect.get(target, property, target),
});

test("the snapshot deadline wins over a silent raw NATS request timeout", () => withSnapshot({}, async (f) => {
  await f.registry.upsert({ key: "live", value: 7 });
  const jsm = await jetstreamManager(f.nc);
  const timeout = jsm.getOptions().timeout;
  if (timeout === undefined) throw new Error("NATS API timeout is required");
  const silent = f.nc.subscribe(`${f.bucket}.silent`, { callback: () => {} });
  await f.nc.flush();
  const request = f.nc.request.bind(f.nc);
  let clock = 0;
  let reads = 0;
  let indexed = 0;
  const now = spyOn(performance, "now").mockImplementation(() => clock);
  f.nc.request = async (target, payload, options) => {
    if (target.includes(".STREAM.INFO.KV_") && requestText(payload).includes("subjects_filter") && ++indexed === 2) {
      return request(silent.getSubject(), payload, options);
    }
    const response = await request(target, payload, options);
    if (target.includes(".DIRECT.GET.")) {
      if (++reads === 2) clock = timeout - 20;
      return missingResponse(response);
    }
    return response;
  };
  try {
    await expect(f.registry.snapshot()).rejects.toBeInstanceOf(SnapshotTimeoutError);
    expect(indexed).toBe(2);
  } finally { now.mockRestore(); f.nc.request = request; silent.unsubscribe(); }
}), 10_000);

test("missing value retry batches share a single recovery budget", () => withSnapshot({}, async (f) => {
  for (let i = 0; i < 33; i++) await f.registry.upsert({ key: `key-${i}`, value: i });
  const jsm = await jetstreamManager(f.nc);
  const timeout = jsm.getOptions().timeout;
  if (timeout === undefined) throw new Error("NATS API timeout is required");
  const request = f.nc.request.bind(f.nc);
  let clock = 0;
  let reads = 0;
  const now = spyOn(performance, "now").mockImplementation(() => clock);
  f.nc.request = async (target, payload, options) => {
    const response = await request(target, payload, options);
    if (target.includes(".DIRECT.GET.")) {
      if (++reads > 33) clock += timeout / 16;
      return missingResponse(response);
    }
    return response;
  };
  try {
    await expect(f.registry.snapshot()).rejects.toBeInstanceOf(SnapshotTimeoutError);
    expect(reads).toBeLessThanOrEqual(65);
  } finally { now.mockRestore(); f.nc.request = request; }
}), 10_000);

test("delete markers expire without reviving older custom-TTL history", () => withSnapshot({ ttlMs: 1_000, history: 3 }, async (f) => {
  const put = await f.registry.upsert({ key: "deleted", value: 7, ttlMs: 180_000 });
  await replicated(f, "deleted", Number(put.revision));
  expect(await f.registry.delete({ key: "deleted" })).toBeTrue();
  const jsm = await jetstreamManager(f.nc);
  const deleted = await jsm.streams.getMessage(`KV_${f.bucket}`, { last_by_subj: f.subject("deleted") });
  expect(deleted?.header.get("KV-Operation")).toBe("DEL");
  expect(deleted?.header.get("Nats-TTL")).toBe("1s");
  expect(deleted?.header.get("Nats-Rollup")).toBe("sub");
  // Observe physical removal, rather than assuming a sleep proves expiry.
  // Rollup must also remove the 180-second PUT before the one-second DEL expires.
  await waitFor(async () => {
    const response = await f.nc.request(`$JS.API.STREAM.INFO.KV_${f.bucket}`, JSON.stringify({ subjects_filter: f.subject("deleted") }));
    const info = response.json<StreamInfo>();
    expect(info.state.messages).toBeLessThanOrEqual(1);
    return Object.keys(info.state.subjects ?? {}).length === 0;
  });
  expect((await f.registry.snapshot()).entries).toEqual([]);
}), 15_000);

test("snapshot retries a follower not-found for an indexed live key", () => withSnapshot({}, async (f) => {
  await f.registry.upsert({ key: "live", value: 7 });
  const request = f.nc.request.bind(f.nc);
  let reads = 0;
  f.nc.request = async (target, payload, options) => {
    const response = await request(target, payload, options);
    if (target.includes(".DIRECT.GET.") && ++reads <= 2) return missingResponse(response);
    return response;
  };
  try {
    expect((await f.registry.snapshot()).entries.map(({ key, value }) => ({ key, value }))).toEqual([{ key: "live", value: 7 }]);
    expect(reads).toBeGreaterThanOrEqual(3);
  } finally { f.nc.request = request; }
}), 10_000);

test.each(["retained", "removed"] as const)("missing recovery checks the leader after a few retries (%s)", (state) => withSnapshot({}, async (f) => {
  await f.registry.upsert({ key: "live", value: 7 });
  await f.registry.upsert({ key: "healthy", value: 8 });
  const jsm = await jetstreamManager(f.nc);
  const timeout = jsm.getOptions().timeout;
  if (timeout === undefined) throw new Error("NATS API timeout is required");
  const request = f.nc.request.bind(f.nc);
  let clock = 0;
  const now = spyOn(performance, "now").mockImplementation(() => clock);
  let indexed = 0;
  let reads = 0;
  f.nc.request = async (target, payload, options) => {
    const response = await request(target, payload, options);
    if (target.includes(".STREAM.INFO.KV_") && requestText(payload).includes("subjects_filter")) indexed++;
    if (target.includes(".DIRECT.GET.") && (target.includes(f.subject("live")) || requestText(payload).includes(f.subject("live")))) {
      reads++;
      if (state === "removed" && reads === 1) await jsm.streams.purge(`KV_${f.bucket}`, { filter: f.subject("live") });
      clock += state === "removed" ? 25 : timeout / 2;
      return missingResponse(response);
    }
    return response;
  };
  try {
    if (state === "removed") {
      expect((await f.registry.snapshot()).entries.map((entry) => entry.key)).toEqual(["healthy"]);
      expect(clock).toBeLessThan(timeout * 0.25);
      expect(reads).toBeLessThanOrEqual(5);
    }
    else await expect(f.registry.snapshot()).rejects.toBeInstanceOf(SnapshotTimeoutError);
    expect(indexed).toBeGreaterThanOrEqual(2);
  } finally { now.mockRestore(); f.nc.request = request; }
}), 10_000);

// The clock advances after the first batch, rather than relying on slow I/O.
test("healthy value batches retain their own API timeout even when the first pass takes longer", () => withSnapshot({}, async (f) => {
  for (let i = 0; i < 33; i++) await f.registry.upsert({ key: `key-${i}`, value: i });
  const jsm = await jetstreamManager(f.nc);
  const timeout = jsm.getOptions().timeout;
  if (timeout === undefined) throw new Error("NATS API timeout is required");
  const request = f.nc.request.bind(f.nc);
  let clock = 0;
  let reads = 0;
  const now = spyOn(performance, "now").mockImplementation(() => clock);
  f.nc.request = async (target, payload, options) => {
    const response = await request(target, payload, options);
    if (target.includes(".DIRECT.GET.") && ++reads === 32) clock = timeout;
    return response;
  };
  try {
    expect((await f.registry.snapshot()).entries).toHaveLength(33);
    expect(reads).toBe(33);
  } finally { now.mockRestore(); f.nc.request = request; }
}), 10_000);
