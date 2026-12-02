import { expect, test } from "bun:test";
import { jetstream, jetstreamManager } from "@nats-io/jetstream";
import type { ConsumerInfo, StreamInfo } from "@nats-io/jetstream";
import { headers } from "@nats-io/nats-core";
import type { Payload } from "@nats-io/nats-core";
import type { EphemeralConfig } from "../src/ephemeral.ts";
import { createSync } from "../src/sync.ts";
import { kvBucketName, resourceIdentity, subjectToken } from "../src/naming.ts";
import { connectToCluster } from "./cluster.ts";
import { cleanupNamespaces, testNamespace } from "./helpers.ts";

const requestText = (payload: Payload | undefined): string => typeof payload === "string" ? payload : new TextDecoder().decode(payload);

const snapshotFixture = async (config: Pick<EphemeralConfig, "history" | "maxEntries">) => {
  const namespace = testNamespace();
  const nc = await connectToCluster();
  const sync = createSync({ connection: nc, namespace, application: "snapshot-test" });
  const registry = sync.ephemeral<number>({ id: "snapshot", ttlMs: 180_000, ...config });
  const bucket = kvBucketName(resourceIdentity(namespace, "ephemeral", "snapshot"));
  const subject = (key: string) => `$KV.${bucket}.t.${subjectToken("default", "tenantId")}.k.${subjectToken(key, "key")}`;
  return { namespace, nc, sync, registry, bucket, subject };
};

const withSnapshot = async (
  config: Pick<EphemeralConfig, "history" | "maxEntries">,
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

test.each(["creation", "delivery"] as const)("snapshot retains multiple live keys when the %s pending count ends replay early", async (stage) => {
  const namespace = testNamespace();
  const nc = await connectToCluster();
  const sync = createSync({ connection: nc, namespace, application: "snapshot-test" });
  const registry = sync.ephemeral<number>({ id: "refresh", ttlMs: 180_000 });
  const request = nc.request.bind(nc);
  const subscribe = nc.subscribe.bind(nc);
  let indexed = false;
  let deliveredZero = false;
  let refreshed = false;
  try {
    await registry.upsert({ key: "capabilities/a", value: 1 });
    await registry.upsert({ key: "capabilities/b", value: 2 });
    nc.subscribe = (subject, options) => {
      const callback = options?.callback;
      if (callback === undefined) return subscribe(subject, options);
      return subscribe(subject, { ...options, callback: (error, message) => {
        if (error === null && message.reply?.startsWith("$JS.ACK.")) {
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
      if (stage === "creation" && target.includes(".CONSUMER.CREATE.")) {
        const info = response.json<ConsumerInfo>();
        Object.defineProperty(response, "data", { value: new TextEncoder().encode(JSON.stringify({ ...info, num_pending: 0 })) });
      }
      return response;
    };
    const snapshot = await registry.snapshot();
    expect(refreshed).toBeTrue();
    expect(indexed || deliveredZero).toBeTrue();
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
    await registry.upsert({ key: "capabilities/live", value: 2 });
    await registry.upsert({ key: "capabilities/deleted", value: 3 });
    await registry.delete({ key: "capabilities/deleted" });
    await registry.upsert({ key: "outside/prefix", value: 4 });
    await registry.upsert({ tenantId: "acme", key: "capabilities/tenant", value: 5 });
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
    await js.publish(f.subject(key), new Uint8Array(), { headers: hdrs });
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
    }
    return response;
  };
  try {
    expect((await f.registry.snapshot()).entries.map((entry) => entry.key)).toEqual(["live"]);
    expect(deleted).toBeTrue();
  } finally { f.nc.request = request; }
}), 10_000);

test("subject-index pagination deduplicates keys and stops at the initial total", () => withSnapshot({ maxEntries: 2 }, async (f) => {
  await f.registry.upsert({ key: "a", value: 1 });
  await f.registry.upsert({ key: "b", value: 2 });
  const request = f.nc.request.bind(f.nc);
  const offsets: number[] = [];
  f.nc.request = async (target, payload, options) => {
    const response = await request(target, payload, options);
    const input = requestText(payload);
    if (target.includes(".STREAM.INFO.KV_") && input.includes("subjects_filter")) {
      const offset: unknown = JSON.parse(input).offset;
      if (typeof offset !== "number") throw new Error("missing subject-index offset");
      offsets.push(offset);
      const info = response.json<StreamInfo>();
      // Real indexed keys with a small server page. Movement between pages
      // can repeat a key and increase total; neither should extend the scan.
      const subject = f.subject(offset < 2 ? "a" : "b");
      Object.defineProperty(response, "data", { value: new TextEncoder().encode(JSON.stringify({
        ...info, offset, limit: 1, total: offset === 0 ? 3 : 1_000_000,
        state: { ...info.state, subjects: { [subject]: 1 } },
      })) });
    }
    return response;
  };
  try {
    expect((await f.registry.snapshot()).entries.map((entry) => entry.key).toSorted()).toEqual(["a", "b"]);
    expect(offsets).toEqual([0, 1, 2]);
  } finally { f.nc.request = request; }
}), 10_000);
