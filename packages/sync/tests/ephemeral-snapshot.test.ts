import { expect, test } from "bun:test";
import type { ConsumerInfo } from "@nats-io/jetstream";
import { createSync } from "../src/sync.ts";
import { connectToCluster } from "./cluster.ts";
import { cleanupNamespaces, testNamespace } from "./helpers.ts";

test.each(["creation", "later"] as const)("snapshot retains a live key when refresh drops the %s pending count to zero", async (stage) => {
  const namespace = testNamespace();
  const nc = await connectToCluster();
  const sync = createSync({ connection: nc, namespace, application: "snapshot-test" });
  const registry = sync.ephemeral<number>({ id: "refresh", ttlMs: 180_000 });
  const request = nc.request.bind(nc);
  let refreshed = false;
  try {
    await registry.upsert({ key: "capabilities/test", value: 1 });
    nc.request = async (target, payload, options) => {
      const response = await request(target, payload, options);
      let zeroPending = false;
      if (!refreshed && target.includes(".CONSUMER.CREATE.")) {
        const info = response.json<ConsumerInfo>();
        expect(info.num_pending).toBe(1);
        refreshed = true;
        expect(await registry.touch({ key: "capabilities/test" })).toBeTrue();
        zeroPending = stage === "creation";
      } else if (target.includes(".CONSUMER.INFO.")) {
        zeroPending = true;
      }
      if (zeroPending) {
        // NATS 2.14.3 returned zero in both CREATE and INFO replies during
        // refresh, with delivered.consumer_seq still zero and a live PUT.
        // Force that metadata interleaving without sleeps or deleting data.
        const info = response.json<ConsumerInfo>();
        Object.defineProperty(response, "data", {
          value: new TextEncoder().encode(JSON.stringify({ ...info, num_pending: 0 })),
        });
      }
      return response;
    };
    const snapshot = await registry.snapshot();
    expect(refreshed).toBeTrue();
    expect(snapshot.entries.map(({ key, value }) => ({ key, value }))).toEqual([{ key: "capabilities/test", value: 1 }]);
  } finally {
    nc.request = request;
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
