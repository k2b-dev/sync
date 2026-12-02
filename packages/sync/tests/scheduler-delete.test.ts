import { describe, expect, test } from "bun:test";
import { jetstream, jetstreamManager } from "@nats-io/jetstream";
import { createSync } from "../src/sync.ts";
import { consumerName, resourceIdentity, streamName, subjectRoot, subjectToken } from "../src/naming.ts";
import { connectToCluster } from "./cluster.ts";
import { cleanupNamespaces, testNamespace, waitFor } from "./helpers.ts";

const withReplicas = async (run: (f: Awaited<ReturnType<typeof fixture>>) => Promise<void>) => {
  const f = await fixture();
  try {
    await run(f);
  } finally {
    try {
      await Promise.all(f.syncs.map((sync) => sync.drain({ timeoutMs: 2_000 })));
    } finally {
      try { await cleanupNamespaces(f.connections[0]!, [f.namespace]); }
      finally { await Promise.all(f.connections.map((nc) => nc.close())); }
    }
  }
};

const fixture = async () => {
  const namespace = testNamespace();
  const connections = await Promise.all([
    connectToCluster({ name: "scheduler-delete-a" }),
    connectToCluster({ name: "scheduler-delete-b" }),
  ]);
  const syncs = connections.map((connection) => createSync({ connection, namespace, application: "tests" }));
  const a = syncs[0]!.scheduler({ id: "shared" });
  const b = syncs[1]!.scheduler({ id: "shared" });
  const jsm = await jetstreamManager(connections[0]!);
  const identity = resourceIdentity(namespace, "scheduler", "shared");
  const stream = streamName(identity);
  const durable = consumerName(identity, "task");
  return {
    namespace, connections, syncs, a, b, jsm, stream, durable,
    definition: { id: "task", cron: "0 0 1 1 *", process: async () => {} },
    consumers: async () => (await jsm.streams.info(stream)).state.consumer_count,
  };
};

describe("idempotent scheduler deletion across replicas", () => {
  test("staggered deletes remove a consumer recreated by an older replica", () => withReplicas(async (f) => {
    await f.a.create(f.definition);
    await f.b.create(f.definition);
    await f.a.process();
    await f.b.process();
    await waitFor(async () => (await f.consumers()) === 1);
    const oldConsumer = (await f.jsm.consumers.info(f.stream, f.durable)).config;
    expect(await f.a.delete({ id: "task" })).toBe(true);
    // Reproduce an older binary's recovery from its stale local registry.
    // Explicit recreation also keeps this rolling-update guard valid once
    // the current pull loop no longer recreates deleted schedules.
    await f.jsm.consumers.add(f.stream, oldConsumer);
    expect(await f.b.get({ id: "task" })).toBeNull();
    expect(await f.consumers()).toBe(1);
    expect(await f.b.delete({ id: "task" })).toBe(false);
    expect(await f.a.delete({ id: "task" })).toBe(false);
    await Bun.sleep(3_200); // beyond two scheduler poll windows
    expect(await f.consumers()).toBe(0);
  }), 30_000);

  test("a stale replica does not recreate a deleted schedule's consumer", () => withReplicas(async (f) => {
    await f.a.create(f.definition);
    await f.b.create(f.definition);
    await f.a.process();
    await f.b.process();
    await waitFor(async () => (await f.consumers()) === 1);
    expect(await f.a.delete({ id: "task" })).toBe(true);
    await Bun.sleep(5_000); // let the other replica's pull loop recover
    expect(await f.b.get({ id: "task" })).toBeNull();
    expect(await f.consumers()).toBe(0);
  }), 30_000);

  test("repeated deletes without a definition or consumer are harmless", () => withReplicas(async (f) => {
    expect(await f.a.delete({ id: "task" })).toBe(false);
    expect(await f.b.delete({ id: "task" })).toBe(false);
    await f.a.create(f.definition);
    expect(await f.a.delete({ id: "task" })).toBe(true);
    expect(await f.b.delete({ id: "task" })).toBe(false);
    expect(await f.consumers()).toBe(0);
    expect(await f.a.list()).toEqual([]);
  }));

  test("a missing definition does not skip cancellation, tick, manual-run or run-state cleanup", () => withReplicas(async (f) => {
    await f.a.create(f.definition);
    const worker = await f.a.process();
    await f.a.runNow({ id: "task", requestId: "completed" });
    await waitFor(async () => (await f.a.get({ id: "task" }))?.lastRunId === "task:manual:completed");
    await worker.drain();
    await f.a.runNow({ id: "task", requestId: "retained" });
    const identity = resourceIdentity(f.namespace, "scheduler", "shared");
    const root = subjectRoot(identity);
    const token = subjectToken("task", "schedule id");
    const bucket = `S6_SK_${identity.hash}`;
    await jetstream(f.connections[0]!).publish(`${root}.tick.${token}`, JSON.stringify({ trigger: "schedule" }));
    // Simulate partial cleanup: all other schedule state still exists.
    await f.jsm.streams.purge(`KV_${bucket}`, { filter: `$KV.${bucket}.def.${token}` });
    expect(await f.b.get({ id: "task" })).toBeNull();
    expect(await f.b.delete({ id: "task" })).toBe(false);
    for (const kind of ["sched", "tick", "run"]) {
      expect(await f.jsm.streams.getMessage(f.stream, { last_by_subj: `${root}.${kind}.${token}` })).toBeNull();
    }
    const run = await f.jsm.streams.getMessage(`KV_${bucket}`, { last_by_subj: `$KV.${bucket}.run.${token}` });
    expect(run?.data.length ?? 0).toBe(0);
    expect(await f.consumers()).toBe(0);
  }), 30_000);

  test("delete then create on a running handle starts fresh", () => withReplicas(async (f) => {
    let runs = 0;
    await f.a.create(f.definition);
    await f.a.process();
    await waitFor(async () => (await f.consumers()) === 1);
    // Retained work from the previous schedule must not run after recreation.
    await f.a.pause({ id: "task" });
    await f.a.runNow({ id: "task", requestId: "before-delete" });
    expect(await f.a.delete({ id: "task" })).toBe(true);
    expect(await f.a.create({ ...f.definition, process: async () => { runs += 1; } }))
      .toEqual({ created: true, updated: false });
    await f.a.runNow({ id: "task", requestId: "after-create" });
    await waitFor(() => runs === 1);
    await waitFor(async () => (await f.a.get({ id: "task" }))?.lastRunId === "task:manual:after-create");
    expect((await f.a.get({ id: "task" }))?.runNumber).toBe(1);
    expect(await f.consumers()).toBe(1);
  }), 30_000);

  test("a remote create resumes the old replica after it observed deletion", () => withReplicas(async (f) => {
    let runs = 0;
    await f.a.create(f.definition);
    await f.b.create({ ...f.definition, process: async () => { runs += 1; } });
    await f.b.process();
    await waitFor(async () => (await f.consumers()) === 1);
    expect(await f.a.delete({ id: "task" })).toBe(true);
    await Bun.sleep(3_200);
    expect(await f.consumers()).toBe(0);
    expect(await f.a.create({ ...f.definition, cron: "0 1 1 1 *" }))
      .toEqual({ created: true, updated: false });
    await f.a.runNow({ id: "task", requestId: "remote-create" });
    await waitFor(() => runs === 1);
    expect((await f.b.get({ id: "task" }))?.cron).toBe("0 1 1 1 *");
    expect(await f.consumers()).toBe(1);
  }), 30_000);

  test("starting a stale handle after remote deletion does not provision a consumer", () => withReplicas(async (f) => {
    await f.a.create(f.definition);
    await f.b.create(f.definition);
    expect(await f.a.delete({ id: "task" })).toBe(true);
    await f.b.process();
    await Bun.sleep(3_200);
    expect(await f.consumers()).toBe(0);
  }), 30_000);

  test("a missing schedule does not starve another schedule on the same worker", () => withReplicas(async (f) => {
    let runs = 0;
    await f.a.create(f.definition);
    await f.b.create(f.definition);
    await f.b.create({ ...f.definition, id: "live", process: async () => { runs += 1; } });
    await f.a.delete({ id: "task" });
    await f.b.process({ concurrency: 1 });
    await f.b.runNow({ id: "live", requestId: "not-starved" });
    await waitFor(() => runs === 1);
    expect(await f.b.get({ id: "task" })).toBeNull();
    expect(await f.consumers()).toBe(1);
  }), 30_000);

  test("cleanup failures reject and a later delete can finish without a definition", () => withReplicas(async (f) => {
    await f.a.create(f.definition);
    const worker = await f.a.process();
    await waitFor(async () => (await f.consumers()) === 1);
    const oldConsumer = (await f.jsm.consumers.info(f.stream, f.durable)).config;
    await worker.drain();
    await f.a.delete({ id: "task" });
    await f.jsm.consumers.add(f.stream, oldConsumer);
    const nc = f.connections[1]!;
    const request = nc.request.bind(nc);
    nc.request = async (subject, payload, options) => {
      if (subject.includes(`.CONSUMER.DELETE.${f.stream}.`)) throw new Error("consumer cleanup unavailable");
      return request(subject, payload, options);
    };
    try {
      await expect(f.b.delete({ id: "task" })).rejects.toThrow("consumer cleanup unavailable");
      expect(await f.consumers()).toBe(1);
    } finally { nc.request = request; }
    expect(await f.b.delete({ id: "task" })).toBe(false);
    expect(await f.consumers()).toBe(0);
  }), 30_000);

  test("a lost delete reply succeeds only after consumer absence is confirmed", () => withReplicas(async (f) => {
    await f.a.create(f.definition);
    const worker = await f.a.process();
    await waitFor(async () => (await f.consumers()) === 1);
    await worker.drain();
    const nc = f.connections[0]!;
    const request = nc.request.bind(nc);
    nc.request = async (subject, payload, options) => {
      const response = await request(subject, payload, options);
      if (subject.includes(`.CONSUMER.DELETE.${f.stream}.`)) throw new Error("delete reply lost");
      return response;
    };
    try { expect(await f.a.delete({ id: "task" })).toBe(true); }
    finally { nc.request = request; }
    expect(await f.consumers()).toBe(0);
  }), 30_000);

  for (const recreate of [false, true]) {
    test(`consumer creation finishing after delete ${recreate ? "preserves a new definition" : "does not leak"}`, () => withReplicas(async (f) => {
      let runs = 0;
      await f.a.create(f.definition);
      await f.b.create({ ...f.definition, process: async () => { runs += 1; } });
      const nc = f.connections[1]!;
      const request = nc.request.bind(nc);
      const entered = Promise.withResolvers<void>();
      const release = Promise.withResolvers<void>();
      const created = Promise.withResolvers<void>();
      let intercepted = false;
      nc.request = async (subject, payload, options) => {
        if (!intercepted && subject.includes(`.CONSUMER.DURABLE.CREATE.${f.stream}.`)) {
          intercepted = true;
          entered.resolve();
          await release.promise;
          const response = await request(subject, payload, options);
          created.resolve();
          return response;
        }
        return request(subject, payload, options);
      };
      try {
        await f.b.process();
        await entered.promise;
        expect(await f.a.delete({ id: "task" })).toBe(true);
        if (recreate) {
          expect(await f.a.create(f.definition)).toEqual({ created: true, updated: false });
        }
        release.resolve();
        await created.promise;
        if (recreate) {
          await f.a.runNow({ id: "task", requestId: "late-consumer" });
          await waitFor(() => runs === 1);
          expect(await f.b.get({ id: "task" })).not.toBeNull();
          expect(await f.consumers()).toBe(1);
        } else {
          await waitFor(async () => (await f.consumers()) === 0);
          await Bun.sleep(3_200);
          expect(await f.consumers()).toBe(0);
        }
      } finally {
        release.resolve();
        nc.request = request;
      }
    }), 30_000);
  }
});
