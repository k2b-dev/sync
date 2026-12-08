import { describe, expect, spyOn, test } from "bun:test";
import { headers } from "@nats-io/nats-core";
import type { Payload } from "@nats-io/nats-core";
import { JetStreamApiError, jetstream, jetstreamManager } from "@nats-io/jetstream";
import { Kvm } from "@nats-io/kv";
import { purgeEphemeralDeletes } from "../../../scripts/purge-ephemeral-deletes.ts";
import { createSync } from "../src/sync.ts";
import * as consumption from "../src/consume.ts";
import type { SyncEvent } from "../src/events.ts";
import { consumerName, resourceIdentity, streamName, subjectRoot, subjectToken } from "../src/naming.ts";
import { connectToCluster } from "./cluster.ts";
import { cleanupNamespaces, testNamespace, waitFor } from "./helpers.ts";

const requestText = (payload: Payload | undefined): string => typeof payload === "string" ? payload : new TextDecoder().decode(payload);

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
  const events: SyncEvent[] = [];
  const syncs = connections.map((connection) => createSync({ connection, namespace, application: "tests", observe: (event) => { events.push(event); } }));
  const a = syncs[0]!.scheduler({ id: "shared" });
  const b = syncs[1]!.scheduler({ id: "shared" });
  const jsm = await jetstreamManager(connections[0]!);
  const identity = resourceIdentity(namespace, "scheduler", "shared");
  const stream = streamName(identity);
  const durable = consumerName(identity, "task");
  return {
    namespace, connections, syncs, a, b, jsm, stream, durable, events,
    definition: { id: "task", cron: "0 0 1 1 *", process: async () => {} },
    consumers: async () => {
      let count = 0;
      for await (const consumer of jsm.consumers.list(stream)) count += 1;
      return count;
    },
  };
};

// Observe real recovery attempts rather than assuming a poll finished after a delay.
const waitForDefinitionChecks = async (f: Awaited<ReturnType<typeof fixture>>, index = 1): Promise<void> => {
  const nc = f.connections[index]!;
  const request = nc.request.bind(nc);
  let reads = 0;
  nc.request = async (target, payload, options) => {
    if (target.includes(".STREAM.MSG.GET.KV_") && requestText(payload).includes(`.def.${subjectToken("task", "schedule id")}`)) reads += 1;
    return request(target, payload, options);
  };
  try { await waitFor(() => reads >= 2); }
  catch (error) {
    const count = await f.consumers();
    if (count > 0) throw new Error(`deleted schedule still has ${count} consumer(s) after recovery; expected 0`);
    throw error;
  }
  finally { nc.request = request; }
};

describe("idempotent scheduler deletion across replicas", () => {
  for (const recreate of [false, true]) {
    test(`a stale missing direct read cannot terminate an accepted ${recreate ? "recreated" : "new"} run`, () => withReplicas(async (f) => {
      let runs = 0;
      if (recreate) { await f.a.create(f.definition); await f.a.delete({ id: "task" }); }
      await f.a.create({ ...f.definition, process: async () => { runs += 1; } });
      await f.a.process();
      await waitFor(async () => (await f.consumers()) === 1);
      const nc = f.connections[0]!;
      const request = nc.request.bind(nc);
      const bucket = `KV_S6_SK_${resourceIdentity(f.namespace, "scheduler", "shared").hash}`;
      const key = `$KV.${bucket.slice(3)}.def.${subjectToken("task", "schedule id")}`;
      let injected = false;
      let confirmations = 0;
      nc.request = async (target, payload, options) => {
        if (target === `$JS.API.STREAM.MSG.GET.${bucket}` && requestText(payload).includes(key)) confirmations += 1;
        const response = await request(target, payload, options);
        if (!injected && target === `$JS.API.DIRECT.GET.${bucket}.${key}`) {
          injected = true;
          return new Proxy(response, {
            get: (message, property, receiver) => property === "headers" ? headers(404, "Message Not Found") : Reflect.get(message, property, receiver),
          });
        }
        return response;
      };
      try {
        const first = await f.b.runNow({ id: "task", requestId: "stale-read" });
        await waitFor(() => injected);
        expect(await f.b.awaitRun({ id: "task", runId: first.runId, timeoutMs: 2_000 })).toEqual({ completed: true });
        expect(runs).toBe(1);
        const afterConfirmation = confirmations;
        expect(afterConfirmation).toBeGreaterThanOrEqual(1);
        const next = await f.b.runNow({ id: "task", requestId: "healthy-read" });
        expect(await f.b.awaitRun({ id: "task", runId: next.runId, timeoutMs: 2_000 })).toEqual({ completed: true });
        expect(runs).toBe(2);
        expect(confirmations).toBe(afterConfirmation);
      } finally { nc.request = request; }
    }), 30_000);
  }

  test("startup still rejects an existing consumer's delivery drift", () => withReplicas(async (f) => {
    await f.a.create(f.definition);
    const worker = await f.a.process();
    await waitFor(async () => (await f.consumers()) === 1);
    await worker.drain();
    await f.jsm.consumers.update(f.stream, f.durable, { ack_wait: 90_000_000_000 });
    await f.b.create(f.definition);
    await f.b.process();
    await waitFor(() => f.events.some((event) => event.type === "handler_error" && event.error?.includes("ack_wait")));
    expect((await f.jsm.consumers.info(f.stream, f.durable)).config.ack_wait).toBe(90_000_000_000);
  }), 30_000);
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
    await Promise.all(f.syncs.map((sync) => sync.drain()));
    await waitFor(async () => (await f.consumers()) === 0);
  }), 30_000);

  test("a stale replica does not recreate a deleted schedule's consumer", () => withReplicas(async (f) => {
    await f.a.create(f.definition);
    await f.b.create(f.definition);
    await f.a.process();
    await f.b.process();
    await waitFor(async () => (await f.consumers()) === 1);
    expect(await f.a.delete({ id: "task" })).toBe(true);
    await waitForDefinitionChecks(f);
    expect(await f.b.get({ id: "task" })).toBeNull();
    await waitFor(async () => (await f.consumers()) === 0);
  }), 30_000);

  test("repeated deletes without a definition or consumer are harmless", () => withReplicas(async (f) => {
    expect(await f.a.delete({ id: "task" })).toBe(false);
    expect(await f.b.delete({ id: "task" })).toBe(false);
    await f.a.create(f.definition);
    expect(await f.a.delete({ id: "task" })).toBe(true);
    expect(await f.b.delete({ id: "task" })).toBe(false);
    await waitFor(async () => (await f.consumers()) === 0);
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
    await waitFor(async () => (await f.consumers()) === 0);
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
    await waitForDefinitionChecks(f);
    await waitFor(async () => (await f.consumers()) === 0);
    expect(await f.a.create({ ...f.definition, cron: "0 1 1 1 *" }))
      .toEqual({ created: true, updated: false });
    await f.a.runNow({ id: "task", requestId: "remote-create" });
    await waitFor(() => runs === 1);
    expect((await f.b.get({ id: "task" }))?.cron).toBe("0 1 1 1 *");
    expect(await f.consumers()).toBe(1);
  }), 30_000);

  test("duplicate handles in one runtime retain valid same-ID recreation", () => withReplicas(async (f) => {
    const second = f.syncs[0]!.scheduler({ id: "shared" });
    let runs = 0;
    await f.a.create(f.definition);
    await second.create({ ...f.definition, process: async () => { runs += 1; } });
    const worker = await second.process();
    await waitFor(async () => (await f.consumers()) === 1);
    await f.a.delete({ id: "task" });
    await worker.drain();
    await f.a.create(f.definition);
    await second.process();
    await f.a.runNow({ id: "task", requestId: "same-runtime" });
    await waitFor(() => runs === 1);
    expect(() => f.syncs[0]!.scheduler({ id: "shared", delivery: { ackWaitMs: 90_000 } }))
      .toThrow("different config");
  }), 30_000);

  test("same-handle recreation reattaches after the previous pull loop exits", () => withReplicas(async (f) => {
    const runPullLoop = consumption.runPullLoop;
    const exited = Promise.withResolvers<void>();
    const release = Promise.withResolvers<void>();
    let loops = 0;
    // Keep the real broker loop, but hold its completion promise so create
    // deterministically lands between loop exit and served-entry cleanup.
    const loop = spyOn(consumption, "runPullLoop").mockImplementation(async (...args) => {
      const first = ++loops === 1;
      await runPullLoop(...args);
      if (first) { exited.resolve(); await release.promise; }
    });
    let runs = 0;
    try {
      await f.a.create(f.definition);
      await f.a.process();
      await waitFor(async () => (await f.consumers()) === 1);
      await f.a.delete({ id: "task" });
      await exited.promise;
      await f.a.create({ ...f.definition, process: async () => { runs += 1; } });
      expect(loops).toBe(1);
      release.resolve();
      const receipt = await f.a.runNow({ id: "task", requestId: "reattached-loop" });
      expect(await f.a.awaitRun({ id: "task", runId: receipt.runId, timeoutMs: 2_000 })).toEqual({ completed: true });
      expect(loops).toBe(2);
      expect(runs).toBe(1);
    } finally { release.resolve(); loop.mockRestore(); }
  }), 30_000);

  test("starting a stale handle after remote deletion neither provisions nor repeatedly deletes a consumer", () => withReplicas(async (f) => {
    await f.a.create(f.definition);
    await f.b.create(f.definition);
    expect(await f.a.delete({ id: "task" })).toBe(true);
    const nc = f.connections[1]!;
    const request = nc.request.bind(nc);
    let deletes = 0;
    nc.request = async (target, payload, options) => {
      if (target.includes(`.CONSUMER.DELETE.${f.stream}.`)) deletes += 1;
      return request(target, payload, options);
    };
    try {
      const worker = await f.b.process();
      await waitForDefinitionChecks(f); // more than two absent-definition polls
      await worker.drain();
      await waitFor(async () => (await f.consumers()) === 0);
      expect(deletes).toBe(0);
    } finally { nc.request = request; }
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
    await waitFor(async () => (await f.consumers()) === 0);
  }), 30_000);

  test("a lost delete reply succeeds only after consumer absence is confirmed", () => withReplicas(async (f) => {
    await f.a.create(f.definition);
    const worker = await f.a.process();
    await waitFor(async () => (await f.consumers()) === 1);
    await f.a.runNow({ id: "task", requestId: "consumer-ready" });
    await waitFor(async () => (await f.a.get({ id: "task" }))?.lastRunId === "task:manual:consumer-ready");
    await worker.drain();
    const nc = f.connections[0]!;
    const request = nc.request.bind(nc);
    let intercepted = false;
    nc.request = async (subject, payload, options) => {
      const response = await request(subject, payload, options);
      if (subject.includes(`.CONSUMER.DELETE.${f.stream}.`)) {
        intercepted = true;
        throw new Error("delete reply lost");
      }
      return response;
    };
    try { expect(await f.a.delete({ id: "task" })).toBe(true); }
    finally { nc.request = request; }
    expect(intercepted).toBe(true);
    await waitFor(async () => (await f.consumers()) === 0);
  }), 30_000);

  for (const stage of ["verification", "consumer cleanup"] as const) {
    test(`failed post-create ${stage} is retried even when the consumer now exists`, () => withReplicas(async (f) => {
      await f.a.create(f.definition);
      await f.b.create(f.definition);
      const nc = f.connections[1]!;
      const request = nc.request.bind(nc);
      const entered = Promise.withResolvers<void>();
      const release = Promise.withResolvers<void>();
      let created = false;
      let failures = 0;
      nc.request = async (subject, payload, options) => {
        if (subject.includes(`.CONSUMER.DURABLE.CREATE.${f.stream}.`)) {
          entered.resolve();
          await release.promise;
          const response = await request(subject, payload, options);
          created = true;
          return response;
        }
        if (created && failures < 2 && (stage === "verification" ? subject.includes(".STREAM.MSG.GET.KV_") : subject.includes(`.CONSUMER.DELETE.${f.stream}.`))) {
          failures += 1;
          throw new Error("definition verification unavailable");
        }
        return request(subject, payload, options);
      };
      try {
        await f.b.process();
        await entered.promise;
        await f.a.delete({ id: "task" });
        release.resolve();
        await waitFor(() => failures === 2);
        await waitFor(async () => (await f.consumers()) === 0);
        await waitFor(() => f.events.some((event) => event.error?.includes("definition verification unavailable")));
      } finally { release.resolve(); nc.request = request; }
    }), 30_000);
  }

  for (const failVerification of [false, true]) {
    test(`drain waits for late consumer cleanup${failVerification ? " after a verification error" : ""}`, () => withReplicas(async (f) => {
      await f.a.create(f.definition);
      await f.b.create(f.definition);
      const nc = f.connections[1]!;
      const request = nc.request.bind(nc);
      const entered = Promise.withResolvers<void>();
      const release = Promise.withResolvers<void>();
      let created = false;
      let failed = false;
      nc.request = async (subject, payload, options) => {
        if (subject.includes(`.CONSUMER.DURABLE.CREATE.${f.stream}.`)) {
          entered.resolve();
          await release.promise;
          const response = await request(subject, payload, options);
          created = true;
          return response;
        }
        if (failVerification && created && !failed && subject.includes(".STREAM.MSG.GET.KV_")) {
          failed = true;
          throw new Error("post-create read unavailable");
        }
        return request(subject, payload, options);
      };
      const worker = await f.b.process();
      let drained = false;
      let draining: Promise<void> | undefined;
      try {
        await entered.promise;
        await f.a.delete({ id: "task" });
        draining = worker.drain().then(() => { drained = true; });
        await Bun.sleep(50);
        expect(drained).toBe(false);
        release.resolve();
        await draining;
        expect(created).toBe(true);
        expect(failed).toBe(failVerification);
        await waitFor(async () => (await f.consumers()) === 0);
      } finally {
        release.resolve();
        await draining;
        nc.request = request;
        await worker.drain();
      }
    }), 30_000);
  }

  test("a create publication finishing after deletion removes its own orphan schedule", () => withReplicas(async (f) => {
    await f.a.ready();
    const nc = f.connections[1]!;
    const request = nc.request.bind(nc);
    const subject = `${subjectRoot(resourceIdentity(f.namespace, "scheduler", "shared"))}.sched.${subjectToken("task", "schedule id")}`;
    const entered = Promise.withResolvers<void>();
    const release = Promise.withResolvers<void>();
    nc.request = async (target, payload, options) => {
      if (target === subject) { entered.resolve(); await release.promise; }
      return request(target, payload, options);
    };
    const creation = f.b.create(f.definition).catch((error: unknown) => error);
    try {
      await entered.promise;
      expect(await f.a.delete({ id: "task" })).toBe(true);
      release.resolve();
      expect(await creation).toMatchObject({ name: "ConflictError" });
      expect(await f.jsm.streams.getMessage(f.stream, { last_by_subj: subject })).toBeNull();
    } finally { release.resolve(); await creation; nc.request = request; }
    expect(await f.b.create(f.definition)).toEqual({ created: true, updated: false });
  }), 30_000);

  test("create reports ConflictError when delete already removed its publication", () => withReplicas(async (f) => {
    await f.a.ready();
    await f.b.ready();
    const nc = f.connections[1]!;
    const request = nc.request.bind(nc);
    const published = Promise.withResolvers<void>();
    const release = Promise.withResolvers<void>();
    const subject = `${subjectRoot(resourceIdentity(f.namespace, "scheduler", "shared"))}.sched.${subjectToken("task", "schedule id")}`;
    nc.request = async (target, payload, options) => {
      const response = await request(target, payload, options);
      if (target === subject) { published.resolve(); await release.promise; }
      return response;
    };
    const creating = f.b.create(f.definition).catch((error: unknown) => error);
    try {
      await published.promise;
      expect(await f.a.delete({ id: "task" })).toBe(true);
      release.resolve();
      expect(await creating).toMatchObject({ name: "ConflictError" });
    } finally { release.resolve(); await creating; nc.request = request; }
  }), 30_000);

  for (const applied of [false, true]) {
    test(`a generic sequence deletion error is confirmed when ${applied ? "applied" : "not applied"}`, () => withReplicas(async (f) => {
      await f.a.ready(); await f.b.ready();
      const nc = f.connections[1]!;
      const request = nc.request.bind(nc);
      const entered = Promise.withResolvers<void>();
      const release = Promise.withResolvers<void>();
      const subject = `${subjectRoot(resourceIdentity(f.namespace, "scheduler", "shared"))}.sched.${subjectToken("task", "schedule id")}`;
      let failed = false;
      nc.request = async (target, payload, options) => {
        if (target === subject) { entered.resolve(); await release.promise; }
        if (target === `$JS.API.STREAM.MSG.DELETE.${f.stream}`) {
          failed = true;
          if (applied) await request(target, payload, options);
          throw new JetStreamApiError({ code: 500, err_code: 10057, description: "message deletion failed" });
        }
        return request(target, payload, options);
      };
      const creating = f.b.create(f.definition).catch((error: unknown) => error);
      try {
        await entered.promise;
        await f.a.delete({ id: "task" });
        release.resolve();
        expect(await creating).toMatchObject(applied ? { name: "ConflictError" } : { code: 10057 });
        expect(failed).toBe(true);
        expect(await f.jsm.streams.getMessage(f.stream, { last_by_subj: subject }) !== null).toBe(!applied);
      } finally { release.resolve(); await creating; nc.request = request; }
      await f.b.delete({ id: "task" });
    }), 30_000);
  }

  for (const late of ["clock", "manual", "tick"] as const) {
    test(`delete clears a ${late} accepted after its first cutoff and before its definition purge`, () => withReplicas(async (f) => {
      await f.a.ready();
      await f.b.ready();
      const root = subjectRoot(resourceIdentity(f.namespace, "scheduler", "shared"));
      const token = subjectToken("task", "schedule id");
      const key = `$KV.S6_SK_${resourceIdentity(f.namespace, "scheduler", "shared").hash}.def.${token}`;
      const nc = f.connections[0]!;
      const request = nc.request.bind(nc);
      const peer = f.connections[1]!;
      const peerRequest = peer.request.bind(peer);
      const publishing = Promise.withResolvers<void>();
      const publish = Promise.withResolvers<void>();
      const purging = Promise.withResolvers<void>();
      const purge = Promise.withResolvers<void>();
      peer.request = async (target, payload, options) => {
        if (late === "clock" && target === `${root}.sched.${token}`) {
          publishing.resolve(); await publish.promise;
        }
        return peerRequest(target, payload, options);
      };
      nc.request = async (target, payload, options) => {
        if (target === key && options?.headers?.get("KV-Operation") === "PURGE") {
          purging.resolve(); await purge.promise;
        }
        return request(target, payload, options);
      };
      const creating = f.b.create(f.definition);
      let deleting: Promise<boolean> | undefined;
      try {
        if (late === "clock") await publishing.promise;
        else await creating;
        deleting = f.a.delete({ id: "task" });
        await purging.promise;
        publish.resolve();
        await creating;
        if (late === "manual") await f.b.runNow({ id: "task", requestId: "before-purge" });
        if (late === "tick") await jetstream(peer).publish(`${root}.tick.${token}`, JSON.stringify({ trigger: "schedule" }));
        purge.resolve();
        expect(await deleting).toBe(true);
        for (const kind of ["sched", "tick", "run"]) {
          expect(await f.jsm.streams.getMessage(f.stream, { last_by_subj: `${root}.${kind}.${token}` })).toBeNull();
        }
      } finally {
        publish.resolve(); purge.resolve(); await creating; await deleting;
        nc.request = request; peer.request = peerRequest;
      }
    }), 30_000);
  }

  test("delete then identical create admits from the leader before attempting a KV create", () => withReplicas(async (f) => {
    await f.a.create(f.definition);
    await f.b.ready();
    await f.a.delete({ id: "task" });
    const nc = f.connections[1]!;
    const request = nc.request.bind(nc);
    let writing = false;
    nc.request = async (subject, payload, options) => {
      if (subject.startsWith("$KV.")) writing = true;
      if (!writing && subject.includes(".DIRECT.GET.KV_")) throw new Error("follower definition read must not authorize create");
      return request(subject, payload, options);
    };
    try { expect(await f.b.create(f.definition)).toEqual({ created: true, updated: false }); }
    finally { nc.request = request; }
  }), 30_000);

  test("definition CAS prevents deleting a concurrent update", () => withReplicas(async (f) => {
    let runs = 0;
    await f.a.create({ ...f.definition, process: async () => { runs += 1; } });
    const identity = resourceIdentity(f.namespace, "scheduler", "shared");
    const subject = `$KV.S6_SK_${identity.hash}.def.${subjectToken("task", "schedule id")}`;
    const nc = f.connections[0]!;
    const request = nc.request.bind(nc);
    const entered = Promise.withResolvers<void>();
    const release = Promise.withResolvers<void>();
    nc.request = async (target, payload, options) => {
      if (target === subject && options?.headers?.get("KV-Operation") === "PURGE") {
        entered.resolve(); await release.promise;
      }
      return request(target, payload, options);
    };
    const deletion = f.a.delete({ id: "task" }).catch((error: unknown) => error);
    try {
      await entered.promise;
      await f.b.create({ ...f.definition, cron: "0 1 1 1 *" });
      release.resolve();
      expect(await deletion).toMatchObject({ name: "ConflictError" });
      expect((await f.b.get({ id: "task" }))?.cron).toBe("0 1 1 1 *");
    } finally { release.resolve(); await deletion; nc.request = request; }
    expect((await f.a.get({ id: "task" }))?.handlerAvailable).toBe(true);
    await f.a.process();
    await f.b.runNow({ id: "task", requestId: "after-conflict" });
    await waitFor(() => runs === 1);
  }), 30_000);

  test("an absent-definition delete preserves a concurrent create and accepted manual run", () => withReplicas(async (f) => {
    await f.a.create({ ...f.definition, id: "unrelated" });
    await f.b.ready();
    const nc = f.connections[0]!;
    const request = nc.request.bind(nc);
    const entered = Promise.withResolvers<void>();
    const release = Promise.withResolvers<void>();
    let intercepted = false;
    nc.request = async (subject, payload, options) => {
      if (!intercepted && subject === `$JS.API.STREAM.PURGE.${f.stream}`) {
        intercepted = true;
        entered.resolve();
        await release.promise;
      }
      return request(subject, payload, options);
    };
    const deletion = f.a.delete({ id: "task" });
    let runs = 0;
    try {
      await entered.promise;
      await f.b.create({ ...f.definition, process: async () => { runs += 1; } });
      await f.b.runNow({ id: "task", requestId: "new-generation" });
      release.resolve();
      expect(await deletion).toBe(false);
      expect(await f.b.get({ id: "task" })).not.toBeNull();
      await f.b.process();
      await waitFor(() => runs === 1);
    } finally { release.resolve(); await deletion.catch(() => {}); nc.request = request; }
  }), 30_000);

  test("an absent-definition purge preserves accepted work for a recreated consumer", () => withReplicas(async (f) => {
    await f.a.create({ ...f.definition, id: "unrelated" });
    await f.b.ready();
    const nc = f.connections[0]!;
    const request = nc.request.bind(nc);
    const entered = Promise.withResolvers<void>();
    const release = Promise.withResolvers<void>();
    let intercepted = false;
    nc.request = async (target, payload, options) => {
      if (!intercepted && target === `$JS.API.STREAM.PURGE.${f.stream}`) {
        intercepted = true; entered.resolve(); await release.promise;
      }
      return request(target, payload, options);
    };
    let runs = 0;
    const deleting = f.a.delete({ id: "task" });
    try {
      await entered.promise;
      await f.b.create({ ...f.definition, process: async () => { runs += 1; } });
      await f.b.pause({ id: "task" });
      const receipt = await f.b.runNow({ id: "task", requestId: "accepted-during-delete" });
      release.resolve();
      expect(await deleting).toBe(false);
      await f.b.resume({ id: "task" });
      const worker = await f.b.process();
      expect(await f.b.awaitRun({ id: "task", runId: receipt.runId, timeoutMs: 3_000 })).toEqual({ completed: true });
      await worker.drain();
      expect(runs).toBe(1);
    } finally { release.resolve(); await deleting; nc.request = request; }
  }), 30_000);

  test("an outstanding pull on a departing handle returns recreated work", () => withReplicas(async (f) => {
    await f.a.create(f.definition);
    const nc = f.connections[0]!;
    const request = nc.request.bind(nc);
    const publish = nc.publish.bind(nc);
    // Keep the tested pull open with real broker heartbeats rather than
    // requiring lifecycle operations to finish inside the normal 1.5 s poll.
    nc.publish = (target, payload, options) => {
      if (target === `$JS.API.CONSUMER.MSG.NEXT.${f.stream}.${f.durable}`) {
        const pull = JSON.parse(typeof payload === "string" ? payload : new TextDecoder().decode(payload));
        return publish(target, JSON.stringify({ ...pull, expires: 30_000_000_000 }), options);
      }
      return publish(target, payload, options);
    };
    await f.a.process();
    await waitFor(async () => (await f.consumers()) === 1);
    await waitFor(async () => (await f.jsm.consumers.info(f.stream, f.durable)).num_waiting > 0);
    const entered = Promise.withResolvers<void>();
    const release = Promise.withResolvers<void>();
    const settlements = f.connections[1]!.subscribe("$JS.ACK.>");
    const settled = (async () => {
      for await (const msg of settlements) if (msg.subject.includes(f.stream)) return msg.string();
    })();
    await f.connections[1]!.flush();
    let intercepted = false;
    nc.request = async (target, payload, options) => {
      if (!intercepted && target === `$JS.API.STREAM.PURGE.${f.stream}`) {
        intercepted = true; entered.resolve(); await release.promise;
      }
      return request(target, payload, options);
    };
    let runs = 0;
    const deleting = f.a.delete({ id: "task" });
    try {
      await entered.promise;
      await f.b.create({ ...f.definition, process: async () => { runs += 1; } });
      const receipt = await f.b.runNow({ id: "task", requestId: "departing-pull" });
      expect(await settled).toBe("-NAK");
      release.resolve();
      await deleting;
      await f.b.process();
      expect(await f.b.awaitRun({ id: "task", runId: receipt.runId, timeoutMs: 3_000 })).toEqual({ completed: true });
      expect(runs).toBe(1);
    } finally { release.resolve(); await deleting; nc.request = request; nc.publish = publish; settlements.unsubscribe(); await settled; }
  }), 30_000);

  test("deletion clears a real broker tick arriving after its cutoff and before clock removal", () => withReplicas(async (f) => {
    await f.a.create(f.definition);
    const root = subjectRoot(resourceIdentity(f.namespace, "scheduler", "shared"));
    const token = subjectToken("task", "schedule id");
    const schedule = `${root}.sched.${token}`;
    const tick = `${root}.tick.${token}`;
    const message = (await f.jsm.streams.getMessage(f.stream, { last_by_subj: schedule }))!;
    await jetstream(f.connections[1]!).publish(schedule, message.data, {
      schedule: { specification: { every: "1s" }, target: tick, rollup: "sub" },
    });
    const nc = f.connections[0]!;
    const request = nc.request.bind(nc);
    const entered = Promise.withResolvers<void>();
    const release = Promise.withResolvers<void>();
    nc.request = async (target, payload, options) => {
      if (target === `$JS.API.STREAM.PURGE.${f.stream}` && JSON.parse(requestText(payload)).filter === schedule) {
        entered.resolve(); await release.promise;
      }
      return request(target, payload, options);
    };
    const deleting = f.a.delete({ id: "task" });
    try {
      await entered.promise;
      const before = (await f.jsm.streams.info(f.stream)).state.last_seq;
      await waitFor(async () => ((await f.jsm.streams.getMessage(f.stream, { last_by_subj: tick }))?.seq ?? 0) > before);
      release.resolve();
      expect(await deleting).toBe(true);
      expect(await f.jsm.streams.getMessage(f.stream, { last_by_subj: tick })).toBeNull();
    } finally { release.resolve(); await deleting; nc.request = request; }
  }), 30_000);

  for (const control of ["pause", "resume"] as const) {
    test(`${control} cannot leave a consumer created after deletion`, () => withReplicas(async (f) => {
      await f.a.create(f.definition);
      const nc = f.connections[1]!;
      const request = nc.request.bind(nc);
      const entered = Promise.withResolvers<void>();
      const release = Promise.withResolvers<void>();
      let intercepted = false;
      nc.request = async (subject, payload, options) => {
        if (!intercepted && subject.includes(`.CONSUMER.DURABLE.CREATE.${f.stream}.`)) {
          intercepted = true;
          entered.resolve();
          await release.promise;
        }
        return request(subject, payload, options);
      };
      const result = f.b[control]({ id: "task" }).catch((error: unknown) => error);
      try {
        await entered.promise;
        await f.a.delete({ id: "task" });
        release.resolve();
        expect(await result).toMatchObject({ name: "NotFoundError" });
        // Stream INFO can briefly retain the old local consumer count after
        // consumer INFO has confirmed removal of the clustered assignment.
        await waitFor(async () => (await f.consumers()) === 0);
      } finally { release.resolve(); await result; nc.request = request; }
    }), 30_000);
  }

  test("delete retries an in-flight CAS refusal only while its definition revision is unchanged", () => withReplicas(async (f) => {
    await f.a.create(f.definition);
    const nc = f.connections[0]!;
    const request = nc.request.bind(nc);
    const key = `$KV.S6_SK_${resourceIdentity(f.namespace, "scheduler", "shared").hash}.def.${subjectToken("task", "schedule id")}`;
    let purges = 0;
    nc.request = async (target, payload, options) => {
      if (target === key && options?.headers?.get("KV-Operation") === "PURGE") {
        purges += 1;
        if (purges === 1) {
          // NATS rejects a second conditional write before the first one
          // commits. A leader read can still return our original revision.
          throw new JetStreamApiError({ code: 400, err_code: 10164, description: "wrong last sequence" });
        }
      }
      return request(target, payload, options);
    };
    try {
      expect(await f.a.delete({ id: "task" })).toBe(true);
      expect(purges).toBe(2);
    } finally { nc.request = request; }
    expect(await f.b.get({ id: "task" })).toBeNull();
  }), 30_000);

  test("delete stops retrying unchanged contention at the NATS API timeout", () => withReplicas(async (f) => {
    await f.a.create(f.definition);
    const nc = f.connections[0]!;
    const request = nc.request.bind(nc);
    const key = `$KV.S6_SK_${resourceIdentity(f.namespace, "scheduler", "shared").hash}.def.${subjectToken("task", "schedule id")}`;
    const now = performance.now.bind(performance);
    let clock: ReturnType<typeof spyOn> | undefined;
    let purges = 0;
    nc.request = async (target, payload, options) => {
      if (target === key && options?.headers?.get("KV-Operation") === "PURGE") {
        purges += 1;
        clock ??= spyOn(performance, "now").mockImplementation(() => now() + (f.jsm.getOptions().timeout ?? 0));
        throw new JetStreamApiError({ code: 400, err_code: 10164, description: "wrong last sequence" });
      }
      return request(target, payload, options);
    };
    try {
      await expect(f.a.delete({ id: "task" })).rejects.toMatchObject({ name: "ConflictError", message: "scheduler shared: schedule task is contended; retry delete" });
      expect(purges).toBe(1);
    } finally { nc.request = request; clock?.mockRestore(); }
    expect(await f.b.get({ id: "task" })).not.toBeNull();
  }), 30_000);

  test("concurrent deletes finish cleanup and deleting never-created IDs adds no KV entries", () => withReplicas(async (f) => {
    await f.a.create(f.definition);
    const worker = await f.a.process();
    await waitFor(async () => (await f.consumers()) === 1);
    await worker.drain();
    await f.b.ready();
    const key = `$KV.S6_SK_${resourceIdentity(f.namespace, "scheduler", "shared").hash}.def.${subjectToken("task", "schedule id")}`;
    const entered = Promise.withResolvers<void>();
    const release = Promise.withResolvers<void>();
    let purges = 0;
    const requests = f.connections.map((nc) => nc.request.bind(nc));
    f.connections.forEach((nc, index) => {
      nc.request = async (target, payload, options) => {
        if (target === key && options?.headers?.get("KV-Operation") === "PURGE") {
          purges += 1;
          if (purges === 2) entered.resolve();
          await release.promise;
        }
        return requests[index]!(target, payload, options);
      };
    });
    const deleting = Promise.allSettled([f.a.delete({ id: "task" }), f.b.delete({ id: "task" })]);
    try {
      await entered.promise;
      release.resolve();
      expect(await deleting).toEqual([{ status: "fulfilled", value: true }, { status: "fulfilled", value: true }]);
    } finally {
      release.resolve(); await deleting;
      f.connections.forEach((nc, index) => { nc.request = requests[index]!; });
    }
    await waitFor(async () => (await f.consumers()) === 0);
    const bucket = `KV_S6_SK_${resourceIdentity(f.namespace, "scheduler", "shared").hash}`;
    const before = (await f.jsm.streams.info(bucket)).state.messages;
    for (let i = 0; i < 3; i++) expect(await f.a.delete({ id: `never-created-${i}` })).toBe(false);
    expect((await f.jsm.streams.info(bucket)).state.messages).toBeLessThanOrEqual(before);
  }), 30_000);

  test("draining an in-flight handler before the final delete clears late bookkeeping", () => withReplicas(async (f) => {
    const entered = Promise.withResolvers<void>();
    const release = Promise.withResolvers<void>();
    await f.a.create({ ...f.definition, process: async () => { entered.resolve(); await release.promise; } });
    const worker = await f.a.process();
    await f.a.runNow({ id: "task", requestId: "in-flight" });
    try {
      await entered.promise;
      expect(await f.b.delete({ id: "task" })).toBe(true);
      release.resolve();
      await worker.drain();
      expect(await f.b.delete({ id: "task" })).toBe(false);
      await f.b.create(f.definition);
      const info = await f.b.get({ id: "task" });
      expect(info?.runNumber).toBe(0);
      expect(info?.lastRunId).toBeUndefined();
    } finally { release.resolve(); await worker.drain(); }
  }), 30_000);

  for (const stage of ["definition", "schedule", "ticks", "manual"] as const) {
    test(`a failed ${stage} cleanup rejects and repeated deletion finishes it`, () => withReplicas(async (f) => {
      await f.a.create(f.definition);
      await f.a.runNow({ id: "task", requestId: "retained" });
      const nc = f.connections[0]!;
      const request = nc.request.bind(nc);
      const publish = nc.publish.bind(nc);
      const identity = resourceIdentity(f.namespace, "scheduler", "shared");
      const bucket = `S6_SK_${identity.hash}`;
      const filter = `${subjectRoot(identity)}.${{ schedule: "sched", ticks: "tick", manual: "run", definition: "" }[stage]}.${subjectToken("task", "schedule id")}`;
      let failed = false;
      nc.publish = (subject, payload, options) => {
        if (!failed && stage === "definition" && subject === `$KV.${bucket}.def.${subjectToken("task", "schedule id")}`) {
          failed = true;
          throw new Error("cleanup interrupted");
        }
        return publish(subject, payload, options);
      };
      nc.request = async (subject, payload, options) => {
        if (!failed && stage !== "definition" && subject === `$JS.API.STREAM.PURGE.${f.stream}` &&
            JSON.parse(requestText(payload)).filter === filter) {
          failed = true;
          throw new Error("cleanup interrupted");
        }
        return request(subject, payload, options);
      };
      try {
        await expect(f.a.delete({ id: "task" })).rejects.toThrow("cleanup interrupted");
        expect(failed).toBe(true);
      } finally { nc.request = request; nc.publish = publish; }
      await f.a.delete({ id: "task" });
      expect(await f.a.get({ id: "task" })).toBeNull();
      await waitFor(async () => (await f.consumers()) === 0);
      const root = subjectRoot(identity);
      for (const kind of ["sched", "tick", "run"]) {
        expect(await f.jsm.streams.getMessage(f.stream, { last_by_subj: `${root}.${kind}.${subjectToken("task", "schedule id")}` })).toBeNull();
      }
    }), 30_000);
  }

  for (const stage of ["definition", "ticks"] as const) {
    test(`a lost ${stage} purge reply can be recovered by repeating delete`, () => withReplicas(async (f) => {
      await f.a.create(f.definition);
      await f.a.runNow({ id: "task", requestId: "retained" });
      const identity = resourceIdentity(f.namespace, "scheduler", "shared");
      const token = subjectToken("task", "schedule id");
      const nc = f.connections[0]!;
      const request = nc.request.bind(nc);
      let interrupted = false;
      nc.request = async (subject, payload, options) => {
        const response = await request(subject, payload, options);
        if (!interrupted && (stage === "definition"
          ? subject === `$KV.S6_SK_${identity.hash}.def.${token}` && options?.headers?.get("KV-Operation") === "PURGE"
          : subject === `$JS.API.STREAM.PURGE.${f.stream}` && JSON.parse(requestText(payload)).filter === `${subjectRoot(identity)}.tick.${token}`)) {
          interrupted = true;
          throw new Error("purge reply lost");
        }
        return response;
      };
      try {
        await expect(f.a.delete({ id: "task" })).rejects.toThrow("purge reply lost");
        expect(interrupted).toBe(true);
      } finally { nc.request = request; }
      expect(await f.a.delete({ id: "task" })).toBe(false);
      expect(await f.a.get({ id: "task" })).toBeNull();
      await waitFor(async () => (await f.consumers()) === 0);
    }), 30_000);
  }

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
          await waitForDefinitionChecks(f);
          await waitFor(async () => (await f.consumers()) === 0);
        }
      } finally {
        release.resolve();
        nc.request = request;
      }
    }), 30_000);
  }
});

describe("deleted schedule markers", () => {
  const withMarkers = async (run: (f: {
    nc: Awaited<ReturnType<typeof connectToCluster>>;
    scheduler: ReturnType<ReturnType<typeof createSync>["scheduler"]>;
    bucket: string;
    indexed: () => Promise<string[]>;
    token: (kind: "def" | "run", id: string) => string;
  }) => Promise<void>) => {
    const namespace = testNamespace();
    const nc = await connectToCluster({ name: "scheduler-purge-ttl" });
    const sync = createSync({ connection: nc, namespace, application: "tests" });
    try {
      const scheduler = sync.scheduler({ id: "markers" });
      await scheduler.ready();
      const jsm = await jetstreamManager(nc);
      const bucket = `S6_SK_${resourceIdentity(namespace, "scheduler", "markers").hash}`;
      const indexed = async (): Promise<string[]> => {
        const info = await jsm.streams.info(`KV_${bucket}`, { subjects_filter: `$KV.${bucket}.>` });
        return Object.keys(info.state.subjects ?? {}).map((subject) => subject.slice(`$KV.${bucket}.`.length)).toSorted();
      };
      const token = (kind: "def" | "run", id: string) => `${kind}.${subjectToken(id, "schedule id")}`;
      await run({ nc, scheduler, bucket, indexed, token });
    } finally {
      try { await sync.drain({ timeoutMs: 2_000 }); }
      finally {
        try { await cleanupNamespaces(nc, [namespace]); }
        finally { await nc.close(); }
      }
    }
  };
  const definition = (id: string) => ({ id, cron: "0 0 1 1 *", process: async () => {} });
  // Older releases purged without Nats-TTL.
  const writeLegacyMarkers = async (nc: Awaited<ReturnType<typeof connectToCluster>>, bucket: string, keys: string[]) => {
    const store = await new Kvm(nc).open(bucket);
    for (const key of keys) await store.purge(key);
    const jsm = await jetstreamManager(nc);
    for (const key of keys) {
      const marker = await jsm.streams.getMessage(`KV_${bucket}`, { last_by_subj: `$KV.${bucket}.${key}` });
      expect(marker.header.get("KV-Operation")).toBe("PURGE");
      expect(marker.header.get("Nats-TTL")).toBe("");
    }
  };

  // Permanent PURGE subjects filled the definition index until list() hit
  // SubjectIndexOverflowError with no live schedules left (#28).
  test("deletion markers leave the index after the API timeout; a recreated schedule survives", () => withMarkers(async ({ scheduler, indexed, token }) => {
    await scheduler.create(definition("gone"));
    await scheduler.create(definition("kept"));
    const worker = await scheduler.process();
    for (const id of ["gone", "kept"]) {
      const { runId } = await scheduler.runNow({ id, requestId: "r1" });
      expect((await scheduler.awaitRun({ id, runId, timeoutMs: 10_000 })).completed).toBe(true);
    }
    await worker.drain();

    const gone = [token("def", "gone"), token("run", "gone")];
    expect(await scheduler.delete({ id: "gone" })).toBe(true);
    // The markers exist right after deletion, then expire after the API timeout.
    expect(await indexed()).toEqual(expect.arrayContaining(gone));
    expect(await scheduler.delete({ id: "kept" })).toBe(true);
    expect(await scheduler.create(definition("kept"))).toEqual({ created: true, updated: false });

    await waitFor(async () => (await indexed()).every((subject) => !gone.includes(subject)), 15_000);
    await waitFor(async () => (await indexed()).length === 1, 15_000);
    expect(await indexed()).toEqual([token("def", "kept")]);
    expect((await scheduler.list()).map((info) => info.id)).toEqual(["kept"]);
    expect(await scheduler.get({ id: "kept" })).not.toBeNull();
    expect(await scheduler.get({ id: "gone" })).toBeNull();
  }), 40_000);

  test("repeating delete replaces a legacy TTL-less marker with an expiring one", () => withMarkers(async ({ nc, scheduler, bucket, indexed, token }) => {
    const legacy = [token("def", "legacy"), token("run", "legacy")];
    await writeLegacyMarkers(nc, bucket, legacy);
    expect(await scheduler.delete({ id: "legacy" })).toBe(false);
    await waitFor(async () => (await indexed()).length === 0, 15_000);
    expect(await scheduler.list()).toEqual([]);
  }), 40_000);

  test("the legacy cleanup command removes TTL-less scheduler markers and keeps live definitions", () => withMarkers(async ({ nc, scheduler, bucket, indexed, token }) => {
    await scheduler.create(definition("live"));
    await writeLegacyMarkers(nc, bucket, [token("def", "old"), token("run", "old")]);
    // Only markers older than the bucket's marker TTL (1 s) are eligible.
    await Bun.sleep(1_100);
    expect(await purgeEphemeralDeletes(nc, bucket, 10)).toMatchObject({ candidates: 2, purged: 0, applied: false, complete: true });
    expect(await purgeEphemeralDeletes(nc, bucket, 10, true)).toMatchObject({ candidates: 2, purged: 2, complete: true });
    expect(await indexed()).toEqual([token("def", "live")]);
    expect((await scheduler.list()).map((info) => info.id)).toEqual(["live"]);
  }), 40_000);
});
