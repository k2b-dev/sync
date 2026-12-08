import { afterAll, beforeAll, describe, expect, test } from "bun:test";
import { jetstream, jetstreamManager } from "@nats-io/jetstream";
import type { NatsConnection } from "@nats-io/nats-core";
import { createSync } from "../src/sync.ts";
import type { Sync } from "../src/sync.ts";
import type { ScheduleContext } from "../src/scheduler.ts";
import { SyncUsageError } from "../src/errors.ts";
import { Kvm } from "@nats-io/kv";
import { resourceIdentity, streamName, subjectRoot, subjectToken } from "../src/naming.ts";
import { connectToCluster, uniqueName } from "./cluster.ts";
import { cleanupNamespaces, followerNotFound, testNamespace, waitFor } from "./helpers.ts";

let nc: NatsConnection;
let sync: Sync;
const namespace = testNamespace();

/** Publish a crafted broker-style tick directly to a schedule's tick subject. */
const publishFakeTick = async (schedulerId: string, scheduleId: string): Promise<void> => {
  const js = jetstream(nc);
  const jsm = await jetstreamManager(nc);
  for await (const info of jsm.streams.list()) {
    const meta = info.config.metadata;
    if (
      meta?.["sync.kind"] === "scheduler" &&
      meta["sync.namespace"] === namespace &&
      meta["sync.id"] === schedulerId &&
      !info.config.name.startsWith("KV_")
    ) {
      const tickSubject = info.config.subjects.find((s) => s.endsWith(".tick.*"))!.replace("*", Buffer.from(scheduleId).toString("base64url"));
      await js.publish(tickSubject, JSON.stringify({ scheduleId, trigger: "schedule" }));
      return;
    }
  }
  throw new Error("scheduler stream not found");
};

beforeAll(async () => {
  nc = await connectToCluster({ name: "scheduler-test" });
  sync = createSync({ connection: nc, namespace, application: "tests" });
  await sync.ready();
});

afterAll(async () => {
  await sync.drain({ timeoutMs: 2_000 });
  await cleanupNamespaces(nc, [namespace]);
  await nc.close();
});

describe("scheduler definitions", () => {
  test.each(["0 3 * * 5-1", "0 3 * * 1-5-7", "*/2/3 * * * *", "1-5-7 * * * *", "0 0 30 2 1,*"])("rejects invalid %s without changing definitions", async (cron) => {
    const scheduler = sync.scheduler({ id: `invalid-${cron.replaceAll(/\W/g, "-")}` });
    const invalid = { id: "sunday", cron, timezone: "UTC", process: async () => {} };
    await expect(scheduler.create(invalid)).rejects.toBeInstanceOf(SyncUsageError);
    expect(await scheduler.get({ id: "sunday" })).toBeNull();
    await scheduler.create({ ...invalid, cron: "0 3 * * 0" });
    await expect(scheduler.create(invalid)).rejects.toBeInstanceOf(SyncUsageError);
    expect((await scheduler.get({ id: "sunday" }))?.cron).toBe("0 3 * * 0");
  });

  test.each([
    ["7", "0"], ["1-7", "0,1,2,3,4,5,6"], ["5-7", "0,5,6"],
    ["0,7", "0"], ["7,0,7", "0"], ["1-7/2", "0,1,3,5"],
    ["5-7/2", "0,5"], ["6-7/2", "6"], ["7/2", "0"], ["0-7/2", "0,2,4,6"],
    ["*,7", "*,0"], ["2/2,7", "2/2,0"],
  ])("normalizes weekday %s to %s only in the broker clock", async (weekday, normalized) => {
    const id = `normalized-${weekday.replaceAll(/\W/g, "-")}`;
    const scheduler = sync.scheduler({ id });
    const cron = `0 3 * * ${weekday}`;
    await scheduler.create({ id: "sunday", cron, timezone: "UTC", process: async () => {} });
    expect((await scheduler.get({ id: "sunday" }))?.cron).toBe(cron);
    const identity = resourceIdentity(namespace, "scheduler", id);
    const manager = await jetstreamManager(nc);
    const stored = await manager.streams.getMessage(streamName(identity), { last_by_subj: `${subjectRoot(identity)}.sched.${subjectToken("sunday", "schedule id")}` });
    expect(stored.header.get("Nats-Schedule")).toBe(`0 0 3 * * ${normalized}`);
  });

  test.each(["0", "0-6", "0,5-6", "1-6/2", "*/7"])("provisions broker-supported weekday %s", async (weekday) => {
    const scheduler = sync.scheduler({ id: `supported-${weekday.replaceAll(/\W/g, "-")}` });
    const cron = `0 3 * * ${weekday}`;
    expect(await scheduler.create({ id: "supported", cron, timezone: "UTC", process: async () => {} })).toEqual({ created: true, updated: false });
    expect((await scheduler.get({ id: "supported" }))?.cron).toBe(cron);
    const identity = resourceIdentity(namespace, "scheduler", `supported-${weekday.replaceAll(/\W/g, "-")}`);
    const manager = await jetstreamManager(nc);
    const stored = await manager.streams.getMessage(streamName(identity), { last_by_subj: `${subjectRoot(identity)}.sched.${subjectToken("supported", "schedule id")}` });
    expect(stored.header.get("Nats-Schedule")).toBe(`0 ${cron}`);
  });

  test("Sunday-seven broker clocks preserve Europe/Berlin", async () => {
    const schedulerId = "berlin-sunday";
    const scheduler = sync.scheduler({ id: schedulerId });
    await scheduler.create({ id: "sunday", cron: "30 2 * * 7", timezone: "Europe/Berlin", process: async () => {} });
    const identity = resourceIdentity(namespace, "scheduler", schedulerId);
    const manager = await jetstreamManager(nc);
    const clock = await manager.streams.getMessage(streamName(identity), {
      last_by_subj: `${subjectRoot(identity)}.sched.${subjectToken("sunday", "schedule id")}`,
    });
    expect(clock.header.get("Nats-Schedule")).toBe("0 30 2 * * 0");
    expect(clock.header.get("Nats-Schedule-Time-Zone")).toBe("Europe/Berlin");
    expect((await scheduler.get({ id: "sunday" }))?.timezone).toBe("Europe/Berlin");
  });

  test("an invalid stored time zone has a per-item configurationError", async () => {
    const schedulerId = "invalid-zone";
    const scheduler = sync.scheduler({ id: schedulerId });
    await scheduler.create({ id: "valid", cron: "0 3 * * 0", process: async () => {} });
    const identity = resourceIdentity(namespace, "scheduler", schedulerId);
    const store = await new Kvm(nc).open(`S6_SK_${identity.hash}`);
    await store.put(`def.${subjectToken("invalid", "schedule id")}`, JSON.stringify({
      id: "invalid", cron: "0 3 * * 7", timezone: "Mars/Olympus", misfire: "latest",
      createdAt: "2026-08-22T10:00:00Z", updatedAt: "2026-08-22T10:00:00Z",
    }));
    const invalid = await scheduler.get({ id: "invalid" });
    expect(invalid?.nextRunAt).toBeUndefined();
    expect(invalid?.configurationError).toContain("Mars/Olympus");
    const listed = await scheduler.list();
    expect(listed.map((entry) => entry.id)).toEqual(["invalid", "valid"]);
    expect(listed.find((entry) => entry.id === "invalid")?.configurationError).toBe(invalid?.configurationError);
    expect(listed.find((entry) => entry.id === "valid")?.nextRunAt).toBeInstanceOf(Date);
    expect(await scheduler.delete({ id: "invalid" })).toBeTrue();
  });

  test("legacy Sunday-seven and malformed definitions cannot poison inspection or recovery", async () => {
    const scheduler = sync.scheduler({ id: "legacy" });
    const definition = { cron: "0 3 * * 0", timezone: "UTC", process: async () => {} };
    await scheduler.create({ id: "valid", ...definition });
    const identity = resourceIdentity(namespace, "scheduler", "legacy");
    const store = await new Kvm(nc).open(`S6_SK_${identity.hash}`);
    const legacy = [["sunday", "0 3 * * 7"], ["bad-range", "0 3 * * 1-5-7"], ["bad-step", "*/2/3 * * * *"]] as const;
    for (const [id, cron] of legacy) {
      await store.put(`def.${subjectToken(id, "schedule id")}`, JSON.stringify({
        id, cron, timezone: "UTC", misfire: "latest",
        createdAt: "2026-08-22T10:00:00Z", updatedAt: "2026-08-22T10:00:00Z",
      }));
    }
    const listed = await scheduler.list();
    expect(listed.map((entry) => entry.id)).toEqual(["bad-range", "bad-step", "sunday", "valid"]);
    expect(listed.find((entry) => entry.id === "valid")?.nextRunAt).toBeInstanceOf(Date);
    for (const [id] of legacy) {
      const info = await scheduler.get({ id });
      expect(info?.id).toBe(id);
      if (id === "sunday") expect(info?.nextRunAt).toBeInstanceOf(Date);
      else {
        expect(info?.nextRunAt).toBeUndefined();
        expect(info).toHaveProperty("configurationError", expect.any(String));
      }
      expect(await scheduler.create({ id, ...definition })).toEqual({ created: false, updated: true });
      const corrected = await scheduler.get({ id });
      expect(corrected?.nextRunAt).toBeInstanceOf(Date);
      expect(corrected).not.toHaveProperty("configurationError");
      expect(await scheduler.delete({ id })).toBeTrue();
    }
    // Recovery must also work without first correcting the poisoned definition.
    await store.put(`def.${subjectToken("delete-directly", "schedule id")}`, JSON.stringify({
      id: "delete-directly", cron: "0 3 * * 1-5-7", timezone: "UTC", misfire: "latest",
      createdAt: "2026-08-22T10:00:00Z", updatedAt: "2026-08-22T10:00:00Z",
    }));
    expect(await scheduler.delete({ id: "delete-directly" })).toBeTrue();
    expect(await scheduler.get({ id: "delete-directly" })).toBeNull();
    expect((await scheduler.list()).map((entry) => entry.id)).toEqual(["valid"]);
  });

  test("registering unchanged stored Sunday-seven text repairs the missing broker clock", async () => {
    const schedulerId = "legacy-unchanged";
    const scheduler = sync.scheduler({ id: schedulerId });
    await scheduler.ready();
    const identity = resourceIdentity(namespace, "scheduler", schedulerId);
    const store = await new Kvm(nc).open(`S6_SK_${identity.hash}`);
    const cron = "0 3 * * 7";
    await store.put(`def.${subjectToken("sunday", "schedule id")}`, JSON.stringify({
      id: "sunday", cron, timezone: "UTC", misfire: "latest",
      createdAt: "2026-08-22T10:00:00Z", updatedAt: "2026-08-22T10:00:00Z",
    }));
    const manager = await jetstreamManager(nc);
    expect((await manager.streams.info(streamName(identity))).state.messages).toBe(0);
    const info = await scheduler.get({ id: "sunday" });
    expect(info?.nextRunAt).toBeInstanceOf(Date);
    expect(info).not.toHaveProperty("configurationError");
    expect(await scheduler.create({ id: "sunday", cron, process: async () => {} })).toEqual({ created: false, updated: false });
    const clock = await manager.streams.getMessage(streamName(identity), {
      last_by_subj: `${subjectRoot(identity)}.sched.${subjectToken("sunday", "schedule id")}`,
    });
    expect(clock.header.get("Nats-Schedule")).toBe("0 0 3 * * 0");
  });

  test("a poisoned definition does not block workers, ticks, pause/resume or manual runs", async () => {
    const schedulerId = "legacy-worker";
    const scheduler = sync.scheduler({ id: schedulerId });
    const runs: ScheduleContext[] = [];
    for (const id of ["valid", "poisoned"]) {
      await scheduler.create({ id, cron: "0 0 1 1 *", process: async (context) => { runs.push(context); } });
    }
    const identity = resourceIdentity(namespace, "scheduler", schedulerId);
    const store = await new Kvm(nc).open(`S6_SK_${identity.hash}`);
    await store.put(`def.${subjectToken("poisoned", "schedule id")}`, JSON.stringify({
      id: "poisoned", cron: "0 3 * * 1-5-7", timezone: "UTC", misfire: "latest",
      createdAt: "2026-08-22T10:00:00Z", updatedAt: "2026-08-22T10:00:00Z",
    }));
    const worker = await scheduler.process();
    try {
      for (const id of ["valid", "poisoned"]) {
        expect((await scheduler.pause({ id })).paused).toBeTrue();
        expect((await scheduler.resume({ id })).paused).toBeFalse();
        await publishFakeTick(schedulerId, id);
        await waitFor(() => runs.some((run) => run.scheduleId === id && run.trigger === "schedule"), 15_000);
        const manual = await scheduler.runNow({ id, requestId: "beside-poison" });
        expect(await scheduler.awaitRun({ id, runId: manual.runId, timeoutMs: 15_000 })).toEqual({ completed: true });
        expect(runs.filter((run) => run.scheduleId === id).map((run) => run.trigger)).toEqual(["schedule", "manual"]);
      }
      expect((await scheduler.get({ id: "poisoned" }))?.configurationError).toEqual(expect.any(String));
    } finally { await worker.drain(); }
  }, 30_000);

  test("create validates cron and timezone and reports created/updated", async () => {
    const scheduler = sync.scheduler({ id: "defs" });
    const first = await scheduler.create({ id: "daily", cron: "0 3 * * *", process: async () => {} });
    expect(first).toEqual({ created: true, updated: false });
    const same = await scheduler.create({ id: "daily", cron: "0 3 * * *", process: async () => {} });
    expect(same).toEqual({ created: false, updated: false });
    const changed = await scheduler.create({ id: "daily", cron: "30 4 * * *", timezone: "Europe/Berlin", process: async () => {} });
    expect(changed).toEqual({ created: false, updated: true });

    await expect(scheduler.create({ id: "bad", cron: "not a cron", process: async () => {} })).rejects.toThrow("invalid cron");
    await expect(
      scheduler.create({ id: "badtz", cron: "* * * * *", timezone: "Mars/Olympus", process: async () => {} }),
    ).rejects.toThrow();

    const info = await scheduler.get({ id: "daily" });
    expect(info!.cron).toBe("30 4 * * *");
    expect(info!.timezone).toBe("Europe/Berlin");
    expect(info!.misfire).toBe("latest");
    expect(info!.handlerAvailable).toBe(true);
    const nextRunAt = info?.nextRunAt;
    if (nextRunAt === undefined) throw new Error("valid schedule has no nextRunAt");
    expect(nextRunAt.getTime()).toBeGreaterThan(Date.now());
    expect((await scheduler.list()).map((s) => s.id)).toContain("daily");
    expect(await scheduler.get({ id: "missing" })).toBeNull();
  });

  test("delete cancels the broker schedule and removes state", async () => {
    const scheduler = sync.scheduler({ id: "del" });
    await scheduler.create({ id: "gone", cron: "* * * * *", process: async () => {} });
    expect(await scheduler.delete({ id: "gone" })).toBe(true);
    expect(await scheduler.delete({ id: "gone" })).toBe(false);
    expect(await scheduler.get({ id: "gone" })).toBeNull();
    await expect(scheduler.runNow({ id: "gone", requestId: "r1" })).rejects.toThrow("does not exist");
  });
});

describe("scheduler execution", () => {
  test("runNow executes with manual trigger; repeated requestId is one run", async () => {
    const scheduler = sync.scheduler({ id: "manual" });
    const runs: ScheduleContext[] = [];
    await scheduler.create({ id: "task", cron: "0 0 1 1 *", process: async (context) => {
      runs.push(context);
    } });
    const worker = await scheduler.process();

    const first = await scheduler.runNow({ id: "task", requestId: "req-1" });
    const dup = await scheduler.runNow({ id: "task", requestId: "req-1" });
    expect(dup.runId).toBe(first.runId);
    await waitFor(() => runs.length >= 1, 15_000);
    await Bun.sleep(500);
    expect(runs).toHaveLength(1);
    expect(runs[0]!.trigger).toBe("manual");
    expect(runs[0]!.runId).toBe("task:manual:req-1");
    expect(runs[0]!.runNumber).toBe(1);

    const second = await scheduler.runNow({ id: "task", requestId: "req-2" });
    expect(second.runId).toBe("task:manual:req-2");
    await waitFor(() => runs.length >= 2, 15_000);
    expect(runs[1]!.runNumber).toBe(2);
    const info = await scheduler.get({ id: "task" });
    expect(info!.runNumber).toBe(2);
    await worker.drain();
  }, 30_000);

  test("misfire latest coalesces accumulated ticks to the newest slot", async () => {
    const scheduler = sync.scheduler({ id: "latest" });
    const executed: string[] = [];
    await scheduler.create({ id: "coalesce", cron: "0 0 1 1 *", misfire: "latest", process: async (context) => {
      executed.push(context.runId);
    } });
    // Three accumulated broker ticks while every worker was offline.
    await publishFakeTick("latest", "coalesce");
    await publishFakeTick("latest", "coalesce");
    await publishFakeTick("latest", "coalesce");
    const worker = await scheduler.process();
    await waitFor(() => executed.length >= 1, 15_000);
    await Bun.sleep(700);
    expect(executed).toHaveLength(1); // only the newest slot ran
    await worker.drain();
  }, 30_000);

  test("misfire all executes every retained slot", async () => {
    const scheduler = sync.scheduler({ id: "all" });
    const executed: number[] = [];
    await scheduler.create({ id: "each", cron: "0 0 1 1 *", misfire: "all", process: async (context) => {
      executed.push(context.runNumber);
    } });
    await publishFakeTick("all", "each");
    await publishFakeTick("all", "each");
    await publishFakeTick("all", "each");
    const worker = await scheduler.process();
    await waitFor(() => executed.length >= 3, 20_000);
    expect(executed).toEqual([1, 2, 3]);
    await worker.drain();
  }, 30_000);

  test("failed runs retry with backoff, then count as failures", async () => {
    const scheduler = sync.scheduler({
      id: "failing",
      delivery: { maxAttempts: 2, backoffMs: [200], ackWaitMs: 5_000 },
    });
    const attempts: number[] = [];
    await scheduler.create({ id: "broken", cron: "0 0 1 1 *", process: async (context) => {
      attempts.push(context.attempt);
      throw new Error("handler down");
    } });
    const worker = await scheduler.process();
    await scheduler.runNow({ id: "broken", requestId: "go" });
    await waitFor(() => attempts.length >= 2, 15_000);
    await waitFor(async () => (await scheduler.get({ id: "broken" }))!.failureCount === 1, 15_000);
    expect(attempts).toEqual([1, 2]);
    await worker.drain();
  }, 30_000);

  test("runs of one schedule never overlap even with spare concurrency", async () => {
    const scheduler = sync.scheduler({ id: "serial" });
    let active = 0;
    let maxActive = 0;
    let runs = 0;
    await scheduler.create({ id: "slow", cron: "0 0 1 1 *", process: async () => {
      active += 1;
      maxActive = Math.max(maxActive, active);
      await Bun.sleep(300);
      active -= 1;
      runs += 1;
    } });
    const worker = await scheduler.process({ concurrency: 4 });
    await scheduler.runNow({ id: "slow", requestId: "a" });
    await scheduler.runNow({ id: "slow", requestId: "b" });
    await scheduler.runNow({ id: "slow", requestId: "c" });
    await waitFor(() => runs >= 3, 20_000);
    expect(maxActive).toBe(1);
    await worker.drain();
  }, 30_000);

  test("broker produces real cron ticks while no worker is running", async () => {
    const scheduler = sync.scheduler({ id: "broker" });
    const executed: ScheduleContext[] = [];
    // Every minute; the broker fires this without any Sync worker.
    await scheduler.create({ id: "minutely", cron: "* * * * *", misfire: "latest", process: async (context) => {
      executed.push(context);
    } });
    // Wait (workerless) until the broker has produced at least one tick.
    const jsm = await jetstreamManager(nc);
    let tickSeen = false;
    const deadline = Date.now() + 70_000;
    while (!tickSeen && Date.now() < deadline) {
      for await (const info of jsm.streams.list()) {
        const meta = info.config.metadata;
        if (meta?.["sync.kind"] === "scheduler" && meta["sync.namespace"] === namespace && meta["sync.id"] === "broker") {
          tickSeen = info.state.messages > 1; // schedule message + >=1 tick
        }
      }
      if (!tickSeen) await Bun.sleep(1_000);
    }
    expect(tickSeen).toBe(true);
    // A worker starting later processes the offline tick.
    const worker = await scheduler.process();
    await waitFor(() => executed.length >= 1, 15_000);
    expect(executed[0]!.trigger).toBe("schedule");
    expect(executed[0]!.slot.getTime()).toBeGreaterThan(Date.now() - 120_000);
    await scheduler.delete({ id: "minutely" });
    await worker.drain();
  }, 100_000);
});

describe("hardening regressions", () => {
  test("tick floods cannot evict the schedule definition — the broker clock survives", async () => {
    const scheduler = sync.scheduler({
      id: "evict",
      retention: { maxAgeMs: 60 * 60 * 1_000, maxTicksPerSchedule: 5 },
    });
    await scheduler.create({ id: "survivor", cron: "0 0 1 1 *", process: async () => {} });
    // Flood far past the per-schedule tick bound.
    for (let i = 0; i < 25; i++) await publishFakeTick("evict", "survivor");

    const jsm = await jetstreamManager(nc);
    let schedMessages = 0;
    let tickMessages = 0;
    for await (const info of jsm.streams.list()) {
      const meta = info.config.metadata;
      if (meta?.["sync.kind"] === "scheduler" && meta["sync.namespace"] === namespace && meta["sync.id"] === "evict" && !info.config.name.startsWith("KV_")) {
        const detailed = await jsm.streams.info(info.config.name, { subjects_filter: ">" });
        for (const [subject, count] of Object.entries(detailed.state.subjects ?? {})) {
          if (subject.includes(".sched.")) schedMessages += count;
          if (subject.includes(".tick.")) tickMessages += count;
        }
      }
    }
    // Old ticks were evicted per subject, the schedule definition was not.
    expect(tickMessages).toBeLessThanOrEqual(5);
    expect(schedMessages).toBe(1);
  }, 30_000);

  test("concurrent create of the same schedule from two instances is race-free", async () => {
    const other = createSync({ connection: nc, namespace, application: "tests" });
    const a = sync.scheduler({ id: "race" });
    const b = other.scheduler({ id: "race" });
    const definition = { id: "shared", cron: "0 5 * * *", process: async () => {} };
    const [ra, rb] = await Promise.all([a.create(definition), b.create(definition)]);
    // Exactly one side created; the other saw it as existing/unchanged.
    expect([ra.created, rb.created].filter(Boolean)).toHaveLength(1);
    const info = await a.get({ id: "shared" });
    expect(info!.cron).toBe("0 5 * * *");
  }, 30_000);

  test("delete then re-create keeps a live worker serving the schedule", async () => {
    const scheduler = sync.scheduler({ id: "recreate" });
    const runs: string[] = [];
    await scheduler.create({ id: "phoenix", cron: "0 0 1 1 *", process: async (context) => {
      runs.push(context.runId);
    } });
    const worker = await scheduler.process();
    await scheduler.runNow({ id: "phoenix", requestId: "r1" });
    await waitFor(() => runs.length >= 1, 15_000);

    expect(await scheduler.delete({ id: "phoenix" })).toBe(true);
    await Bun.sleep(500);
    await scheduler.create({ id: "phoenix", cron: "0 0 1 1 *", process: async (context) => {
      runs.push(context.runId);
    } });
    await scheduler.runNow({ id: "phoenix", requestId: "r2" });
    await waitFor(() => runs.length >= 2, 20_000);
    expect(runs[1]).toBe("phoenix:manual:r2");
    await worker.drain();
  }, 45_000);
});

describe("pause and resume", () => {
  test("a paused schedule stops executing; resume applies the misfire policy", async () => {
    const scheduler = sync.scheduler({ id: "pauser" });
    const runs: string[] = [];
    await scheduler.create({ id: "job", cron: "0 0 1 1 *", misfire: "latest", process: async (c) => {
      runs.push(c.runId);
    } });
    const worker = await scheduler.process();
    expect((await scheduler.pause({ id: "job" })).paused).toBe(true);
    await scheduler.runNow({ id: "job", requestId: "r1" });
    await Bun.sleep(1_500);
    expect(runs).toEqual([]);
    await scheduler.resume({ id: "job" });
    await waitFor(() => runs.length === 1, 15_000);
    await worker.drain();
  }, 30_000);
});

describe("run introspection", () => {
  test("awaitRun resolves on completion; get() exposes lastRunId, timestamps, lastError lifecycle", async () => {
    const scheduler = sync.scheduler({
      id: "introspect",
      delivery: { maxAttempts: 1, backoffMs: [100], ackWaitMs: 5_000 },
    });
    let fail = true;
    await scheduler.create({ id: "job", cron: "0 0 1 1 *", process: async () => {
      if (fail) throw new Error("boom-introspect");
    } });
    const worker = await scheduler.process();

    const failed = await scheduler.runNow({ id: "job", requestId: "r1" });
    const failedResult = await scheduler.awaitRun({ id: "job", runId: failed.runId, timeoutMs: 15_000 });
    expect(failedResult.completed).toBe(true);
    expect(failedResult.error).toContain("boom-introspect");
    let info = await scheduler.get({ id: "job" });
    expect(info!.lastError).toContain("boom-introspect");
    expect(info!.createdAt).toBeInstanceOf(Date);
    expect(info!.updatedAt).toBeInstanceOf(Date);

    fail = false;
    const ok = await scheduler.runNow({ id: "job", requestId: "r2" });
    const okResult = await scheduler.awaitRun({ id: "job", runId: ok.runId, timeoutMs: 15_000 });
    expect(okResult.completed).toBe(true);
    expect(okResult.error).toBeUndefined();
    info = await scheduler.get({ id: "job" });
    expect(info!.lastError).toBeUndefined(); // cleared by the success
    expect(info!.lastRunId).toBe(ok.runId);
    expect(info!.lastCompletedAt).toBeInstanceOf(Date);

    // Timeout path: no such run settled.
    const missing = await scheduler.awaitRun({ id: "job", runId: "job:manual:never", timeoutMs: 1_000 });
    expect(missing.completed).toBe(false);
    await worker.drain();
  }, 60_000);
});

describe("lagging follower reads", () => {
  test("runNow() right after create() finds the schedule", async () => {
    const id = "follower-run-now";
    const scheduler = sync.scheduler({ id });
    await scheduler.create({ id: "task", cron: "0 3 * * 0", timezone: "UTC", process: async () => {} });
    const lagging = followerNotFound(nc, `KV_S6_SK_${resourceIdentity(namespace, "scheduler", id).hash}`);
    let receipt: { runId: string };
    try {
      receipt = await scheduler.runNow({ id: "task", requestId: "first" });
    } finally { lagging.restore(); }
    expect(lagging.answered()).toBeGreaterThan(0);
    const worker = await scheduler.process();
    try {
      expect(await scheduler.awaitRun({ id: "task", runId: receipt.runId, timeoutMs: 10_000 })).toEqual({ completed: true });
    } finally { await worker.drain(); }
  }, 20_000);
});
