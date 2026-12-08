import { afterAll, beforeAll, describe, expect, spyOn, test } from "bun:test";
import { headers } from "@nats-io/nats-core";
import type { NatsConnection } from "@nats-io/nats-core";
import { jetstreamManager } from "@nats-io/jetstream";
import type { StreamInfoRequestOptions } from "@nats-io/jetstream";
import { Kvm } from "@nats-io/kv";
import { purgeEphemeralDeletes } from "../../../scripts/purge-ephemeral-deletes.ts";
import { createSync } from "../src/sync.ts";
import type { Sync } from "../src/sync.ts";
import { SnapshotOverflowError } from "../src/errors.ts";
import type { EphemeralEvent } from "../src/ephemeral.ts";
import { kvBucketName, resourceIdentity, subjectToken } from "../src/naming.ts";
import { connectToCluster, uniqueName } from "./cluster.ts";
import { cleanupNamespaces, leaderNotReadyOnce, testNamespace, waitFor } from "./helpers.ts";

type Presence = { user: string; status: string };

let nc: NatsConnection;
let sync: Sync;
const namespace = testNamespace();

beforeAll(async () => {
  nc = await connectToCluster({ name: "ephemeral-test" });
  sync = createSync({ connection: nc, namespace, application: "tests" });
  await sync.ready();
});

afterAll(async () => {
  await sync.drain({ timeoutMs: 2_000 });
  await cleanupNamespaces(nc, [namespace]);
  await nc.close();
});

describe("ephemeral state", () => {
  test("upsert, snapshot, remove — tenant and prefix scoped", async () => {
    const registry = sync.ephemeral<Presence>({ id: "registry", ttlMs: 60_000 });
    await registry.upsert({ key: "svc/api-1", value: { user: "api-1", status: "up" } });
    await registry.upsert({ key: "svc/api-2", value: { user: "api-2", status: "up" } });
    await registry.upsert({ key: "worker/w-1", value: { user: "w-1", status: "up" } });
    await registry.upsert({ key: "svc/other", tenantId: "acme", value: { user: "x", status: "up" } });

    const all = await registry.snapshot();
    expect(all.entries.map((e) => e.key).toSorted()).toEqual(["svc/api-1", "svc/api-2", "worker/w-1"]);

    const svc = await registry.snapshot({ prefix: "svc/" });
    expect(svc.entries).toHaveLength(2);

    const acme = await registry.snapshot({ tenantId: "acme" });
    expect(acme.entries.map((e) => e.key)).toEqual(["svc/other"]);

    expect(await registry.delete({ key: "svc/api-2" })).toBe(true);
    expect(await registry.delete({ key: "svc/api-2" })).toBe(false);
    expect((await registry.snapshot({ prefix: "svc/" })).entries).toHaveLength(1);
  });

  test("keys expire by TTL; touch refreshes the TTL", async () => {
    const presence = sync.ephemeral<Presence>({ id: "presence", ttlMs: 1_000 });
    await presence.upsert({ key: "gone", value: { user: "a", status: "up" } });
    await presence.upsert({ key: "kept", value: { user: "b", status: "up" } });
    await Bun.sleep(700);
    expect(await presence.touch({ key: "kept" })).toBe(true);
    await Bun.sleep(800);
    // "gone" expired (1s TTL), "kept" was refreshed at ~700ms.
    const snap = await presence.snapshot();
    expect(snap.entries.map((e) => e.key)).toEqual(["kept"]);
    expect(await presence.touch({ key: "gone" })).toBe(false);
  }, 15_000);

  test("watch streams upserts, deletes, and TTL expiry", async () => {
    const live = sync.ephemeral<Presence>({ id: "watch", ttlMs: 1_000 });
    const controller = new AbortController();
    const events: EphemeralEvent<Presence>[] = [];
    (async () => {
      for await (const event of live.watch({ signal: controller.signal })) events.push(event);
    })();
    await Bun.sleep(250);
    await live.upsert({ key: "a", value: { user: "a", status: "up" }, ttlMs: 60_000 });
    await live.upsert({ key: "b", value: { user: "b", status: "up" }, ttlMs: 1_000 });
    await live.delete({ key: "a" });
    await waitFor(() => events.length >= 4, 15_000); // upsert a, upsert b, delete a, expire b
    controller.abort();
    expect(events[0]).toMatchObject({ type: "upsert" });
    expect(events[1]).toMatchObject({ type: "upsert" });
    expect(events[2]).toMatchObject({ type: "delete", key: "a" });
    expect(events[3]).toMatchObject({ type: "expire", key: "b" });
  }, 20_000);

  test("watch after snapshot revision sees only later changes; stale revision requires resync", async () => {
    const state = sync.ephemeral<Presence>({ id: "resume", ttlMs: 60_000, history: 1 });
    await state.upsert({ key: "one", value: { user: "1", status: "up" } });
    const snap = await state.snapshot();
    await state.upsert({ key: "two", value: { user: "2", status: "up" } });

    const events: EphemeralEvent<Presence>[] = [];
    const controller = new AbortController();
    (async () => {
      for await (const event of state.watch({ after: snap.revision, signal: controller.signal })) events.push(event);
    })();
    await waitFor(() => events.length >= 1);
    controller.abort();
    expect(events[0]).toMatchObject({ type: "upsert", entry: { key: "two" } });

    // A revision far below the bucket's first sequence demands a resync.
    const stale: EphemeralEvent<Presence>[] = [];
    // Force first_seq forward: overwrite "one" repeatedly (history=1 evicts).
    for (let i = 0; i < 5; i++) await state.upsert({ key: "one", value: { user: "1", status: `v${i}` } });
    for await (const event of state.watch({ after: "0" })) {
      stale.push(event);
      break;
    }
    expect(stale[0]!.type).toBe("resync_required");
  }, 20_000);

  test("snapshot bounds count live entries and omit tombstones", async () => {
    const state = sync.ephemeral<number>({ id: "snapshot-tombstones", ttlMs: 60_000, maxEntries: 2 });
    // Cross the snapshot's value-fetch chunk while keeping only two live keys.
    for (let index = 0; index < 35; index++) {
      const key = `old/${index}`;
      await state.upsert({ key, value: index });
      await state.delete({ key });
    }
    await state.upsert({ key: "live/a", value: 1 });
    await state.upsert({ key: "live/b", value: 2 });
    const request = nc.request.bind(nc);
    // A follower can still return a pre-delete PUT. The operation check for
    // subjects from the leader's index must therefore read the leader too.
    const replicaRead = spyOn(nc, "request").mockImplementation((...args) => {
      if (args[0].includes(".DIRECT.GET.")) throw new Error("snapshot read a possibly stale replica");
      return request(...args);
    });
    try {
      expect((await state.snapshot()).entries.map((entry) => entry.key).toSorted()).toEqual(["live/a", "live/b"]);
      await state.upsert({ key: "other/c", value: 3 });
      expect((await state.snapshot({ prefix: "live/" })).entries).toHaveLength(2);
      await expect(state.snapshot()).rejects.toBeInstanceOf(SnapshotOverflowError);
    } finally { replicaRead.mockRestore(); }
  });

  test("bounded snapshot overflows explicitly", async () => {
    const tiny = sync.ephemeral<number>({ id: "tiny", ttlMs: 60_000, maxEntries: 2 });
    await tiny.upsert({ key: "a", value: 1 });
    await tiny.upsert({ key: "b", value: 2 });
    await tiny.upsert({ key: "c", value: 3 });
    await expect(tiny.snapshot()).rejects.toBeInstanceOf(SnapshotOverflowError);
  });
});

describe("hardening regressions", () => {
  test("one-off legacy delete cleanup is bounded, age-gated and preserves a concurrent renewal", async () => {
    const state = sync.ephemeral<number>({ id: "legacy-delete-cleanup", ttlMs: 1_000, history: 3, replicas: 1 });
    await state.ready();
    const resource = (await sync.resources()).find((entry) => entry.id === "legacy-delete-cleanup")!;
    const stream = resource.natsNames[0]!;
    const bucket = stream.slice(3);
    const jsm = await jetstreamManager(nc);
    const store = await new Kvm(nc).open(bucket, { allow_direct: false });
    const rawKey = (key: string) => `t.${subjectToken("default", "tenantId")}.k.${subjectToken(key, "key")}`;
    for (const key of ["old", "raced", "revived"]) {
      await state.upsert({ key, value: 1, ttlMs: 60_000 });
      await store.delete(rawKey(key)); // Old releases wrote DEL without Nats-TTL.
    }
    await state.upsert({ key: "revived", value: 2, ttlMs: 60_000 });
    const old = await jsm.streams.getMessage(stream, { last_by_subj: `$KV.${bucket}.${rawKey("raced")}` });
    await waitFor(() => Date.now() > old.time.getTime() + 1_000);
    await state.upsert({ key: "fresh", value: 3, ttlMs: 60_000 });
    await store.delete(rawKey("fresh"));
    expect(await purgeEphemeralDeletes(nc, bucket, 1)).toMatchObject({ scanned: 1, complete: false, nextOffset: 1 });
    expect(await purgeEphemeralDeletes(nc, bucket, 4)).toMatchObject({ scanned: 4, candidates: 2, purged: 0, applied: false });
    const request = nc.request.bind(nc);
    const requests = spyOn(nc, "request").mockImplementation(async (...args) => {
      if (args[0].endsWith(`.STREAM.PURGE.${stream}`)) {
        const purge = JSON.parse(typeof args[1] === "string" ? args[1] : new TextDecoder().decode(args[1]));
        if (purge.filter === `$KV.${bucket}.${rawKey("raced")}`) {
          await state.upsert({ key: "raced", value: 7, ttlMs: 60_000 });
        }
      }
      return request(...args);
    });
    try {
      expect(await purgeEphemeralDeletes(nc, bucket, 4, true)).toMatchObject({ candidates: 2, applied: true });
    } finally { requests.mockRestore(); }
    expect(await store.get(rawKey("old"))).toBeNull();
    expect((await store.get(rawKey("fresh")))?.operation).toBe("DEL");
    expect((await state.snapshot()).entries.map((entry) => [entry.key, entry.value]).toSorted()).toEqual([["raced", 7], ["revived", 2]]);
  }, 15_000);

  test("legacy cleanup pages a large subject index and resumes within its visit bound", async () => {
    const state = sync.ephemeral<number>({ id: "legacy-cleanup-pages", ttlMs: 60_000, replicas: 1 });
    for (let index = 0; index < 5; index++) await state.upsert({ key: String(index), value: index });
    const resource = (await sync.resources()).find((entry) => entry.id === "legacy-cleanup-pages")!;
    const stream = resource.natsNames[0]!;
    const bucket = stream.slice(3);
    const jsm = await jetstreamManager(nc);
    const info = await jsm.streams.info(stream, { subjects_filter: `$KV.${bucket}.>` });
    const subjects = Object.keys(info.state.subjects!);
    const api = uniqueName("CLEANUP_PAGES");
    const offsets: number[] = [];
    const sub = nc.subscribe(`${api}.STREAM.INFO.${stream}`, {
      callback: (_error, message) => {
        const request = message.json<StreamInfoRequestOptions>();
        const offset = request.offset ?? 0;
        offsets.push(offset);
        const page = Object.fromEntries(subjects.slice(offset, offset + 2).map((subject) => [subject, 1]));
        message.respond(JSON.stringify({ ...info, state: { ...info.state, subjects: page }, offset, total: 5, limit: 2 }));
      },
    });
    const request = nc.request.bind(nc);
    const requests = spyOn(nc, "request").mockImplementation((subject, data, options) => {
      if (subject.endsWith(`.STREAM.INFO.${stream}`) && data && data.length > 0) {
        const payload = JSON.parse(typeof data === "string" ? data : new TextDecoder().decode(data));
        if (payload.subjects_filter) return request(`${api}.STREAM.INFO.${stream}`, data, options);
      }
      return request(subject, data, options);
    });
    try {
      expect(await purgeEphemeralDeletes(nc, bucket, 3, true)).toMatchObject({ scanned: 3, complete: false, nextOffset: 3, candidates: 0 });
      expect(await purgeEphemeralDeletes(nc, bucket, 3, true, 3)).toMatchObject({ scanned: 2, complete: true, nextOffset: 0, candidates: 0 });
      expect(offsets).toEqual([0, 2, 3]);
    } finally { requests.mockRestore(); sub.unsubscribe(); }
    expect((await state.snapshot()).entries).toHaveLength(5);
  });

  test("delete markers resume as deletes then leave the subject index and snapshot read path", async () => {
    const state = sync.ephemeral<number>({ id: "delete-marker-ttl", ttlMs: 2_000, history: 3, replicas: 1 });
    // Past values outlive the DEL marker: deletion must discard their history
    // instead of allowing an old PUT to reappear after the marker expires.
    for (let index = 0; index < 8; index++) await state.upsert({ key: `gone/${index}`, value: index, ttlMs: 60_000 });
    await state.upsert({ key: "live", value: 1, ttlMs: 60_000 });
    const before = await state.snapshot();
    for (let index = 0; index < 8; index++) await state.delete({ key: `gone/${index}` });
    const controller = new AbortController();
    const events: EphemeralEvent<number>[] = [];
    const watching = (async () => {
      for await (const event of state.watch({ after: before.revision, signal: controller.signal })) events.push(event);
    })();
    try {
      await waitFor(() => events.length >= 8);
      expect(events.map((event) => event.type)).toEqual(Array(8).fill("delete"));
      const resource = (await sync.resources()).find((entry) => entry.id === "delete-marker-ttl")!;
      const stream = resource.natsNames[0]!;
      const jsm = await jetstreamManager(nc);
      const marker = await jsm.streams.getMessage(stream, { seq: Number(before.revision) + 1 });
      expect(marker.header.get("Nats-TTL")).toBe("2s");
      // Wait for server expiry, not a local sleep that assumes timer delivery.
      await waitFor(async () => (await jsm.streams.info(stream)).state.num_subjects === 1, 15_000);
      const request = nc.request.bind(nc);
      let valueReads = 0;
      const requests = spyOn(nc, "request").mockImplementation((...args) => {
        if (args[0].endsWith(`.STREAM.MSG.GET.${stream}`)) valueReads++;
        return request(...args);
      });
      try {
        expect((await state.snapshot()).entries.map((entry) => entry.key)).toEqual(["live"]);
        expect(valueReads).toBe(1);
      } finally { requests.mockRestore(); }
      // This later upsert fences watch delivery: every earlier expiry marker
      // would have arrived before it, even if delivery was delayed.
      await state.upsert({ key: "watch-barrier", value: 2, ttlMs: 60_000 });
      await waitFor(() => events.some((event) => event.type === "upsert" && event.entry.key === "watch-barrier"));
      expect(events.filter((event) => event.type === "expire")).toEqual([]);
    } finally { controller.abort(); await watching; }
  }, 20_000);

  test("snapshots keep a live key during concurrent touches and upserts", async () => {
    const state = sync.ephemeral<number>({ id: "snapshot-renewal", ttlMs: 180_000, replicas: 1 });
    await state.upsert({ key: "live", value: 1 });
    let stopped = false;
    let writerError: unknown;
    // Both renewal paths replace history-one revisions without ever deleting
    // the key. Expiry is well beyond this test's whole budget.
    const writer = (async () => {
      while (!stopped) {
        expect(await state.touch({ key: "live" })).toBe(true);
        if (!stopped) await state.upsert({ key: "live", value: 1 });
      }
    })().catch((error) => { writerError = error; stopped = true; });
    try {
      for (let sample = 0; sample < 120; sample++) {
        const snapshot = await state.snapshot();
        const present = new Set(snapshot.entries.map((entry) => entry.key));
        expect([...present], `snapshot ${sample} during renewal`).toEqual(["live"]);
      }
    } finally {
      stopped = true;
      await writer;
    }
    if (writerError !== undefined) throw writerError;
  }, 30_000);

  // A lagging follower answers every direct read with not-found while the
  // leader still holds the PUT (#25).
  const followerNotFound = (id: string) => {
    const prefix = `$JS.API.DIRECT.GET.KV_${kvBucketName(resourceIdentity(namespace, "ephemeral", id))}.`;
    const request = nc.request.bind(nc);
    let answered = 0;
    nc.request = async (subject, payload, options) => {
      const response = await request(subject, payload, options);
      if (!subject.startsWith(prefix)) return response;
      answered += 1;
      return new Proxy(response, {
        get: (message, property, receiver) => property === "headers" ? headers(404, "Message Not Found") : Reflect.get(message, property, receiver),
      });
    };
    return { answered: () => answered, restore: () => { nc.request = request; } };
  };

  test("delete removes a live key that a lagging follower reports missing", async () => {
    const state = sync.ephemeral<number>({ id: "delete-follower", ttlMs: 60_000 });
    await state.upsert({ key: "live", value: 1 });
    const follower = followerNotFound("delete-follower");
    try {
      expect(await state.delete({ key: "live" })).toBe(true);
    } finally { follower.restore(); }
    // Leader reads only: the lagging follower was never asked.
    expect(follower.answered()).toBe(0);
    expect((await state.snapshot()).entries).toEqual([]);
    expect(await state.delete({ key: "live" })).toBe(false);
  });

  test("touch refreshes a live key that a lagging follower reports missing", async () => {
    const state = sync.ephemeral<number>({ id: "touch-follower", ttlMs: 60_000 });
    const written = await state.upsert({ key: "live", value: 1 });
    const follower = followerNotFound("touch-follower");
    try {
      expect(await state.touch({ key: "live" })).toBe(true);
    } finally { follower.restore(); }
    // Leader reads only: the lagging follower was never asked.
    expect(follower.answered()).toBe(0);
    const [entry] = (await state.snapshot()).entries;
    expect(Number(entry?.revision)).toBeGreaterThan(Number(written.revision));
  });

  test("touch and delete retry one leader read without a responder", async () => {
    const state = sync.ephemeral<number>({ id: "leader-not-ready", ttlMs: 60_000 });
    await state.upsert({ key: "live", value: 1 });
    const stream = `KV_${kvBucketName(resourceIdentity(namespace, "ephemeral", "leader-not-ready"))}`;
    for (const call of [() => state.touch({ key: "live" }), () => state.delete({ key: "live" })]) {
      const leader = leaderNotReadyOnce(nc, stream);
      try {
        expect(await call()).toBe(true);
      } finally { leader.restore(); }
      expect(leader.injected()).toBe(1);
    }
  });

  test("touch never reverts a concurrent upsert (CAS heartbeat)", async () => {
    const state = sync.ephemeral<{ v: number }>({ id: "touch-cas", ttlMs: 60_000 });
    await state.upsert({ key: "hot", value: { v: 0 } });
    // Interleave value-bearing upserts with value-less touches; the final
    // value must always be the last upsert's, never a stale touch replay.
    for (let round = 1; round <= 15; round++) {
      await Promise.all([
        state.upsert({ key: "hot", value: { v: round } }),
        state.touch({ key: "hot" }),
        state.touch({ key: "hot" }),
      ]);
      const snap = await state.snapshot();
      expect(snap.entries.find((e) => e.key === "hot")!.value.v).toBe(round);
    }
  }, 30_000);

  test("watch prefix filters and snapshot omits unknowable expiresAt", async () => {
    const state = sync.ephemeral<number>({ id: "watch-prefix", ttlMs: 60_000 });
    const seen: string[] = [];
    const controller = new AbortController();
    (async () => {
      for await (const event of state.watch({ prefix: "a/", signal: controller.signal })) {
        if (event.type === "upsert") {
          seen.push(event.entry.key);
          expect(event.entry.expiresAt).toBeUndefined();
        }
      }
    })();
    await Bun.sleep(250);
    await state.upsert({ key: "a/1", value: 1 });
    await state.upsert({ key: "b/1", value: 2 });
    await state.upsert({ key: "a/2", value: 3 });
    await waitFor(() => seen.length >= 2, 15_000);
    controller.abort();
    expect(seen).toEqual(["a/1", "a/2"]);
    const upserted = await state.upsert({ key: "a/3", value: 4, ttlMs: 5_000 });
    expect(upserted.expiresAt).toBeInstanceOf(Date);
  }, 30_000);

  test("oversized tenant+key combinations are rejected up front", async () => {
    const state = sync.ephemeral<number>({ id: "keylen", ttlMs: 60_000 });
    const tenant = "t".repeat(96);
    const key = "k".repeat(96);
    await expect(state.upsert({ tenantId: tenant, key, value: 1 })).rejects.toThrow("characters");
  });
});

describe("watch signal handling", () => {
  test("a pre-aborted signal ends the watch immediately instead of hanging", async () => {
    const state = sync.ephemeral<number>({ id: "pre-abort", ttlMs: 60_000 });
    await state.upsert({ key: "x", value: 1 });
    const events = [];
    for await (const event of state.watch({ signal: AbortSignal.abort() })) events.push(event);
    expect(events).toEqual([]);
  }, 10_000);
});
