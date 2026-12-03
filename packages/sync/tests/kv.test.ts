import { afterAll, beforeAll, expect, test } from "bun:test";
import { JetStreamApiError, jetstream } from "@nats-io/jetstream";
import type { StreamInfo, StreamInfoRequestOptions } from "@nats-io/jetstream";
import type { KV } from "@nats-io/kv";
import type { NatsConnection } from "@nats-io/nats-core";
import { kvSubjectKeys } from "../src/kv.ts";
import { SubjectIndexOverflowError } from "../src/errors.ts";
import type { ProvisionContext } from "../src/resources.ts";
import { createRuntime } from "../src/runtime.ts";
import type { SyncRuntime } from "../src/runtime.ts";
import { connectToCluster, uniqueName } from "./cluster.ts";
import { testNamespace } from "./helpers.ts";

let nc: NatsConnection;
let runtime: SyncRuntime;
const bucket = uniqueName("SUBJECT_PAGES");
let ctx: ProvisionContext;
let store: KV;
let info: StreamInfo;

beforeAll(async () => {
  nc = await connectToCluster({ name: "kv-subject-pages" });
  runtime = createRuntime({ connection: nc, namespace: testNamespace(), application: "tests" });
  await runtime.ready();
  ctx = await runtime.context();
  store = await ctx.kvm.create(bucket, { history: 1, replicas: 1 });
  info = await ctx.jsm.streams.info(`KV_${bucket}`);
});

afterAll(async () => {
  try { await runtime.drain(); await store.destroy(); } finally { await nc.close(); }
});

test("KV subject enumeration reads one server page and forwards the key filter", async () => {
  // Use real NATS requests with a separate API prefix to exercise the bound
  // without creating the server's 100,000 subjects per page in every test run.
  const prefix = uniqueName("SUBJECT_API");
  const requests: StreamInfoRequestOptions[] = [];
  const subjectPrefix = `$KV.${bucket}.`;
  const sub = nc.subscribe(`${prefix}.STREAM.INFO.KV_${bucket}`, {
    callback: (_error, message) => {
      const request = message.json<StreamInfoRequestOptions>();
      requests.push(request);
      const subjects = { [`${subjectPrefix}live.a`]: 1, [`${subjectPrefix}live.b`]: 1 };
      message.respond(JSON.stringify({ ...info, state: { ...info.state, subjects }, offset: request.offset, limit: 2, total: 2 }));
    },
  });
  try {
    const keys = await Array.fromAsync(kvSubjectKeys(nc, { ...ctx, js: jetstream(nc, { apiPrefix: prefix }) }, bucket, "live.>"));
    expect(keys).toEqual(["live.a", "live.b"]);
    expect(requests.map((request) => request.offset)).toEqual([0]);
    expect(requests.map((request) => request.subjects_filter)).toEqual([`${subjectPrefix}live.>`]);
  } finally { sub.unsubscribe(); }
});

test("a multi-page KV subject index fails before yielding a silent partial list", async () => {
  const prefix = uniqueName("SUBJECT_API_OVERFLOW");
  const requests: StreamInfoRequestOptions[] = [];
  const sub = nc.subscribe(`${prefix}.STREAM.INFO.KV_${bucket}`, {
    callback: (_error, message) => {
      const request = message.json<StreamInfoRequestOptions>();
      requests.push(request);
      const subjects = { [`$KV.${bucket}.live.a`]: 1, [`$KV.${bucket}.live.b`]: 1 };
      message.respond(JSON.stringify({ ...info, state: { ...info.state, subjects }, offset: request.offset, limit: 2, total: 3 }));
    },
  });
  try {
    const keys = kvSubjectKeys(nc, { js: jetstream(nc, { apiPrefix: prefix }) }, bucket, "live.>");
    await expect(keys.next()).rejects.toBeInstanceOf(SubjectIndexOverflowError);
    expect(requests).toHaveLength(1);
  } finally { sub.unsubscribe(); }
});

test("a failed KV subject listing propagates the API error instead of returning an empty list", async () => {
  const prefix = uniqueName("SUBJECT_API_ERROR");
  const sub = nc.subscribe(`${prefix}.STREAM.INFO.KV_${bucket}`, {
    callback: (_error, message) => {
      message.respond(JSON.stringify({ error: { code: 404, err_code: 10059, description: "stream not found" } }));
    },
  });
  try {
    await expect(Array.fromAsync(kvSubjectKeys(nc, { ...ctx, js: jetstream(nc, { apiPrefix: prefix }) }, bucket, ">"))).rejects.toBeInstanceOf(JetStreamApiError);
  } finally { sub.unsubscribe(); }
});
