import { JetStreamApiError } from "@nats-io/jetstream";
import type { ApiError, StreamInfo } from "@nats-io/jetstream";
import type { NatsConnection } from "@nats-io/nats-core";
import { headers as natsHeaders } from "@nats-io/nats-core";
import { SubjectIndexOverflowError, asError } from "./errors.ts";
import type { ProvisionContext } from "./resources.ts";

// ==========================
// Direct $KV publishes
// ==========================

// The KV client's put() exposes neither per-message TTL nor CAS headers, so
// these publish to the bucket's documented `$KV.<bucket>.<key>` subject.

// 10071/10164 = wrong last sequence; the numeric codes are the stable
// contract, the message text is only a fallback.
export const isCasConflict = (error: unknown): boolean =>
  (error instanceof JetStreamApiError && (error.code === 10071 || error.code === 10164)) ||
  /wrong last sequence/i.test(asError(error).message);

type KvPublishOptions = {
  /** Per-message TTL as a Go duration string (e.g. "5s", "never"). */
  ttl?: string;
  operation?: "DEL" | "PURGE";
};

const publish = async (
  ctx: ProvisionContext,
  bucket: string,
  key: string,
  bytes: Uint8Array,
  previousSeq: number | undefined,
  options: KvPublishOptions,
): Promise<number> => {
  const hdrs = natsHeaders();
  if (options.operation !== undefined) {
    hdrs.set("KV-Operation", options.operation);
    // Older values must not become visible again when this marker expires
    // in a bucket with history > 1 and longer per-key value TTLs.
    hdrs.set("Nats-Rollup", "sub");
    // DEL/PURGE are already removal markers. Without this, TTL expiry creates
    // another server marker for a second markerTTL instead of removing it.
    hdrs.set("Nats-Marker-Reason", "Remove");
  }
  if (options.ttl !== undefined) hdrs.set("Nats-TTL", options.ttl);
  if (previousSeq !== undefined) hdrs.set("Nats-Expected-Last-Subject-Sequence", String(previousSeq));
  const ack = await ctx.js.publish(`$KV.${bucket}.${key}`, bytes, { headers: hdrs });
  return ack.seq;
};

/** Unconditional put; returns the new revision. */
export const kvPut = (
  ctx: ProvisionContext,
  bucket: string,
  key: string,
  bytes: Uint8Array,
  options: KvPublishOptions = {},
): Promise<number> => publish(ctx, bucket, key, bytes, undefined, options);

/** A delete retained only for the bucket's watch-resume window. */
export const kvDelete = (ctx: ProvisionContext, bucket: string, key: string, ttl: string): Promise<number> =>
  publish(ctx, bucket, key, new Uint8Array(), undefined, { ttl, operation: "DEL" });

/**
 * A CAS purge whose marker expires after ttl. Without a TTL the marker keeps
 * its subject in the stream index forever (#28). Rejects on a lost CAS race.
 */
export const kvPurge = (ctx: ProvisionContext, bucket: string, key: string, previousSeq: number, ttl: string): Promise<number> =>
  publish(ctx, bucket, key, new Uint8Array(), previousSeq, { ttl, operation: "PURGE" });

/** CAS put; returns the new revision, or null on a lost expected-sequence race. */
export const kvCasPut = async (
  ctx: ProvisionContext,
  bucket: string,
  key: string,
  bytes: Uint8Array,
  previousSeq: number,
  options: KvPublishOptions = {},
): Promise<number | null> => {
  try {
    return await publish(ctx, bucket, key, bytes, previousSeq, options);
  } catch (error) {
    if (isCasConflict(error)) return null;
    throw error;
  }
};

/** Leader-backed read for ownership/admission decisions; retain tombstone revisions for CAS. */
export const kvReadAuthoritative = async (
  ctx: ProvisionContext,
  bucket: string,
  key: string,
): Promise<{ data: Uint8Array | null; revision: number }> => {
  try {
    // KV direct reads can be served by a lagging follower.
    const entry = await ctx.jsm.streams.getMessage(`KV_${bucket}`, {
      last_by_subj: `$KV.${bucket}.${key}`,
    });
    if (entry === null) return { data: null, revision: 0 };
    // Explicit delete/purge and server-written TTL expiry markers.
    const tombstone = entry.header.get("KV-Operation") !== "" ||
      entry.header.get("Nats-Marker-Reason") !== "" || entry.data.length === 0;
    return { data: tombstone ? null : entry.data, revision: entry.seq };
  } catch (error) {
    if (!(error instanceof JetStreamApiError) || error.code !== 10037) throw error;
    return { data: null, revision: 0 };
  }
};

/**
 * kvReadAuthoritative with one retry: a newly placed R3 bucket may not answer
 * leader reads yet. The retry is bounded by the client's request timeout.
 */
export const kvReadLeader = async (
  ctx: ProvisionContext,
  bucket: string,
  key: string,
): Promise<{ data: Uint8Array | null; revision: number }> => {
  try {
    return await kvReadAuthoritative(ctx, bucket, key);
  } catch (error) {
    if (!/timeout|jetstream is not enabled|no responders/i.test(asError(error).message)) throw error;
    await Bun.sleep(150);
    return kvReadAuthoritative(ctx, bucket, key);
  }
};

/**
 * Enumerate stored KV subjects, including tombstones; callers read the latest
 * value and filter its operation. Replacing a revision keeps its subject in
 * the stream index, unlike LastPerSubject's transient pending counter (#26).
 */
export async function* kvSubjectKeys(
  nc: NatsConnection,
  ctx: Pick<ProvisionContext, "js">,
  bucket: string,
  filter: string,
): AsyncGenerator<string> {
  const prefix = `$KV.${bucket}.`;
  const timeout = ctx.js.getOptions().timeout;
  // streams.info() auto-pages, but offsets can skip live subjects when the
  // index changes. Support one atomic server page and reject larger indexes
  // before yielding anything. NATS bounds it with JSMaxSubjectDetails.
  const response = await nc.request(
    `${ctx.js.apiPrefix}.STREAM.INFO.KV_${bucket}`,
    JSON.stringify({ subjects_filter: `${prefix}${filter}`, offset: 0 }),
    timeout === undefined ? undefined : { timeout },
  );
  const info = response.json<StreamInfo & { error?: ApiError }>();
  if (info.error !== undefined) throw new JetStreamApiError(info.error);
  if (info.total > info.limit) throw new SubjectIndexOverflowError(bucket, info.total, info.limit);
  for (const subject of Object.keys(info.state.subjects ?? {})) yield subject.slice(prefix.length);
}
