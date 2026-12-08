import { parseArgs } from "node:util";
import { JetStreamApiError, jetstream, jetstreamManager } from "@nats-io/jetstream";
import type { ApiError, StreamInfo } from "@nats-io/jetstream";
import type { NatsConnection } from "@nats-io/nats-core";

// Removal markers older releases wrote without Nats-TTL, per Sync resource kind.
const legacyMarker: Record<string, string> = { ephemeral: "DEL", scheduler: "PURGE" };

/** One-off upgrade maintenance, never part of a snapshot or resource startup. */
export const purgeEphemeralDeletes = async (
  nc: NatsConnection,
  bucket: string,
  maxSubjects: number,
  apply = false,
  offset = 0,
) => {
  if (!Number.isSafeInteger(maxSubjects) || maxSubjects <= 0) throw new RangeError("max-subjects must be a positive integer");
  if (!Number.isSafeInteger(offset) || offset < 0) throw new RangeError("offset must be a non-negative integer");
  const js = jetstream(nc);
  const jsm = await jetstreamManager(nc);
  const stream = `KV_${bucket}`;
  const info = await jsm.streams.info(stream);
  const metadata = info.config.metadata;
  const markerTTL = (info.config.subject_delete_marker_ttl ?? 0) / 1_000_000;
  const operation = legacyMarker[metadata?.["sync.kind"] ?? ""];
  if (metadata?.["sync.managed"] !== "true" || operation === undefined || markerTTL <= 0) {
    throw new Error("Expected a Sync-managed ephemeral or scheduler bucket with a marker TTL");
  }
  const cutoff = Date.now() - markerTTL;
  const timeout = js.getOptions().timeout;
  let scanned = 0;
  let candidates = 0;
  let purged = 0;
  let complete = false;
  let nextOffset = offset;
  while (scanned < maxSubjects) {
    // Maintenance may revisit/miss keys under external churn. Unlike a
    // snapshot it needs no stable live-key view, so it can page large buckets.
    const response = await nc.request(
      `${js.apiPrefix}.STREAM.INFO.${stream}`,
      JSON.stringify({ subjects_filter: `$KV.${bucket}.>`, offset: nextOffset }),
      timeout === undefined ? undefined : { timeout },
    );
    const page = response.json<StreamInfo & { error?: ApiError }>();
    if (page.error !== undefined) throw new JetStreamApiError(page.error);
    const subjects = Object.keys(page.state.subjects ?? {}).slice(0, maxSubjects - scanned);
    if (subjects.length === 0) { complete = true; nextOffset = 0; break; }
    const end = nextOffset + subjects.length;
    let removedSubjects = 0;
    // Sequential requests and a caller-chosen visit bound limit maintenance work.
    for (const subject of subjects) {
      try {
        const entry = await jsm.streams.getMessage(stream, { last_by_subj: subject });
        if (entry.header.get("KV-Operation") !== operation || entry.header.get("Nats-TTL") !== "" || entry.time.getTime() >= cutoff) continue;
        candidates++;
        if (apply) {
          // A PUT or fresh marker after our read has a higher revision and survives.
          const result = await jsm.streams.purge(stream, { filter: subject, seq: entry.seq + 1 });
          purged += result.purged;
          if (result.purged > 0) removedSubjects++;
        }
      } catch (error) {
        if (!(error instanceof JetStreamApiError) || error.code !== 10037) throw error;
      }
    }
    scanned += subjects.length;
    if (end >= page.total) { complete = true; nextOffset = 0; break; }
    // Account for our purges shifting the index. A concurrent replacement can
    // make this revisit a subject; visits still count against max-subjects.
    nextOffset = Math.max(0, end - removedSubjects);
  }
  return { bucket, scanned, candidates, purged, applied: apply, complete, nextOffset };
};

if (import.meta.main) {
  const { values } = parseArgs({ options: {
    help: { type: "boolean" }, bucket: { type: "string" },
    "max-subjects": { type: "string" }, offset: { type: "string" }, apply: { type: "boolean" },
  } });
  if (values.help) {
    console.log("SYNC_NATS_SERVERS=... [NATS_CREDS=<file>] bun scripts/purge-ephemeral-deletes.ts --bucket <exact bucket> --max-subjects <visit bound> [--offset <nextOffset>] [--apply]\nDry-run by default. Purges only legacy TTL-less removal markers (ephemeral DEL, scheduler PURGE) older than the bucket's marker TTL. Continue until complete, then verify from offset 0. Run after upgrading every writer.");
  } else {
    if (!values.bucket || !/^[A-Za-z0-9_-]+$/.test(values.bucket) || !values["max-subjects"] || !process.env.SYNC_NATS_SERVERS) {
      throw new Error("Set SYNC_NATS_SERVERS and pass --bucket and --max-subjects; see --help");
    }
    const { connect, credsAuthenticator } = await import("@nats-io/transport-node");
    const nc = await connect({
      servers: process.env.SYNC_NATS_SERVERS.split(","),
      ...(process.env.NATS_CREDS ? { authenticator: credsAuthenticator(await Bun.file(process.env.NATS_CREDS).bytes()) } : {}),
    });
    try {
      console.log(JSON.stringify(await purgeEphemeralDeletes(nc, values.bucket, Number(values["max-subjects"]), values.apply, Number(values.offset ?? 0))));
    } finally { await nc.close(); }
  }
}
