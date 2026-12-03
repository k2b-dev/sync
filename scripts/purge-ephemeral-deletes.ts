import { parseArgs } from "node:util";
import { JetStreamApiError, jetstream, jetstreamManager } from "@nats-io/jetstream";
import type { NatsConnection } from "@nats-io/nats-core";
import { kvSubjectKeys } from "../packages/sync/src/kv.ts";

/** One-off upgrade maintenance, never part of a snapshot or resource startup. */
export const purgeEphemeralDeletes = async (
  nc: NatsConnection,
  bucket: string,
  maxSubjects: number,
  apply = false,
) => {
  if (!Number.isSafeInteger(maxSubjects) || maxSubjects <= 0) throw new RangeError("max-subjects must be a positive integer");
  const jsm = await jetstreamManager(nc);
  const stream = `KV_${bucket}`;
  const info = await jsm.streams.info(stream);
  const metadata = info.config.metadata;
  const markerTTL = (info.config.subject_delete_marker_ttl ?? 0) / 1_000_000;
  if (metadata?.["sync.managed"] !== "true" || metadata["sync.kind"] !== "ephemeral" || markerTTL <= 0) {
    throw new Error("Expected a Sync-managed ephemeral bucket with a marker TTL");
  }
  const cutoff = Date.now() - markerTTL;
  const keys: string[] = [];
  for await (const key of kvSubjectKeys(nc, { js: jetstream(nc) }, bucket, ">")) {
    if (keys.length === maxSubjects) throw new RangeError("Subject count exceeds max-subjects; nothing purged");
    keys.push(key);
  }
  let candidates = 0;
  let purged = 0;
  // Sequential requests and a caller-chosen subject bound limit maintenance work.
  for (const key of keys) {
    const subject = `$KV.${bucket}.${key}`;
    try {
      const entry = await jsm.streams.getMessage(stream, { last_by_subj: subject });
      if (entry.header.get("KV-Operation") !== "DEL" || entry.header.get("Nats-TTL") !== "" || entry.time.getTime() >= cutoff) continue;
      candidates++;
      if (apply) {
        // A PUT or fresh DEL after our read has a higher revision and survives.
        const result = await jsm.streams.purge(stream, { filter: subject, seq: entry.seq + 1 });
        purged += result.purged;
      }
    } catch (error) {
      if (!(error instanceof JetStreamApiError) || error.code !== 10037) throw error;
    }
  }
  return { bucket, scanned: keys.length, candidates, purged, applied: apply };
};

if (import.meta.main) {
  const { values } = parseArgs({ options: {
    help: { type: "boolean" }, bucket: { type: "string" },
    "max-subjects": { type: "string" }, apply: { type: "boolean" },
  } });
  if (values.help) {
    console.log("SYNC_NATS_SERVERS=... [NATS_CREDS=<file>] bun scripts/purge-ephemeral-deletes.ts --bucket <exact bucket> --max-subjects <bound> [--apply]\nDry-run by default. Purges only legacy DEL revisions older than the bucket's marker TTL. Run once after upgrading every writer.");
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
      console.log(JSON.stringify(await purgeEphemeralDeletes(nc, values.bucket, Number(values["max-subjects"]), values.apply)));
    } finally { await nc.close(); }
  }
}
