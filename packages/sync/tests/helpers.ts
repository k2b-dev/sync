import { jetstreamManager } from "@nats-io/jetstream";
import { headers } from "@nats-io/nats-core";
import type { NatsConnection } from "@nats-io/nats-core";
import { uniqueName } from "./cluster.ts";

/** Unique per-test-run namespace so runs never collide on the persistent cluster. */
export const testNamespace = (): string => uniqueName("t");

/** Delete every Sync-managed stream (incl. KV_/OBJ_ backing streams) of the given namespaces. */
export const cleanupNamespaces = async (nc: NatsConnection, namespaces: string[]): Promise<void> => {
  const jsm = await jetstreamManager(nc);
  const wanted = new Set(namespaces);
  const names: string[] = [];
  for await (const info of jsm.streams.list()) {
    const ns = info.config.metadata?.["sync.namespace"];
    if (info.config.metadata?.["sync.managed"] === "true" && ns !== undefined && wanted.has(ns)) {
      names.push(info.config.name);
    }
  }
  for (const name of names) await jsm.streams.delete(name).catch(() => {});
};

export const collect = async <T>(iterable: AsyncIterable<T>, limit?: number): Promise<T[]> => {
  const items: T[] = [];
  for await (const item of iterable) {
    items.push(item);
    if (limit !== undefined && items.length >= limit) break;
  }
  return items;
};

export const waitFor = async (predicate: () => boolean | Promise<boolean>, timeoutMs = 10_000): Promise<void> => {
  const deadline = Date.now() + timeoutMs;
  while (!(await predicate())) {
    if (Date.now() > deadline) throw new Error("waitFor timed out");
    await Bun.sleep(25);
  }
};

/**
 * A lagging follower: every KV direct read on the bucket's stream answers
 * 404 "Message Not Found" while the leader still holds the value.
 */
export const followerNotFound = (nc: NatsConnection, kvStream: string) => {
  const prefix = `$JS.API.DIRECT.GET.${kvStream}.`;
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

/**
 * A freshly placed bucket whose leader does not answer yet: the first leader
 * read (STREAM.MSG.GET) on the KV stream finds no responder.
 */
export const leaderNotReadyOnce = (nc: NatsConnection, kvStream: string) => {
  const subject = `$JS.API.STREAM.MSG.GET.${kvStream}`;
  const request = nc.request.bind(nc);
  let injected = 0;
  nc.request = (target, payload, options) => {
    if (target !== subject || injected > 0) return request(target, payload, options);
    injected += 1;
    return request(target.replace("$JS.API.", "$JS.MISSING."), payload, options);
  };
  return { injected: () => injected, restore: () => { nc.request = request; } };
};
