import { describe, expect, test } from "bun:test";
import { assertValidTimeZone, nextCronTimestamp, normalizeCronForBroker } from "../src/cron.ts";

const at = (iso: string): number => new Date(iso).getTime();

describe("cron parsing", () => {
  test("accepts standard five-field expressions", () => {
    expect(nextCronTimestamp("* * * * *", "UTC", at("2026-08-22T10:00:30Z"))).toBe(at("2026-08-22T10:01:00Z"));
    expect(nextCronTimestamp("0 3 * * *", "UTC", at("2026-08-22T10:00:00Z"))).toBe(at("2026-08-23T03:00:00Z"));
    expect(nextCronTimestamp("*/15 * * * *", "UTC", at("2026-08-22T10:07:00Z"))).toBe(at("2026-08-22T10:15:00Z"));
    expect(nextCronTimestamp("30 4 1 * *", "UTC", at("2026-08-22T10:00:00Z"))).toBe(at("2026-09-01T04:30:00Z"));
    expect(nextCronTimestamp("0 0 * * 1-5", "UTC", at("2026-08-22T10:00:00Z"))).toBe(at("2026-08-24T00:00:00Z"));
  });

  test("day-of-week uses the broker's Sunday-zero range", () => {
    // 2026-08-22 is a Saturday; next Sunday is the 23rd.
    expect(nextCronTimestamp("0 0 * * 0", "UTC", at("2026-08-22T10:00:00Z"))).toBe(at("2026-08-23T00:00:00Z"));
    expect(nextCronTimestamp("0 0 * * 0,5-6", "UTC", at("2026-08-24T10:00:00Z"))).toBe(at("2026-08-28T00:00:00Z"));
    expect(nextCronTimestamp("0 0 * * 1-6/2", "UTC", at("2026-08-24T10:00:00Z"))).toBe(at("2026-08-26T00:00:00Z"));
    // A step of seven is valid; it is not a weekday value of seven.
    expect(nextCronTimestamp("0 0 * * */7", "UTC", at("2026-08-22T10:00:00Z"))).toBe(at("2026-08-23T00:00:00Z"));
  });

  test.each(["7", "1-7", "0,7", "1-7/2", "7/2", "5-7", "5-7/2", "7,0,7"])("weekday %s includes Sunday", (weekday) => {
    expect(nextCronTimestamp(`0 3 * * ${weekday}`, "UTC", at("2026-08-22T10:00:00Z"))).toBe(at("2026-08-23T03:00:00Z"));
  });

  test("range steps expand before Sunday seven is normalized", () => {
    expect(nextCronTimestamp("0 3 * * 6-7/2", "UTC", at("2026-08-22T10:00:00Z"))).toBe(at("2026-08-29T03:00:00Z"));
    expect(nextCronTimestamp("0 3 * * 1-7/2", "UTC", at("2026-08-24T10:00:00Z"))).toBe(at("2026-08-26T03:00:00Z"));
  });

  test("broker normalization changes only weekday fields containing Sunday seven", () => {
    expect(normalizeCronForBroker(" 0\t 3 * * 5-7/2  ")).toBe(" 0\t 3 * * 0,5  ");
    expect(normalizeCronForBroker("0 3 * * 07,0")).toBe("0 3 * * 0");
    for (const cron of [" 0\t 3 * * 0-6  ", "0 3 * * */7", "0 3 * * 1-6/7", "0 3 * * *"]) {
      expect(normalizeCronForBroker(cron)).toBe(cron);
    }
  });

  test("Sunday normalization preserves wildcard and single-value-step siblings", () => {
    expect(normalizeCronForBroker("0 3 * * *,7")).toBe("0 3 * * *,0");
    expect(normalizeCronForBroker("0 3 * * 2/2,7")).toBe("0 3 * * 2/2,0");
    for (const weekday of ["*,7", "*,0"]) {
      expect(nextCronTimestamp(`0 3 1 * ${weekday}`, "UTC", at("2026-08-22T10:00:00Z"))).toBe(at("2026-09-01T03:00:00Z"));
    }
  });

  test("Sunday seven follows Berlin across the October clock change", () => {
    const cron = "30 2 * * 7";
    const first = nextCronTimestamp(cron, "Europe/Berlin", at("2026-10-24T10:00:00Z"));
    expect(first).toBe(at("2026-10-25T00:30:00Z"));
    // Local next-run calculation skips the repeated slot; NATS fires it twice (#19).
    // The following Sunday is CET.
    expect(nextCronTimestamp(cron, "Europe/Berlin", first)).toBe(at("2026-11-01T01:30:00Z"));
  });

  test("literal wildcard siblings keep their meaning in every field", () => {
    expect(nextCronTimestamp("0 3 *,15 * 1", "UTC", at("2026-08-22T10:00:00Z"))).toBe(at("2026-08-24T03:00:00Z"));
    expect(() => nextCronTimestamp("0 0 30 2 1,*", "UTC", at("2026-08-22T10:00:00Z"))).toThrow("never occurs");
  });

  test.each(["0 3 * * 5-1", "0 3 * * 1-5-7", "*/2/3 * * * *", "1-5-7 * * * *"])("rejects malformed or descending segments in %s", (cron) => {
    expect(() => nextCronTimestamp(cron, "UTC", at("2026-08-22T10:00:00Z"))).toThrow();
  });

  test("rejects malformed numerics instead of coercing them", () => {
    // Number("") === 0 would silently turn "-5" into the range 0-5.
    expect(() => nextCronTimestamp("-5 * * * *", "UTC", 0)).toThrow();
    expect(() => nextCronTimestamp("5- * * * *", "UTC", 0)).toThrow();
    expect(() => nextCronTimestamp("1e1 * * * *", "UTC", 0)).toThrow();
    expect(() => nextCronTimestamp("0x10 * * * *", "UTC", 0)).toThrow();
    expect(() => nextCronTimestamp("*/0 * * * *", "UTC", 0)).toThrow();
    expect(() => nextCronTimestamp("60 * * * *", "UTC", 0)).toThrow();
    expect(() => nextCronTimestamp("* 24 * * *", "UTC", 0)).toThrow();
  });

  test("rejects wrong field counts and garbage", () => {
    expect(() => nextCronTimestamp("not a cron", "UTC", 0)).toThrow();
    expect(() => nextCronTimestamp("", "UTC", 0)).toThrow();
    expect(() => nextCronTimestamp("* * * *", "UTC", 0)).toThrow();
    expect(() => nextCronTimestamp("0 * * * * *", "UTC", 0)).toThrow();
  });

  test("timezone handling: wall-clock schedules follow the zone", () => {
    // 03:00 Berlin in August is 01:00 UTC (CEST).
    expect(nextCronTimestamp("0 3 * * *", "Europe/Berlin", at("2026-08-22T10:00:00Z"))).toBe(
      at("2026-08-23T01:00:00Z"),
    );
    assertValidTimeZone("Europe/Berlin");
    expect(() => assertValidTimeZone("Mars/Olympus")).toThrow();
  });

  test("DST spring-forward skips the nonexistent hour", () => {
    // Europe/Berlin 2026: clocks jump 02:00 -> 03:00 on March 29.
    const next = nextCronTimestamp("30 2 * * *", "Europe/Berlin", at("2026-03-28T10:00:00Z"));
    // 02:30 does not exist on the 29th; the next real 02:30 wall time is March 30.
    expect(next).toBe(at("2026-03-30T00:30:00Z"));
  });
});
