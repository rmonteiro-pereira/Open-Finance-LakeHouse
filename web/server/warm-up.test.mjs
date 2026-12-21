import { afterEach, expect, spyOn, test } from "bun:test";
import { mock } from "node:test";
import { setImmediate } from "node:timers/promises";
import { treasuryBondPath } from "../cruzeiro/domain/treasury-bonds";
import { isWarm, scheduleBondWarmup, warmSnapshotCaches } from "./warm-up";

afterEach(() => {
  mock.timers.reset();
});

async function advance(milliseconds) {
  mock.timers.tick(milliseconds);
  await setImmediate();
}

test("list pages gate readiness and bond pages stay one second apart after their bodies finish", async () => {
  const firstBond = treasuryBondPath("NTN-B:2045-05-15");
  const secondBond = treasuryBondPath("LTN:2027-01-01");
  const [listBody, firstBondBody] = [Promise.withResolvers(), Promise.withResolvers()];
  const asked = [];
  const fetchPage = spyOn(globalThis, "fetch").mockImplementation(async (url) => {
    const path = new URL(url).pathname;
    asked.push(path);
    if (path === "/") return { arrayBuffer: () => listBody.promise };
    if (path === firstBond) return { ok: true, arrayBuffer: () => firstBondBody.promise };
    return new Response("page");
  });

  mock.timers.enable({ apis: ["setTimeout"] });
  try {
    scheduleBondWarmup("first-release", ["NTN-B:2045-05-15", "LTN:2027-01-01", "LTN:2027-01-01"]);
    const lists = warmSnapshotCaches();
    await advance(500);
    expect(asked).toEqual(["/healthz", "/"]);
    expect(isWarm()).toBe(false);

    listBody.resolve();
    await lists;
    expect(isWarm()).toBe(true);
    await advance(250);
    expect(asked).toEqual(["/healthz", "/", "/series", "/acoes", "/renda-fixa", firstBond]);

    await advance(5_000);
    expect(asked.at(-1)).toBe(firstBond);
    firstBondBody.resolve();
    await setImmediate();
    await advance(999);
    expect(asked.at(-1)).toBe(firstBond);
    await advance(1);
    expect(asked.slice(5)).toEqual([firstBond, secondBond]);
    await advance(1_000);
    expect(asked.slice(5)).toEqual([firstBond, secondBond]);
  } finally {
    fetchPage.mockRestore();
  }
});

test("a new release replaces pending bonds and observes the current pause", async () => {
  const asked = [];
  const fetchPage = spyOn(globalThis, "fetch").mockImplementation(async (url) => {
    asked.push(new URL(url).pathname);
    return new Response("page");
  });

  mock.timers.enable({ apis: ["setTimeout"] });
  try {
    await warmSnapshotCaches();
    asked.length = 0;
    scheduleBondWarmup("old-release", ["LTN:2027-01-01", "LTN:2028-01-01"]);
    await setImmediate();
    scheduleBondWarmup("new-release", ["LTN:2029-01-01"]);
    scheduleBondWarmup("new-release", ["LTN:2030-01-01"]);

    const first = treasuryBondPath("LTN:2027-01-01");
    const replacement = treasuryBondPath("LTN:2029-01-01");
    await advance(999);
    expect(asked).toEqual([first]);
    await advance(1);
    expect(asked).toEqual([first, replacement]);
    await advance(1_000);
    expect(asked).toEqual([first, replacement]);
  } finally {
    fetchPage.mockRestore();
  }
});
