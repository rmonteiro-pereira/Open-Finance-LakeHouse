import { afterEach, expect, spyOn, test } from "bun:test";
import { mock } from "node:test";
import { setImmediate } from "node:timers/promises";
import { register } from "../cruzeiro/instrumentation";
import { treasuryBondPath } from "../cruzeiro/domain/treasury-bonds";
import { isWarm, scheduleBondWarmup, warmSnapshotCaches, watchReleases } from "./warm-up";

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
    if (path === "/") return { ok: true, arrayBuffer: () => listBody.promise };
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
    expect(asked).toEqual(["/healthz", "/", "/series", "/acoes", "/renda-fixa", "/renda-fixa/curva", "/renda-fixa/copom", firstBond]);

    await advance(5_000);
    expect(asked.at(-1)).toBe(firstBond);
    firstBondBody.resolve();
    await setImmediate();
    await advance(999);
    expect(asked.at(-1)).toBe(firstBond);
    await advance(1);
    expect(asked.slice(7)).toEqual([firstBond, secondBond]);
    await advance(1_000);
    expect(asked.slice(7)).toEqual([firstBond, secondBond]);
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

test("the pages that prepare a new release are asked for at intervals, one after the other, and a failure stops neither", async () => {
  const asked = [];
  const firstBody = Promise.withResolvers();
  const fetchPage = spyOn(globalThis, "fetch").mockImplementation(async (url) => {
    asked.push(new URL(url).pathname);
    if (asked.length === 1) return { ok: true, arrayBuffer: () => firstBody.promise };
    if (asked.length === 4) throw new Error("not listening");
    if (asked.length === 5) return new Response("error page", { status: 500 });
    return new Response("page");
  });
  const errors = spyOn(console, "error").mockImplementation(() => {});
  const intervals = [];
  const startInterval = spyOn(globalThis, "setInterval").mockImplementation((ask, milliseconds) => {
    intervals.push({ ask, milliseconds, keepsAlive: true });
    return { unref: () => (intervals[0].keepsAlive = false) };
  });
  try {
    watchReleases();
    expect(intervals).toHaveLength(1);
    // The address of a release is kept for ten minutes, so an earlier question would find the old one.
    expect(intervals[0].milliseconds).toBeGreaterThan(600_000);
    expect(intervals[0].keepsAlive).toBe(false);
    expect(asked).toEqual([]);

    intervals[0].ask();
    await setImmediate();
    expect(asked).toEqual(["/renda-fixa"]);
    firstBody.resolve();
    await setImmediate();
    expect(asked).toEqual(["/renda-fixa", "/renda-fixa/curva", "/renda-fixa/copom"]);

    intervals[0].ask();
    await setImmediate();
    expect(asked.slice(3)).toEqual(["/renda-fixa", "/renda-fixa/curva", "/renda-fixa/copom"]);
    expect(errors.mock.calls.map(([message, { message: reason }]) => [message, reason])).toEqual([
      ["warm-up of /renda-fixa failed", "not listening"],
      ["warm-up of /renda-fixa/curva failed", "HTTP 500"],
    ]);
  } finally {
    startInterval.mockRestore();
    errors.mockRestore();
    fetchPage.mockRestore();
  }
});

test("the server starts looking for new releases once its first reads are over, and only in the Node runtime", async () => {
  const lastBody = Promise.withResolvers();
  const lastAsked = Promise.withResolvers();
  const fetchPage = spyOn(globalThis, "fetch").mockImplementation(async (url) => {
    if (new URL(url).pathname !== "/renda-fixa/copom") return new Response("page");
    lastAsked.resolve();
    return { ok: true, arrayBuffer: () => lastBody.promise };
  });
  const startInterval = spyOn(globalThis, "setInterval").mockImplementation(() => ({ unref() {} }));
  const runtime = process.env.NEXT_RUNTIME;
  try {
    process.env.NEXT_RUNTIME = "edge";
    await register();
    expect(fetchPage).not.toHaveBeenCalled();

    process.env.NEXT_RUNTIME = "nodejs";
    await register();
    await lastAsked.promise;
    await setImmediate();
    expect(startInterval).not.toHaveBeenCalled();
    lastBody.resolve();
    await setImmediate();
    expect(startInterval).toHaveBeenCalledTimes(1);
  } finally {
    if (runtime === undefined) delete process.env.NEXT_RUNTIME;
    else process.env.NEXT_RUNTIME = runtime;
    startInterval.mockRestore();
    fetchPage.mockRestore();
  }
});
