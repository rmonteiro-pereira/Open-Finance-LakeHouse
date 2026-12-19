import { expect, test } from "bun:test";
import { createStaleWhileRevalidateCache } from "./stale-while-revalidate-cache.mjs";

const LIVE = { revalidate: 600, expire: 86400 };
const BIG_BUDGET = 1024;

function entryAged(secondsOld, { revalidate, expire }, text = "snapshot") {
  const value = new ReadableStream({
    start(controller) {
      controller.enqueue(new TextEncoder().encode(text));
      controller.close();
    },
  });
  return { value, tags: [], stale: 300, timestamp: Date.now() - secondsOld * 1000, expire, revalidate };
}

async function textOf(entry) {
  return new Response(entry.value).text();
}

function cacheWithLog(maxBytes) {
  const logged = [];
  return { cache: createStaleWhileRevalidateCache(maxBytes, (event) => logged.push(event)), logged };
}

test("an entry past its revalidate time is still served, so the renewal runs in the background", async () => {
  const { cache } = cacheWithLog(BIG_BUDGET);
  await cache.set("renewing", Promise.resolve(entryAged(700, { revalidate: 600, expire: 86400 })));
  expect(await textOf(await cache.get("renewing", []))).toBe("snapshot");
});

test("an entry can be read more than once", async () => {
  const { cache } = cacheWithLog(BIG_BUDGET);
  await cache.set("twice", Promise.resolve(entryAged(0, LIVE)));
  for (let read = 0; read < 2; read++) expect(await textOf(await cache.get("twice", []))).toBe("snapshot");
});

test("an entry past its expire time is dropped when the next one is stored", async () => {
  const { cache } = cacheWithLog(BIG_BUDGET);
  await cache.set("old", Promise.resolve(entryAged(100, { revalidate: 10, expire: 50 })));
  await cache.set("new", Promise.resolve(entryAged(0, LIVE)));
  expect(await cache.get("old", [])).toBeUndefined();
});

test("the least recently read entries are evicted when the byte budget is full, and a fresh one is logged", async () => {
  const { cache, logged } = cacheWithLog(10);
  await cache.set("first", Promise.resolve(entryAged(0, LIVE, "aaaa")));
  await cache.set("second", Promise.resolve(entryAged(0, LIVE, "bbbb")));
  await cache.get("first");
  await cache.set("third", Promise.resolve(entryAged(0, LIVE, "cccc")));
  expect(await cache.get("second")).toBeUndefined();
  expect(await cache.get("first")).toBeDefined();
  expect(await cache.get("third")).toBeDefined();
  expect(logged).toEqual([{ event: "evicted_fresh_entry", key: "second", bytes: 4, maxBytes: 10 }]);
});

test("evicting an entry that nobody has read for a while is not logged, such as a page of a replaced release", async () => {
  const { cache, logged } = cacheWithLog(6);
  const realNow = Date.now;
  await cache.set("replaced", Promise.resolve(entryAged(0, LIVE, "aaaa")));
  Date.now = () => realNow() + 11 * 60 * 1000;
  try {
    await cache.set("next", Promise.resolve(entryAged(0, LIVE, "bbbb")));
  } finally {
    Date.now = realNow;
  }
  expect(await cache.get("replaced")).toBeUndefined();
  expect(logged).toEqual([]);
});

test("an entry larger than the whole budget is not stored, keeps no older copy, and is logged", async () => {
  const { cache, logged } = cacheWithLog(4);
  await cache.set("big", Promise.resolve(entryAged(0, LIVE, "aa")));
  await cache.set("big", Promise.resolve(entryAged(0, LIVE, "too large")));
  expect(await cache.get("big")).toBeUndefined();
  expect(logged).toEqual([{ event: "entry_larger_than_budget", key: "big", bytes: 9, maxBytes: 4 }]);
});

test("replacing a key does not count its old bytes twice", async () => {
  const { cache } = cacheWithLog(6);
  await cache.set("same", Promise.resolve(entryAged(0, LIVE, "aaaa")));
  await cache.set("same", Promise.resolve(entryAged(0, LIVE, "bbbb")));
  expect(await textOf(await cache.get("same"))).toBe("bbbb");
});

test("while a replacement is still being generated, the old entry keeps serving", async () => {
  const { cache } = cacheWithLog(BIG_BUDGET);
  await cache.set("key", Promise.resolve(entryAged(700, LIVE, "old")));
  let finish;
  const pending = new Promise((resolve) => {
    finish = resolve;
  });
  const storing = cache.set("key", pending);
  expect(await textOf(await cache.get("key"))).toBe("old");
  finish(entryAged(0, LIVE, "new"));
  await storing;
  expect(await textOf(await cache.get("key"))).toBe("new");
});

test("tag invalidation is refused loudly", async () => {
  const { cache } = cacheWithLog(BIG_BUDGET);
  await expect(cache.updateTags(["tag"])).rejects.toThrow("tag invalidation not supported");
});

test("rejected fills and errored use-cache streams are not stored and a later fill succeeds", async () => {
  const { cache } = cacheWithLog(BIG_BUDGET);
  await expect(cache.set("failed", Promise.reject(new Error("snapshot unavailable")))).rejects.toThrow("snapshot unavailable");
  expect(await cache.get("failed")).toBeUndefined();
  const broken = entryAged(0, LIVE);
  broken.value = new ReadableStream({
    start(controller) {
      controller.error(new Error("snapshot unavailable"));
    },
  });
  await expect(cache.set("failed", Promise.resolve(broken))).rejects.toThrow("snapshot unavailable");
  expect(await cache.get("failed")).toBeUndefined();
  await cache.set("failed", Promise.resolve(entryAged(0, LIVE, "recovered")));
  expect(await textOf(await cache.get("failed"))).toBe("recovered");
});
