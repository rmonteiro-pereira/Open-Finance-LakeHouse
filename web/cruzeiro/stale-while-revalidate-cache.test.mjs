import { expect, test } from "bun:test";
import handler, { createStaleWhileRevalidateCache } from "./stale-while-revalidate-cache.mjs";

function entryAged(secondsOld, { revalidate, expire }, text = "snapshot") {
  const value = new ReadableStream({
    start(controller) {
      controller.enqueue(new TextEncoder().encode(text));
      controller.close();
    },
  });
  return { value, tags: [], stale: 300, timestamp: Date.now() - secondsOld * 1000, expire, revalidate };
}

test("an entry past its revalidate time is still served, so the renewal runs in the background", async () => {
  await handler.set("renewing", Promise.resolve(entryAged(700, { revalidate: 600, expire: 86400 })));
  const served = await handler.get("renewing", []);
  expect(served).toBeDefined();
  expect(await new Response(served.value).text()).toBe("snapshot");
});

test("an entry can be read more than once", async () => {
  await handler.set("twice", Promise.resolve(entryAged(0, { revalidate: 600, expire: 86400 })));
  for (let read = 0; read < 2; read++) {
    expect(await new Response((await handler.get("twice", [])).value).text()).toBe("snapshot");
  }
});

test("an entry past its expire time is dropped when the next one is stored", async () => {
  await handler.set("old", Promise.resolve(entryAged(100, { revalidate: 10, expire: 50 })));
  await handler.set("new", Promise.resolve(entryAged(0, { revalidate: 600, expire: 86400 })));
  expect(await handler.get("old", [])).toBeUndefined();
});

const LIVE = { revalidate: 600, expire: 86400 };

test("the least recently read entries are evicted when the byte budget is full", async () => {
  const cache = createStaleWhileRevalidateCache(10);
  await cache.set("first", Promise.resolve(entryAged(0, LIVE, "aaaa")));
  await cache.set("second", Promise.resolve(entryAged(0, LIVE, "bbbb")));
  await cache.get("first");
  await cache.set("third", Promise.resolve(entryAged(0, LIVE, "cccc")));
  expect(await cache.get("second")).toBeUndefined();
  expect(await cache.get("first")).toBeDefined();
  expect(await cache.get("third")).toBeDefined();
});

test("an entry larger than the whole budget is not stored and keeps no older copy", async () => {
  const cache = createStaleWhileRevalidateCache(4);
  await cache.set("big", Promise.resolve(entryAged(0, LIVE, "aa")));
  await cache.set("big", Promise.resolve(entryAged(0, LIVE, "too large")));
  expect(await cache.get("big")).toBeUndefined();
});

test("replacing a key does not count its old bytes twice", async () => {
  const cache = createStaleWhileRevalidateCache(6);
  await cache.set("same", Promise.resolve(entryAged(0, LIVE, "aaaa")));
  await cache.set("same", Promise.resolve(entryAged(0, LIVE, "bbbb")));
  expect(await new Response((await cache.get("same")).value).text()).toBe("bbbb");
});
