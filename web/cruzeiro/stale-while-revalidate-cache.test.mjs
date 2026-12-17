import { expect, test } from "bun:test";
import handler from "./stale-while-revalidate-cache.mjs";

function entryAged(secondsOld, { revalidate, expire }) {
  const value = new ReadableStream({
    start(controller) {
      controller.enqueue(new TextEncoder().encode("snapshot"));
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
