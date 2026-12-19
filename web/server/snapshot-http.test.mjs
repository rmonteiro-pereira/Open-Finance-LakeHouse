import { expect, test } from "bun:test";
import { createSnapshotRequest, requestSnapshot, snapshotRangeBuffer } from "./snapshot-http";

const pause = (milliseconds) => new Promise((resolve) => setTimeout(resolve, milliseconds));

function fakeFetch(implementation) {
  return implementation;
}

test("all request starts, including full bodies, stay below fifteen in any second", async () => {
  const starts = [];
  const request = createSnapshotRequest(
    fakeFetch(async () => {
      starts.push(performance.now());
      return new Response("snapshot");
    }),
  );
  await Promise.all(Array.from({ length: 32 }, () => request("https://snapshot.test/file")));
  expect(starts).toHaveLength(32);
  for (const start of starts) expect(starts.filter((time) => time >= start && time < start + 1000).length).toBeLessThanOrEqual(15);
}, 10_000);

test("six slots include bodies still streaming after their headers arrived", async () => {
  const finish = [];
  const request = createSnapshotRequest(
    fakeFetch(
      async () =>
        new Response(
          new ReadableStream({
            start(controller) {
              finish.push(() => controller.close());
            },
          }),
        ),
    ),
  );
  const reads = Array.from({ length: 8 }, () => request("https://snapshot.test/file"));
  await pause(650);
  expect(finish).toHaveLength(6);
  finish[0]();
  await pause(120);
  expect(finish).toHaveLength(7);
  finish[1]();
  await pause(120);
  expect(finish).toHaveLength(8);
  for (const close of finish.slice(2)) close();
  await Promise.all(reads);
});

test("429, 503 and other server errors retry with bounded backoff then succeed", async () => {
  const statuses = [429, 503, 500, 206];
  const starts = [];
  const request = createSnapshotRequest(
    fakeFetch(async () => {
      starts.push(performance.now());
      return new Response("data", { status: statuses.shift() });
    }),
  );
  const result = await request("https://snapshot.test/range");
  expect(result.status).toBe(206);
  expect(new TextDecoder().decode(result.bytes)).toBe("data");
  expect(statuses).toEqual([]);
  expect(starts[1] - starts[0]).toBeGreaterThanOrEqual(95);
  expect(starts[3] - starts[2]).toBeGreaterThanOrEqual(395);
});

test("exhausted retries leave no rejected range promise for the next render or slice", async () => {
  let attempts = 0;
  const request = createSnapshotRequest(
    fakeFetch(async () => {
      attempts++;
      return new Response("abcd", { status: attempts <= 4 ? 503 : 206 });
    }),
  );
  const file = snapshotRangeBuffer("https://snapshot.test/file", 4, request);
  await expect(file.slice(0, 4)).rejects.toThrow("answered 503");
  expect(attempts).toBe(4);
  expect(new TextDecoder().decode(await file.slice(0, 4))).toBe("abcd");
  await file.slice(1, 3);
  expect(attempts).toBe(5);
});

test("permanent HTTP errors fail once and do not poison the whole-body fallback", async () => {
  let attempts = 0;
  const request = createSnapshotRequest(
    fakeFetch(async () => {
      attempts++;
      return new Response("abcd", { status: attempts === 1 ? 404 : 200 });
    }),
  );
  const file = snapshotRangeBuffer("https://snapshot.test/file", 4, request);
  await expect(file.slice(1, 3)).rejects.toThrow("answered 404");
  expect(attempts).toBe(1);
  expect(new TextDecoder().decode(await file.slice(1, 3))).toBe("bc");
  expect(new TextDecoder().decode(await file.slice(0, 4))).toBe("abcd");
  expect(attempts).toBe(2);
});

test("separately bundled readers share the process transport", async () => {
  const otherBundle = await import("./snapshot-http.ts?bundle=second");
  expect(otherBundle.requestSnapshot).toBe(requestSnapshot);
});

test("a failed full-body stream is evicted before the fallback is retried", async () => {
  let attempts = 0;
  const request = createSnapshotRequest(
    fakeFetch(async () => {
      attempts++;
      if (attempts === 1)
        return new Response(
          new ReadableStream({
            start(controller) {
              controller.error(new Error("body interrupted"));
            },
          }),
        );
      return new Response("abcd");
    }),
  );
  const file = snapshotRangeBuffer("https://snapshot.test/file", 4, request);
  await expect(file.slice(1, 3)).rejects.toThrow("body interrupted");
  expect(new TextDecoder().decode(await file.slice(1, 3))).toBe("bc");
  expect(attempts).toBe(2);
});
