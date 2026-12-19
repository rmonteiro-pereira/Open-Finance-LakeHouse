import { expect, test } from "bun:test";

test("the warm-up asks for the heavy pages one at a time and reports ready only afterwards", async () => {
  const asked = [];
  let running = 0;
  let mostAtOnce = 0;
  const server = Bun.serve({
    port: 0,
    async fetch(request) {
      const path = new URL(request.url).pathname;
      if (path === "/healthz") return new Response("ok");
      asked.push(path);
      running += 1;
      mostAtOnce = Math.max(mostAtOnce, running);
      await Bun.sleep(20);
      running -= 1;
      return new Response("page");
    },
  });
  process.env.PORT = String(server.port);
  const { isWarm, warmSnapshotCaches } = await import("../../server/warm-up");
  expect(isWarm()).toBe(false);
  await warmSnapshotCaches();
  server.stop(true);
  expect(asked).toEqual(["/", "/series", "/acoes", "/renda-fixa"]);
  expect(mostAtOnce).toBe(1);
  expect(isWarm()).toBe(true);
});

test("bond warm-up follows releases sequentially after readiness", async () => {
  const asked = [];
  const server = Bun.serve({
    port: 0,
    fetch(request) {
      asked.push(new URL(request.url).pathname);
      return new Response("page");
    },
  });
  process.env.PORT = String(server.port);
  const { scheduleBondWarmup } = await import("../../server/warm-up");
  scheduleBondWarmup("release-one", ["NTN-B:2045-05-15", "LTN:2027-01-01"]);
  await Bun.sleep(100);
  scheduleBondWarmup("release-one", ["NTN-B:2045-05-15"]);
  scheduleBondWarmup("release-two", ["LTN:2029-01-01"]);
  await Bun.sleep(100);
  server.stop(true);
  expect(asked).toEqual(["/renda-fixa/NTN-B%3A2045-05-15", "/renda-fixa/LTN%3A2027-01-01", "/renda-fixa/LTN%3A2029-01-01"]);
});
