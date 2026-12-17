import { mock } from "bun:test";
import assert from "node:assert/strict";
mock.module("next/cache", () => ({ cacheLife() {} }));
let requestArrived = false;
mock.module("next/server", () => ({
  connection: async () => {
    requestArrived = true;
  },
}));
mock.module("hyparquet", () => ({
  parquetRead: async ({ columns, onChunk }) => {
    const values = { series_id: ["ipca"], date: [new Date("2026-01-01")], value: [1] };
    for (const name of columns) onChunk({ columnName: name, columnData: values[name], rowStart: 0, rowEnd: 1 });
  },
  parquetReadObjects: async () => [],
}));
const { getPreparedRelease } = await import("../../server/snapshot");
async function verifySnapshotReader() {
  const original = globalThis.fetch;
  process.env.SNAPSHOT_URL = "http://localhost:8766";
  const paths = [];
  let realInterestAvailable = false;
  globalThis.fetch = async (url) => {
    // A read before this would happen while the image is built, when the address is not known.
    assert.equal(requestArrived, true);
    const path = new URL(url).pathname;
    paths.push(path);
    if (path === "/latest.json") return Response.json({ manifest: "manifest.json" });
    if (path === "/manifest.json")
      return Response.json({
        run_id: "run-1",
        generated_at: "2026-12-17T00:00:00+00:00",
        catalog: "catalog.json",
        observations: { path: "observations.parquet" },
        marts: ["mart_fx", "mart_real_interest"].map((name) => ({ name, path: name, redistribution: "open", download: true, columns: [] })),
      });
    if (path === "/catalog.json") return Response.json({ series: [{ key: "ipca", name: "IPCA", domain: "prices", source: "ibge", unit: "percent", frequency: "monthly", redistribution: "open", rows: 1 }] });
    if (path === "/observations.parquet") return new Response(new ArrayBuffer(1));
    if (path === "/mart_real_interest" && realInterestAvailable) return new Response(new ArrayBuffer(1));
    return new Response(null, { status: 503 });
  };
  try {
    const snapshot = await getPreparedRelease();
    assert.deepEqual(
      snapshot.series.map((item) => [item.key, item.points.length]),
      [["ipca", 1]],
    );
    assert.equal(snapshot.runId, "run-1");
    const realInterestAsks = () => paths.filter((path) => path === "/mart_real_interest").length;
    const asksBeforeRetry = realInterestAsks();
    assert.ok(asksBeforeRetry > 0);
    assert.equal(paths.includes("/mart_fx"), false);
    // A failed optional table must not stay missing for the release: the next read asks for it again.
    realInterestAvailable = true;
    await getPreparedRelease();
    assert.ok(realInterestAsks() > asksBeforeRetry);
  } finally {
    globalThis.fetch = original;
  }
}
await verifySnapshotReader();
