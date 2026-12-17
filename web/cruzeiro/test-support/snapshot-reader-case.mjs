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
const { getPublicSnapshot } = await import("../../server/snapshot");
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
        catalog: "catalog.json",
        observations: { path: "observations.parquet" },
        marts: ["mart_fx", "mart_real_interest"].map((name) => ({ name, path: name, redistribution: "open", download: true, columns: [] })),
      });
    if (path === "/catalog.json") return Response.json({ series: [] });
    if (path === "/observations.parquet") return new Response(new ArrayBuffer(1));
    if (path === "/mart_real_interest" && realInterestAvailable) return new Response(new ArrayBuffer(1));
    return new Response(null, { status: 503 });
  };
  try {
    const snapshot = await getPublicSnapshot();
    assert.equal(snapshot.observations.ipca.length, 1);
    assert.equal(snapshot.tables.mart_real_interest, undefined);
    assert.equal(paths.includes("/mart_fx"), false);
    // A failed optional table must not stay missing for the release: the next read asks for it again.
    realInterestAvailable = true;
    const retried = await getPublicSnapshot();
    assert.deepEqual(retried.tables, { mart_real_interest: [] });
  } finally {
    globalThis.fetch = original;
  }
}
await verifySnapshotReader();
