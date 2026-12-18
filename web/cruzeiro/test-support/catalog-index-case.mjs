import { mock } from "bun:test";
import assert from "node:assert/strict";
mock.module("next/cache", () => ({ cacheLife() {} }));
mock.module("next/server", () => ({ connection: async () => {} }));
let parquetReads = 0;
mock.module("hyparquet", () => ({
  asyncBufferFromUrl: async ({ url }) => {
    await fetch(url);
    return new ArrayBuffer(1);
  },
  cachedAsyncBuffer: (file) => file,
  parquetMetadataAsync: async () => ({}),
  parquetScan: async () => {
    throw new Error("unexpected filtered scan");
  },
  parquetRead: async () => {
    parquetReads++;
  },
  parquetReadObjects: async () => {
    parquetReads++;
    return [];
  },
}));
const { getCatalogIndex } = await import("../../server/snapshot");
process.env.SNAPSHOT_URL = "http://localhost:8766";
const paths = [];
globalThis.fetch = async (url) => {
  const path = new URL(url).pathname;
  paths.push(path);
  if (path === "/latest.json") return Response.json({ manifest: "manifest.json" });
  if (path === "/manifest.json") {
    return Response.json({
      generated_at: "2026-12-16T00:00:00Z",
      catalog: "catalog.json",
      observations: { path: "observations.parquet" },
      marts: [{ name: "mart_real_interest", path: "real.parquet", redistribution: "open", download: true, columns: [] }],
    });
  }
  if (path === "/catalog.json") return Response.json({ series: [{ key: "selic_meta" }] });
  return new Response(null, { status: 503 });
};
const index = await getCatalogIndex();
assert.deepEqual(index, { catalog: [{ key: "selic_meta" }], generatedAt: "2026-12-16T00:00:00Z", hasRealInterest: true });
assert.deepEqual(paths, ["/latest.json", "/manifest.json", "/catalog.json"]);
assert.equal(parquetReads, 0);
