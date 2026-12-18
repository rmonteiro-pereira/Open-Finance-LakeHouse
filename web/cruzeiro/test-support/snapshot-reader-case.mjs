import { mock } from "bun:test";
import assert from "node:assert/strict";
// The cache directive does nothing under Bun, so the profile each read asks for is recorded to prove how long an entry would live.
const lifeRequests = [];
mock.module("next/cache", () => ({
  cacheLife(profile) {
    lifeRequests.push(profile);
  },
}));
let requestArrived = false;
mock.module("next/server", () => ({
  connection: async () => {
    requestArrived = true;
  },
}));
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
  parquetRead: async ({ columns, onChunk }) => {
    const values = { series_id: ["ipca"], date: [new Date("2026-01-01")], value: [1] };
    for (const name of columns) onChunk({ columnName: name, columnData: values[name], rowStart: 0, rowEnd: 1 });
  },
  parquetReadObjects: async () => [],
}));
const { getPreparedRelease } = await import("../../server/series-release");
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
  const warnings = [];
  const originalWarn = console.warn;
  console.warn = (line) => warnings.push(JSON.parse(line));
  // The latest-path read asks for the snapshot period once; a release asking for it again is one that wants to be renewed sooner than "max".
  const snapshotPeriodRequests = () => lifeRequests.filter((profile) => profile === "snapshot").length;
  try {
    const snapshot = await getPreparedRelease();
    assert.deepEqual(
      snapshot.series.map((item) => [item.key, item.points.length]),
      [["ipca", 1]],
    );
    assert.equal(snapshot.runId, "run-1");
    assert.equal(paths.includes("/mart_fx"), false);
    // A failed optional table must not stay missing for the release: the entry asks to be renewed on the snapshot period, and says so once per read.
    assert.ok(snapshotPeriodRequests() > 1, "the incomplete release asks for the short life");
    assert.equal(warnings.length > 0 && warnings.every((line) => line.event === "real_interest_unavailable" && line.source === "snapshot" && line.manifestPath === "manifest.json" && line.error.includes("503")), true);
    const requestsAfterFailure = snapshotPeriodRequests();
    realInterestAvailable = true;
    await getPreparedRelease();
    assert.equal(snapshotPeriodRequests() - requestsAfterFailure, 1, "a complete release asks only for the latest-path life");
    assert.ok(paths.filter((path) => path === "/mart_real_interest").length > 1);
  } finally {
    console.warn = originalWarn;
    globalThis.fetch = original;
  }
}
await verifySnapshotReader();
