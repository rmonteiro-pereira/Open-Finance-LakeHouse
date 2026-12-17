import { mock } from "bun:test";
import assert from "node:assert/strict";
mock.module("next/cache", () => ({ cacheLife() {} }));
let columnsAsked = [];
mock.module("hyparquet", () => ({
  parquetReadObjects: async () => [],
  parquetRead: async ({ columns, onChunk }) => {
    columnsAsked = columns;
    const values = { symbol: ["PETR4"], date: [new Date("2026-12-11")], open: [1], high: [2], low: [0.5], close: [1.5], volume: [100] };
    for (const name of columns) onChunk({ columnName: name, columnData: values[name], rowStart: 0, rowEnd: 1 });
  },
}));
const { readEquityDaily } = await import("../../server/snapshot");
const slice = { name: "mart_equity_daily", path: "equity.parquet", redistribution: "derived", download: false, inputs: ["b3_cotahist"], columns: [] };
let releaseNumber = 0;
async function readWith(martOverrides, release = `manifest-${releaseNumber++}.json`) {
  const paths = [];
  const original = globalThis.fetch;
  process.env.SNAPSHOT_URL = "http://localhost:8766";
  globalThis.fetch = async (url) => {
    const path = new URL(url).pathname;
    paths.push(path);
    if (path === "/latest.json") return Response.json({ manifest: release });
    if (path === `/${release}`) return Response.json({ marts: martOverrides === null ? [] : [{ ...slice, ...martOverrides }] });
    return new Response(new ArrayBuffer(1));
  };
  try {
    return { rows: await readEquityDaily(), paths };
  } finally {
    globalThis.fetch = original;
  }
}
const accepted = await readWith({});
assert.deepEqual(columnsAsked, ["symbol", "date", "open", "high", "low", "close", "volume"]);
assert.deepEqual(accepted.rows, { symbol: ["PETR4"], date: ["2026-12-11"], open: [1], high: [2], low: [0.5], close: [1.5], volume: [100] });
// A renewal that finds the same release downloads nothing but latest.json.
const renewed = await readWith({}, "manifest-renewal.json");
const unchanged = await readWith({}, "manifest-renewal.json");
assert.deepEqual(unchanged.rows, renewed.rows);
assert.deepEqual(unchanged.paths, ["/latest.json"]);
const refused = [
  null,
  { redistribution: "private" },
  { redistribution: "open", download: true },
  { download: true },
  { inputs: ["b3_cotahist", "yahoo"] },
  { inputs: ["yahoo"] },
  { inputs: [] },
  { name: "mart_other" },
];
for (const override of refused) {
  const result = await readWith(override);
  assert.equal(result.rows, null, JSON.stringify(override));
  assert.equal(result.paths.includes("/equity.parquet"), false, JSON.stringify(override));
}
