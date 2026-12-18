import { expect, mock } from "bun:test";
mock.module("next/cache", () => ({ cacheLife() {} }));
const columnsAsked = [];
mock.module("hyparquet", () => ({
  parquetRead() {},
  parquetReadObjects: async ({ columns }) => {
    columnsAsked.push(columns);
    return [];
  },
}));
const { readTreasuryRelease } = await import("../../server/snapshot");
const curve = { name: "mart_yield_curve", path: "curve.parquet", redistribution: "derived", download: false, inputs: ["tesouro_direto"] };
const flow = { name: "mart_treasury_flow_daily", path: "flow.parquet", redistribution: "open", download: true, inputs: ["tesouro_sales", "tesouro_buybacks"] };
const originalFetch = globalThis.fetch;
process.env.SNAPSHOT_URL = "http://localhost:8766";
async function readWith(marts) {
  const paths = [];
  globalThis.fetch = async (url) => {
    const path = new URL(url).pathname;
    paths.push(path);
    if (path === "/manifest.json") return Response.json({ marts, generated_at: "2026-12-17T00:00:00Z" });
    return new Response(new ArrayBuffer(1));
  };
  const release = await readTreasuryRelease("manifest.json");
  return { paths, release };
}
try {
  const accepted = await readWith([curve, flow, { name: "private_table", path: "private.parquet" }]);
  expect(accepted.paths.sort()).toEqual(["/curve.parquet", "/flow.parquet", "/manifest.json"]);
  expect(columnsAsked).toEqual([
    ["date", "bond", "maturity", "years_to_maturity", "yield", "buy_rate", "sell_price", "bond_type", "bond_key", "source"],
    ["date", "bond_key", "bond_family", "bond_type", "maturity", "sale_quantity", "sale_value", "sale_unit_price", "buyback_quantity", "buyback_value"],
  ]);
  for (const mart of [
    { ...curve, redistribution: "private" },
    { ...curve, inputs: ["tesouro_direto", "excluded_source"] },
    { ...flow, inputs: ["excluded_source"] },
  ]) {
    const result = await readWith([mart]);
    expect(result.paths).toEqual(["/manifest.json"]);
    expect(result.release.quotes).toEqual([]);
    expect(result.release.flows).toEqual([]);
  }
} finally {
  globalThis.fetch = originalFetch;
}
