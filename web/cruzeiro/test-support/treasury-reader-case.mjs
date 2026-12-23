import { expect, mock } from "bun:test";
mock.module("next/cache", () => ({ cacheLife() {} }));
const columnsAsked = [];
const filtersAsked = [];
const rows = [
  {
    date: new Date("2026-12-16"),
    bond_key: "LTN:2028-01-01",
    bond: "Tesouro Prefixado",
    bond_type: "prefixado",
    maturity: new Date("2028-01-01"),
    years_to_maturity: 1,
    yield: 13,
    buy_rate: 12,
    sell_price: 900,
    source: "tesouro_direto",
    bond_family: "LTN",
    sale_quantity: 2,
    sale_value: 1800,
    sale_unit_price: 900,
    buyback_quantity: null,
    buyback_value: null,
  },
  { bond_key: "LFT:2030-03-01", date: new Date("2026-12-15"), source: "excluded_source" },
];
mock.module("hyparquet", () => ({
  parquetMetadataAsync: async (file) => {
    await file.slice(0, 1);
    return { row_groups: [] };
  },
  parquetRead() {},
  parquetScan: async ({ columns, pruningFilter }) => {
    columnsAsked.push(columns);
    filtersAsked.push(pruningFilter);
    return {
      ranges: [{ rowStart: 0, rowEnd: rows.length }],
      readColumn({ column }) {
        return rows.map((row) => row[column]);
      },
    };
  },
  parquetReadObjects: async ({ columns }) => {
    columnsAsked.push(columns);
    return [];
  },
}));
const { readTreasuryRelease } = await import("../../server/snapshot");
const curve = { name: "mart_yield_curve", path: "curve.parquet", bytes: 1, redistribution: "derived", download: false, inputs: ["tesouro_direto"] };
const flow = { name: "mart_treasury_flow_daily", path: "flow.parquet", bytes: 1, redistribution: "open", download: true, inputs: ["tesouro_sales", "tesouro_buybacks"] };
const originalFetch = globalThis.fetch;
process.env.SNAPSHOT_URL = "http://localhost:8766";
let releaseCount = 0;
/** Publish a release under a name of its own, because the reader keeps the manifest of each one. */
async function readWith(marts) {
  const manifestPath = `manifest-${++releaseCount}.json`;
  const paths = [];
  globalThis.fetch = async (url) => {
    const path = new URL(url).pathname;
    paths.push(path);
    if (path === `/${manifestPath}`) return Response.json({ marts, generated_at: "2026-12-17T00:00:00Z" });
    return new Response(new ArrayBuffer(1));
  };
  const release = await readTreasuryRelease(manifestPath, "LTN:2028-01-01");
  return { manifestPath, paths, release };
}
try {
  const accepted = await readWith([curve, flow, { name: "private_table", path: "private.parquet" }]);
  expect(accepted.paths.sort()).toEqual(["/curve.parquet", "/flow.parquet", `/${accepted.manifestPath}`]);
  expect(accepted.release.quotes).toHaveLength(1);
  expect(accepted.release.flows).toHaveLength(1);
  expect(accepted.release.quotes[0].bond_key).toBe("LTN:2028-01-01");
  expect(accepted.release.flows[0].sale_value).toBe(1800);
  expect(columnsAsked).toEqual([
    ["date", "bond", "maturity", "years_to_maturity", "yield", "buy_rate", "sell_price", "bond_type", "bond_key", "source"],
    ["date", "bond_key", "bond_family", "bond_type", "maturity", "sale_quantity", "sale_value", "sale_unit_price", "buyback_quantity", "buyback_value"],
  ]);
  expect(filtersAsked).toEqual([{ bond_key: { $eq: "LTN:2028-01-01" } }, { bond_key: { $eq: "LTN:2028-01-01" } }]);
  for (const mart of [
    { ...curve, redistribution: "private" },
    { ...curve, inputs: ["tesouro_direto", "excluded_source"] },
    { ...flow, inputs: ["excluded_source"] },
  ]) {
    const result = await readWith([mart]);
    expect(result.paths).toEqual([`/${result.manifestPath}`]);
    expect(result.release.quotes).toEqual([]);
    expect(result.release.flows).toEqual([]);
  }
} finally {
  globalThis.fetch = originalFetch;
}
