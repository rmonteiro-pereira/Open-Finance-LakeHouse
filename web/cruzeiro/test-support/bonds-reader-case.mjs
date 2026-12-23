import { expect, mock } from "bun:test";
mock.module("next/cache", () => ({ cacheLife() {} }));
const quote = {
  date: new Date("2026-12-16"),
  bond: "Tesouro Prefixado",
  bond_key: "LTN:2028-01-01",
  bond_type: "prefixado",
  maturity: new Date("2028-01-01"),
  years_to_maturity: 1,
  yield: 13,
  buy_rate: 12.9,
  sell_price: 900,
  source: "tesouro_direto",
};
const bondDay = { trade_date: new Date("2026-12-16"), bond_key: "LTN:2028-01-01", business_days: 258, first_quote_date: new Date("2025-01-02") };
const decision = { effective_date: new Date("2026-12-10"), selic_target: 13.75, previous_target: 13.75, in_force_since: new Date("2026-09-17") };
const filtersAsked = [];
mock.module("hyparquet", () => ({
  parquetMetadataAsync: async (file) => {
    await file.slice(0, 1);
    return { row_groups: [] };
  },
  parquetRead() {},
  parquetScan: async ({ columns, pruningFilter }) => {
    filtersAsked.push(pruningFilter);
    const row = columns.includes("trade_date") ? bondDay : quote;
    return { ranges: [{ rowStart: 0, rowEnd: 1 }], readColumn: ({ column }) => [row[column]] };
  },
  parquetReadObjects: async ({ columns }) => [Object.fromEntries(columns.map((column) => [column, decision[column]]))],
}));
const { readCopomDecisions, readTreasuryDay } = await import("../../server/snapshot");
const curve = { name: "mart_yield_curve", path: "curve.parquet", bytes: 1, redistribution: "derived", download: false, inputs: ["tesouro_direto"] };
const bonds = { name: "mart_treasury_bond_daily", path: "bonds.parquet", bytes: 1, redistribution: "open", download: true, inputs: ["tesouro_direto"] };
const decisions = { name: "mart_copom_decisions", path: "copom.parquet", bytes: 1, redistribution: "open", download: true, inputs: ["selic_meta"] };
const originalFetch = globalThis.fetch;
process.env.SNAPSHOT_URL = "http://localhost:8766";

function publish(marts) {
  const paths = [];
  globalThis.fetch = async (url) => {
    const path = new URL(url).pathname;
    paths.push(path);
    return path === "/manifest.json" ? Response.json({ marts, generated_at: "2026-12-17T00:00:00Z" }) : new Response(new ArrayBuffer(1));
  };
  return paths;
}

try {
  publish([curve, bonds, decisions]);
  const day = await readTreasuryDay("manifest.json", "2026-12-16");
  expect(day.quotes.map(({ bond_key, buy_rate }) => [bond_key, buy_rate])).toEqual([["LTN:2028-01-01", 12.9]]);
  expect(day.bondDays).toEqual([{ trade_date: "2026-12-16", bond_key: "LTN:2028-01-01", business_days: 258, first_quote_date: "2025-01-02" }]);
  expect(filtersAsked).toContainEqual({ date: { $eq: new Date("2026-12-16") } });
  expect(filtersAsked).toContainEqual({ trade_date: { $eq: new Date("2026-12-16") } });
  expect(await readCopomDecisions("manifest.json")).toEqual([{ effective_date: "2026-12-10", selic_target: 13.75, previous_target: 13.75, in_force_since: "2026-09-17" }]);

  // The slice in the order of its days takes the place of the one by bond, and only with its own licence.
  const byDay = { ...curve, name: "mart_yield_curve_by_day", path: "by-day.parquet" };
  for (const [slice, expected] of [
    [byDay, "/by-day.parquet"],
    [{ ...byDay, download: true }, "/curve.parquet"],
  ]) {
    const paths = publish([curve, slice, bonds]);
    expect((await readTreasuryDay("manifest.json", "2026-12-16")).quotes).toHaveLength(1);
    expect(paths.filter((path) => /curve|by-day/.test(path))).toEqual([expected]);
  }

  // A release from before the two tables, and one where they have another licence, ask for no other file.
  for (const marts of [[curve], [curve, { ...bonds, redistribution: "private" }, { ...decisions, inputs: ["selic_meta", "excluded_source"] }]]) {
    const paths = publish(marts);
    const older = await readTreasuryDay("manifest.json", "2026-12-16");
    expect(older.quotes).toHaveLength(1);
    expect(older.bondDays).toEqual([]);
    expect(await readCopomDecisions("manifest.json")).toEqual([]);
    expect(paths.some((path) => /bonds|copom/.test(path))).toBe(false);
  }
} finally {
  globalThis.fetch = originalFetch;
}
