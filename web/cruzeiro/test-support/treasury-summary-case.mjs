import { expect, mock } from "bun:test";
mock.module("next/cache", () => ({ cacheLife() {} }));
const { readFileSync } = await import("node:fs");
const quotes = [
  {
    date: "2026-12-16",
    bond: "Tesouro Prefixado",
    maturity: "2028-01-01",
    years_to_maturity: 1,
    yield: 13,
    buy_rate: 12,
    sell_price: 900,
    bond_type: "prefixado",
    bond_key: "LTN:2028-01-01",
    source: "tesouro_direto",
  },
];
let historyReads = 0;
mock.module("../../server/snapshot", () => ({
  readTreasurySummary: async () => ({ generatedAt: "2026-12-17", latestDate: "2026-12-16", quoteDays: ["2026-12-15", "2026-12-16"], quotes, flows: [], currentQuotes: quotes }),
  readTreasuryDay: async () => {
    throw new Error("list loaded a day");
  },
  readTreasuryRelease: async () => {
    historyReads++;
    throw new Error("list loaded history");
  },
  getLatestManifestPath: async () => "manifest.json",
}));
const { getTreasuryReleaseAt } = await import("../../server/treasury-prices");
const summary = await getTreasuryReleaseAt("manifest.json");
expect(historyReads).toBe(0);
expect(Object.keys(summary).sort()).toEqual(["bonds", "curve", "flowBondKeys", "generatedAt", "latestDate", "quoteDays"]);
expect(summary.bonds[0].price).toBe(900);
expect(JSON.stringify(summary)).not.toContain("histories");
const component = readFileSync(new URL("../components/cached-treasury.tsx", import.meta.url), "utf8");
expect(component.slice(0, component.indexOf("export async function CachedTreasuryBond"))).not.toContain("await getTreasuryHistoryAt");
