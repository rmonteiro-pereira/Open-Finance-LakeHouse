import { expect, mock } from "bun:test";

const lives = [];
mock.module("next/cache", () => ({ cacheLife: (life) => lives.push(life) }));
mock.module("next/server", () => ({ connection: async () => {} }));
/** What the store gives. A read of anything else fails, as with a lost file. */
const quote = { bond: "Tesouro Prefixado", bond_key: "LTN:2032-01-01", maturity: "2032-01-01", years_to_maturity: 5, yield: 20, buy_rate: 19, sell_price: 500 };
const days = { "2030-12-20": { quotes: [quote], bondDays: [] } };
const sale = { date: "2030-12-10", sale_quantity: 1, sale_value: 1, sale_unit_price: 1, buyback_quantity: null, buyback_value: null };
const histories = { "Tesouro Reserva:2036-01-01": { quotes: [], flows: [sale] } };
async function published(rows, key) {
  if (!rows[key]) throw new Error(`lost file of ${key}`);
  return rows[key];
}
mock.module("../../server/snapshot", () => ({
  readTreasurySummary: async () => ({}),
  readTreasuryDay: (_path, day) => published(days, day),
  readTreasuryRelease: (_path, key) => published(histories, key),
  getLatestManifestPath: async () => "manifest.json",
}));
const { getBondHistoryOrNull, getTreasuryDayAt, getTreasuryHistoryAt, getUnquotedBondsAt } = await import("../../server/treasury-prices");

const originalError = console.error;
const logged = [];
console.error = (line) => logged.push(JSON.parse(line));
try {
  const reserve = { key: "Tesouro Reserva:2036-01-01", name: "Tesouro Reserva", maturity: "2036-01-01", quoteDate: null };
  expect(await getTreasuryDayAt("manifest.json", "2030-12-20")).toHaveLength(1);
  expect((await getUnquotedBondsAt("manifest.json", [reserve], "2030-12-20")).map(({ key }) => key)).toEqual([reserve.key]);
  expect(await getUnquotedBondsAt("manifest.json", [reserve], "2030-12-09")).toEqual([]);
  expect((await getBondHistoryOrNull("manifest.json", reserve.key)).flows).toHaveLength(1);
  expect(logged).toEqual([]);
  expect(lives.filter((life) => life !== "max")).toEqual([]);

  // A failure is logged with its message, and a failed day is kept for ten minutes and no longer.
  expect(await getTreasuryDayAt("manifest.json", "2030-12-19")).toBeNull();
  expect(lives.filter((life) => life !== "max")).toEqual([{ stale: 30, revalidate: 600, expire: 600 }]);
  const lost = { ...reserve, key: "Tesouro Reserva:2037-01-01", maturity: "2037-01-01" };
  expect(await getBondHistoryOrNull("manifest.json", lost.key)).toBeNull();
  expect(await getUnquotedBondsAt("manifest.json", [reserve, lost], "2030-12-20")).toBeNull();
  expect(logged.map(({ event, part, key, error }) => [event, part, key, error])).toEqual([
    ["treasury_table_unavailable", "day", "2030-12-19", "lost file of 2030-12-19"],
    ["treasury_table_unavailable", "history", lost.key, `lost file of ${lost.key}`],
    ["treasury_table_unavailable", "history", lost.key, `lost file of ${lost.key}`],
  ]);
  // The page of one bond still gets the error, because it has nothing to show without the history.
  await expect(getTreasuryHistoryAt("manifest.json", lost.key)).rejects.toThrow("lost file");
} finally {
  console.error = originalError;
}
