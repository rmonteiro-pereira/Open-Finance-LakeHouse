import { expect, test } from "bun:test";
import { buildTreasuryCurve, treasuryBondSummaries } from "./treasury-curve";
import { parseTreasuryQuotes, isTreasuryQuoteSlice, isTreasuryFlowMart, parseTreasuryFlows } from "./treasury-rows";
import { cappedChartLine, HISTORY_POINT_CAP } from "./chart-line";

const quote = {
  date: "2026-12-16",
  maturity: "2028-01-01",
  bond: "Tesouro Prefixado",
  years_to_maturity: 1.04,
  yield: 13.5,
  buy_rate: 13.4,
  sell_price: 875,
  bond_type: "prefixado",
  bond_key: "LTN:2028-01-01",
  source: "tesouro_direto",
};
const later = { ...quote, maturity: "2030-01-01", bond_key: "LTN:2030-01-01", years_to_maturity: 3.04, yield: 14 };
const slice = { name: "mart_yield_curve", redistribution: "derived", download: false, inputs: ["tesouro_direto"] };

test("curve sorts real maturities at one date and never mixes products or sources", () => {
  const coupon = { ...later, bond: "Tesouro Prefixado com Juros Semestrais", bond_key: "NTN-F:2030-01-01" };
  const rows = [later, coupon, quote, { ...quote, date: "2026-12-15" }, { ...later, source: "excluded_source" }, { ...quote, yield: null }];
  const curve = buildTreasuryCurve(rows, quote.date);
  expect(curve[quote.bond].map((row) => row.bond_key)).toEqual([quote.bond_key, later.bond_key]);
  expect(curve[coupon.bond]).toEqual([coupon]);
  expect(buildTreasuryCurve([{ ...quote, maturity: quote.date }], quote.date)).toEqual({});
});

test("missing price is preserved and a previous quote is never carried forward", () => {
  const bonds = treasuryBondSummaries([quote, { ...later, sell_price: null }], [], later.date);
  expect(bonds.find((bond) => bond.key === later.bond_key).price).toBeNull();
  const old = treasuryBondSummaries([quote], [], "2026-12-17")[0];
  expect(old.price).toBeNull();
  expect(old.rate).toBeNull();
  expect(old.quoteDate).toBe(quote.date);
});

test("only the exact public curve contract and Tesouro rows enter the quote boundary", () => {
  expect(isTreasuryQuoteSlice(slice)).toBe(true);
  expect(isTreasuryQuoteSlice({ ...slice, redistribution: "private" })).toBe(false);
  expect(isTreasuryQuoteSlice({ ...slice, inputs: ["tesouro_direto", "excluded_source"] })).toBe(false);
  expect(isTreasuryQuoteSlice({ ...slice, download: true })).toBe(false);
  expect(parseTreasuryQuotes([{ source: "excluded_source" }, quote, { ...quote, source: undefined }])).toEqual([quote]);
  expect(() => parseTreasuryQuotes([{ ...quote, maturity: "2029-01-01" }])).toThrow("maturity differs");
});

test("flows require only the two public inputs and validate the bond identity", () => {
  const mart = { name: "mart_treasury_flow_daily", redistribution: "open", download: true, inputs: ["tesouro_sales", "tesouro_buybacks"] };
  expect(isTreasuryFlowMart(mart)).toBe(true);
  expect(isTreasuryFlowMart({ ...mart, inputs: ["tesouro_sales", "excluded_source"] })).toBe(false);
  expect(() => parseTreasuryFlows([{ bond_key: "invalid" }])).toThrow();
});

test("treasury histories reuse the series cap, endpoints and extrema", () => {
  const points = Array.from({ length: 8000 }, (_, index) => [new Date(Date.UTC(2000, 0, index + 1)).toISOString().slice(0, 10), index === 4321 ? 99999 : Math.sin(index)]);
  const line = cappedChartLine({ key: "treasury_price", name: "A mercado", unit: "brl", points }, "Tudo");
  expect(line.points.length).toBeLessThanOrEqual(HISTORY_POINT_CAP);
  expect(line.points[0]).toEqual(points[0]);
  expect(line.points.at(-1)).toEqual(points.at(-1));
  expect(line.points).toContainEqual(points[4321]);
});

test("projected treasury indexes retain only the latest identity and flow presence", async () => {
  const { latestTreasuryQuotes, treasuryFlowIdentities, matchingTreasuryRows } = await import("./treasury-rows");
  const quoteColumns = {
    bond_key: ["LTN:2028-01-01", "LTN:2028-01-01", "LTN:2028-01-01", "LFT:2030-03-01"],
    date: [new Date("2026-12-16"), new Date("2020-01-01"), new Date("2026-12-17"), new Date("2026-12-18")],
    bond: ["Tesouro Prefixado", "old name", "Tesouro Prefixado", "excluded"],
    bond_type: ["prefixado", "prefixado", "prefixado", "selic"],
    source: ["tesouro_direto", "tesouro_direto", "tesouro_direto", "excluded_source"],
  };
  const quotes = latestTreasuryQuotes(quoteColumns);
  expect(quotes).toHaveLength(1);
  expect(quotes[0].date).toBe("2026-12-17");
  expect(quotes[0].bond).toBe("Tesouro Prefixado");
  const flows = treasuryFlowIdentities({ bond_key: ["LTN:2028-01-01", "LTN:2028-01-01", "LFT:2030-03-01"], bond_type: ["Tesouro Prefixado", "Tesouro Prefixado", "Tesouro Selic"] });
  expect(flows).toHaveLength(2);
  expect(flows.map((flow) => flow.bond_key)).toEqual(["LTN:2028-01-01", "LFT:2030-03-01"]);
  expect(matchingTreasuryRows(quoteColumns.bond_key, "LTN:2028-01-01")).toEqual([0, 1, 2]);
  expect(matchingTreasuryRows(quoteColumns.date, new Date("2026-12-17"))).toEqual([2]);
  expect(matchingTreasuryRows(quoteColumns.date, new Date("1990-01-01"))).toEqual([]);
  expect(() => treasuryFlowIdentities({ bond_key: ["invalid"], bond_type: ["Tesouro"] })).toThrow();
});

test("projected summaries match full histories for current, stale, matured and flow-only bonds", async () => {
  const { latestTreasuryQuotes, treasuryFlowIdentities } = await import("./treasury-rows");
  const stale = { ...later, date: "2025-12-15" };
  const matured = { ...quote, bond_key: "LTN:2026-01-01", maturity: "2026-01-01", date: "2025-12-30" };
  const quotes = [{ ...quote, date: "2025-01-01" }, quote, stale, matured];
  const flow = {
    date: "2025-12-15",
    bond_key: "LFT:2031-03-01",
    bond_family: "LFT",
    bond_type: "Tesouro Selic",
    maturity: "2031-03-01",
    sale_quantity: 2,
    sale_value: 2000,
    sale_unit_price: 1000,
    buyback_quantity: null,
    buyback_value: null,
  };
  const flows = [flow, { ...flow, date: "2026-01-15", sale_value: 2100 }];
  const columns = Object.fromEntries(["date", "bond", "bond_type", "bond_key", "source"].map((name) => [name, quotes.map((row) => row[name])]));
  const quoteIndex = latestTreasuryQuotes(columns);
  const flowIndex = treasuryFlowIdentities({ bond_key: flows.map((row) => row.bond_key), bond_type: flows.map((row) => row.bond_type) });
  const currentQuotes = quotes.filter((row) => row.date === quote.date);
  const projected = treasuryBondSummaries([...quoteIndex, ...currentQuotes], flowIndex, quote.date);
  expect(projected).toEqual(treasuryBondSummaries(quotes, flows, quote.date));
  expect(projected).toHaveLength(4);
  expect(projected.find((bond) => bond.key === stale.bond_key).price).toBeNull();
  expect(projected.find((bond) => bond.key === matured.bond_key).quoteDate).toBe("2025-12-30");
  expect(projected.find((bond) => bond.key === flow.bond_key).quoteDate).toBeNull();
});
