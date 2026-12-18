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
