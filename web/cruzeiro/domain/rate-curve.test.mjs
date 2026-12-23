import { expect, test } from "bun:test";
import { readFileSync } from "node:fs";
import { isInverted, missingSlopeReasons, slopeOn } from "./curve-slope";
import { curvePoints, lacksRealContracts, REAL_CONTRACT_RULE, termRate } from "./rate-curve";
import { CURVE_TABLES } from "./rate-curve-rows";

function bond(key, rate, changes = {}) {
  return { key, maturity: key.slice(-10), rate, drawnOn: "nominal", impliedInflation: null, forwardRate: null, hasCoupons: false, contracts: null, ...changes };
}
const terms = (rates) => Object.entries(rates).map(([years, nominal]) => ({ years: Number(years), date: "2030-01-02", nominal, real: null, implied: null }));

const chosen = {
  day: "2026-12-18",
  terms: terms({ 1: 13.5, 2: 13.25, 5: 13.125, 10: null }),
  instruments: [
    bond("LTN:2032-01-01", 13.4),
    bond("LTN:2028-01-01", 13.6, { impliedInflation: 5.5 }),
    bond("NTN-F:2032-01-01", 13.9, { drawnOn: null, hasCoupons: true }),
    bond("NTN-B Principal:2029-05-15", 7.7, { drawnOn: "real", impliedInflation: 5.6 }),
  ],
};
const other = {
  day: "2026-11-18",
  terms: terms({ 1: 14, 2: 14.5 }),
  instruments: [
    bond("LTN:2027-01-01", 14.1),
    bond("LTN:2028-01-01", 14.2, { impliedInflation: null }),
    bond("NTN-F:2032-01-01", 14.6, { drawnOn: "nominal", hasCoupons: true }),
    bond("NTN-B Principal:2029-05-15", 7.9, { drawnOn: null, impliedInflation: 5.9 }),
  ],
};
const pairs = (points) => points.map(({ key, rate }) => [key, rate]);

test("a curve has the bonds drawn on it, by maturity", () => {
  const curves = curvePoints(chosen);
  expect(pairs(curves.nominal)).toEqual([
    ["LTN:2028-01-01", 13.6],
    ["LTN:2032-01-01", 13.4],
  ]);
  expect(pairs(curves.real)).toEqual([["NTN-B Principal:2029-05-15", 7.7]]);
  expect(pairs(curves.implied)).toEqual([
    ["LTN:2028-01-01", 5.5],
    ["NTN-B Principal:2029-05-15", 5.6],
  ]);
});

test("another day gives the rates of the bonds drawn on the chosen one, and never those of another bond with the same maturity", () => {
  const curves = curvePoints(chosen, other);
  expect(pairs(curves.nominal)).toEqual([["LTN:2028-01-01", 14.2]]);
  expect(pairs(curves.real)).toEqual([["NTN-B Principal:2029-05-15", 7.9]]);
  expect(pairs(curves.implied)).toEqual([["NTN-B Principal:2029-05-15", 5.9]]);
});

// Every contract, rate and count below is made up.
const contract = (key, maturity, rate, contracts, changes = {}) => bond(key, rate, { maturity, contracts, ...changes });
const futuresDay = (day, instruments) => ({ day, terms: [], instruments });
const withRealContracts = futuresDay("2026-05-04", [
  contract("DI1F29", "2029-01-02", 11.5, 20000),
  contract("DI1G27", "2027-02-01", 12, 50, { drawnOn: null }),
  contract("DAPK29", "2029-05-15", 6.5, 1500, { drawnOn: "real", impliedInflation: 4.5 }),
  contract("DAPQ30", "2030-08-15", 6.4, 200, { drawnOn: null, impliedInflation: 4.4 }),
]);

test("the implied inflation is drawn only at the contracts of the real curve", () => {
  const curves = curvePoints(withRealContracts);
  expect(pairs(curves.nominal)).toEqual([["DI1F29", 11.5]]);
  expect(pairs(curves.real)).toEqual([["DAPK29", 6.5]]);
  expect(pairs(curves.implied)).toEqual([["DAPK29", 4.5]]);
  expect(curves.nominal[0].contracts).toBe(20000);
});

test("a contract drawn on the chosen day keeps its rate on another day on which it traded little", () => {
  const quiet = futuresDay("2026-04-30", [contract("DI1F29", "2029-01-02", 11.7, 10, { drawnOn: null }), contract("DAPK29", "2029-05-15", 6.7, 3, { drawnOn: null, impliedInflation: 4.3 })]);
  const curves = curvePoints(withRealContracts, quiet);
  expect(pairs(curves.nominal)).toEqual([["DI1F29", 11.7]]);
  expect(pairs(curves.implied)).toEqual([["DAPK29", 4.3]]);
});

test("without real contracts on the chosen day, the other day gives those that traded enough and are still a year long", () => {
  const missing = futuresDay("2026-05-14", [contract("DI1F29", "2029-01-02", 11.4, 30000)]);
  const other = futuresDay("2026-05-04", [
    ...withRealContracts.instruments,
    contract("DAPK27", "2027-05-13", 7, 9000, { drawnOn: "real", impliedInflation: 5 }),
    contract("DAPM27", "2027-05-14", 7.1, 1000, { drawnOn: "real", impliedInflation: 5.1 }),
    contract("DAPN28", "2028-07-17", 6.8, 999, { drawnOn: null, impliedInflation: 4.8 }),
  ]);
  expect(lacksRealContracts(missing)).toBe(true);
  expect(lacksRealContracts(other)).toBe(false);
  expect(lacksRealContracts(chosen)).toBe(false);
  expect(curvePoints(missing).real).toEqual([]);
  const curves = curvePoints(missing, other);
  expect(pairs(curves.nominal)).toEqual([["DI1F29", 11.5]]);
  expect(pairs(curves.real)).toEqual([
    ["DAPM27", 7.1],
    ["DAPK29", 6.5],
  ]);
  expect(pairs(curves.implied)).toEqual([
    ["DAPM27", 5.1],
    ["DAPK29", 4.5],
  ]);
});

test("a slope is the long rate minus the short one, and is absent where the curve does not reach", () => {
  expect(slopeOn(chosen, "1-2")).toBe(-25);
  expect(slopeOn(chosen, "2-5")).toBe(-12.5);
  expect(slopeOn(chosen, "5-10")).toBeNull();
  expect(slopeOn(undefined, "2-5")).toBeNull();
  expect([-25, -0.5, -0.4, 0, 3, null].map(isInverted)).toEqual([true, true, false, false, false, false]);
  expect(termRate(other, 2, "nominal")).toBe(14.5);
  expect(termRate(other, 3, "nominal")).toBeNull();
});

test("a slope without a value says whether the source had not started or the curve is short", () => {
  const columns = [
    { title: "18/12/2026", day: chosen },
    { title: "Há 1 mês", day: other },
    { title: "Há 1 ano", day: undefined },
  ];
  expect(missingSlopeReasons(columns, "2026-01-05")).toEqual([
    "18/12/2026: sem dado para 10 menos 5 anos; as cotações prefixadas deste dia não abrangem um dos prazos; não extrapolamos.",
    "Há 1 mês: sem dado para 5 menos 2 anos, 10 menos 5 anos; as cotações prefixadas deste dia não abrangem um dos prazos; não extrapolamos.",
    "Há 1 ano: os dados desta fonte começam em 05/01/2026.",
  ]);
});

test("the Tesouro tables are read only as open files built from Tesouro Direto alone", () => {
  const { terms: termTable, instruments } = CURVE_TABLES.tesouro;
  const licence = { redistribution: "open", download: true, inputs: ["tesouro_direto"] };
  expect(termTable.isPublished({ name: "mart_treasury_curve_terms", ...licence })).toBe(true);
  expect(termTable.isPublished({ name: "mart_treasury_curve_terms", ...licence, inputs: ["tesouro_direto", "anbima"] })).toBe(false);
  expect(termTable.isPublished({ name: "mart_treasury_bond_daily", ...licence })).toBe(false);
  expect(instruments.isPublished({ name: "mart_treasury_bond_daily", ...licence })).toBe(true);
  expect(instruments.isPublished({ name: "mart_treasury_bond_daily", ...licence, redistribution: "private", download: false })).toBe(false);
});

test("the tables of B3's futures are read only as slices for the screen", () => {
  const { terms: termTable, instruments } = CURVE_TABLES.di;
  const slice = { redistribution: "derived", download: false, inputs: ["b3_deriv_quotes"] };
  for (const [table, name] of [
    [termTable, "mart_rate_futures_curve_terms"],
    [instruments, "mart_rate_futures_daily"],
  ]) {
    expect(table.isPublished({ name, ...slice })).toBe(true);
    expect(table.isPublished({ name, ...slice, download: true })).toBe(false);
    expect(table.isPublished({ name, ...slice, redistribution: "open", download: true })).toBe(false);
    expect(table.isPublished({ name, ...slice, inputs: ["b3_deriv_quotes", "b3_oi"] })).toBe(false);
  }
  expect(termTable.isPublished({ name: "mart_treasury_curve_terms", ...slice })).toBe(false);
});

test("a contract is checked, and its count read from a 64-bit number", () => {
  const { instruments } = CURVE_TABLES.di;
  const row = {
    trade_date: new Date("2026-05-04"),
    symbol: "DAPK29",
    expiry: new Date("2029-05-15"),
    rate: 6.5,
    contracts_traded: 1500n,
    drawn_on_curve: "real",
    implied_inflation: 4.500000000000001,
    forward_rate: null,
  };
  expect(instruments.parse([row])).toEqual([
    { day: "2026-05-04", key: "DAPK29", maturity: "2029-05-15", rate: 6.5, drawnOn: "real", impliedInflation: 4.5, forwardRate: null, hasCoupons: false, contracts: 1500 },
  ]);
  expect(instruments.columns).toEqual(Object.keys(row));
  expect(() => instruments.parse([{ ...row, symbol: "DOLK29" }])).toThrow();
});

test("rows are checked, their dates read and the noise of computed rates cleared", () => {
  const { terms: termTable, instruments } = CURVE_TABLES.tesouro;
  const day = new Date("2026-12-18");
  const term = { trade_date: day, term_years: 2, term_date: new Date("2028-12-20"), nominal_rate: 13.249999999999996, real_rate: null, implied_inflation: null };
  expect(termTable.parse([term])).toEqual([{ day: "2026-12-18", years: 2, date: "2028-12-20", nominal: 13.25, real: null, implied: null }]);
  const row = { trade_date: day, bond_key: "NTN-F:2037-01-01", maturity: new Date("2037-01-01"), rate: 13.9, drawn_on_curve: "nominal", implied_inflation: 5.600000000000001, forward_rate: null };
  expect(instruments.parse([row])).toEqual([
    { day: "2026-12-18", key: "NTN-F:2037-01-01", maturity: "2037-01-01", rate: 13.9, drawnOn: "nominal", impliedInflation: 5.6, forwardRate: null, hasCoupons: true, contracts: null },
  ]);
  expect(instruments.parse([{ ...row, bond_key: "NTN-B Principal:2040-08-15" }])[0].hasCoupons).toBe(false);
  expect(() => instruments.parse([{ ...row, drawn_on_curve: "other" }])).toThrow();
  expect(() => termTable.parse([{ ...term, nominal_rate: "13" }])).toThrow();
});

test("the page compares real contracts by the rule that the published curve uses", () => {
  const publisher = readFileSync(new URL("../../../ofl/interest_rate_curve.py", import.meta.url), "utf8");
  const [, rule] = /"DAP": CurveRule\(([^)]*)/.exec(publisher);
  const published = (name) => Number(new RegExp(`${name}=([\\d_]+)`).exec(rule)[1].replaceAll("_", ""));
  expect(REAL_CONTRACT_RULE).toEqual({ minimumContracts: published("minimum_contracts_traded"), minimumDays: published("minimum_calendar_days") });
});
