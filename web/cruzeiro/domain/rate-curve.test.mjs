import { expect, test } from "bun:test";
import { isInverted, missingSlopeReasons, slopeOn } from "./curve-slope";
import { curvePoints, termRate } from "./rate-curve";
import { CURVE_TABLES } from "./rate-curve-rows";

function bond(key, rate, changes = {}) {
  return { key, maturity: key.slice(-10), rate, drawnOn: "nominal", impliedInflation: null, forwardRate: null, hasCoupons: false, ...changes };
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

test("rows are checked, their dates read and the noise of computed rates cleared", () => {
  const { terms: termTable, instruments } = CURVE_TABLES.tesouro;
  const day = new Date("2026-12-18");
  const term = { trade_date: day, term_years: 2, term_date: new Date("2028-12-20"), nominal_rate: 13.249999999999996, real_rate: null, implied_inflation: null };
  expect(termTable.parse([term])).toEqual([{ day: "2026-12-18", years: 2, date: "2028-12-20", nominal: 13.25, real: null, implied: null }]);
  const row = { trade_date: day, bond_key: "NTN-F:2037-01-01", maturity: new Date("2037-01-01"), rate: 13.9, drawn_on_curve: "nominal", implied_inflation: 5.600000000000001, forward_rate: null };
  expect(instruments.parse([row])).toEqual([
    { day: "2026-12-18", key: "NTN-F:2037-01-01", maturity: "2037-01-01", rate: 13.9, drawnOn: "nominal", impliedInflation: 5.6, forwardRate: null, hasCoupons: true },
  ]);
  expect(instruments.parse([{ ...row, bond_key: "NTN-B Principal:2040-08-15" }])[0].hasCoupons).toBe(false);
  expect(() => instruments.parse([{ ...row, drawn_on_curve: "other" }])).toThrow();
  expect(() => termTable.parse([{ ...term, nominal_rate: "13" }])).toThrow();
});
