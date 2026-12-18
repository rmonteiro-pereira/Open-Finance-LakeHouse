import { expect, test } from "bun:test";
import { aggregateBondFlows, parseBondKey, parseBondAddress, treasuryBondPath } from "./treasury-bonds";

test("bond keys retain family, principal strips and exact maturity", () => {
  expect(parseBondKey("NTN-B Principal:2029-08-15")).toEqual({ key: "NTN-B Principal:2029-08-15", family: "NTN-B Principal", maturity: "2029-08-15" });
  expect(parseBondKey("LTN:2028-01-01")?.family).toBe("LTN");
  expect(parseBondKey("Tesouro RendA+ Aposentadoria Extra:2045-01-15")?.maturity).toBe("2045-01-15");
});

test("unaddressable families and impossible dates are rejected at the route boundary", () => {
  for (const key of ["LTN:2028-02-30", "LTN:2028-13-01", "LTN:2028-1-01", "LTN:2027-02-29", ":2028-01-01", " LTN:2028-01-01", "x/y:2028-01-01"]) {
    expect(parseBondKey(key)).toBeNull();
  }
  expect(parseBondKey("LTN:2028-02-29")).not.toBeNull();
});

const sale = { date: "2026-12-14", bond_key: "LTN:2028-01-01", sale_quantity: 2, sale_value: 1600, sale_unit_price: 800, buyback_quantity: null, buyback_value: null };

test("flow aggregation isolates the bond, sums values and weights the unit price", () => {
  const rows = [sale, { ...sale, sale_quantity: 1, sale_value: 900, sale_unit_price: 900 }, { ...sale, bond_key: "LFT:2028-01-01" }];
  expect(aggregateBondFlows(rows, sale.bond_key)).toEqual([{ date: sale.date, sale_quantity: 3, sale_value: 2500, sale_unit_price: 2500 / 3, buyback_quantity: null, buyback_value: null }]);
});

test("an absent flow is not reported as zero and dates are ordered", () => {
  const buyback = { ...sale, date: "2026-12-13", sale_quantity: null, sale_value: null, sale_unit_price: null, buyback_quantity: 0, buyback_value: 0 };
  const totals = aggregateBondFlows([sale, buyback], sale.bond_key);
  expect(totals[0]).toEqual({ date: buyback.date, sale_quantity: null, sale_value: null, sale_unit_price: null, buyback_quantity: 0, buyback_value: 0 });
  expect(aggregateBondFlows([], sale.bond_key)).toEqual([]);
});

test("encoded bond addresses round-trip to the exact snapshot identity", () => {
  for (const key of ["LTN:2028-01-01", "NTN-B Principal:2029-08-15", "Tesouro Renda+ Aposentadoria Extra:2045-01-15"]) {
    expect(parseBondAddress(treasuryBondPath(key).split("/").at(-1))?.key).toBe(key);
  }
  expect(parseBondAddress("%ZZ")).toBeNull();
  expect(parseBondAddress("x%2Fy%3A2028-01-01")).toBeNull();
});
