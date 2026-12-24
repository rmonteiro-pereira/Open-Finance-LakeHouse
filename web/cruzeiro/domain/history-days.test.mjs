import { expect, test } from "bun:test";
import { decodeHistoryDays, encodeHistoryDays } from "./history-days";
import { decodeBondHistory, encodeBondHistory } from "./treasury-bond-history";
import { decodePublishedColumn, encodePublishedColumn } from "./published-value-columns";
import { decodeBondColumns, encodeBondColumns } from "./treasury-day";

for (const days of [[], ["2026-12-24"], ["2026-12-23", "2026-12-24", "2026-12-28", "2026-12-30", "2027-01-04"], ["2024-02-28", "2024-02-29", "2024-03-01", "2024-03-04", "2025-01-02"]]) {
  test(`history days round-trip ${days.length} dates through holidays and year ends`, () => {
    expect(decodeHistoryDays(encodeHistoryDays(days))).toEqual(days);
  });
}

test("published columns preserve decimals, null positions, negative values and unscalable precision", () => {
  for (const values of [
    [],
    [null],
    [-0, 0],
    [null, 0, 12.34, 12.35, null, -1.25, 0],
    [Math.PI, 1 / 3, Number.MAX_VALUE, -0, Number.MAX_SAFE_INTEGER, -Number.MAX_SAFE_INTEGER],
    Array.from({ length: 100 }, (_, index) => (700 + index) / 100),
  ]) {
    const result = decodePublishedColumn(encodePublishedColumn(values));
    expect(result).toEqual(values);
    expect(result.map((value, index) => Object.is(value, values[index]))).not.toContain(false);
  }
});

test("bond history keeps every rate, price and missing history on its original day", () => {
  const history = { days: ["2026-12-24", "2026-12-28", "2027-01-04"], rates: [[7.25, null, 7.5], null, [Math.PI, 7, 7.25]], prices: [800, 801.23, null] };
  expect(decodeBondHistory(encodeBondHistory(history))).toEqual(history);
});

test("bond list columns restore all fields including unquoted bonds", () => {
  const columns = [
    [{ type: "prefixado", name: "Prefixado", bonds: [{ key: "LTN:2032-01-01", name: "Prefixado 2032", code: "LTN", maturity: "2032-01-01", isQuoted: true, rate: 8.25, buyRate: null, price: 800 }] }],
    [],
  ];
  expect(decodeBondColumns(encodeBondColumns(columns))).toEqual(columns);
});
