import { expect, test } from "bun:test";
import { CURVE_PERIODS } from "./curve-history";
import { dailyPoints, hasValues, historySummaryItems, PERIOD_NAMES, RATE_SUMMARY_TEXTS } from "./rate-history";
import { BOND_PERIODS } from "./treasury-bond-history";

const history = { days: ["2026-12-15", "2026-12-16", "2026-12-17", "2026-12-18"], values: [null, 13.7, 13.5, null] };

test("a day without a value is a gap in the line", () => {
  const points = dailyPoints(history);
  expect(points.map(([day]) => day)).toEqual(history.days);
  expect(points[0][1]).toBeNaN();
  expect(points[1][1]).toBe(13.7);
  expect(hasValues(history.values)).toBe(true);
  expect(hasValues([null, null])).toBe(false);
});

test("each page decides whether the summary dates its last value and says since when it counts", () => {
  const labels = (options) => historySummaryItems(history, RATE_SUMMARY_TEXTS, options).map(({ label, date }) => [label, date]);
  expect(labels({})).toEqual([
    ["Última", undefined],
    ["Menor", undefined],
    ["Maior", undefined],
    ["Variação", undefined],
  ]);
  expect(labels({ datesLastValue: true })[0]).toEqual(["Última", "17/12/2026"]);
  expect(labels({ periodFirstDay: "2026-12-15" })[3][0]).toBe("Variação desde 16/12/2026");
  expect(labels({ periodFirstDay: "2026-12-16" })[3][0]).toBe("Variação");
});

test("each page keeps the calendar days of its own design under the shared names", () => {
  expect(Object.keys(BOND_PERIODS)).toEqual(Object.keys(PERIOD_NAMES));
  expect(Object.keys(CURVE_PERIODS)).toEqual(Object.keys(PERIOD_NAMES));
  expect([BOND_PERIODS["3M"], BOND_PERIODS["6M"], BOND_PERIODS["5A"]]).toEqual([90, 180, 1825]);
  expect([CURVE_PERIODS["3M"], CURVE_PERIODS["6M"], CURVE_PERIODS["5A"]]).toEqual([91, 182, 1826]);
});
