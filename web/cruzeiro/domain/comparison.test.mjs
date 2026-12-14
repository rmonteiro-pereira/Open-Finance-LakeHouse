import { describe, expect, test } from "bun:test";
import { niceScale } from "../components/chart-axes";
import { compareSeries, correlation, cumulativeRows, rangePosition } from "./comparison";

function series(key, points) {
  return { key, points, label: key, code: key };
}
const closes = [
  ["2023-01-31", 10],
  ["2023-02-28", 20],
  ["2023-03-31", 15],
  ["2024-01-31", 30],
];

describe("comparison normalization", () => {
  test("starts at a common existing month and keeps gaps unfilled", () => {
    const items = compareSeries(
      [
        series("eur_brl", closes),
        series("usd_brl", [
          ["2023-02-01", 2],
          ["2023-03-01", 4],
          ["2023-04-01", 8],
          ["2024-01-01", 6],
        ]),
      ],
      "Tudo",
    );
    expect(items[0].points).toEqual([
      ["2023-02-01", 100],
      ["2023-03-01", 75],
      ["2024-01-01", 150],
    ]);
    expect(items[1].points).toEqual([
      ["2023-02-01", 100],
      ["2023-03-01", 200],
      ["2024-01-01", 300],
    ]);
    expect(items[0].total).toBeCloseTo(50);
    expect(items[0].fall).toBeCloseTo(-25);
    expect(items[0].returns).toEqual([-25, 100]);
    expect(items[0].volatility).toBeCloseTo(62.5 * Math.sqrt(12));
    expect(items[0].firstCommonMonth).toBe("2023-02");
    expect(items[0].windows[5]).toBeCloseTo(50);
    expect(items[0].color).toBe("var(--d-c2)");
  });
  test("compounds inflation and daily rates before monthly normalization", () => {
    const points = [
      ["2024-01-01", 10],
      ["2024-01-31", 10],
      ["2024-02-29", -10],
    ];
    for (const key of ["ipca", "inpc", "selic"]) {
      const rows = cumulativeRows(series(key, points));
      expect(rows[0][0]).toBe("2024-01-31");
      expect(rows[0][1]).toBeCloseTo(121);
      expect(rows[1][1]).toBeCloseTo(108.9);
      const item = compareSeries([series(key, points)], "Tudo")[0];
      expect(item.points[1][1]).toBeCloseTo(90);
      expect(item.total).toBeCloseTo(-10);
    }
    expect(cumulativeRows(series("selic_meta", points))).toEqual([
      ["2024-01-31", 10],
      ["2024-02-29", -10],
    ]);
  });
  test("uses a common baseline on or before the calendar cutoff", () => {
    const points = [
      ["2022-12-31", 2],
      ["2023-06-30", 4],
      ["2023-07-31", 5],
      ["2024-06-30", 8],
      ["2024-12-31", 10],
    ];
    const item = (period) => compareSeries([series("selic_meta", points)], period)[0];
    expect(item("2A").points[0]).toEqual(["2022-12-01", 100]);
    expect(item("1A").points.map(([date]) => date)).toEqual(["2023-07-01", "2024-06-01", "2024-12-01"]);
    expect(item("6M").points).toEqual([
      ["2024-06-01", 100],
      ["2024-12-01", 125],
    ]);
    expect(item("Tudo").windows).toEqual([25, 25, 25, 100, 400, 400]);
    expect(item("Tudo").color).toBe("var(--d-neutral)");
  });
  test("does not fabricate a baseline or a shared month", () => {
    expect(compareSeries([], "Tudo")).toEqual([]);
    expect(compareSeries([series("a", [["2024-01-01", 1]]), series("b", [["2024-02-01", 1]])], "Tudo")).toEqual([]);
    expect(compareSeries([series("a", [["2024-01-01", 0]])], "Tudo")).toEqual([]);
    const item = compareSeries([series("a", [["2024-01-01", 2]])], "2A")[0];
    expect(item.points).toEqual([["2024-01-01", 100]]);
    expect(item.windows).toEqual([null, null, null, null, null, 0]);
    expect(item.volatility).toBe(0);
    expect(item.fall).toBe(0);
  });
});

describe("correlation and range", () => {
  test("calculates Pearson from centered pairs", () => {
    expect(correlation([1, 2, 3], [2, 4, 6])).toBeCloseTo(1);
    expect(correlation([1, 2, 3], [6, 4, 2])).toBeCloseTo(-1);
    expect(correlation([1, 2, 3], [1, 0, 1])).toBeCloseTo(0);
    expect(correlation([1, 2, 4], [2, 1, 3])).toBeCloseTo(6 / Math.sqrt(84));
  });
  test("rejects missing pairs and constant or nonfinite histories", () => {
    for (const [first, second] of [
      [[], []],
      [[1], [2]],
      [[1, 2], [3]],
      [
        [2, 2],
        [3, 4],
      ],
      [
        [1, 2],
        [4, 4],
      ],
      [
        [NaN, 2],
        [3, 4],
      ],
      [
        [1, 2],
        [3, Infinity],
      ],
    ])
      expect(correlation(first, second)).toBeNull();
  });
  test("positions minimum, interior, maximum and flat ranges", () => {
    expect(rangePosition(10, 10, 30)).toBe(0);
    expect(rangePosition(15, 10, 30)).toBe(25);
    expect(rangePosition(30, 10, 30)).toBe(100);
    expect(rangePosition(12, 12, 12)).toBe(50);
  });
});

test("constant zero risk axes have finite equal steps", () => {
  const scale = niceScale([0], { zero: true, nonnegative: true });
  expect(scale.minimum).toBe(0);
  expect(scale.maximum).toBe(1);
  expect(scale.step).toBe(0.25);
  expect(scale.ticks).toEqual([0, 0.25, 0.5, 0.75, 1]);
});

test("two paired returns retain correlation", () => {
  expect(correlation([1, 2], [3, 5])).toBeCloseTo(1);
  expect(correlation([1, 2], [3, 4, 5])).toBeNull();
});
test("a zero baseline in any selected history rejects the group", () => {
  expect(compareSeries([series("a", [["2024-01-01", 0]]), series("b", [["2024-01-01", 2]])], "Tudo")).toEqual([]);
});
test("fixed colors and fallback colors preserve series identities", () => {
  const keys = ["inpc", "usd_brl", "ipca", "other", "another", "sixth"];
  const items = compareSeries(
    keys.map((key) =>
      series(key, [
        ["2024-01-01", 1],
        ["2024-02-01", 2],
      ]),
    ),
    "Tudo",
  );
  expect(items.map((item) => item.color)).toEqual(["var(--d-c4)", "var(--d-c1)", "var(--d-c3)", "var(--d-c4)", "var(--d-c5)", "var(--d-c1)"]);
  expect(items.map((item) => [item.key, item.name, item.code])).toEqual(keys.map((key) => [key, key, key]));
});

test("correlation remains stable under a large offset", () => {
  expect(correlation([1e12 + 1, 1e12 + 2, 1e12 + 4], [1, 2, 4])).toBeCloseTo(1, 8);
  expect(correlation([1, 2, 4], [1e12 + 1, 1e12 + 2, 1e12 + 4])).toBeCloseTo(1, 8);
});
