import { expect, test } from "bun:test";
import { packSeries, unpackSeries } from "./series-storage";

function series(key, points) {
  return { key, label: key, unit: "percent", points, age: 3, onTime: true, empty: 0, repeated: 0, missing: 0 };
}

test("a series survives packing with its observations and fields unchanged", () => {
  const original = series("ipca", [["2026-01-01", 0.5], ["2026-02-01", 0.31]]);
  const restored = unpackSeries(JSON.parse(JSON.stringify(packSeries(original))));
  expect(restored.points).toEqual(original.points);
  expect({ ...restored }).toEqual(original);
  expect(Object.keys(restored)).toContain("points");
});

test("the cached form holds the observations as one string and no nested arrays", () => {
  const stored = packSeries(series("ipca", [["2026-01-01", 0.5]]));
  expect(typeof stored.pointsJson).toBe("string");
  expect("points" in stored).toBe(false);
});

test("only the series whose points are read gets parsed", () => {
  const broken = { ...packSeries(series("never_read", [])), pointsJson: "{not json" };
  const used = unpackSeries(packSeries(series("used", [["2026-01-01", 1]])));
  const untouched = unpackSeries(broken);
  expect(used.points).toEqual([["2026-01-01", 1]]);
  expect(untouched.key).toBe("never_read");
  expect(() => untouched.points).toThrow();
});

test("the points are parsed once and the same array is returned afterwards", () => {
  const item = unpackSeries(packSeries(series("ipca", [["2026-01-01", 1]])));
  expect(item.points).toBe(item.points);
});
