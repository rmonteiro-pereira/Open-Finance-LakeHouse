import { expect, test } from "bun:test";
import { chartLine } from "./chart-line";

function dailySeries(count) {
  const first = Date.UTC(2000, 0, 1);
  const points = Array.from({ length: count }, (_, index) => [new Date(first + index * 86_400_000).toISOString().slice(0, 10), index]);
  return { key: "usd_brl", label: "Dólar", unit: "BRL", points };
}

test("a period line keeps only the observations after the cutoff, the same as before", () => {
  const series = dailySeries(1000);
  const line = chartLine(series, "6M");
  const lastDate = series.points.at(-1)[0];
  const cutoff = new Date(lastDate);
  cutoff.setUTCMonth(cutoff.getUTCMonth() - 6);
  const expected = series.points.filter(([date]) => date > cutoff.toISOString().slice(0, 10));
  expect(line.points).toEqual(expected);
  expect(chartLine(series, "Tudo").points).toHaveLength(1000);
});

test("the cutoff date is worked out once per line, not once per point", () => {
  const series = dailySeries(5000);
  const originalUtc = Date.UTC;
  let dateUtcCalls = 0;
  Date.UTC = (...parts) => {
    dateUtcCalls++;
    return originalUtc(...parts);
  };
  try {
    chartLine(series, "2A");
  } finally {
    Date.UTC = originalUtc;
  }
  expect(dateUtcCalls).toBeLessThanOrEqual(4);
});

test("only the Selic target is drawn as steps", () => {
  expect(chartLine({ ...dailySeries(3), key: "selic_meta" }, "Tudo").stepped).toBe(true);
  expect(chartLine(dailySeries(3), "Tudo").stepped).toBe(false);
});
