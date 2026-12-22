import { expect, test } from "bun:test";
import { COMPACT_POINT_CAP, HISTORY_POINT_CAP, chartLine, cappedChartLine, nearestDotIndex } from "./chart-line";
import { dateAxisTicks, dateTickIndexes, endLabelPositions, endLabelHorizontalPosition } from "../components/chart-axes";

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

// Thins a bare list of points through the same entry the pages use.
function thinPoints(points, maxPoints, stepped) {
  const series = { key: stepped ? "selic_meta" : "usd_brl", label: "Série", unit: "BRL", points };
  return chartLine(series, "Tudo", maxPoints).points;
}

function wave(count) {
  return dailySeries(count).points.map(([date], index) => [date, Math.sin(index / 7) * 10]);
}

test("a line within the cap is passed through unchanged", () => {
  const points = wave(100);
  const series = { key: "usd_brl", label: "Série", unit: "BRL", points };
  expect(chartLine(series, "Tudo", 100).points).toEqual(points);
  expect(chartLine(series, "Tudo", 100).thinnedFrom).toBeUndefined();
  expect(chartLine({ ...series, key: "selic_meta" }, "Tudo", 500).thinnedFrom).toBeUndefined();
});

test("a thinned line keeps its first and last point and never exceeds the cap", () => {
  const points = wave(8000);
  const thinned = thinPoints(points, 2000, false);
  expect(thinned.length).toBeLessThanOrEqual(2000);
  expect(thinned.length).toBeGreaterThan(1000);
  expect(thinned[0]).toBe(points[0]);
  expect(thinned.at(-1)).toBe(points.at(-1));
  const dates = thinned.map(([date]) => date);
  expect(dates).toEqual([...dates].sort());
});

test("a single spike and a single dip survive thinning", () => {
  const points = dailySeries(8000).points.map(([date]) => [date, 5]);
  points[4321] = [points[4321][0], 99];
  points[6001] = [points[6001][0], -40];
  const thinned = thinPoints(points, 600, false);
  expect(thinned).toContain(points[4321]);
  expect(thinned).toContain(points[6001]);
  expect(thinned.length).toBeLessThanOrEqual(600);
});

test("a stepped line keeps every change and stays evenly spread", () => {
  const points = dailySeries(10_000).points.map(([date], index) => [date, Math.floor(index / 400)]);
  const thinned = thinPoints(points, 2000, true);
  expect(thinned.length).toBeLessThanOrEqual(2000);
  const changes = points.filter((point, index) => index === 0 || point[1] !== points[index - 1][1]);
  for (const change of changes) expect(thinned).toContain(change);
  expect(thinned.at(-1)).toBe(points.at(-1));
  const longestGap = Math.max(...thinned.slice(1).map(([date], index) => Date.parse(date) - Date.parse(thinned[index][0])));
  expect(longestGap).toBeLessThanOrEqual(8 * 86_400_000);
});

test("a stepped line with more changes than the cap still ends within the cap", () => {
  const points = dailySeries(5000).points.map(([date], index) => [date, index]);
  const thinned = thinPoints(points, 800, true);
  expect(thinned.length).toBeLessThanOrEqual(800);
  expect(thinned[0]).toBe(points[0]);
  expect(thinned.at(-1)).toBe(points.at(-1));
});

test("a long period line is capped and a short one is left alone", () => {
  const series = dailySeries(8000);
  expect(chartLine(series, "Tudo").points.length).toBeLessThanOrEqual(HISTORY_POINT_CAP);
  expect(chartLine(series, "Tudo", COMPACT_POINT_CAP).points.length).toBeLessThanOrEqual(COMPACT_POINT_CAP);
  expect(chartLine(series, "Tudo").points.at(-1)).toBe(series.points.at(-1));
  expect(chartLine(series, "1A").points).toHaveLength(chartLine(series, "1A", 10_000).points.length);
});

test("the axis labels the same dates on a thinned line as on the full line, at every width", () => {
  const series = { ...dailySeries(8082), key: "usd_brl" };
  const full = series.points;
  const line = chartLine(series, "Tudo");
  expect(line.points.length).toBeLessThan(full.length);
  for (let width = 176; width <= 2400; width += 37) {
    const fullDates = dateTickIndexes(
      full.map(([date]) => date),
      width,
    ).map((index) => full[index][0]);
    const thinnedDates = dateTickIndexes(
      line.points.map(([date]) => date),
      width,
      line.thinnedFrom,
    ).map((index) => line.points[index][0]);
    expect(thinnedDates).toEqual(fullDates);
  }
});

test("the points kept for the axis still leave the line within the cap", () => {
  const stepped = { ...dailySeries(10_000), key: "selic_meta" };
  expect(chartLine(stepped, "Tudo").points.length).toBeLessThanOrEqual(HISTORY_POINT_CAP);
  expect(chartLine(dailySeries(10_000), "Tudo", COMPACT_POINT_CAP).points.length).toBeLessThanOrEqual(COMPACT_POINT_CAP);
});

test("daily treasury ticks have unique labels in every period, including a thinned full history", () => {
  const series = dailySeries(8082);
  for (const period of ["6M", "1A", "2A", "Tudo"]) {
    const line = cappedChartLine({ ...series, name: "A mercado" }, period);
    for (const width of [180, 700, 1100]) {
      const dates = line.points.map(([date]) => date);
      const ticks = dateAxisTicks(dates, width, line.thinnedFrom, "calendar");
      expect(new Set(ticks.map((tick) => tick.text)).size).toBe(ticks.length);
      expect(ticks.length).toBeGreaterThan(1);
      expect(ticks.every((tick) => tick.date.endsWith("-01"))).toBe(true);
      const span = Date.parse(dates.at(-1)) - Date.parse(dates[0]);
      for (let index = 1; index < ticks.length; index++) {
        const gap = ((Date.parse(ticks[index].date) - Date.parse(ticks[index - 1].date)) / span) * width;
        expect(gap).toBeGreaterThanOrEqual(88);
      }
    }
  }
});

test("short daily windows show a month start without changing the existing series axis", () => {
  const dates = dailySeries(15).points.map(([date]) => date);
  const ticks = dateAxisTicks(dates, 700, undefined, "calendar");
  expect(ticks[0].text).toBe("jan/00");
  expect(ticks).toHaveLength(1);
  expect(new Set(ticks.map((tick) => tick.text)).size).toBe(ticks.length);
  expect(dateAxisTicks(dates, 700).map((tick) => tick.date)).toEqual(dateTickIndexes(dates, 700).map((index) => dates[index]));
  expect(dateAxisTicks([], 700, undefined, "calendar")).toEqual([]);
});

test("maturity ticks include every calendar year even without a bond quote in that year", () => {
  const dates = ["2027-01-01", "2028-01-01", "2029-01-01", "2031-01-01", "2032-01-01"];
  const ticks = dateAxisTicks(dates, 200, undefined, "years");
  expect(ticks.map((tick) => tick.text)).toEqual(["jan/27", "jan/28", "jan/29", "jan/30", "jan/31", "jan/32"]);
  expect(ticks.map((tick) => tick.date)).toEqual(Array.from({ length: 6 }, (_, index) => `${2027 + index}-01-01`));
  expect(dateAxisTicks(["2027-05-15", "2029-08-15"], 700, undefined, "years").map((tick) => tick.date)).toEqual(["2027-01-01", "2028-01-01", "2029-01-01", "2030-01-01"]);
});

test("dated endpoint blocks leave room for every wrapped name row", () => {
  const names = ["Taxa de venda · 16/12/2026", "Taxa de compra · 16/12/2026"];
  const positions = endLabelPositions(
    names.map((text) => ({ text, y: 100 })),
    14,
    352,
  );
  expect(positions.map((position) => position.nameLines.length)).toEqual([2, 2]);
  expect(positions.map((position) => position.labelY)).toEqual([100, 154]);
  const nearBottom = endLabelPositions(
    names.map((text) => ({ text, y: 350 })),
    14,
    352,
  );
  expect(nearBottom[1].labelY + 12).toBe(352);
  expect(nearBottom[1].labelY - nearBottom[0].labelY).toBe(54);
  const nearTop = endLabelPositions(
    names.map((text) => ({ text, y: 0 })),
    14,
    352,
  );
  expect(nearTop[0].labelY).toBe(44);
});

test("existing one-line endpoint geometry keeps its original spacing", () => {
  const positions = endLabelPositions(
    [
      { text: "IPCA 12 meses", y: 100 },
      { text: "Meta Selic", y: 101 },
    ],
    14,
    352,
  );
  expect(positions.map((position) => position.labelY)).toEqual([100, 136]);
  expect(endLabelPositions([], 14, 352)).toEqual([]);
});

test("pointer inspection uses true point positions inside an extended date window", async () => {
  const { nearestPointIndex } = await import("./chart-line");
  const positions = [20, 30, 40];
  expect(nearestPointIndex(positions, 20)).toBe(0);
  expect(nearestPointIndex(positions, 30)).toBe(1);
  expect(nearestPointIndex(positions, 40)).toBe(2);
  expect(nearestPointIndex(positions, 0)).toBe(0);
  expect(nearestPointIndex(positions, 100)).toBe(2);
  expect(nearestPointIndex(positions, 25)).toBe(0);
});

test("flow end labels fit beside the last point and other labels keep the margin", () => {
  expect(endLabelHorizontalPosition(300, 800, 130, true)).toEqual({ x: 310, anchor: "start" });
  expect(endLabelHorizontalPosition(700, 800, 130, true)).toEqual({ x: 690, anchor: "end" });
  expect(endLabelHorizontalPosition(800, 800, 130, true)).toEqual({ x: 810, anchor: "start" });
  expect(endLabelHorizontalPosition(300, 800, 130)).toEqual({ x: 810, anchor: "start" });
});

test("a scatter chart answers with the dot under the pointer, whatever the order of the series", () => {
  const dots = [
    { x: 300, y: 40 },
    { x: 240, y: 200 },
    { x: 280, y: 215 },
    { x: 60, y: 90 },
  ];
  dots.forEach((dot, index) => expect(nearestDotIndex(dots, dot.x + 3, dot.y - 3)).toBe(index));
  const sameVolatility = [
    { x: 100, y: 20 },
    { x: 100, y: 180 },
  ];
  expect(nearestDotIndex(sameVolatility, 100, 170)).toBe(1);
});
