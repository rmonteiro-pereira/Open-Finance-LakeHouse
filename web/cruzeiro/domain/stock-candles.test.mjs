import { describe, expect, test } from "bun:test";
import { aggregateCandles, autoGrouping, groupKey, periodWindow, twentyDayAverage, visibleStartIndex } from "./stock-candles";

function day(date, open, high, low, close, volume = 100) {
  return { date, open, high, low, close, volume, previous: open };
}

// 2026-11-30 is a Monday; the second week starts on 2026-12-07.
const week = [day("2026-11-30", 10, 12, 9, 11), day("2026-12-01", 11, 15, 10, 14), day("2026-12-02", 14, 14, 8, 9), day("2026-12-07", 9, 10, 9, 10)];

describe("stock candles", () => {
  test("weeks start on Monday and months use the calendar month", () => {
    expect(groupKey("2026-12-06", "week")).toBe("2026-11-30");
    expect(groupKey("2026-12-07", "week")).toBe("2026-12-07");
    expect(groupKey("2026-12-31", "month")).toBe("2026-12");
    expect(groupKey("2026-12-31", "day")).toBe("2026-12-31");
  });

  test("a weekly candle opens with the first day and closes with the last", () => {
    const [first, second] = aggregateCandles(week, "week");
    expect(first).toEqual({ date: "2026-12-02", start: "2026-11-30", open: 10, high: 15, low: 8, close: 9, volume: 300, previous: 10 });
    expect(second.start).toBe("2026-12-07");
  });

  test("daily grouping keeps every day and does not change the input", () => {
    const copy = structuredClone(week);
    expect(aggregateCandles(week, "day")).toHaveLength(4);
    expect(aggregateCandles(week, "month")).toHaveLength(2);
    expect(week).toEqual(copy);
  });

  test("period windows count back from the latest day and include the boundary", () => {
    const rows = [day("2026-06-11", 1, 1, 1, 1), day("2026-06-12", 1, 1, 1, 1), day("2026-12-12", 1, 1, 1, 1)];
    expect(periodWindow(rows, "6M").map((row) => row.date)).toEqual(["2026-06-12", "2026-12-12"]);
    expect(periodWindow(rows, "1M").map((row) => row.date)).toEqual(["2026-12-12"]);
    expect(periodWindow(rows, "Tudo")).toHaveLength(3);
  });

  test("a month end boundary is clamped instead of overflowing into the next month", () => {
    const rows = [day("2026-02-28", 1, 1, 1, 1), day("2026-03-01", 1, 1, 1, 1), day("2026-08-31", 1, 1, 1, 1)];
    expect(periodWindow(rows, "6M").map((row) => row.date)).toEqual(["2026-02-28", "2026-03-01", "2026-08-31"]);
  });

  test("the grouping steps up when candles would be crowded", () => {
    const rows = Array.from({ length: 260 }, (_, index) => day(new Date(Date.UTC(2026, 0, 1 + index)).toISOString().slice(0, 10), 1, 1, 1, 1));
    expect(autoGrouping(rows, 5000, 1366)).toBe("day");
    expect(autoGrouping(rows, 400, 1366)).toBe("week");
    expect(autoGrouping(rows, 50, 1366)).toBe("month");
    expect(autoGrouping(rows, 50, 390)).toBe("day");
  });

  test("the first visible candle is the one ending inside the period", () => {
    const rows = [day("2026-10-01", 1, 1, 1, 1), day("2026-11-12", 1, 1, 1, 1), day("2026-12-12", 1, 1, 1, 1)];
    const candles = aggregateCandles(rows, "day");
    expect(visibleStartIndex(rows, candles, "1M")).toBe(1);
    expect(visibleStartIndex(rows, candles, "Tudo")).toBeNull();
  });

  test("the 20 day average uses the days that exist before the twentieth", () => {
    const rows = Array.from({ length: 25 }, (_, index) => day(`2026-01-${String(index + 1).padStart(2, "0")}`, 1, 1, 1, index + 1));
    const average = twentyDayAverage(rows, aggregateCandles(rows, "day"));
    expect(average[0].value).toBe(1);
    expect(average[2].value).toBe(2);
    expect(average[24].value).toBe((6 + 25) / 2);
  });
});
