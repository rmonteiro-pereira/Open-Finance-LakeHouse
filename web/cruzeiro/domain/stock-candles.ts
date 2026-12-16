import { shiftMonths } from "./numbers";
import type { Candle, DailyPrice, Grouping, StockPeriod } from "./stock-types";

const PERIOD_MONTHS: Record<StockPeriod, number> = { Tudo: 0, "2A": 24, "1A": 12, "6M": 6, "1M": 1 };

/** Smallest horizontal room a daily or weekly candle needs on a desktop plot before the next coarser grouping is chosen. */
export const DESKTOP_BAR_SPACING = 5;

/** Widest viewport that counts as a phone for the stock chart. */
export const PHONE_MAX_WIDTH = 600;

/** Widest viewport that uses the stacked layout: phone rows in the list and a narrower chart margin. */
export const STACKED_LAYOUT_MAX_WIDTH = 900;

/** The days inside the period, counted back from the latest day and including the boundary day. */
export function periodWindow(rows: readonly DailyPrice[], period: StockPeriod): DailyPrice[] {
  const months = PERIOD_MONTHS[period];
  if (!months || !rows.length) return [...rows];
  const cutoff = shiftMonths(rows[rows.length - 1].date, -months);
  return rows.filter((row) => row.date >= cutoff);
}

/** The key that puts two days into the same candle. Weeks start on Monday. */
export function groupKey(date: string, grouping: Grouping): string {
  if (grouping === "day") return date;
  if (grouping === "month") return date.slice(0, 7);
  const monday = new Date(`${date}T00:00:00Z`);
  monday.setUTCDate(monday.getUTCDate() - ((monday.getUTCDay() + 6) % 7));
  return monday.toISOString().slice(0, 10);
}

/** Merge trading days into candles: first open, highest high, lowest low, last close and summed volume. */
export function aggregateCandles(rows: readonly DailyPrice[], grouping: Grouping): Candle[] {
  const grouped = new Map<string, Candle>();
  for (const row of rows) {
    const key = groupKey(row.date, grouping);
    const candle = grouped.get(key);
    if (!candle) {
      grouped.set(key, { ...row, start: row.date });
      continue;
    }
    candle.high = Math.max(candle.high, row.high);
    candle.low = Math.min(candle.low, row.low);
    candle.close = row.close;
    candle.date = row.date;
    candle.volume += row.volume;
  }
  return [...grouped.values()];
}

/** The grouping used when the reader has not chosen one. Phones keep daily candles; wider screens step up until candles are not crowded. */
export function autoGrouping(rows: readonly DailyPrice[], plotWidth: number, viewportWidth: number): Grouping {
  if (viewportWidth <= PHONE_MAX_WIDTH) return "day";
  const groupings: Grouping[] = ["day", "week", "month"];
  const fitting = groupings.find((grouping) => new Set(rows.map((row) => groupKey(row.date, grouping))).size * DESKTOP_BAR_SPACING <= plotWidth);
  return fitting ?? "month";
}

/** Index of the first candle inside the period, or null when the whole history is shown. */
export function visibleStartIndex(allRows: readonly DailyPrice[], candles: readonly Candle[], period: StockPeriod): number | null {
  if (period === "Tudo") return null;
  const firstDay = periodWindow(allRows, period)[0]?.date;
  if (!firstDay) return null;
  return candles.findIndex((candle) => candle.date >= firstDay);
}

/** Mean of the last 20 daily closes up to the last day of each candle. Early candles use the days that exist. */
export function twentyDayAverage(allRows: readonly DailyPrice[], candles: readonly Candle[]): { time: string; value: number }[] {
  const indexByDate = new Map(allRows.map((row, index) => [row.date, index]));
  return candles.map((candle) => {
    const end = indexByDate.get(candle.date) ?? 0;
    const days = allRows.slice(Math.max(0, end - 19), end + 1);
    return { time: candle.start, value: days.reduce((sum, day) => sum + day.close, 0) / days.length };
  });
}
