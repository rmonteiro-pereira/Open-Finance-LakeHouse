import { isWatchlistCode } from "./stock-companies";
import type { DailyPrice } from "./stock-types";

/** One row of the published daily-prices table. These are the only columns the site reads. */
export type EquityDailyRow = { symbol: string; date: string; open: number; high: number; low: number; close: number; volume: number };

/**
 * Group published rows into one chronological history per code.
 * `previous` is the close of the day before; the first day of a code has no day before, so it uses its own open.
 * Repeated days keep the last row seen. Codes that are not on the watchlist (indexes, other instruments) are dropped.
 */
export function groupEquityRows(rows: readonly EquityDailyRow[]): Map<string, DailyPrice[]> {
  const daysByCode = new Map<string, Map<string, EquityDailyRow>>();
  for (const row of rows) {
    if (!isWatchlistCode(row.symbol)) continue;
    const days = daysByCode.get(row.symbol) ?? new Map<string, EquityDailyRow>();
    days.set(row.date, row);
    daysByCode.set(row.symbol, days);
  }
  const histories = new Map<string, DailyPrice[]>();
  for (const [code, days] of daysByCode) {
    const ordered = [...days.values()].sort((first, second) => first.date.localeCompare(second.date));
    const history = ordered.map((row, index) => ({
      date: row.date,
      open: row.open,
      high: row.high,
      low: row.low,
      close: row.close,
      volume: row.volume,
      previous: index === 0 ? row.open : ordered[index - 1].close,
    }));
    histories.set(code, history);
  }
  return histories;
}
