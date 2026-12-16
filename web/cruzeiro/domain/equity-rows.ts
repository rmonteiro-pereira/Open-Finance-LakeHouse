import { isWatchlistCode } from "./stock-companies";
import type { DailyPrice } from "./stock-types";

/** The published daily-prices table as parallel columns, one entry per row. These are the only columns the site reads. */
export type EquityColumns = { symbol: string[]; date: string[]; open: number[]; high: number[]; low: number[]; close: number[]; volume: number[] };

/** One stock's days as parallel columns in date order. Much smaller than one object per day. */
export type StockColumns = { date: string[]; open: number[]; high: number[]; low: number[]; close: number[]; volume: number[] };

/** Let other requests run before the caller continues. */
export function waitForOtherWork(): Promise<void> {
  return new Promise((resolve) => setImmediate(resolve));
}

/** Indexes of one code's rows in date order. A repeated day keeps the last row seen. */
function orderedIndexes(dates: readonly string[], indexes: number[]): number[] {
  const lastIndexByDate = new Map<string, number>();
  for (const index of indexes) lastIndexByDate.set(dates[index], index);
  return [...lastIndexByDate.values()].sort((first, second) => dates[first].localeCompare(dates[second]));
}

/**
 * Split the table into one chronological set of columns per watchlist code. Codes that are not on the watchlist (indexes, other instruments) are dropped.
 * It lets other requests run between codes, so a cold read on a small server does not stall health checks.
 */
export async function groupEquityColumns(table: EquityColumns): Promise<Record<string, StockColumns>> {
  const indexesByCode = new Map<string, number[]>();
  table.symbol.forEach((code, index) => {
    if (!isWatchlistCode(code)) return;
    const indexes = indexesByCode.get(code);
    if (indexes) indexes.push(index);
    else indexesByCode.set(code, [index]);
  });
  const byCode: Record<string, StockColumns> = {};
  for (const [code, indexes] of indexesByCode) {
    const ordered = orderedIndexes(table.date, indexes);
    byCode[code] = {
      date: ordered.map((index) => table.date[index]),
      open: ordered.map((index) => table.open[index]),
      high: ordered.map((index) => table.high[index]),
      low: ordered.map((index) => table.low[index]),
      close: ordered.map((index) => table.close[index]),
      volume: ordered.map((index) => table.volume[index]),
    };
    await waitForOtherWork();
  }
  return byCode;
}

/**
 * Daily rows from one index on. `previous` is the close of the day before; the first day of a code has no day before, so it uses its own open.
 */
export function stockRows(columns: StockColumns, from = 0): DailyPrice[] {
  const rows: DailyPrice[] = [];
  for (let index = from; index < columns.date.length; index++) {
    rows.push({
      date: columns.date[index],
      open: columns.open[index],
      high: columns.high[index],
      low: columns.low[index],
      close: columns.close[index],
      volume: columns.volume[index],
      previous: index === 0 ? columns.open[0] : columns.close[index - 1],
    });
  }
  return rows;
}
