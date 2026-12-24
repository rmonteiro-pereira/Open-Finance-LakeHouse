import type { StockColumns } from "./equity-rows";
import { monthlyRows, type Point } from "./numbers";
import type { DisplaySeries } from "./series";
import type { DailyPrice, StockCompany } from "./stock-types";

/** Credit line shown wherever a stock price is used. */
export const STOCK_SOURCE_LINE = "B3, arquivos COTAHIST; uso não comercial";

const STOCK_KEY_PREFIX = "acao_";

/** The comparison key of a stock. The prefix cannot clash with catalog keys, which are lower case and have no such prefix. */
export function stockKey(code: string): string {
  return `${STOCK_KEY_PREFIX}${code}`;
}

/** The code inside a stock key, or null when the key is not a stock key. */
export function stockCodeFromKey(key: string): string | null {
  return key.startsWith(STOCK_KEY_PREFIX) ? key.slice(STOCK_KEY_PREFIX.length) : null;
}

/** The close of the last trading day of each month, dated that day. A month with one day gives that day; gaps are not filled. */
export function monthEndCloses(rows: readonly DailyPrice[]): Point[] {
  return monthlyRows(rows.map((row): Point => [row.date, row.close]));
}

/** The same month-end closes, straight from a stock's columns. */
export function monthEndClosesFromColumns(columns: StockColumns): Point[] {
  return monthlyRows(columns.date.map((date, index): Point => [date, columns.close[index]]));
}

/** A stock as a comparable series, so the comparison screen aligns, normalizes and measures it like any other. */
export function stockAsSeries(company: StockCompany, points: Point[]): DisplaySeries {
  return {
    key: stockKey(company.code),
    name: company.name,
    label: company.name,
    code: company.code,
    domain: "stocks",
    source: "b3_cotahist",
    sourceLabel: STOCK_SOURCE_LINE,
    family: "Ações",
    unit: "brl",
    unitLabel: "R$",
    frequency: "monthly",
    frequencyLabel: "mensal",
    redistribution: "derived",
    rows: points.length,
    first_date: points[0]?.[0] ?? null,
    last_date: points.at(-1)?.[0] ?? null,
    layer: "ouro",
    deadline: 0,
    points,
    empty: 0,
    repeated: 0,
    missing: 0,
    age: 0,
    onTime: true,
    returnNote: null,
  };
}
