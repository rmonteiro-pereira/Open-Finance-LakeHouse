// The only place the stock screens get prices from. It reads the published daily-prices table (B3 COTAHIST files,
// shown for non-commercial use). Another source can replace these readers without touching any screen.
// Nothing but the table's seven published columns is read; no other price source may be added here.
// The table is read once and cached as compact per-code columns; each reader only shapes what its screen needs.
import { cacheLife } from "next/cache";
import { connection } from "next/server";
import { groupEquityColumns, stockRows, type StockColumns } from "../cruzeiro/domain/equity-rows";
import { companyForCode } from "../cruzeiro/domain/stock-companies";
import { summarizeStockColumns } from "../cruzeiro/domain/stock-figures";
import { monthEndClosesFromColumns } from "../cruzeiro/domain/stock-series";
import type { Point } from "../cruzeiro/domain/numbers";
import type { DailyPrice, StockCompany, StockSummary } from "../cruzeiro/domain/stock-types";
import { readEquityDaily } from "./snapshot";

async function cachedStockColumns(): Promise<Record<string, StockColumns> | null> {
  "use cache";
  cacheLife({ stale: 300, revalidate: 600, expire: 86400 });
  const table = await readEquityDaily();
  return table?.symbol.length ? groupEquityColumns(table) : null;
}

async function readColumns(): Promise<Record<string, StockColumns> | null> {
  await connection();
  return cachedStockColumns();
}

/** The watchlist codes the release carries, or null while it does not carry the prices. */
export async function readStockCodes(): Promise<StockCompany[] | null> {
  const byCode = await readColumns();
  return byCode ? Object.keys(byCode).sort().map(companyForCode) : null;
}

/** What the list shows for each code: latest day, twelve-month range and the last candles. Null while the release has no prices. */
export async function readStockSummaries(): Promise<StockSummary[] | null> {
  const byCode = await readColumns();
  return byCode ? Object.entries(byCode).map(([code, columns]) => summarizeStockColumns(companyForCode(code), columns)) : null;
}

/** The full daily history of one code in date order, or null when the code is not carried. */
export async function readStockHistory(code: string): Promise<DailyPrice[] | null> {
  const columns = (await readColumns())?.[code.toUpperCase()];
  return columns ? stockRows(columns) : null;
}

/** The close of each month for every code, for the comparison screen. Null while the release has no prices. */
export async function readStockMonthEnds(): Promise<Record<string, Point[]> | null> {
  const byCode = await readColumns();
  return byCode ? Object.fromEntries(Object.entries(byCode).map(([code, columns]) => [code, monthEndClosesFromColumns(columns)])) : null;
}
