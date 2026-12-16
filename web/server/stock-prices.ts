// The only place the stock screens get prices from. It reads the published daily-prices table (B3 COTAHIST files,
// shown for non-commercial use). Another source can replace these readers without touching any screen.
// Nothing but the table's seven published columns is read; no other price source may be added here.
// Each reader caches its own shaped result, built on the one cached read of the table rows.
import { cacheLife } from "next/cache";
import { connection } from "next/server";
import { groupEquityRows } from "../cruzeiro/domain/equity-rows";
import { companyForCode } from "../cruzeiro/domain/stock-companies";
import { summarizeStock } from "../cruzeiro/domain/stock-figures";
import type { DailyPrice, StockCompany, StockSummary } from "../cruzeiro/domain/stock-types";
import { readEquityDaily } from "./snapshot";

async function readHistories(): Promise<Map<string, DailyPrice[]> | null> {
  const rows = await readEquityDaily();
  return rows?.length ? groupEquityRows(rows) : null;
}

async function cachedStockCodes(): Promise<StockCompany[] | null> {
  "use cache";
  cacheLife({ stale: 300, revalidate: 600, expire: 86400 });
  const histories = await readHistories();
  return histories ? [...histories.keys()].sort().map(companyForCode) : null;
}

async function cachedStockSummaries(): Promise<StockSummary[] | null> {
  "use cache";
  cacheLife({ stale: 300, revalidate: 600, expire: 86400 });
  const histories = await readHistories();
  if (!histories) return null;
  return [...histories].map(([code, days]) => summarizeStock(companyForCode(code), days));
}

async function cachedStockHistory(code: string): Promise<DailyPrice[] | null> {
  "use cache";
  cacheLife({ stale: 300, revalidate: 600, expire: 86400 });
  return (await readHistories())?.get(code) ?? null;
}

/** The watchlist codes the release carries, or null while it does not carry the prices. */
export async function readStockCodes(): Promise<StockCompany[] | null> {
  await connection();
  return cachedStockCodes();
}

/** What the list shows for each code: latest day, twelve-month range and the last candles. Null while the release has no prices. */
export async function readStockSummaries(): Promise<StockSummary[] | null> {
  await connection();
  return cachedStockSummaries();
}

/** The full daily history of one code in date order, or null when the code is not carried. */
export async function readStockHistory(code: string): Promise<DailyPrice[] | null> {
  await connection();
  return cachedStockHistory(code.toUpperCase());
}
