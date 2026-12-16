// The only place the stock screens get prices from. It reads the published daily-prices table (B3 COTAHIST files,
// shown for non-commercial use). Another source can replace `readStockPrices` without touching any screen.
// Nothing but the table's seven published columns is read; no other price source may be added here.
import { groupEquityRows } from "../cruzeiro/domain/equity-rows";
import { companyForCode } from "../cruzeiro/domain/stock-companies";
import type { DailyPrice, StockCompany } from "../cruzeiro/domain/stock-types";
import { getEquityDaily } from "./snapshot";

/** What the stock screens need from a price source. */
export type StockPrices = {
  /** Every code the source carries, in code order. */
  companies: StockCompany[];
  /** Trading days in chronological order, or null when the code is not carried. */
  history(code: string): DailyPrice[] | null;
};

/** The prices of the current release, or null while the release does not carry them yet. */
export async function readStockPrices(): Promise<StockPrices | null> {
  const rows = await getEquityDaily();
  if (!rows?.length) return null;
  const histories = groupEquityRows(rows);
  const companies = [...histories.keys()].sort().map(companyForCode);
  return { companies, history: (code) => histories.get(code.toUpperCase()) ?? null };
}
