/** One company the site lists. The code is the B3-style ticker used in addresses. */
export type StockCompany = { code: string; name: string; sector: string };

/** One trading day of prices. `previous` is the close of the day before. */
export type DailyPrice = { date: string; open: number; high: number; low: number; close: number; volume: number; previous: number };

/** A chart candle that covers one or more trading days. `start` is the first day it covers and `date` the last. */
export type Candle = DailyPrice & { start: string };

/** How trading days are grouped into candles. */
export type Grouping = "day" | "week" | "month";

/** Calendar windows the stock chart offers. */
export type StockPeriod = "Tudo" | "2A" | "1A" | "6M" | "1M";

/** The chart periods in display order. */
export const stockPeriods: readonly StockPeriod[] = ["Tudo", "2A", "1A", "6M", "1M"];

/** What the list needs from a company: its latest day, its twelve-month range and the last candles for the small chart. */
export type StockSummary = {
  company: StockCompany;
  last: DailyPrice;
  yearLow: number;
  yearHigh: number;
  recent: DailyPrice[];
};
