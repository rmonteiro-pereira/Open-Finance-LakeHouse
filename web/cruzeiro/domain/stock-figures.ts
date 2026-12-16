import { number, shiftMonths } from "./numbers";
import type { DailyPrice, StockCompany, StockSummary } from "./stock-types";

/** Percentage change of the close against the previous close. */
export function dayChange(row: DailyPrice): number {
  return (row.close / row.previous - 1) * 100;
}

/** The highest high and the lowest low over the twelve months ending at the latest day, with the day each happened. */
export function yearExtremes(rows: readonly DailyPrice[]): { high: { value: number; date: string }; low: { value: number; date: string } } {
  const cutoff = shiftMonths(rows[rows.length - 1].date, -12);
  const year = rows.filter((row) => row.date >= cutoff);
  const highest = year.reduce((best, row) => (row.high > best.high ? row : best));
  const lowest = year.reduce((best, row) => (row.low < best.low ? row : best));
  return { high: { value: highest.high, date: highest.date }, low: { value: lowest.low, date: lowest.date } };
}

const RECENT_DAYS = 20;

/** Everything the list shows for one company. */
export function summarizeStock(company: StockCompany, rows: readonly DailyPrice[]): StockSummary {
  const extremes = yearExtremes(rows);
  return { company, last: rows[rows.length - 1], yearLow: extremes.low.value, yearHigh: extremes.high.value, recent: rows.slice(-RECENT_DAYS) as DailyPrice[] };
}

export type StockSortField = "name" | "price" | "change" | "volume" | "range";

/** Companies whose name or code contains the text, within the sector, ordered by the field. Text compares without regard to case. */
export function filterStocks(summaries: readonly StockSummary[], query: string, sector: string, sort: StockSortField, descending: boolean): StockSummary[] {
  const needle = query.toLocaleLowerCase("pt-BR");
  const matching = summaries.filter(({ company }) => (sector === "Todos" || company.sector === sector) && `${company.name} ${company.code}`.toLocaleLowerCase("pt-BR").includes(needle));
  const direction = descending ? -1 : 1;
  return matching.sort((first, second) => direction * compareStocks(first, second, sort));
}

function compareStocks(first: StockSummary, second: StockSummary, sort: StockSortField): number {
  if (sort === "price") return first.last.close - second.last.close;
  if (sort === "change") return first.last.close / first.last.previous - second.last.close / second.last.previous;
  if (sort === "volume") return first.last.volume - second.last.volume;
  if (sort === "range") return first.yearHigh - first.yearLow - (second.yearHigh - second.yearLow);
  return first.company.name.localeCompare(second.company.name, "pt-BR");
}

/** Sectors in the order they first appear, after "Todos". */
export function stockSectors(companies: readonly StockCompany[]): string[] {
  return ["Todos", ...new Set(companies.map((company) => company.sector))];
}

/** Financial volume in reais with a short scale: "R$ 1,24 bi", "R$ 356,2 mi", "R$ 12,3 mil". */
export function formatFinancialVolume(reais: number): string {
  if (reais >= 1e9) return `R$ ${number(reais / 1e9, 2)} bi`;
  if (reais >= 1e6) return `R$ ${number(reais / 1e6, 1)} mi`;
  if (reais >= 1e3) return `R$ ${number(reais / 1e3, 1)} mil`;
  return `R$ ${number(reais, 2)}`;
}
