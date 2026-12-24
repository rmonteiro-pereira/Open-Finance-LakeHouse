import { encodeHistory, decodeHistoryDays, type EncodedHistory } from "./history-days";
import { encodePublishedColumn, decodePublishedColumn, type PublishedColumn } from "./published-value-columns";
import { basisPointChange, basisPointText, dateLabel, priceText, rateText, shiftDays } from "./numbers";
import { historySummaryItems, RATE_SUMMARY_TEXTS, type HistoryPeriod, type SummaryItem, type SummaryTexts } from "./rate-history";
import type { DayBond } from "./treasury-day";
import type { TreasuryQuote } from "./treasury-rows";

const DAY_IN_MILLISECONDS = 86_400_000;

/** The periods of the two history charts, in calendar days. The longest has about 1,300 trade dates, which is under the point cap of a history chart. */
export const BOND_PERIODS = { "1M": 30, "3M": 90, "6M": 180, "1A": 365, "2A": 730, "5A": 1825 } as const satisfies Record<HistoryPeriod, number>;

/** The site has no holiday calendar. A gap of up to seven days can be only a weekend and holidays, so a longer one is taken as missing data. */
const LONGEST_CLOSED_GAP_IN_DAYS = 7;

type Quote = Pick<TreasuryQuote, "date" | "yield" | "sell_price">;

/**
 * What both charts draw: the trade dates of the period and, for each bond, one value per date. Null is a day without a quote.
 * A bond whose history could not be read has null in place of its values, so the others keep their place and their colour.
 */
export type HistoryWindow = { days: string[]; rates: ((number | null)[] | null)[]; prices: (number | null)[] };

/** The first calendar day of a period that ends on a day. It may have no quote. */
export function periodFirstDay(day: string, period: HistoryPeriod): string {
  return shiftDays(day, -BOND_PERIODS[period]);
}

/** The quotes of one bond between two days, both included. */
export function quotesBetween(quotes: Quote[], firstDay: string, lastDay: string): Quote[] {
  return quotes.filter(({ date }) => date >= firstDay && date <= lastDay);
}

/** Line up the quotes of the bonds on the trade dates of the period. The prices are those of the first bond. */
export function historyWindow(quotesByBond: (Quote[] | null)[], quoteDays: string[], firstDay: string, lastDay: string): HistoryWindow {
  const days = quoteDays.filter((day) => day >= firstDay && day <= lastDay);
  const byDay = quotesByBond.map((quotes) => quotes && new Map(quotes.map((quote) => [quote.date, quote])));
  return {
    days,
    rates: byDay.map((quotes) => quotes && days.map((day) => quotes.get(day)?.yield ?? null)),
    prices: days.map((day) => byDay[0]?.get(day)?.sell_price ?? null),
  };
}

const PRICE_SUMMARY_TEXTS: SummaryTexts = { written: priceText, change: (last, first) => priceText(last - first) };

/** The last, lowest and highest value of the period and the change across it. A bond younger than the period says since when. */
export function historySummary(quotes: Quote[], measure: "rate" | "price", firstDay: string): SummaryItem[] {
  const days = quotes.map(({ date }) => date);
  const values = quotes.map((quote) => (measure === "rate" ? quote.yield : quote.sell_price));
  return historySummaryItems({ days, values }, measure === "rate" ? RATE_SUMMARY_TEXTS : PRICE_SUMMARY_TEXTS, { periodFirstDay: firstDay });
}

/** The last rate of a compared bond and how it moved in the period. Without quotes, because its history could not be read, it says so. */
export function comparedBondSummary(quotes: Quote[] | null): { rate: string; note: string } {
  if (!quotes) return { rate: "indisponível", note: "não foi possível ler agora a história deste título" };
  const first = quotes.find((quote) => quote.yield !== null);
  const last = quotes.findLast((quote) => quote.yield !== null);
  if (!first || !last) return { rate: "sem dado", note: "sem cotação no período" };
  return { rate: rateText(last.yield), note: `${basisPointText(basisPointChange(last.yield, first.yield))} desde ${dateLabel(first.date)}` };
}

/**
 * Why the line of the chosen bond starts later than the period, if it does. `firstPageDay` is the first day that the page has.
 * A bond that is younger than that day starts for a reason of its own.
 */
export function historyStartNote({ firstQuoteDate }: DayBond, firstDay: string, firstPageDay: string): string {
  if (firstQuoteDate !== null && firstQuoteDate > firstPageDay && firstQuoteDate > firstDay) {
    return `Este título tem dados desde ${dateLabel(firstQuoteDate)}; a linha começa nesse dia.`;
  }
  const gapInDays = (Date.parse(firstPageDay) - Date.parse(firstDay)) / DAY_IN_MILLISECONDS;
  if (gapInDays > LONGEST_CLOSED_GAP_IN_DAYS) return `Os dados desta página começam em ${dateLabel(firstPageDay)}; a linha começa nesse dia.`;
  return "Taxas de venda dos títulos escolhidos, no mesmo período.";
}

/** What moves the price of the chosen bond. */
export function priceNote({ type, hasCoupon }: DayBond): string {
  const cause = type === "selic" ? "O preço sobe a cada dia útil, acompanhando a Selic." : "Quando a taxa sobe, o preço cai.";
  const coverage = hasCoupon ? "O preço cai no dia em que os juros são pagos; o gráfico não soma esses pagamentos." : "O gráfico acompanha apenas o preço cotado.";
  return `${cause} ${coverage}`;
}

export type EncodedBondHistory = Omit<EncodedHistory<HistoryWindow>, "rates" | "prices"> & { rates: (PublishedColumn | null)[]; prices: PublishedColumn };

export function encodeBondHistory(history: HistoryWindow): EncodedBondHistory {
  return { ...encodeHistory(history), rates: history.rates.map((values) => values && encodePublishedColumn(values)), prices: encodePublishedColumn(history.prices) };
}

export function decodeBondHistory(history: EncodedBondHistory): HistoryWindow {
  return { days: decodeHistoryDays(history.days), rates: history.rates.map((values) => (values === null ? null : decodePublishedColumn(values))), prices: decodePublishedColumn(history.prices) };
}
