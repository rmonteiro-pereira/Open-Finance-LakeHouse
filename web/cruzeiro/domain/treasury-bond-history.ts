import { basisPointChange, basisPointUnit, dateLabel, signedPoints } from "./numbers";
import { priceText, rateText, type DayBond } from "./treasury-day";
import type { TreasuryQuote } from "./treasury-rows";

const DAY_IN_MILLISECONDS = 86_400_000;

/** The periods of the two history charts, in calendar days. The longest has about 1,300 trade dates, which is under the point cap of a history chart. */
export const BOND_PERIODS = { "1M": 30, "3M": 90, "6M": 180, "1A": 365, "2A": 730, "5A": 1825 } as const;
export type BondPeriod = keyof typeof BOND_PERIODS;

type Quote = Pick<TreasuryQuote, "date" | "yield" | "sell_price">;

/** What both charts draw: the trade dates of the period and, for each bond, one value per date. Null is a day without a quote. */
export type HistoryWindow = { days: string[]; rates: (number | null)[][]; prices: (number | null)[] };

/** The first calendar day of a period that ends on a day. It may have no quote. */
export function periodFirstDay(day: string, period: BondPeriod): string {
  return new Date(Date.parse(day) - BOND_PERIODS[period] * DAY_IN_MILLISECONDS).toISOString().slice(0, 10);
}

/** The quotes of one bond between two days, both included. */
export function quotesBetween(quotes: Quote[], firstDay: string, lastDay: string): Quote[] {
  return quotes.filter(({ date }) => date >= firstDay && date <= lastDay);
}

/** Line up the quotes of the bonds on the trade dates of the period. The prices are those of the first bond. */
export function historyWindow(quotesByBond: Quote[][], quoteDays: string[], firstDay: string, lastDay: string): HistoryWindow {
  const days = quoteDays.filter((day) => day >= firstDay && day <= lastDay);
  const byDay = quotesByBond.map((quotes) => new Map(quotes.map((quote) => [quote.date, quote])));
  return {
    days,
    rates: byDay.map((quotes) => days.map((day) => quotes.get(day)?.yield ?? null)),
    prices: days.map((day) => byDay[0]?.get(day)?.sell_price ?? null),
  };
}

/** One number of the line above a history chart. */
export type SummaryItem = { label: string; value: string };

/** The last, lowest and highest value of the period and the change across it. A bond younger than the period says since when. */
export function historySummary(quotes: Quote[], measure: "rate" | "price", firstDay: string): SummaryItem[] {
  const values = quotes.map((quote) => (measure === "rate" ? quote.yield : quote.sell_price)).filter((value) => value !== null);
  if (!values.length) return [];
  const last = values[values.length - 1];
  const format = measure === "rate" ? rateText : priceText;
  const change = measure === "rate" ? pointsText(last, values[0]) : priceText(last - values[0]);
  const firstQuote = quotes[0].date;
  return [
    { label: "Última", value: format(last) },
    { label: "Menor", value: format(Math.min(...values)) },
    { label: "Maior", value: format(Math.max(...values)) },
    { label: firstQuote > firstDay ? `Variação desde ${dateLabel(firstQuote)}` : "Variação", value: change },
  ];
}

function pointsText(current: number | null, previous: number | null): string {
  const change = basisPointChange(current, previous);
  return change === null ? "sem dado" : `${signedPoints(change)} ${basisPointUnit(change)}`;
}

/** The last rate of a compared bond and how it moved in the period. */
export function comparedBondSummary(quotes: Quote[]): { rate: string; note: string } {
  const first = quotes[0];
  const last = quotes.at(-1);
  if (!first || !last) return { rate: "sem dado", note: "sem cotação no período" };
  return { rate: rateText(last.yield), note: `${pointsText(last.yield, first.yield)} desde ${dateLabel(first.date)}` };
}

/** Where the line of the chosen bond starts. */
export function historyStartNote({ firstQuoteDate }: DayBond, firstDay: string): string {
  if (firstQuoteDate === null || firstQuoteDate <= firstDay) return "Taxas de venda dos títulos escolhidos, no mesmo período.";
  return `Este título tem dados desde ${dateLabel(firstQuoteDate)}; a linha começa nesse dia.`;
}

/** What moves the price of the chosen bond. */
export function priceNote({ type, hasCoupon }: DayBond): string {
  const cause = type === "selic" ? "O preço sobe a cada dia útil, acompanhando a Selic." : "Quando a taxa sobe, o preço cai.";
  const coverage = hasCoupon ? "O preço cai no dia em que os juros são pagos; o gráfico não soma esses pagamentos." : "O gráfico acompanha apenas o preço cotado.";
  return `${cause} ${coverage}`;
}
