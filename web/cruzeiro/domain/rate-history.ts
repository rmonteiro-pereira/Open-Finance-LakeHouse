import { basisPointChange, basisPointText, dateLabel, rateText, type Point } from "./numbers";

/**
 * The periods that a history of a rate page can offer. Each page sets its own number of calendar days for them,
 * because the approved designs differ: three months are 90 days on the bonds page and 91 on the curve and Copom pages.
 */
export const PERIOD_NAMES = { "1M": "1 mês", "3M": "3 meses", "6M": "6 meses", "1A": "1 ano", "2A": "2 anos", "5A": "5 anos" } as const;
export type HistoryPeriod = keyof typeof PERIOD_NAMES;

/** One value for each published day. Null is a day without data, which the chart leaves as a gap. */
export type DailyValues = { days: string[]; values: (number | null)[] };

export function hasValues(values: (number | null)[]): boolean {
  return values.some((value) => value !== null);
}

/** The points of a history line. A day without a value is a gap, which the chart draws where a value is not a number. */
export function dailyPoints({ days, values }: DailyValues): Point[] {
  return days.map((day, index) => [day, values[index] ?? NaN]);
}

/** One number of the line above a history chart, with the day it belongs to when the page shows it. */
export type SummaryItem = {
  label: string;
  value: string;
  /** Written after the value in the plain style of the text, when the page does not make it part of the number. */
  unit?: string;
  date?: string;
};

/** How a kind of history writes a value and the change between two of them. */
export type SummaryTexts = { written: (value: number) => string; change: (last: number, first: number) => string };

export const RATE_SUMMARY_TEXTS: SummaryTexts = {
  written: rateText,
  change: (last, first) => basisPointText(basisPointChange(last, first)),
};

type SummaryOptions = {
  /** When the first value is later than this day, the change says since when it counts. */
  periodFirstDay?: string;
  /** Whether the last value carries its day. */
  datesLastValue?: boolean;
};

/** The last, lowest and highest value and the change across the period, or nothing when no day has a value. */
export function historySummaryItems({ days, values }: DailyValues, { written, change }: SummaryTexts, { periodFirstDay, datesLastValue }: SummaryOptions): SummaryItem[] {
  const known = values.filter((value) => value !== null);
  if (!known.length) return [];
  const last = known[known.length - 1];
  const firstDay = days[values.findIndex((value) => value !== null)];
  const lastDay = days[values.findLastIndex((value) => value !== null)];
  const startsLate = periodFirstDay !== undefined && firstDay > periodFirstDay;
  return [
    { label: "Última", value: written(last), ...(datesLastValue && { date: dateLabel(lastDay) }) },
    { label: "Menor", value: written(Math.min(...known)) },
    { label: "Maior", value: written(Math.max(...known)) },
    { label: startsLate ? `Variação desde ${dateLabel(firstDay)}` : "Variação", value: change(last, known[0]) },
  ];
}
