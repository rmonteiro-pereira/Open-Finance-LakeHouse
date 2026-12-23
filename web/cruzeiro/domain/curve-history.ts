import { basisPointChange, basisPointText, dateLabel, rateText, shiftDays } from "./numbers";
import type { CurveName, CurveSource } from "./rate-curve";

/** The periods of the history of one maturity, in calendar days. */
export const CURVE_PERIODS = { "1M": 30, "3M": 91, "6M": 182, "1A": 365, "2A": 730, "5A": 1826 } as const;
export type CurvePeriod = keyof typeof CURVE_PERIODS;

/** The history of B3's futures is short, so its page does not offer the longest periods. */
export const PERIODS_BY_SOURCE: Record<CurveSource, CurvePeriod[]> = {
  di: ["1M", "3M", "6M", "1A"],
  tesouro: ["1M", "3M", "6M", "1A", "2A", "5A"],
};

/** The history of the slope never starts earlier than this, so its weight does not grow with the source. */
const SLOPE_HISTORY_DAYS = CURVE_PERIODS["5A"];

/** One bond or contract on a day it was quoted, with the implied inflation at its maturity and the contracts traded. */
export type InstrumentDay = [day: string, rate: number, impliedInflation: number | null, contracts: number | null];

/** One value for each published day. Null is a day without data, which the chart leaves as a gap. */
export type DailyValues = { days: string[]; values: (number | null)[] };
/** The history of one maturity, with the contracts traded on each day when its rate is that of a contract. */
export type DailyRates = DailyValues & { contracts?: (number | null)[] };

/** The quotes of one instrument on every published day of a period that ends on a day. */
export function maturityHistory(quotes: InstrumentDay[], curve: CurveName, publishedDays: string[], day: string, period: CurvePeriod): DailyRates {
  const firstDay = shiftDays(day, -CURVE_PERIODS[period]);
  const days = publishedDays.filter((published) => published >= firstDay && published <= day);
  const quoteByDay = new Map(quotes.map((quote) => [quote[0], quote]));
  const values = days.map((published) => {
    const [, rate = null, impliedInflation = null] = quoteByDay.get(published) ?? [];
    return curve === "implied" ? impliedInflation : rate;
  });
  const hasContracts = curve !== "implied" && quotes.some(([, , , contracts]) => contracts !== null);
  if (!hasContracts) return { days, values };
  return { days, values, contracts: days.map((published) => quoteByDay.get(published)?.[3] ?? null) };
}

/** The slopes up to a day, for as long as the longest period. */
export function slopeHistory(publishedDays: string[], slopes: (number | null)[], day: string): DailyValues {
  const firstDay = shiftDays(day, -SLOPE_HISTORY_DAYS);
  const start = publishedDays.findIndex((published) => published >= firstDay);
  const end = publishedDays.findLastIndex((published) => published <= day) + 1;
  return { days: publishedDays.slice(start, end), values: slopes.slice(start, end) };
}

/** One number of the line above a history chart of the curve. */
export type CurveSummaryItem = { label: string; value: string; date?: string };

/** How each kind of history writes a value and the change between two of them. */
const SUMMARY_TEXTS = {
  rate: { written: rateText, change: (last: number, first: number) => basisPointText(basisPointChange(last, first)) },
  // Slopes are already in basis points, so their change is a plain subtraction. Four decimals clear its binary noise.
  slope: { written: basisPointText, change: (last: number, first: number) => basisPointText(Number((last - first).toFixed(4))) },
};

/** The last, lowest and highest value and the change across the period, or nothing when no day has a value. */
export function curveSummary({ days, values }: DailyValues, kind: keyof typeof SUMMARY_TEXTS): CurveSummaryItem[] {
  const known = values.filter((value) => value !== null);
  if (!known.length) return [];
  const { written, change } = SUMMARY_TEXTS[kind];
  const last = known[known.length - 1];
  const lastDay = days[values.findLastIndex((value) => value !== null)];
  return [
    { label: "Última", value: written(last), date: dateLabel(lastDay) },
    { label: "Menor", value: written(Math.min(...known)) },
    { label: "Maior", value: written(Math.max(...known)) },
    { label: "Variação", value: change(last, known[0]) },
  ];
}
