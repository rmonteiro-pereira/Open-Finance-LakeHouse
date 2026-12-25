import { encodeHistory, decodeHistory, type EncodedHistory } from "./history-days";
import { encodeDecimalColumn, decodeDecimalColumn, type DecimalColumn } from "./decimal-columns";
import { basisPointText, shiftDays } from "./numbers";
import type { CurveName, CurveSource } from "./rate-curve";
import { historySummaryItems, RATE_SUMMARY_TEXTS, type DailyValues, type HistoryPeriod, type SummaryItem, type SummaryTexts } from "./rate-history";

/** The periods of the history of one maturity, in calendar days. */
export const CURVE_PERIODS = { "1M": 30, "3M": 91, "6M": 182, "1A": 365, "2A": 730, "5A": 1826 } as const satisfies Record<HistoryPeriod, number>;

/** The history of B3's futures is short, so its page does not offer the longest periods. */
export const PERIODS_BY_SOURCE: Record<CurveSource, HistoryPeriod[]> = {
  di: ["1M", "3M", "6M", "1A"],
  tesouro: ["1M", "3M", "6M", "1A", "2A", "5A"],
};

/** The history of the slope never starts earlier than this, so its weight does not grow with the source. */
const SLOPE_HISTORY_DAYS = CURVE_PERIODS["5A"];

/** One bond or contract on a day it was quoted, with the implied inflation at its maturity and the contracts traded. */
export type InstrumentDay = [day: string, rate: number, impliedInflation: number | null, contracts: number | null];

/** The history of one maturity, with the contracts traded on each day when its rate is that of a contract. */
export type DailyRates = DailyValues & { contracts?: (number | null)[] };

/** The quotes of one instrument on every published day of a period that ends on a day. */
export function maturityHistory(quotes: InstrumentDay[], curve: CurveName, publishedDays: string[], day: string, period: HistoryPeriod): DailyRates {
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

// Slopes are already in basis points, so their change is a plain subtraction. Four decimals clear its binary noise.
const SLOPE_SUMMARY_TEXTS: SummaryTexts = { written: basisPointText, change: (last, first) => basisPointText(Number((last - first).toFixed(4))) };

/** The numbers above a history chart of the curve. The last one carries its day, because the page can be on a day without a value. */
export function curveSummary(history: DailyValues, kind: "rate" | "slope"): SummaryItem[] {
  return historySummaryItems(history, kind === "rate" ? RATE_SUMMARY_TEXTS : SLOPE_SUMMARY_TEXTS, { datesLastValue: true });
}

export type EncodedCurveHistory<History extends DailyValues> = Omit<EncodedHistory<History>, "values"> & { values: DecimalColumn };

/** Compact curve histories; only computed values may lose invisible decimal places. */
export function encodeCurveHistory<History extends DailyValues>(history: History, { roundsComputedValues = false }: { roundsComputedValues?: boolean } = {}): EncodedCurveHistory<History> {
  const values = history.values.map((value) => {
    if (value === null) return null;
    const rounded = roundsComputedValues ? Number(value.toFixed(8)) : value;
    return Object.is(rounded, -0) ? 0 : rounded;
  });
  return { ...encodeHistory(history), values: encodeDecimalColumn(values) };
}

export function decodeCurveHistory<History extends DailyValues>(history: EncodedCurveHistory<History>): History {
  return decodeHistory({ ...history, values: decodeDecimalColumn(history.values) } as EncodedHistory<History>);
}
