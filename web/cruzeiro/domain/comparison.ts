import { monthlyRows, type Period, type Point } from "./numbers";
import type { DisplaySeries } from "./series";

/** Normalized monthly history and measured comparison statistics. */
export type ComparedSeries = {
  key: string;
  name: string;
  code: string;
  color: string;
  points: Point[];
  returns: number[];
  total: number;
  volatility: number;
  fall: number;
  firstCommonMonth: string;
  windows: (number | null)[];
};

function monthIndex(date: string) {
  return Number(date.slice(0, 4)) * 12 + Number(date.slice(5, 7)) - 1;
}
function mean(values: number[]) {
  return values.reduce((sum, value) => sum + value, 0) / values.length;
}
function deviation(values: number[]) {
  const center = mean(values);
  return Math.sqrt(mean(values.map((value) => (value - center) ** 2)));
}

/** Pearson correlation needs paired finite observations and nonzero dispersion. */
export function correlation(first: number[], second: number[]): number | null {
  if (first.length < 2 || first.length !== second.length || [...first, ...second].some((value) => !Number.isFinite(value))) return null;
  const divisor = deviation(first) * deviation(second);
  if (!divisor) return null;
  const firstMean = mean(first);
  const secondMean = mean(second);
  return mean(first.map((value, index) => (value - firstMean) * (second[index] - secondMean))) / divisor;
}

/** Compound rate observations before selecting monthly closing levels. */
export function cumulativeRows(item: Pick<DisplaySeries, "key" | "points">): Point[] {
  if (!["selic", "ipca", "inpc"].includes(item.key)) return monthlyRows(item.points);
  let level = 100;
  return monthlyRows(
    item.points.map(([date, value]) => {
      level *= 1 + value / 100;
      return [date, level] as Point;
    }),
  );
}

/** Position within the observed range; a constant series sits halfway. */
export function rangePosition(value: number, minimum: number, maximum: number): number {
  return maximum === minimum ? 50 : ((value - minimum) / (maximum - minimum)) * 100;
}

function deepestFall(levels: number[]) {
  let peak = levels[0];
  let worst = 0;
  for (const level of levels) {
    peak = Math.max(peak, level);
    worst = Math.min(worst, (level / peak - 1) * 100);
  }
  return worst;
}

/** Align all selected series to existing common months and normalize the same baseline. */
export function compareSeries(items: DisplaySeries[], period: Period): ComparedSeries[] {
  const histories = items.map(cumulativeRows);
  if (!histories.length) return [];
  const maps = histories.map((rows) => new Map(rows.map(([date, value]) => [date.slice(0, 7), value])));
  const common = [...maps[0].keys()].filter((month) => maps.every((map) => map.has(month)));
  if (!common.length) return [];
  const end = monthIndex(common.at(-1)!);
  const duration = { Tudo: 0, "2A": 24, "1A": 12, "6M": 6 }[period];
  const base = duration ? common.findLast((month) => monthIndex(month) <= end - duration) : common[0];
  const months = common.filter((month) => month >= (base ?? common[0]));
  if (maps.some((map) => !map.get(months[0]))) return [];
  return items.map((item, index) => comparisonResult(item, index, histories[index], maps[index], common, months));
}

function comparisonResult(item: DisplaySeries, index: number, history: Point[], values: Map<string, number>, common: string[], months: string[]): ComparedSeries {
  const levels = months.map((month) => (values.get(month)! / values.get(months[0])!) * 100);
  const returns = levels.slice(1).map((level, position) => (level / levels[position] - 1) * 100);
  const end = monthIndex(common.at(-1)!);
  const closing = values.get(common.at(-1)!)!;
  const windows = [1, 3, 6, 12, 24, 0].map((duration) => {
    const start = duration ? history.findLast(([date]) => monthIndex(date) <= end - duration)?.[1] : values.get(common[0]);
    return start ? (closing / start - 1) * 100 : null;
  });
  const colors: Record<string, string> = { selic_meta: "var(--d-neutral)", inpc: "var(--d-c4)", eur_brl: "var(--d-c2)", usd_brl: "var(--d-c1)", ipca: "var(--d-c3)" };
  return {
    key: item.key,
    name: item.label,
    code: item.code,
    color: colors[item.key] ?? `var(--d-c${(index % 5) + 1})`,
    points: months.map((month, position) => [month + "-01", levels[position]]),
    returns,
    total: (levels.at(-1)! / levels[0] - 1) * 100,
    volatility: returns.length ? deviation(returns) * Math.sqrt(12) : 0,
    fall: deepestFall(levels),
    firstCommonMonth: common[0],
    windows,
  };
}
