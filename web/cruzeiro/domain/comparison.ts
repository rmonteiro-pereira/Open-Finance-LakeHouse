import { periodStart, monthlyRows, type Period, type Point } from "./numbers";
import type { DisplaySeries } from "./series";
import { stockCodeFromKey } from "./stock-series";

/** Normalized monthly history and measured comparison statistics. */
export type ComparedSeries = {
  key: string;
  name: string;
  code: string;
  color: string;
  points: Point[];
  returns: (number | null)[];
  total: number | null;
  volatility: number | null;
  fall: number | null;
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
export function correlation(first: (number | null)[], second: (number | null)[]): number | null {
  if (first.length !== second.length) return null;
  const pairs = first.flatMap((value, index) => (value !== null && second[index] !== null ? [[value, second[index]!] as const] : []));
  if (pairs.length < 2 || pairs.some((pair) => pair.some((value) => !Number.isFinite(value)))) return null;
  const left = pairs.map((pair) => pair[0]);
  const right = pairs.map((pair) => pair[1]);
  const divisor = deviation(left) * deviation(right);
  if (!divisor) return null;
  const firstMean = mean(left);
  const secondMean = mean(right);
  return mean(left.map((value, index) => (value - firstMean) * (right[index] - secondMean))) / divisor;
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
  if (maps.some((map) => !(map.get(months[0])! > 0))) return [];
  return items.map((item, index) => comparisonResult(item, index, histories[index], maps[index], common, months, stockColor(item.key, items)));
}

const FIXED_COLORS: Record<string, string> = { selic_meta: "var(--d-neutral)", inpc: "var(--d-c4)", eur_brl: "var(--d-c2)", usd_brl: "var(--d-c1)", ipca: "var(--d-c3)" };
const STOCK_COLORS = ["var(--d-c5)", "var(--d-c2)", "var(--d-c4)", "var(--d-c3)", "var(--d-c1)"];

/** A stock takes the first colour no fixed series in the comparison already uses, then the next ones for more stocks. */
function stockColor(key: string, items: DisplaySeries[]): string | null {
  if (stockCodeFromKey(key) === null) return null;
  const occupied = items.map((item) => FIXED_COLORS[item.key]);
  const free = STOCK_COLORS.filter((color) => !occupied.includes(color));
  const position = items.filter((item) => stockCodeFromKey(item.key) !== null).findIndex((item) => item.key === key);
  return free[position % free.length] ?? STOCK_COLORS[0];
}

function comparisonResult(item: DisplaySeries, index: number, history: Point[], values: Map<string, number>, common: string[], months: string[], stockPaint: string | null): ComparedSeries {
  const levels = months.map((month) => (values.get(month)! / values.get(months[0])!) * 100);
  const returns = levels.slice(1).map((level, position) => {
    if (monthIndex(months[position + 1]) - monthIndex(months[position]) !== 1 || levels[position] <= 0) return null;
    return (level / levels[position] - 1) * 100;
  });
  const measuredReturns = returns.filter((value): value is number => value !== null);
  const end = monthIndex(common.at(-1)!);
  const closing = values.get(common.at(-1)!)!;
  const windows = [1, 3, 6, 12, 24, 0].map((duration) => {
    const start = duration ? history.findLast(([date]) => monthIndex(date) <= end - duration)?.[1] : values.get(common[0]);
    return start !== undefined && start > 0 && (duration > 0 || common.length > 1) ? (closing / start - 1) * 100 : null;
  });
  return {
    key: item.key,
    name: item.label,
    code: item.code,
    color: stockPaint ?? FIXED_COLORS[item.key] ?? `var(--d-c${(index % 5) + 1})`,
    points: months.map((month, position) => [month + "-01", levels[position]]),
    returns,
    total: levels.length > 1 ? (levels.at(-1)! / levels[0] - 1) * 100 : null,
    volatility: measuredReturns.length >= 2 ? deviation(measuredReturns) * Math.sqrt(12) : null,
    fall: levels.length > 1 ? deepestFall(levels) : null,
    firstCommonMonth: common[0],
    windows,
  };
}

/** Distinguish a missing common month from a nonpositive shared ratio base. */
export function comparisonUnavailable(items: DisplaySeries[]): string {
  const months = items.map((item) => new Set(cumulativeRows(item).map(([date]) => date.slice(0, 7))));
  const common = months[0] && [...months[0]].some((month) => months.every((set) => set.has(month)));
  return common ? "A base da comparação precisa ser maior que zero." : "As séries não têm um mês em comum para comparar.";
}
/** Clip different-unit overlays first, then normalize at the first common visible month. */
export function alignHistory(items: Pick<DisplaySeries, "points">[], period: Period): Point[][] {
  if (!items.length) return [];
  const cutoff = periodStart(items[0].points, period);
  const end = items[0].points.at(-1)?.[0] ?? "";
  const histories = items.map((item) => monthlyRows(item.points.filter(([date]) => (!cutoff || date > cutoff) && date <= end)));
  const maps = histories.map((rows) => new Map(rows.map(([date, value]) => [date.slice(0, 7), value])));
  const months = [...maps[0].keys()].filter((month) => maps.every((map) => map.has(month)));
  if (!months.length || maps.some((map) => !(map.get(months[0])! > 0))) return items.map(() => []);
  return maps.map((map) => months.map((month) => [month + "-01", (map.get(month)! / map.get(months[0])!) * 100] as Point));
}
