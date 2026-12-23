import { PERIODS_BY_SOURCE } from "./curve-history";
import { SLOPE_NAMES, type SlopeName } from "./curve-slope";
import type { Query } from "./query";
import { CURVE_NAMES, CURVE_SOURCES, type CurveName, type CurvePoint, type CurveSource } from "./rate-curve";
import type { HistoryPeriod } from "./rate-history";
import {
  COMPARISON_DISTANCES,
  pageDays,
  parseChoice,
  parseChoiceList,
  ratePageQuery,
  requestedList,
  type ComparisonDistance,
  type DaySelection,
  type PageDays,
  type RatePageQuery,
} from "./rate-page-query";

/** Three curves on one day, or one curve on several days. */
export const CURVE_VIEWS = ["three", "many"] as const;
export type CurveView = (typeof CURVE_VIEWS)[number];

const DISTANCES = COMPARISON_DISTANCES.map(([days]) => days);
const DEFAULT_DISTANCES: ComparisonDistance[] = ["30", "365"];
/** The comparison that the opening sentence and the forward rates use when the reader turned every one off. */
const FALLBACK_DISTANCE: ComparisonDistance = "30";
/** The calendar days back that the figures and the slopes compare with, whatever the reader chose. */
const FIGURE_DISTANCES = [1, 30, 365];
/** The history opens on the contract of this month while the curve has it. */
const OPENING_CONTRACT_MONTH = "2029-01";

/** The choices of the page that do not depend on the quotes of the day. */
export type CurveChoices = {
  source: CurveSource;
  view: CurveView;
  /** Calendar days back to each day compared, in the order they were turned on. */
  distances: ComparisonDistance[];
  period: HistoryPeriod;
  slope: SlopeName;
  /** The curve of the comparison between days and of the history of one maturity. */
  curve: CurveName;
  /** The bond or contract asked for, which may not be on that curve. */
  requestedKey: string;
};

/** The source that the page opens on: the first one with days, or the Tesouro when none has any. */
export function openingSource(releases: Record<CurveSource, { days: string[] }>): CurveSource {
  return CURVE_SOURCES.find((source) => releases[source].days.length) ?? "tesouro";
}

/** Read the choices in the address, each with the value the page opens with when it is absent or unknown. `fallbackSource` is the one that the page opens on. */
export function readCurveChoices(query: Query, fallbackSource: CurveSource): CurveChoices {
  const source = parseChoice(query, "source", CURVE_SOURCES, fallbackSource);
  const [curve = "", requestedKey = ""] = requestedList(query, "curve");
  return {
    source,
    view: parseChoice(query, "view", CURVE_VIEWS, "three"),
    distances: parseChoiceList(query, "compare", DISTANCES, DEFAULT_DISTANCES),
    period: parseChoice(query, "period", PERIODS_BY_SOURCE[source], "1A"),
    slope: parseChoice(query, "slope", SLOPE_NAMES, "2-5"),
    curve: CURVE_NAMES.find((name) => name === curve) ?? "nominal",
    requestedKey,
  };
}

/** The comparison that the opening sentence and the forward rates use: the first one turned on. */
export function firstDistance({ distances }: Pick<CurveChoices, "distances">): ComparisonDistance {
  return distances[0] ?? FALLBACK_DISTANCE;
}

/** The days of the page with some choices. */
export function curvePageDays({ view, distances }: Pick<CurveChoices, "view" | "distances">, day: string, pinned: string[], publishedDays: string[]): PageDays {
  return pageDays(day, view === "many" ? { distances, pinned } : null, [...FIGURE_DISTANCES, Number(firstDistance({ distances }))], publishedDays);
}

/** The pages of the last day in each view, with the comparisons that it opens with and with every one turned on. */
export function openingPages(publishedDays: string[]): PageDays[] {
  const last = publishedDays[publishedDays.length - 1];
  return CURVE_VIEWS.flatMap((view) => [DEFAULT_DISTANCES, DISTANCES].map((distances) => curvePageDays({ view, distances }, last, [], publishedDays)));
}

/** A curve and one of its bonds or contracts share a field of the address, because a click on the chart chooses both. */
export function curveAddress(curve: CurveName, key: string): string {
  return key ? `${curve},${key}` : curve;
}

/** The point whose history is shown: the one asked for or, when the curve does not have it, the opening contract, or the longest without half-yearly interest. */
export function chosenPoint(points: CurvePoint[], requestedKey: string): CurvePoint | undefined {
  const openingContract = points.find(({ maturity, contracts }) => contracts !== null && maturity.startsWith(OPENING_CONTRACT_MONTH));
  return points.find(({ key }) => key === requestedKey) ?? openingContract ?? points.findLast(({ hasCoupons }) => !hasCoupons);
}

/** The bonds or contracts drawn on at least one of the days, in the order of their maturities. The first day that has one gives its numbers. */
export function pointsOfEveryDay(days: CurvePoint[][]): CurvePoint[] {
  const byKey = new Map<string, CurvePoint>();
  for (const point of days.flat()) if (!byKey.has(point.key)) byKey.set(point.key, point);
  return [...byKey.values()].sort((first, second) => first.maturity.localeCompare(second.maturity));
}

/** The canonical address of the page. */
export function curvePageQuery(selection: DaySelection | null, pinned: string[], choices: CurveChoices, chosenKey: string): RatePageQuery {
  const { source, view, distances, period, slope, curve } = choices;
  return ratePageQuery(selection, pinned, { source, view, compare: distances, period, slope, curve: curveAddress(curve, chosenKey) });
}
