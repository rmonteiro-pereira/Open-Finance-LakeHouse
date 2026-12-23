import type { CopomMeeting } from "./copom-day";
import { field, type Query } from "./query";
import type { HistoryPeriod } from "./rate-history";
import { pageDays, parseChoice, parseChoiceList, ratePageQuery, type DaySelection, type PageDays, type RatePageQuery } from "./rate-page-query";

/** Focus and DI on one day, or one of the two on several days. */
export const COPOM_VIEWS = ["one", "many"] as const;
export type CopomView = (typeof COPOM_VIEWS)[number];

/** The two forecasts that the page can compare between days. */
export const FORECAST_KINDS = ["focus", "di"] as const;
export type ForecastKind = (typeof FORECAST_KINDS)[number];
/** The rate of a meeting is not a price of B3: the page works it out from the futures, and says so beside every such rate. */
export const FORECAST_NAMES: Record<ForecastKind, string> = { focus: "Focus", di: "DI (estimativa)" };

/** How far back this page compares: calendar days and the words for them. */
export const COPOM_DISTANCES = [
  ["7", "1 semana"],
  ["30", "1 mês"],
  ["91", "3 meses"],
  ["365", "1 ano"],
] as const;
export type CopomDistance = (typeof COPOM_DISTANCES)[number][0];
const DISTANCES = COPOM_DISTANCES.map(([days]) => days);
const DEFAULT_DISTANCES: CopomDistance[] = ["7", "30"];
/** The calendar days back that the five numbers compare with, whatever the reader chose. */
export const FIGURE_DISTANCES = { week: 7, month: 30 };

export function distanceName(distance: CopomDistance): string {
  return COPOM_DISTANCES.find(([days]) => days === distance)![1];
}

/** The periods of the history of one meeting, in calendar days. */
export const COPOM_PERIODS = { "1M": 30, "3M": 91, "6M": 182, "1A": 365 } as const satisfies Partial<Record<HistoryPeriod, number>>;
export type CopomPeriod = keyof typeof COPOM_PERIODS;
export const COPOM_PERIOD_NAMES = Object.keys(COPOM_PERIODS) as CopomPeriod[];

/** The choices of the page that do not depend on the meetings of the day. */
export type CopomChoices = {
  view: CopomView;
  kind: ForecastKind;
  /** Calendar days back to each day compared on the chart, in the order they were turned on. */
  distances: CopomDistance[];
  /** Calendar days back to the day that the chances and the opening sentence are compared with. */
  chanceDistance: CopomDistance;
  period: CopomPeriod;
};

/** Read the choices in the address, each with the value the page opens with when it is absent or unknown. */
export function readCopomChoices(query: Query): CopomChoices {
  return {
    view: parseChoice(query, "view", COPOM_VIEWS, "one"),
    kind: parseChoice(query, "kind", FORECAST_KINDS, "focus"),
    distances: parseChoiceList(query, "compare", DISTANCES, DEFAULT_DISTANCES),
    chanceDistance: parseChoice(query, "chances", DISTANCES, "30"),
    period: parseChoice(query, "period", COPOM_PERIOD_NAMES, "1A"),
  };
}

/** The days of the page with some choices. */
export function copomPageDays({ view, distances, chanceDistance }: Pick<CopomChoices, "view" | "distances" | "chanceDistance">, day: string, pinned: string[], publishedDays: string[]): PageDays {
  return pageDays(day, view === "many" ? { distances, pinned } : null, [...Object.values(FIGURE_DISTANCES), Number(chanceDistance)], publishedDays);
}

/** The last day, and every day that a comparison leads to from it. */
export function openingDays(publishedDays: string[]): string[] {
  const last = publishedDays[publishedDays.length - 1];
  return copomPageDays({ view: "many", distances: DISTANCES, chanceDistance: "30" }, last, [], publishedDays).all;
}

/** The meeting whose history is shown: the one asked for or, when the day does not list it, the last one of the known calendar, or the first. */
export function chosenMeeting(query: Query, meetings: CopomMeeting[], yearEnd: string): CopomMeeting | undefined {
  const requested = field(query, "meeting");
  return meetings.find(({ key }) => key === requested) ?? meetings.find(({ key }) => key === yearEnd) ?? meetings[0];
}

/** The meeting whose chances are followed day by day: the one asked for or the next one. */
export function chosenChanceMeeting(query: Query, meetings: CopomMeeting[]): CopomMeeting | undefined {
  const requested = field(query, "chance");
  return meetings.find(({ key }) => key === requested) ?? meetings[0];
}

/** The canonical address of the page. A meeting that the day does not have is left out. */
export function copomPageQuery(selection: DaySelection, pinned: string[], choices: CopomChoices, meetings: { meeting?: CopomMeeting; chance?: CopomMeeting } = {}): RatePageQuery {
  const { view, kind, distances, chanceDistance, period } = choices;
  const chosen: Record<string, string> = {};
  if (meetings.meeting) chosen.meeting = meetings.meeting.key;
  if (meetings.chance) chosen.chance = meetings.chance.key;
  return ratePageQuery(selection, pinned, { view, kind, compare: distances, chances: chanceDistance, period, ...chosen });
}
