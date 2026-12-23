// What Focus, the DI futures and the Copom options expect of each meeting, for the Copom page. Every read names one immutable release.
import { cacheLife } from "next/cache";
import type { CopomDay, CopomSources, MeetingOutlook, Survey } from "../cruzeiro/domain/copom-day";
import { meetingWithoutRate, type CopomDecision } from "../cruzeiro/domain/copom-decisions";
import { EVE_TABLE, OPTION_PRICE_TABLE, OUTLOOK_TABLE, SURVEY_TABLE, type OutlookRow } from "../cruzeiro/domain/copom-rows";
import { decisionEves, type DecisionEve } from "../cruzeiro/domain/decision-eves";
import type { MeetingRecord } from "../cruzeiro/domain/meeting-history";
import type { Point } from "../cruzeiro/domain/numbers";
import { FAILED_READ_LIFE, readOrNull } from "./failed-read";
import { getPreparedReleaseAt } from "./series-release";
import { readCopomDecisions, readPublishedTable } from "./snapshot";

/** The overnight Selic, annualised. The page compares it with the target. */
const EFFECTIVE_SELIC = "over";

export type CopomRelease = {
  /** The days that the page can show: the trade dates or, without B3's data, the days on which a survey came out. */
  days: string[];
  /** The trade dates with B3's data. Empty in a release without it. */
  tradeDays: string[];
  /** The surveys already public on the last day, in order. */
  surveys: Survey[];
  /** Every decision of the Copom, in the order they came into force, or null when they could not be read. */
  decisions: CopomDecision[] | null;
  /** The day of a meeting already held whose rate is not published yet, or null. After it the Selic in force is not known. */
  undecidedMeeting: string | null;
  eves: DecisionEve[];
  /** Whether a table could not be read, which is not the same as a release that does not carry it. */
  hasFailed: boolean;
  /**
   * Whether the tables that the page cannot open without could be read, when the release carries them. Without the estimates the page would quietly
   * go back to the days of the surveys. Without the decisions it has no Selic in force, from which every expected change is counted.
   */
  canOpen: boolean;
};

/*
 * Every table here is small, so `readPublishedTable` brings its file whole once and keeps it for every day and meeting of the release.
 * The three that grow with each day add up to 59 kB with their first year of days, while a visit that compares five days needed over twenty requests in ranges, each waiting for its turn.
 * They grow by about as much each year. `measure-copom-day.mjs` fails when they pass the size up to which this is right.
 */

type FailedCopomRead = { manifestPath: string; part: "release" | "day" | "meeting"; table: string; key?: string };

/** Read one table of the page, or log which one failed and give null. Each table is read on its own, so that a failure never takes the others off the page. */
function readCopomOrNull<Value>(read: () => Promise<Value>, about: FailedCopomRead): Promise<Value | null> {
  return readOrNull(read, { event: "copom_table_unavailable", ...about });
}

/** Each day once, in order. */
function daysInOrder(values: string[]): string[] {
  return [...new Set(values)].sort();
}

/** Keep the entry of a cached function only for a while when one of its reads failed. */
function shortenLifeAfterFailure(read: unknown[]): boolean {
  const hasFailed = read.includes(null);
  if (hasFailed) cacheLife(FAILED_READ_LIFE);
  return hasFailed;
}

/** Cache the days of a release and what was known on the eve of each decision. A table that cannot be read counts as empty, except the decisions: without them the page must not say that there was none. */
export async function getCopomReleaseAt(manifestPath: string): Promise<CopomRelease> {
  "use cache";
  cacheLife("max");
  const about = (table: string): FailedCopomRead => ({ manifestPath, part: "release", table });
  // One table after the other, because this is read behind the visitors, who share the turns of the requests to the store.
  const surveys = await readCopomOrNull(() => readPublishedTable(manifestPath, SURVEY_TABLE), about("survey"));
  const outlooks = await readCopomOrNull(() => readPublishedTable(manifestPath, OUTLOOK_TABLE), about("meetings"));
  const chances = await readCopomOrNull(() => readPublishedTable(manifestPath, EVE_TABLE), about("eves"));
  const decisions = await readCopomOrNull(() => readCopomDecisions(manifestPath), about("decisions"));
  const hasFailed = shortenLifeAfterFailure([surveys, outlooks, chances, decisions]);
  const surveyRows = surveys ?? [];
  const tradeDays = daysInOrder((outlooks ?? []).map(({ day }) => day));
  const days = tradeDays.length ? tradeDays : daysInOrder(surveyRows.map(({ publishedDay }) => publishedDay));
  const lastDay = days[days.length - 1] ?? "";
  const publicSurveys = surveyRows.filter(({ publishedDay }) => publishedDay <= lastDay);
  const publicationDays = new Map(publicSurveys.map(({ surveyDay, publishedDay }) => [surveyDay, publishedDay]));
  return {
    days,
    tradeDays,
    surveys: daysInOrder([...publicationDays.keys()]).map((day) => ({ day, publishedDay: publicationDays.get(day)! })),
    decisions,
    undecidedMeeting: meetingWithoutRate(
      decisions ?? [],
      [...publicSurveys, ...(outlooks ?? [])].map(({ date }) => date),
      lastDay,
    ),
    eves: days.length ? decisionEves(decisions ?? [], surveyRows, chances ?? [], days[0]) : [],
    hasFailed,
    canOpen: outlooks !== null && decisions !== null,
  };
}

/** A row without its day and without the error of the estimate, which are the same on every row of a day. */
function outlookOnDay({ meeting, date, di, diMissing, cut, keep, hike, total, contracts, chanceMissing }: OutlookRow): MeetingOutlook {
  return { meeting, date, di, diMissing, cut, keep, hike, total, contracts, chanceMissing };
}

/** Cache one day with the survey that was public on it. The caller takes both days and the sources from the release. A table that could not be read leaves its part empty. */
export async function getCopomDayAt(manifestPath: string, day: string, surveyDay: string | null, sources: CopomSources): Promise<CopomDay> {
  "use cache";
  cacheLife("max");
  const onDay = { column: "trade_date", value: new Date(day) } as const;
  const about = (table: string): FailedCopomRead => ({ manifestPath, part: "day", table, key: day });
  const [survey, outlooks, prices] = await Promise.all([
    surveyDay === null ? [] : readCopomOrNull(() => readPublishedTable(manifestPath, SURVEY_TABLE, { column: "survey_date", value: new Date(surveyDay) }), about("survey")),
    sources.b3 ? readCopomOrNull(() => readPublishedTable(manifestPath, OUTLOOK_TABLE, onDay), about("meetings")) : [],
    sources.b3 ? readCopomOrNull(() => readPublishedTable(manifestPath, OPTION_PRICE_TABLE, onDay), about("option prices")) : [],
  ]);
  const hasFailed = shortenLifeAfterFailure([survey, outlooks, prices]);
  return {
    day,
    surveyDay,
    hasFailed,
    focusUnavailable: !sources.focus || survey === null,
    forecasts: (survey ?? []).map(({ meeting, date, median, lowest, highest }) => ({ meeting, date, median, lowest, highest })),
    outlooks: (outlooks ?? []).map(outlookOnDay),
    prices: prices ?? [],
    largestFitError: outlooks?.[0]?.largestFitError ?? null,
  };
}

/** Cache everything the release has about one meeting, in the order of the days. A table that could not be read leaves its part empty. */
export async function getMeetingRecordAt(manifestPath: string, meeting: string, sources: CopomSources): Promise<MeetingRecord> {
  "use cache";
  cacheLife("max");
  const filter = { column: "meeting", value: meeting } as const;
  const about = (table: string): FailedCopomRead => ({ manifestPath, part: "meeting", table, key: meeting });
  const [survey, outlooks] = await Promise.all([
    sources.focus ? readCopomOrNull(() => readPublishedTable(manifestPath, SURVEY_TABLE, filter), about("survey")) : [],
    sources.b3 ? readCopomOrNull(() => readPublishedTable(manifestPath, OUTLOOK_TABLE, filter), about("meetings")) : [],
  ]);
  shortenLifeAfterFailure([survey, outlooks]);
  return {
    forecasts: (survey ?? [])
      .map(({ surveyDay, publishedDay, median, lowest, highest }) => ({ surveyDay, publishedDay, median, lowest, highest }))
      .sort((first, second) => first.surveyDay.localeCompare(second.surveyDay)),
    outlooks: (outlooks ?? []).map(({ day, di, cut, keep, hike, total }) => ({ day, di, cut, keep, hike, total })).sort((first, second) => first.day.localeCompare(second.day)),
    unavailable: { focus: !sources.focus || survey === null, b3: !sources.b3 || outlooks === null },
  };
}

/**
 * Cache the effective Selic since a day, taken from the open series that the other pages already prepared. Empty when the release does not carry it
 * or when it could not be read: the page then leaves out the gap to the target.
 */
export async function getEffectiveSelicAt(manifestPath: string, firstDay: string): Promise<Point[]> {
  "use cache";
  cacheLife("max");
  // This entry is cached elsewhere, so in production its error arrives without a message. Next logs the original beside it.
  const prepared = await readCopomOrNull(() => getPreparedReleaseAt(manifestPath), { manifestPath, part: "release", table: "effective Selic" });
  shortenLifeAfterFailure([prepared]);
  const rates = prepared?.series.find(({ key }) => key === EFFECTIVE_SELIC)?.points ?? [];
  // The gap of the first day comes from the rate of the day before it.
  const start = rates.findLastIndex(([date]) => date < firstDay);
  return rates.slice(Math.max(0, start));
}
