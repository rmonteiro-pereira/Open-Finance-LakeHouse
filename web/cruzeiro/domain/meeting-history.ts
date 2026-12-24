import { meetingPlace, type CopomMeeting, type CopomSources, type MeetingOutlook } from "./copom-day";
import { COPOM_PERIODS, type CopomPeriod } from "./copom-query";
import { DI_UNAVAILABLE, FOCUS_UNAVAILABLE } from "./missing-expectations";
import { basisPointChange, basisPointUnit, shiftDays, signedPoints } from "./numbers";
import { historySummaryItems, RATE_SUMMARY_TEXTS, type SummaryItem } from "./rate-history";

/** Everything the release has about one meeting: the surveys by their own day, and what B3's prices said on each trade date. */
export type MeetingRecord = {
  forecasts: { surveyDay: string; publishedDay: string; median: number; lowest: number; highest: number }[];
  outlooks: (Pick<MeetingOutlook, "di" | "cut" | "keep" | "hike" | "total"> & { day: string })[];
  /** The sources that the release does not carry, or whose rows of this meeting could not be read. */
  unavailable: CopomSources;
};

/** The forecasts for one meeting by day. A day without a survey or an estimate has null, which the chart leaves as a gap. */
export type MeetingHistory = { days: string[]; median: (number | null)[]; lowest: (number | null)[]; highest: (number | null)[]; di: (number | null)[] };

/**
 * The forecasts for one meeting in a period that ends on a day. Each survey stands on the day it was taken, as its date says,
 * and only those already published on the last day are here.
 */
export function meetingHistory({ forecasts, outlooks }: MeetingRecord, tradeDays: string[], day: string, period: CopomPeriod): MeetingHistory {
  const firstDay = shiftDays(day, -COPOM_PERIODS[period]);
  const isShown = (date: string) => date >= firstDay && date <= day;
  const surveys = new Map(forecasts.filter(({ surveyDay, publishedDay }) => publishedDay <= day && isShown(surveyDay)).map((forecast) => [forecast.surveyDay, forecast]));
  const estimates = new Map(outlooks.map((outlook) => [outlook.day, outlook.di]));
  const days = [...new Set([...surveys.keys(), ...tradeDays.filter(isShown)])].sort();
  const surveyValues = (value: "median" | "lowest" | "highest") => days.map((date) => surveys.get(date)?.[value] ?? null);
  return { days, median: surveyValues("median"), lowest: surveyValues("lowest"), highest: surveyValues("highest"), di: days.map((date) => estimates.get(date) ?? null) };
}

/** The last, lowest and highest median and its change, with the source named once and the unit of the change outside the number. */
export function meetingSummary({ days, median }: MeetingHistory): SummaryItem[] {
  const known = median.filter((value) => value !== null);
  if (!known.length) return [];
  const [last, lowest, highest, change] = historySummaryItems({ days, values: median }, RATE_SUMMARY_TEXTS, { datesLastValue: true });
  const points = basisPointChange(known[known.length - 1], known[0])!;
  return [{ ...last, label: `Focus: ${last.label}` }, lowest, highest, { ...change, value: signedPoints(points), unit: basisPointUnit(points) }];
}

/** What the lines of the history mean, and why one of them may be missing. */
export function meetingHistoryNote({ key, date }: CopomMeeting, name: string, unavailable: CopomSources): string {
  const range = unavailable.focus ? FOCUS_UNAVAILABLE : "Faixa: menor e maior resposta do Focus.";
  if (unavailable.b3) return `${name}. ${range} ${DI_UNAVAILABLE}`;
  if (date) return `${name}. ${range} A estimativa pelo DI começa quando a data da reunião é anunciada; dias sem liquidez deixam espaços.`;
  const focus = unavailable.focus ? FOCUS_UNAVAILABLE : "O Focus é mostrado normalmente.";
  return `${name}. DI: sem dado, pois o calendário de reuniões de ${meetingPlace(key).year} não foi divulgado. ${focus}`;
}

/** The chances to cut, to keep and to raise the Selic at one meeting, day by day. */
export type ChanceHistory = { days: string[]; cut: (number | null)[]; keep: (number | null)[]; hike: (number | null)[] };

/** The chances of a meeting from the first day with an option price to the chosen one. A day without options is a gap. */
export function chanceHistory({ outlooks }: MeetingRecord, day: string): ChanceHistory {
  const upToDay = outlooks.filter((outlook) => outlook.day <= day);
  const start = upToDay.findIndex(({ total }) => total !== null);
  const shown = start < 0 ? [] : upToDay.slice(start);
  return { days: shown.map((outlook) => outlook.day), cut: shown.map(({ cut }) => cut), keep: shown.map(({ keep }) => keep), hike: shown.map(({ hike }) => hike) };
}
