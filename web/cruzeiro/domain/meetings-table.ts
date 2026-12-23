import { diRateOf, forecastOf, medianOf, meetingName, meetingPlace, outlookOf, type CopomDay, type CopomMeeting } from "./copom-day";
import type { ForecastKind } from "./copom-query";
import { decisionText, isBetweenDecisions } from "./decision-text";
import { dayWithoutDi, diReason } from "./missing-expectations";
import { basisPointChange, basisPointDifference, number, signedPoints } from "./numbers";
import { rateOf } from "./selic-path";

/** One meeting and the decision that the survey expects of it. */
export type MeetingRow = { key: string; name: string; decision: string; hasDecision: boolean };
export type DayMeetingRow = MeetingRow & {
  median: string;
  range: string;
  hasRange: boolean;
  di: string;
  hasDi: boolean;
  /** The DI estimate minus the median, in basis points. */
  difference: string;
};
export type ComparedMeetingRow = MeetingRow & {
  /** The rate on each day, and how much it moved from an earlier day to the chosen one, which has no change. */
  cells: { rate: string; change: string }[];
};

function pointsText(change: number | null): string {
  return change === null ? "sem dado" : signedPoints(change);
}

/** The change that the survey expects at each meeting, from the median of the one before. After a meeting without a median nothing is known. */
export function expectedChanges(day: CopomDay, meetings: CopomMeeting[], selic: number | null): (number | null)[] {
  let previous = selic;
  return meetings.map(({ key }) => {
    const median = medianOf(day, key);
    const change = basisPointDifference(median, previous);
    previous = median;
    return change;
  });
}

function meetingRows(day: CopomDay, meetings: CopomMeeting[], selic: number | null): MeetingRow[] {
  const changes = expectedChanges(day, meetings, selic);
  return meetings.map((meeting, index) => ({ key: meeting.key, name: meetingName(meeting), decision: decisionText(changes[index]), hasDecision: changes[index] !== null }));
}

/** Focus and DI of each meeting on one day. */
export function dayMeetingRows(day: CopomDay, meetings: CopomMeeting[], selic: number | null): DayMeetingRow[] {
  return meetingRows(day, meetings, selic).map((row) => {
    const forecast = forecastOf(day, row.key);
    const di = diRateOf(day, row.key);
    return {
      ...row,
      median: number(forecast?.median),
      range: forecast ? `${number(forecast.lowest)} a ${number(forecast.highest)}` : "sem dado",
      hasRange: forecast !== undefined,
      di: number(di),
      hasDi: di !== null,
      difference: pointsText(basisPointChange(di, forecast?.median)),
    };
  });
}

/** One forecast of each meeting on several days, the chosen one first. */
export function comparedMeetingRows(kind: ForecastKind, days: CopomDay[], meetings: CopomMeeting[], selic: number | null): ComparedMeetingRow[] {
  const [chosen] = days;
  return meetingRows(chosen, meetings, selic).map((row) => ({
    ...row,
    cells: days.map((day) => {
      const rate = rateOf(kind, day, row.key);
      return { rate: number(rate), change: day === chosen ? "" : pointsText(basisPointChange(rateOf(kind, chosen, row.key), rate)) };
    }),
  }));
}

/** Whether a median fell between two decisions, which the page then explains. */
export function hasSplitMedian(day: CopomDay, meetings: CopomMeeting[], selic: number | null): boolean {
  return expectedChanges(day, meetings, selic).some(isBetweenDecisions);
}

function yearsText(meetings: CopomMeeting[]): string {
  return [...new Set(meetings.map(({ key }) => meetingPlace(key).year))].join(" e ");
}

/** Why meetings have no estimate from the DI: no date known on the day, or a reason that is only theirs. */
export function missingDiNotes(day: CopomDay, meetings: CopomMeeting[]): string[] {
  const undated = meetings.filter(({ date }) => date === null);
  const unpublished = undated.filter(({ key }) => outlookOf(day, key)?.diMissing === "calendar_not_published");
  const unknown = undated.filter((meeting) => !unpublished.includes(meeting));
  const notes: string[] = [];
  if (unpublished.length) notes.push(`Em ${yearsText(unpublished)}, calendário ainda não publicado: o DI fica sem dado.`);
  if (unknown.length) notes.push(`Em ${yearsText(unknown)}, sem data de reunião divulgada: o DI fica sem dado.`);
  if (notes.length) notes[notes.length - 1] += " A ordem das reuniões do Focus não indica uma data.";
  // When the whole day has no estimate, the chart beside the table says why.
  if (dayWithoutDi(day)) return notes;
  const withoutRate = meetings.filter(({ key, date }) => date !== null && diRateOf(day, key) === null);
  return [...notes, ...withoutRate.map((meeting) => `DI de ${meetingName(meeting)}: ${diReason(outlookOf(day, meeting.key)?.diMissing ?? null)}`)];
}
