import calendar from "../domain/copom-calendar.json";
import { meetingName, meetingsAhead, type CopomDay, type CopomMeeting, type MeetingOutlook } from "../domain/copom-day";
import { chanceMeetings } from "../domain/decision-chances";
import { likelyDataDay } from "../domain/loading-day";
import { missingDiNotes, type DayMeetingRow } from "../domain/meetings-table";

/*
 * The sample texts set the size of each bar. Every rate and chance is invented, and none comes from B3 or from the Focus survey.
 * None of their digits reaches the page. Only the dates of the meetings are real.
 */

/** Two rows whose median falls between two decisions, which take one line more on a phone. The survey decides how many there are. Only their number changes the height, so which rows they are does not matter. */
const SPLIT_ROWS = [13, 14];

export const SAMPLE_OUTLOOK: MeetingOutlook = {
  meeting: "R1/2027",
  date: "2027-01-27",
  di: 11.11,
  diMissing: null,
  cut: 0,
  keep: 88.8,
  hike: 11.1,
  total: 99.9,
  contracts: 0,
  chanceMissing: null,
};
export const SAMPLE_DAY: CopomDay = {
  day: "2026-12-21",
  surveyDay: "2026-12-18",
  hasFailed: false,
  forecasts: [],
  focusUnavailable: false,
  outlooks: [SAMPLE_OUTLOOK],
  prices: [],
  largestFitError: 0.789,
};

/** What a loading page needs of the meetings ahead: a row and an option for each, the ones with chances, and the notes under the table. */
export type SampleMeetings = { rows: DayMeetingRow[]; withChances: CopomMeeting[]; notes: string[] };

function sampleRow(meeting: CopomMeeting, index: number): DayMeetingRow {
  const isDated = meeting.date !== null;
  return {
    key: meeting.key,
    name: meetingName(meeting),
    decision: SPLIT_ROWS.includes(index) ? "Entre manter e cortar 0,25" : "Cortar 0,25",
    hasDecision: true,
    median: "10,00",
    range: "10,00 a 11,00",
    hasRange: true,
    di: isDated ? "11,11" : "sem dado",
    hasDi: isDated,
    difference: isDated ? "+99" : "sem dado",
  };
}

/** The meetings of a page that is drawn on a given date. The rules of the loaded page choose them, so a meeting leaves the day after it is held. */
export function sampleMeetings(today: string): SampleMeetings {
  const day = likelyDataDay(today);
  const ahead = Object.entries(calendar).filter(([, date]) => date >= day);
  const shown = { ...SAMPLE_DAY, day, outlooks: ahead.map(([meeting, date]) => ({ ...SAMPLE_OUTLOOK, meeting, date })) };
  const meetings = meetingsAhead(shown);
  return { rows: meetings.map(sampleRow), withChances: chanceMeetings(shown, meetings), notes: missingDiNotes(shown, meetings) };
}
