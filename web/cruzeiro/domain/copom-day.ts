// What the Focus survey, the DI futures and the Copom options said about each meeting on one day.
import { dateLabel, shortMonthLabel } from "./numbers";

/** What the Focus survey expects of the Selic after one meeting. The date is null while no calendar had announced it. */
export type Forecast = { meeting: string; date: string | null; median: number; lowest: number; highest: number };

/** What B3's prices say about one meeting: the Selic estimated from the DI futures, and the chances from the options, in percent. A missing number has its reason. */
export type MeetingOutlook = {
  meeting: string;
  date: string | null;
  di: number | null;
  diMissing: string | null;
  cut: number | null;
  keep: number | null;
  hike: number | null;
  /** The sum of the published prices, which may not be 100. */
  total: number | null;
  contracts: number;
  chanceMissing: string | null;
};

/** The price of one option, read as the chance of a change of the Selic. The change is in basis points, and 0 keeps the rate. */
export type OptionPrice = { meeting: string; change: number; price: number };

export type CopomDay = {
  day: string;
  /** The day of the last survey already published, or null before the first one. */
  surveyDay: string | null;
  /** Whether a table of the day could not be read, which is not the same as a release that does not carry it. */
  hasFailed: boolean;
  forecasts: Forecast[];
  /** Focus is not in the release, or its rows of this day could not be read. A day before the first survey only has no survey yet. */
  focusUnavailable: boolean;
  /** Every meeting ahead. Empty without B3's data and when it could not be read. */
  outlooks: MeetingOutlook[];
  prices: OptionPrice[];
  /** The largest error of the DI estimate in its contracts, in basis points. */
  largestFitError: number | null;
};

/** A survey by its own day and by the day it became public. */
export type Survey = { day: string; publishedDay: string };

/** The last survey that was already public on a day. The survey of the day itself comes out only in the next week. */
export function surveyPublishedBy(surveys: Survey[], day: string): Survey | undefined {
  return surveys.findLast(({ publishedDay }) => publishedDay <= day);
}

export function forecastOf(day: CopomDay | undefined, meeting: string): Forecast | undefined {
  return day?.forecasts.find((forecast) => forecast.meeting === meeting);
}

export function medianOf(day: CopomDay | undefined, meeting: string): number | null {
  return forecastOf(day, meeting)?.median ?? null;
}

export function outlookOf(day: CopomDay | undefined, meeting: string): MeetingOutlook | undefined {
  return day?.outlooks.find((outlook) => outlook.meeting === meeting);
}

export function diRateOf(day: CopomDay | undefined, meeting: string): number | null {
  return outlookOf(day, meeting)?.di ?? null;
}

/** The published price of one change, or null when the file has no such option. A price of zero was published. */
export function optionPrice(day: CopomDay | undefined, meeting: string, change: number): number | null {
  return day?.prices.find((option) => option.meeting === meeting && option.change === change)?.price ?? null;
}

/** The sources that a release has rows of. One that it does not carry, or that could not be read, is not asked for again on each day. */
export type CopomSources = { focus: boolean; b3: boolean };

export function copomSources({ surveys, tradeDays }: { surveys: Survey[]; tradeDays: string[] }): CopomSources {
  return { focus: surveys.length > 0, b3: tradeDays.length > 0 };
}

/** A Copom meeting by its name in the Focus survey, "R1/2027" for the first one of 2027. */
export type CopomMeeting = { key: string; date: string | null };

const MEETING_KEY = /^R(\d+)\/(\d{4})$/;
/** The Copom meets eight times a year. */
const MEETINGS_A_YEAR = 8;

type MeetingPlace = { number: number; year: number };
export function meetingPlace(key: string): MeetingPlace {
  const [, number, year] = MEETING_KEY.exec(key) ?? [];
  if (!number) throw new Error(`"${key}" is not the name of a Copom meeting`);
  return { number: Number(number), year: Number(year) };
}

function inOrder(first: CopomMeeting, second: CopomMeeting): number {
  const [one, other] = [meetingPlace(first.key), meetingPlace(second.key)];
  return one.year - other.year || one.number - other.number;
}

function yearOf(day: string): number {
  return Number(day.slice(0, 4));
}

/** The last meeting of the year after a day. The headlines name the rate expected after it. */
export function yearEndMeeting(day: string): string {
  return `R${MEETINGS_A_YEAR}/${yearOf(day) + 1}`;
}

/**
 * The meetings that a day looks forward to, one held on the day itself included, up to the end of the second year after it.
 * The years after the last known calendar are completed, so that every day of a year lists the same years.
 */
export function meetingsAhead({ day, forecasts, outlooks }: CopomDay): CopomMeeting[] {
  const lastYear = yearOf(day) + 2;
  const dates = new Map<string, string | null>();
  for (const { meeting, date } of forecasts) if (date === null || date >= day) dates.set(meeting, date);
  for (const { meeting, date } of outlooks) dates.set(meeting, date);
  const calendarYears = [...dates].filter(([key, date]) => date !== null || outlooks.some(({ meeting }) => meeting === key)).map(([key]) => meetingPlace(key).year);
  // Without any known date the meetings of the year of the day may be past, so the list starts in the next one.
  const lastCalendarYear = Math.max(yearOf(day), ...calendarYears);
  for (let year = lastCalendarYear + 1; year <= lastYear; year++) {
    for (let number = 1; number <= MEETINGS_A_YEAR; number++) {
      const key = `R${number}/${year}`;
      if (!dates.has(key)) dates.set(key, null);
    }
  }
  return [...dates]
    .map(([key, date]) => ({ key, date }))
    .filter(({ key }) => meetingPlace(key).year <= lastYear)
    .sort(inOrder);
}

/** The date of a meeting or, while it has none, its place in the year: "1ª de 2028". */
export function meetingName({ key, date }: CopomMeeting): string {
  const { number, year } = meetingPlace(key);
  return date ? dateLabel(date) : `${number}ª de ${year}`;
}

/** The same name for the axis of a chart: "jan/27" or "1ª/28". */
export function shortMeetingName({ key, date }: CopomMeeting): string {
  const { number, year } = meetingPlace(key);
  return date ? shortMonthLabel(date) : `${number}ª/${String(year).slice(2)}`;
}
