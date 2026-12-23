// The Selic already decided and the rates expected after each meeting, by their places on the axis of the chart.
import { diRateOf, forecastOf, medianOf, meetingName, shortMeetingName, type CopomDay, type CopomMeeting } from "./copom-day";
import type { CopomDecision } from "./copom-decisions";
import type { ForecastKind } from "./copom-query";
import { dayWithoutDi, dayWithoutFocus } from "./missing-expectations";
import { shortDateLabel } from "./numbers";

/** One place of the axis. The past decisions and the chosen day have no name, so the reader cannot choose them. */
export type PathPlace = { key: string; name?: string; axisText?: string };
/** The rate from one place on. */
export type PathPoint = [place: string, rate: number];

/** The place of the chosen day, where the known rate ends and the expected ones begin. */
export const TODAY = "today";
/** The chart shows this many decisions before the chosen day. */
const PAST_DECISIONS = 8;

/** Focus and DI on one day. */
export type DayPath = {
  day: string;
  /** The places before the chosen day, which only the line of the decided rate needs. */
  pastPlaces: PathPlace[];
  meetingPlaces: PathPlace[];
  decided: PathPoint[];
  focus: PathPoint[];
  di: PathPoint[];
  /** The lowest and the highest answer for each meeting. */
  range: [place: string, lowest: number, highest: number][];
  /** Why each forecast has no line, by its name. */
  missing: Partial<Record<ForecastKind, string>>;
};

/** Focus or DI on several days, the chosen one first. */
export type ManyPaths = { day: string; meetingPlaces: PathPlace[]; lines: { day: string; points: PathPoint[] }[]; missing: string[] };

const NO_FORECAST = "Não há previsão desta fonte para estas reuniões na data escolhida.";

function placesOf(meetings: CopomMeeting[]): PathPlace[] {
  return meetings.map((meeting) => ({ key: meeting.key, name: meetingName(meeting), axisText: shortMeetingName(meeting) }));
}

export function rateOf(kind: ForecastKind, day: CopomDay | undefined, meeting: string): number | null {
  return kind === "focus" ? medianOf(day, meeting) : diRateOf(day, meeting);
}

function pointsOf(kind: ForecastKind, day: CopomDay, meetings: CopomMeeting[]): PathPoint[] {
  return meetings.flatMap(({ key }): PathPoint[] => {
    const rate = rateOf(kind, day, key);
    return rate === null ? [] : [[key, rate]];
  });
}

function missingReason(kind: ForecastKind, day: CopomDay): string {
  const dayReason = kind === "di" ? dayWithoutDi(day) : dayWithoutFocus(day);
  return `sem dado. ${dayReason ?? NO_FORECAST}`;
}

/** The path on one day. `selic` is the rate in force on it, or null when it is not known: the forecasts then have no rate to start from. */
export function dayPath(shown: CopomDay, meetings: CopomMeeting[], decisions: CopomDecision[] | null, selic: number | null): DayPath {
  const taken = (decisions ?? []).filter(({ effective_date }) => effective_date <= shown.day);
  const today: PathPoint[] = selic === null ? [] : [[TODAY, selic]];
  const past = taken.slice(-PAST_DECISIONS).map(({ effective_date, selic_target }): PathPoint => [effective_date, selic_target]);
  const forecasts = { focus: pointsOf("focus", shown, meetings), di: pointsOf("di", shown, meetings) };
  const answers = meetings.flatMap(({ key }): DayPath["range"] => {
    const forecast = forecastOf(shown, key);
    return forecast ? [[key, forecast.lowest, forecast.highest]] : [];
  });
  // A forecast starts at the known rate. Without any meeting it has no line at all, or the known rate would pass for a forecast.
  const fromToday = (points: PathPoint[]) => (points.length ? [...today, ...points] : []);
  return {
    day: shown.day,
    pastPlaces: past.map(([key]) => ({ key })),
    meetingPlaces: placesOf(meetings),
    decided: [...past, ...today],
    focus: fromToday(forecasts.focus),
    di: fromToday(forecasts.di),
    range: answers.length && selic !== null ? [[TODAY, selic, selic], ...answers] : answers,
    missing: {
      ...(!forecasts.focus.length && { focus: missingReason("focus", shown) }),
      ...(!forecasts.di.length && { di: missingReason("di", shown) }),
    },
  };
}

/** The meetings that a comparison of several days lists: for the DI, only those that one of the days has a rate for. */
export function comparedMeetings(kind: ForecastKind, days: CopomDay[], meetings: CopomMeeting[]): CopomMeeting[] {
  if (kind === "focus") return meetings;
  return meetings.filter(({ key }) => days.some((day) => diRateOf(day, key) !== null));
}

export function manyPaths(kind: ForecastKind, days: CopomDay[], meetings: CopomMeeting[]): ManyPaths {
  const lines = days.map((day) => ({ day: day.day, points: pointsOf(kind, day, meetings) }));
  const missing = days.filter((_, index) => !lines[index].points.length).map((day) => `${shortDateLabel(day.day)}: ${missingReason(kind, day)}`);
  return { day: days[0].day, meetingPlaces: placesOf(meetings), lines, missing };
}
