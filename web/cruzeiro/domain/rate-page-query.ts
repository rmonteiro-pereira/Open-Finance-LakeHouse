import { dateLabel } from "./numbers";
import { field, type Query } from "./query";

/** A chart with more lines than this can no longer be read, so the controls stop offering new days. */
export const MAX_COMPARED_DAYS = 5;

/** Written in the address when a person turns every choice off, because an absent field means the page's default choices. */
const NO_CHOICES = "none";

/** The day a rate page shows, with the published days its control can move to. */
export type DaySelection = {
  /** The published day on screen. Before the first published day it is the requested day, which has no data. */
  day: string;
  /** The day the reader asked for. It differs from `day` when nothing was published on it. */
  requested: string;
  hasData: boolean;
  first: string;
  last: string;
  previous: string;
  next: string;
};

/** What a date typed by the reader means for the page. */
export type TypedDay = { kind: "invalid" } | { kind: "unchanged" } | { kind: "move"; day: string };

function isCalendarDay(value: string): boolean {
  if (!/^\d{4}-\d{2}-\d{2}$/.test(value)) return false;
  const parsed = new Date(`${value}T12:00:00Z`);
  // The parser rolls 31 February over to March, so only a date that survives the round trip exists.
  return !Number.isNaN(parsed.getTime()) && parsed.toISOString().slice(0, 10) === value;
}

/** The last published day up to the given one, or undefined before the first. The list must be in date order. */
function publishedDayUpTo(day: string, publishedDays: string[]): string | undefined {
  return publishedDays.findLast((published) => published <= day);
}

/** Resolve the `day` field against the published days. An invalid or absent day shows the last one. Without published days there is nothing to select. */
export function selectDay(query: Query, publishedDays: string[]): DaySelection | null {
  if (!publishedDays.length) return null;
  const first = publishedDays[0];
  const last = publishedDays[publishedDays.length - 1];
  const address = field(query, "day");
  const requested = isCalendarDay(address) ? address : last;
  const index = publishedDays.findLastIndex((published) => published <= requested);
  return {
    day: publishedDays[index] ?? requested,
    requested,
    hasData: index >= 0,
    first,
    last,
    previous: publishedDays[Math.max(0, index - 1)],
    next: publishedDays[Math.min(publishedDays.length - 1, index + 1)],
  };
}

/** Read a date typed as day/month/year or year-month-day. */
export function readTypedDay(text: string, selection: DaySelection): TypedDay {
  const parts = text.trim().split(/[/-]/);
  const day = parts[0].length === 4 ? parts.join("-") : parts.reverse().join("-");
  if (!isCalendarDay(day)) return { kind: "invalid" };
  return day === selection.requested ? { kind: "unchanged" } : { kind: "move", day };
}

/** The sentence for a day without quotes, or an empty text when the requested day is on screen. */
export function closedDayNotice({ day, requested, hasData }: DaySelection): string {
  if (!hasData || day === requested) return "";
  return `Sem cotação em ${dateLabel(requested)}. Mostramos o dia anterior com dado: ${dateLabel(day)}.`;
}

/** Read one choice, falling back to the page's default when the address holds an unknown one. */
export function parseChoice<Choice extends string>(query: Query, name: string, choices: readonly Choice[], fallback: Choice): Choice {
  return choices.find((choice) => choice === field(query, name)) ?? fallback;
}

/** Read a list of choices in the order they were turned on, which decides the colour of each line. */
export function parseChoiceList<Choice extends string>(query: Query, name: string, choices: readonly Choice[], fallback: readonly Choice[]): Choice[] {
  const address = field(query, name);
  if (address === NO_CHOICES) return [];
  const known = [...new Set(address.split(","))].flatMap((value) => choices.find((choice) => choice === value) ?? []);
  return known.length ? known : [...fallback];
}

/** The address value for a list of choices. */
export function choiceListValue(choices: readonly string[]): string {
  return choices.join(",") || NO_CHOICES;
}

/** Turn one choice on or off, keeping the order of the others. */
export function toggledChoices(choices: readonly string[], choice: string): string[] {
  return choices.includes(choice) ? choices.filter((value) => value !== choice) : [...choices, choice];
}

/** Read the days kept on the chart. A day without published data is dropped. */
export function parsePinnedDays(query: Query, publishedDays: string[]): string[] {
  const pinned = new Set(field(query, "pinned").split(","));
  return [...pinned].filter((day) => publishedDays.includes(day)).slice(0, MAX_COMPARED_DAYS);
}

/** The published day a number of calendar days before another, or undefined when the data starts later. */
export function publishedDayBefore(day: string, calendarDays: number, publishedDays: string[]): string | undefined {
  const target = new Date(`${day}T12:00:00Z`);
  target.setUTCDate(target.getUTCDate() - calendarDays);
  return publishedDayUpTo(target.toISOString().slice(0, 10), publishedDays);
}

/** The days a comparison draws: the main day, the chosen distances and the pinned days, each once and up to the limit. */
export function comparedDays(day: string, distances: number[], pinned: string[], publishedDays: string[]): string[] {
  const earlier = distances.flatMap((distance) => publishedDayBefore(day, distance, publishedDays) ?? []);
  return [...new Set([day, ...earlier, ...pinned])].slice(0, MAX_COMPARED_DAYS);
}
