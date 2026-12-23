import { dateLabel, shiftDays } from "./numbers";
import { field, type Query } from "./query";

/** A chart with more lines than this can no longer be read, so the controls stop offering new days. */
export const MAX_COMPARED_DAYS = 5;

/** Written in the address when a person turns every choice off, because an absent field means the page's default choices. */
const NO_CHOICES = "none";

const NUMBERS_IN_WORDS = ["nenhuma", "uma", "duas", "três", "quatro", "cinco", "seis"];
const MAX_COMPARED_DAYS_IN_WORDS = NUMBERS_IN_WORDS[MAX_COMPARED_DAYS];

/** Why no other day fits on a chart, for a page that calls them lines and for one that calls them dates. */
export const COMPARISON_LIMIT_REASONS = {
  lines: `Máximo de ${MAX_COMPARED_DAYS_IN_WORDS} linhas. Tire uma data para acrescentar outra.`,
  days: `Máximo de ${MAX_COMPARED_DAYS_IN_WORDS} datas. Tire uma para acrescentar outra.`,
};

/** Published days sent to the browser on each side of the day on screen, enough for quick clicks on the arrows while the server answers. */
const NEARBY_DAYS = 10;

/** How far back a page can compare: calendar days and the words for them. */
export const COMPARISON_DISTANCES = [
  ["1", "1 dia"],
  ["7", "1 semana"],
  ["30", "1 mês"],
  ["365", "1 ano"],
] as const;
export type ComparisonDistance = (typeof COMPARISON_DISTANCES)[number][0];

type PublishedRange = {
  /** The day the reader asked for. It differs from the day on screen when nothing was published on it. */
  requested: string;
  first: string;
  last: string;
  /** Published days around the one on screen, in date order. */
  nearby: string[];
};

/** The day a rate page shows. Before the first published day there is no day to show, only the requested one. */
export type DaySelection = (PublishedRange & { hasData: true; day: string }) | (PublishedRange & { hasData: false });

declare const CHECKED: unique symbol;
/** The address of a rate page. Only `ratePageQuery` makes one, so an unread address cannot reach the controls. */
export type RatePageQuery = Record<string, string> & { readonly [CHECKED]: true };

/** The date field: what it says, whether the page has not read it yet and whether it was refused. */
export type DayField = { text: string; isUnread: boolean; isInvalid: boolean };

type DayFieldEvent =
  | { type: "typed"; text: string }
  /** The reader pressed Enter or left the field. */
  | { type: "left"; selection: DaySelection }
  /** Another control asked for this day. */
  | { type: "asked"; day: string }
  /** Every navigation ended, on the same day or on another one. */
  | { type: "arrived"; selection: DaySelection; isAnotherDay: boolean };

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

/** The day an address asks for. An invalid or absent day means the last published one. */
function requestedDay(query: Query, last: string): string {
  const address = field(query, "day");
  return isCalendarDay(address) ? address : last;
}

/** Resolve the `day` field against the published days. Without published days there is nothing to select. */
export function selectDay(query: Query, publishedDays: string[]): DaySelection | null {
  if (!publishedDays.length) return null;
  const first = publishedDays[0];
  const last = publishedDays[publishedDays.length - 1];
  const requested = requestedDay(query, last);
  const index = publishedDays.findLastIndex((published) => published <= requested);
  const nearby = publishedDays.slice(Math.max(0, index - NEARBY_DAYS), index + NEARBY_DAYS + 1);
  const range = { requested, first, last, nearby };
  return index < 0 ? { ...range, hasData: false } : { ...range, hasData: true, day: publishedDays[index] };
}

/** The date the control shows: the day on screen or, without data, the one the reader asked for. */
export function shownDay(selection: DaySelection): string {
  return selection.hasData ? selection.day : selection.requested;
}

/**
 * The published day one step from the last requested one, or null when it is too far from the day on screen to know.
 * Before the first published day both arrows lead to the first.
 */
export function neighbouringDay({ nearby, first, last }: DaySelection, query: Query, step: -1 | 1): string | null {
  const requested = requestedDay(query, last);
  const start = nearby[0];
  const end = nearby[nearby.length - 1];
  const isKnown = (requested >= start || start === first) && (requested <= end || end === last);
  if (!isKnown) return null;
  const target = nearby.findLastIndex((published) => published <= requested) + step;
  if (target < 0) return start === first ? first : null;
  if (target >= nearby.length) return end === last ? last : null;
  return nearby[target];
}

/** The `day` value that leads to a day, or null when it is already the requested one. The last day needs no value, so a shared link follows new publications. */
export function dayAddress(day: string, query: Query, last: string): string | null {
  if (day === requestedDay(query, last)) return null;
  return day === last ? "" : day;
}

/** Read a date typed as day/month/year or year-month-day, or null when it does not exist. */
export function readTypedDay(text: string): string | null {
  const parts = text.trim().split(/[/-]/);
  const day = parts[0].length === 4 ? parts.join("-") : parts.reverse().join("-");
  return isCalendarDay(day) ? day : null;
}

/** The date field with a day the page knows. */
export function dayFieldFor(day: string): DayField {
  return { text: dateLabel(day), isUnread: false, isInvalid: false };
}

/** The date field after an event, and the day the page must ask for, if any. */
export function changeDayField(current: DayField, event: DayFieldEvent): { field: DayField; askedDay: string | null } {
  if (event.type === "typed") return { field: { ...current, text: event.text, isUnread: true }, askedDay: null };
  if (event.type === "asked") return { field: dayFieldFor(event.day), askedDay: event.day };
  if (event.type === "arrived") {
    // A date being typed wins over the answer to an earlier click. A refusal stays until the day changes.
    const isKept = current.isUnread || (current.isInvalid && !event.isAnotherDay);
    return { field: isKept ? current : dayFieldFor(shownDay(event.selection)), askedDay: null };
  }
  // Leaving the field after Enter must not ask for the same day twice.
  if (!current.isUnread) return { field: current, askedDay: null };
  const typed = readTypedDay(current.text);
  if (typed === null) return { field: { ...current, isUnread: false, isInvalid: true }, askedDay: null };
  // A closed day typed again is already answered by the day on screen.
  const isAnswered = typed === event.selection.requested;
  return { field: dayFieldFor(isAnswered ? shownDay(event.selection) : typed), askedDay: typed };
}

/** The sentence for a day without quotes, or an empty text when the requested day is on screen. */
export function closedDayNotice(selection: DaySelection): string {
  if (!selection.hasData || selection.day === selection.requested) return "";
  return `Sem cotação em ${dateLabel(selection.requested)}. Mostramos o dia anterior com dado: ${dateLabel(selection.day)}.`;
}

/** Build the canonical address of a page from its checked day, pinned days and choices. A list of choices is written even when empty. Without published days there is no day to write. */
export function ratePageQuery(selection: DaySelection | null, pinned: readonly string[], choices: Record<string, string | readonly string[]>): RatePageQuery {
  const fields = Object.entries(choices).map(([name, choice]) => [name, typeof choice === "string" ? choice : choiceListValue(choice)]);
  if (selection && selection.requested !== selection.last) fields.push(["day", selection.requested]);
  if (pinned.length) fields.push(["pinned", pinned.join(",")]);
  return Object.fromEntries(fields) as RatePageQuery;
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
function choiceListValue(choices: readonly string[]): string {
  return choices.join(",") || NO_CHOICES;
}

/** The values of a list field in their order, before any of them is checked. */
export function requestedList(query: Query, name: string): string[] {
  const address = field(query, name);
  return address && address !== NO_CHOICES ? address.split(",") : [];
}

/** The value of a list field after turning one choice on or off. A new choice goes to the end, so the other lines keep their colours. */
export function toggledChoice(query: Query, name: string, choice: string): string {
  const choices = requestedList(query, name);
  return choiceListValue(choices.includes(choice) ? choices.filter((value) => value !== choice) : [...choices, choice]);
}

/** A list field with one more value, such as a pinned day or a compared bond, or null when it is already there or no other fits. */
export function listWith(query: Query, name: string, value: string, limit: number): string | null {
  const values = requestedList(query, name);
  return values.includes(value) || values.length >= limit ? null : [...values, value].join(",");
}

/** A list field without one value, or null when it is already out. An empty list leaves the address. */
export function listWithout(query: Query, name: string, value: string): string | null {
  const values = requestedList(query, name);
  return values.includes(value) ? values.filter((other) => other !== value).join(",") : null;
}

/** Read the days kept on the chart. A day without published data is dropped. */
export function parsePinnedDays(query: Query, publishedDays: string[]): string[] {
  const pinned = new Set(field(query, "pinned").split(","));
  return [...pinned].filter((day) => publishedDays.includes(day)).slice(0, MAX_COMPARED_DAYS);
}

/** The published day a number of calendar days before another, or undefined when the data starts later. */
export function publishedDayBefore(day: string, calendarDays: number, publishedDays: string[]): string | undefined {
  return publishedDayUpTo(shiftDays(day, -calendarDays), publishedDays);
}

/** The days a comparison draws: the main day, the chosen distances and the pinned days, each once and up to the limit. */
export function comparedDays(day: string, distances: number[], pinned: string[], publishedDays: string[]): string[] {
  const earlier = distances.flatMap((distance) => publishedDayBefore(day, distance, publishedDays) ?? []);
  return [...new Set([day, ...earlier, ...pinned])].slice(0, MAX_COMPARED_DAYS);
}

/** The days compared on the chart of a page, and every day that the page has to read. */
export type PageDays = { compared: string[]; all: string[] };

/**
 * The days of a page. `chart` has what the reader compares there, or is null when the chart shows one day. `otherDistances` are the calendar days back
 * that the rest of the page compares with. The preparation of a release and the page both come here, so that a visitor finds what was prepared.
 */
export function pageDays(day: string, chart: { distances: string[]; pinned: string[] } | null, otherDistances: number[], publishedDays: string[]): PageDays {
  const compared = chart ? comparedDays(day, chart.distances.map(Number), chart.pinned, publishedDays) : [day];
  const earlier = otherDistances.flatMap((distance) => publishedDayBefore(day, distance, publishedDays) ?? []);
  return { compared, all: [...new Set([...compared, ...earlier])] };
}
