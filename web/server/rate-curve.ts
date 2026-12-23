// The interest rate curves of each source, for the curve page. Every read names one immutable release.
import { cacheLife } from "next/cache";
import { connection } from "next/server";
import type { InstrumentDay } from "../cruzeiro/domain/curve-history";
import { chosenPoint, openingPages, openingSource, pointsOfEveryDay, type PageDays } from "../cruzeiro/domain/curve-query";
import { SLOPE_NAMES, slopeOn, type SlopeName } from "../cruzeiro/domain/curve-slope";
import { CURVE_NAMES, CURVE_SOURCES, curveOnDays, type CurveDay, type CurveName, type CurveSource } from "../cruzeiro/domain/rate-curve";
import { CURVE_TABLES, type DatedTerm } from "../cruzeiro/domain/rate-curve-rows";
import { getCopomDecisionsAt } from "./copom-decisions";
import { getLatestManifestPath, readPublishedTable } from "./snapshot";
import { getTreasuryHistoryAt, treasuryHistory } from "./treasury-prices";

/** The published days of a source, the slopes of its curve on each of them, and on how many the real curve is missing. */
export type CurveRelease = { days: string[]; slopes: Record<SlopeName, (number | null)[]>; daysWithoutReal: number };
/** What is known of a source in a release. `hasFailed` tells a table that could not be read from one that the release does not carry. */
export type CurveSourceRelease = CurveRelease & { hasFailed: boolean };
const NO_DAYS: CurveRelease = { days: [], slopes: { "1-2": [], "2-5": [], "5-10": [] }, daysWithoutReal: 0 };

/**
 * How long a failed read is kept, in seconds. A lasting bad row is then read and logged once in ten minutes and not at each request.
 * The entry also expires after that time. With the day of the `snapshot` profile, a page with few visitors would go on showing a failure that had passed.
 */
const FAILED_READ_LIFE = { stale: 30, revalidate: 600, expire: 600 };

type FailedRead = { manifestPath: string; source?: CurveSource; part: "release" | "day" | "history" | "decisions"; key?: string };

function logFailedRead({ source, ...read }: FailedRead, error: unknown): void {
  const message = error instanceof Error ? error.message : String(error);
  console.error(JSON.stringify({ level: "error", source: "snapshot", event: "curve_source_unavailable", curveSource: source, ...read, error: message }));
}

/**
 * Read a table, or log the failure and give null. A cached function has to call it inside itself:
 * in production, an error that leaves a cached function loses its message. Only the read belongs in here, so that a mistake in a calculation still shows.
 */
async function readOrNull<Value>(read: () => Promise<Value>, about: FailedRead): Promise<Value | null> {
  try {
    return await read();
  } catch (error) {
    logFailedRead(about, error);
    return null;
  }
}

async function currentCurvePath(): Promise<string> {
  "use cache";
  cacheLife("snapshot");
  const path = await getLatestManifestPath();
  // An error keeps the previous release in its place while the cache still has it.
  if (!(await prepareRelease(path))) throw new Error(`The curve page of ${path} could not be read.`);
  return path;
}

/**
 * Read what the page of a source opens with, in both views and on each curve, and say whether it can open.
 * The answers stay in their own cache entries. A read that failed is logged and does not stop the others.
 */
async function prepareSource(manifestPath: string, source: CurveSource, days: string[]): Promise<boolean> {
  const pages = openingPages(days);
  const names = [...new Set(pages.flatMap(({ all }) => all))];
  const known = new Map<string, CurveDay>();
  for (const name of names) {
    const day = await getCurveDayAt(manifestPath, source, name);
    if (day) known.set(name, day);
  }
  // Without its last day the page has nothing to open on, whatever its histories say.
  if (!known.has(days[days.length - 1])) return false;
  const unreadable = new Set<CurveName>();
  for (const curve of CURVE_NAMES) {
    for (const key of openingKeys(pages, known, curve)) {
      if ((await getCurveHistoryAt(manifestPath, source, curve, key)) === null) unreadable.add(curve);
    }
  }
  return known.size === names.length && !unreadable.has("nominal");
}

/** The bonds or contracts whose history the opening pages show on a curve. Most often it is the same one in all of them. */
function openingKeys(pages: PageDays[], known: Map<string, CurveDay>, curve: CurveName): Set<string> {
  const chosen = pages.flatMap(({ compared }) => {
    const days = compared.flatMap((name) => known.get(name) ?? []);
    return chosenPoint(pointsOfEveryDay(curveOnDays(days, curve).map(({ points }) => points)), "") ?? [];
  });
  return new Set(chosen.map(({ key }) => key));
}

/** Read the Copom decisions, which the page draws in both sources, and say whether they could be read. */
async function prepareDecisions(manifestPath: string): Promise<boolean> {
  const decisions = await readOrNull(() => getCopomDecisionsAt(manifestPath), { manifestPath, part: "decisions" });
  return decisions !== null;
}

/**
 * Read a release for its first visitors, and say whether it can take the place of the previous one: the page has to open on its first source.
 * There is one read at a time, because visitors share the turns of the requests to the store and must not find several of these before theirs.
 * A source that the release does not carry costs nothing, and a release without any curve is still a good one.
 */
async function prepareRelease(manifestPath: string): Promise<boolean> {
  const releases = await getCurveReleasesAt(manifestPath);
  const hasDecisions = await prepareDecisions(manifestPath);
  const ready = new Set<CurveSource>();
  for (const source of CURVE_SOURCES) {
    const { days } = releases[source];
    if (days.length && (await prepareSource(manifestPath, source, days))) ready.add(source);
  }
  const opening = openingSource(releases);
  // A source that comes first and could not be read has no days. Without this, the page would quietly open on the next one.
  const isFirstUnread = CURVE_SOURCES.slice(0, CURVE_SOURCES.indexOf(opening)).some((source) => releases[source].hasFailed);
  const isWithoutCurves = Object.values(releases).every(({ days, hasFailed }) => !days.length && !hasFailed);
  return isWithoutCurves || (hasDecisions && ready.has(opening) && !isFirstUnread);
}

/**
 * The current release. When a new one arrives, what the page opens with is read in the background before it takes the place of the previous one.
 * The warm-up visits the page when the server starts, and then at intervals, so that a new release is noticed and read without a visitor.
 */
export async function getCurveReleasePath(): Promise<string> {
  await connection();
  try {
    return await currentCurvePath();
  } catch {
    // The error arrives only when the cache has no previous release to give, as after a restart. What failed is already in the log.
    // The page then opens on the latest release, and shows what it can of it.
    return getLatestManifestPath();
  }
}

/** The days and slopes of every source. One that cannot be read counts as empty, so that a bad row in one never takes the other off the page. */
export async function getCurveReleasesAt(manifestPath: string): Promise<Record<CurveSource, CurveSourceRelease>> {
  return { di: await getCurveReleaseAt(manifestPath, "di"), tesouro: await getCurveReleaseAt(manifestPath, "tesouro") };
}

function termsByDay(terms: DatedTerm[]): CurveDay[] {
  const days = new Map<string, CurveDay>();
  for (const { day, ...term } of terms) {
    const known = days.get(day) ?? { day, instruments: [], terms: [] };
    known.terms.push(term);
    days.set(day, known);
  }
  return [...days.values()].sort((first, second) => first.day.localeCompare(second.day));
}

/** Cache the days and the slopes of one source. A release without its tables has no day. */
export async function getCurveReleaseAt(manifestPath: string, source: CurveSource): Promise<CurveSourceRelease> {
  "use cache";
  cacheLife("max");
  const terms = await readOrNull(() => readPublishedTable(manifestPath, CURVE_TABLES[source].terms), { manifestPath, source, part: "release" });
  if (terms === null) {
    cacheLife(FAILED_READ_LIFE);
    return { ...NO_DAYS, hasFailed: true };
  }
  const days = termsByDay(terms);
  const slopes = Object.fromEntries(SLOPE_NAMES.map((name) => [name, days.map((day) => slopeOn(day, name))])) as CurveRelease["slopes"];
  const daysWithoutReal = days.filter(({ terms }) => terms.every(({ real }) => real === null)).length;
  return { days: days.map(({ day }) => day), slopes, daysWithoutReal, hasFailed: false };
}

/** Cache one day of one source, or null when it could not be read. The caller asks only for days that the release lists. */
export async function getCurveDayAt(manifestPath: string, source: CurveSource, day: string): Promise<CurveDay | null> {
  "use cache";
  cacheLife("max");
  const tables = CURVE_TABLES[source];
  const filter = { column: "trade_date", value: new Date(day) } as const;
  const readTables = () => Promise.all([readPublishedTable(manifestPath, tables.terms, filter), readPublishedTable(manifestPath, tables.instruments, filter)]);
  const rows = await readOrNull(readTables, { manifestPath, source, part: "day", key: day });
  if (rows === null) {
    cacheLife(FAILED_READ_LIFE);
    return null;
  }
  const [terms, instruments] = rows;
  return { day, terms: terms.sort((first, second) => first.years - second.years), instruments };
}

/**
 * The history of one bond or contract on a curve, in the order of the days, or null when it could not be read.
 * The rates of a bond come from its own history, the cache entry that the bond pages share. The background warm-up fills it one bond at a time,
 * so a bond it has not reached yet is read on the first visit.
 */
export async function getCurveHistoryAt(manifestPath: string, source: CurveSource, curve: CurveName, key: string): Promise<InstrumentDay[] | null> {
  if (source !== "tesouro" || curve === "implied") return getInstrumentHistoryAt(manifestPath, source, key);
  // This entry is cached elsewhere, so in production its error arrives without a message. Next logs the original beside it.
  const packed = await readOrNull(() => getTreasuryHistoryAt(manifestPath, key), { manifestPath, source, part: "history", key });
  if (packed === null) return null;
  return treasuryHistory(packed, key).quotes.flatMap(({ date, yield: rate }): InstrumentDay[] => (rate === null ? [] : [[date, rate, null, null]]));
}

/** Cache the rows of one bond or contract in the table by day, or null when they could not be read. */
async function getInstrumentHistoryAt(manifestPath: string, source: CurveSource, key: string): Promise<InstrumentDay[] | null> {
  "use cache";
  cacheLife("max");
  const { instruments, keyColumn } = CURVE_TABLES[source];
  const rows = await readOrNull(() => readPublishedTable(manifestPath, instruments, { column: keyColumn, value: key }), { manifestPath, source, part: "history", key });
  if (rows === null) {
    cacheLife(FAILED_READ_LIFE);
    return null;
  }
  return rows.map(({ day, rate, impliedInflation, contracts }): InstrumentDay => [day, rate, impliedInflation, contracts]).sort(([first], [second]) => first.localeCompare(second));
}
