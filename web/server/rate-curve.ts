// The interest rate curves of each source, for the curve page. Every read names one immutable release.
import { cacheLife } from "next/cache";
import { connection } from "next/server";
import type { InstrumentDay } from "../cruzeiro/domain/curve-history";
import { SLOPE_NAMES, slopeOn, type SlopeName } from "../cruzeiro/domain/curve-slope";
import { CURVE_SOURCES, type CurveDay, type CurveName, type CurveSource } from "../cruzeiro/domain/rate-curve";
import { CURVE_TABLES, type DatedTerm } from "../cruzeiro/domain/rate-curve-rows";
import { getLatestManifestPath, readPublishedTable } from "./snapshot";
import { getTreasuryHistoryAt, treasuryHistory } from "./treasury-prices";

/** The published days of a source, the slopes of its curve on each of them, and on how many the real curve is missing. */
export type CurveRelease = { days: string[]; slopes: Record<SlopeName, (number | null)[]>; daysWithoutReal: number };

async function currentCurvePath(): Promise<string> {
  "use cache";
  cacheLife("snapshot");
  const path = await getLatestManifestPath();
  await getCurveReleasesAt(path);
  return path;
}

/**
 * The current release. When a new one arrives, its days and slopes are read in the background before it takes the place of the previous one.
 * The start-up warm-up does not visit this page, so after a start the first visitor waits for that read.
 */
export async function getCurveReleasePath(): Promise<string> {
  await connection();
  return currentCurvePath();
}

/** What is known of a source in a release. `hasFailed` tells a table that could not be read from one that the release does not carry. */
export type CurveSourceRelease = CurveRelease & { hasFailed: boolean };
const NO_DAYS: CurveRelease = { days: [], slopes: { "1-2": [], "2-5": [], "5-10": [] }, daysWithoutReal: 0 };

async function readCurveSource(manifestPath: string, source: CurveSource): Promise<CurveSourceRelease> {
  try {
    return { ...(await getCurveReleaseAt(manifestPath, source)), hasFailed: false };
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error);
    console.error(JSON.stringify({ level: "error", source: "snapshot", event: "curve_source_unavailable", curveSource: source, manifestPath, error: message }));
    return { ...NO_DAYS, hasFailed: true };
  }
}

/** The days and slopes of every source. One that cannot be read counts as empty, so that a bad row in one never takes the other off the page. The next request tries it again. */
export async function getCurveReleasesAt(manifestPath: string): Promise<Record<CurveSource, CurveSourceRelease>> {
  const releases = await Promise.all(CURVE_SOURCES.map(async (source) => [source, await readCurveSource(manifestPath, source)] as const));
  return Object.fromEntries(releases) as Record<CurveSource, CurveSourceRelease>;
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
export async function getCurveReleaseAt(manifestPath: string, source: CurveSource): Promise<CurveRelease> {
  "use cache";
  cacheLife("max");
  const days = termsByDay(await readPublishedTable(manifestPath, CURVE_TABLES[source].terms));
  const slopes = Object.fromEntries(SLOPE_NAMES.map((name) => [name, days.map((day) => slopeOn(day, name))])) as CurveRelease["slopes"];
  const daysWithoutReal = days.filter(({ terms }) => terms.every(({ real }) => real === null)).length;
  return { days: days.map(({ day }) => day), slopes, daysWithoutReal };
}

/** Cache one day of one source. The caller asks only for days that the release lists. */
export async function getCurveDayAt(manifestPath: string, source: CurveSource, day: string): Promise<CurveDay> {
  "use cache";
  cacheLife("max");
  const tables = CURVE_TABLES[source];
  const filter = { column: "trade_date", value: new Date(day) } as const;
  const [terms, instruments] = await Promise.all([readPublishedTable(manifestPath, tables.terms, filter), readPublishedTable(manifestPath, tables.instruments, filter)]);
  return { day, terms: terms.sort((first, second) => first.years - second.years), instruments };
}

/**
 * The history of one bond or contract on a curve, in the order of the days.
 * The rates of a bond come from its own history, the cache entry that the bond pages share. The background warm-up fills it one bond at a time,
 * so a bond it has not reached yet is read on the first visit.
 */
export async function getCurveHistoryAt(manifestPath: string, source: CurveSource, curve: CurveName, key: string): Promise<InstrumentDay[]> {
  if (source !== "tesouro" || curve === "implied") return getInstrumentHistoryAt(manifestPath, source, key);
  const { quotes } = treasuryHistory(await getTreasuryHistoryAt(manifestPath, key), key);
  return quotes.flatMap(({ date, yield: rate }): InstrumentDay[] => (rate === null ? [] : [[date, rate, null, null]]));
}

/** Cache the rows of one bond or contract in the table by day. */
async function getInstrumentHistoryAt(manifestPath: string, source: CurveSource, key: string): Promise<InstrumentDay[]> {
  "use cache";
  cacheLife("max");
  const { instruments, keyColumn } = CURVE_TABLES[source];
  const rows = await readPublishedTable(manifestPath, instruments, { column: keyColumn, value: key });
  return rows.map(({ day, rate, impliedInflation, contracts }): InstrumentDay => [day, rate, impliedInflation, contracts]).sort(([first], [second]) => first.localeCompare(second));
}
