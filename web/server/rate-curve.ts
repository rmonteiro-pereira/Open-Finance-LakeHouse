// The interest rate curves of each source, for the curve page. Every read names one immutable release.
import { cacheLife } from "next/cache";
import { connection } from "next/server";
import { SLOPE_NAMES, slopeOn, type SlopeName } from "../cruzeiro/domain/curve-slope";
import type { CurveDay } from "../cruzeiro/domain/rate-curve";
import { CURVE_SOURCES, CURVE_TABLES, type CurveSource, type DatedTerm } from "../cruzeiro/domain/rate-curve-rows";
import { getLatestManifestPath, readPublishedTable } from "./snapshot";

/** The published days of a source and the slopes of its curve on each of them. */
export type CurveRelease = { days: string[]; slopes: Record<SlopeName, (number | null)[]> };

/** One bond or contract on the days it was quoted: day, rate and implied inflation at its maturity. */
export type InstrumentDay = [day: string, rate: number, impliedInflation: number | null];

async function currentCurvePath(): Promise<string> {
  "use cache";
  cacheLife("snapshot");
  const path = await getLatestManifestPath();
  await Promise.all(CURVE_SOURCES.map((source) => getCurveReleaseAt(path, source)));
  return path;
}

/** The current release, whose days and slopes are read before it takes the place of the previous one. */
export async function getCurveReleasePath(): Promise<string> {
  await connection();
  return currentCurvePath();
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
  return { days: days.map(({ day }) => day), slopes };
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

/** Cache the whole history of one bond or contract, in the order of the days. */
export async function getCurveHistoryAt(manifestPath: string, source: CurveSource, key: string): Promise<InstrumentDay[]> {
  "use cache";
  cacheLife("max");
  const { instruments, keyColumn } = CURVE_TABLES[source];
  const rows = await readPublishedTable(manifestPath, instruments, { column: keyColumn, value: key });
  return rows.map(({ day, rate, impliedInflation }): InstrumentDay => [day, rate, impliedInflation]).sort(([first], [second]) => first.localeCompare(second));
}
