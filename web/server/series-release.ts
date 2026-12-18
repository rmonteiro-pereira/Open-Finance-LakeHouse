// The series the Cruzeiro pages show, prepared once per release.
// A published release never changes, so the work of parsing its observations and decorating every series is cached under its manifest path.
// A request only decodes that result. Raw reads live in snapshot.ts; prices follow the same pattern in stock-prices.ts.
import { cacheLife } from "next/cache";
import { connection } from "next/server";
import { prepareSeries, type DisplaySeries } from "../cruzeiro/domain/series";
import { packSeries, unpackSeries, type StoredSeries } from "../cruzeiro/domain/series-storage";
import { findOpenRealInterest, getLatestManifestPath, readRealInterest, readReleaseObservations } from "./snapshot";

/** The current release as the pages show it: every public series prepared for display, with the two facts of the manifest the pages print. */
export type PreparedRelease = { runId: string; generatedAt: string; series: DisplaySeries[] };

/**
 * The public release the Cruzeiro pages draw from, read when a page is asked for and never while the image is built.
 * The address is only known at run time, and a page rendered at build time would keep old data.
 */
export async function getPreparedRelease(): Promise<PreparedRelease> {
  await connection();
  const stored = await readPreparedRelease(await readLatestManifestPath());
  return { ...stored, series: stored.series.map(unpackSeries) };
}

/** What the cache holds for one release: the series with their observations packed as strings, so a request does not decode them all. */
type StoredRelease = { runId: string; generatedAt: string; series: StoredSeries[] };

/** Where the current release lives. Reading it also prepares that release, so a new release is loaded in the background while the old path keeps being served. */
async function readLatestManifestPath(): Promise<string> {
  "use cache";
  cacheLife("snapshot");

  const manifestPath = await getLatestManifestPath();
  await readPreparedRelease(manifestPath);
  return manifestPath;
}

function logRealInterestUnavailable(manifestPath: string, error: unknown): void {
  const message = error instanceof Error ? error.message : String(error);
  console.warn(JSON.stringify({ level: "warn", source: "snapshot", event: "real_interest_unavailable", manifestPath, error: message }));
}

/**
 * One release prepared for display, kept until it expires and keyed by the manifest path.
 * The optional real-interest table is read here, not cached on its own: when it fails the release is shown without it,
 * and the entry is renewed on the snapshot period so the table is asked for again instead of being missing for the whole release.
 */
async function readPreparedRelease(manifestPath: string): Promise<StoredRelease> {
  "use cache";
  cacheLife("max");

  const release = await readReleaseObservations(manifestPath);
  const realInterest = findOpenRealInterest(release.manifest);
  let realRows: Record<string, unknown>[] | undefined;
  if (realInterest) {
    try {
      realRows = await readRealInterest(realInterest);
    } catch (error) {
      logRealInterestUnavailable(manifestPath, error);
      cacheLife("snapshot");
    }
  }
  const series = prepareSeries({ ...release, tables: realRows ? { mart_real_interest: realRows } : {} });
  return { runId: release.manifest.run_id, generatedAt: release.manifest.generated_at, series: series.map(packSeries) };
}
