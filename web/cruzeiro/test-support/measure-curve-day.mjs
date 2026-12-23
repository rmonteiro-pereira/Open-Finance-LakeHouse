/*
 * Usage: taskset -c 0 bun measure-curve-day.mjs RELEASE_DIRECTORY [di|tesouro] [DAYS]
 *
 * Measures the first visit to a day of the curve page: the days it compares and the history of one maturity, from a local release.
 * It reads through the site's own readers and their request limiter. What a release keeps, such as its manifest and footers, is
 * read once before, as the server does when the release arrives.
 * The network of the cluster and the drawing of the page are not here: measure them with the first request to a built page.
 */
import { mock } from "bun:test";
import { serveRelease } from "./release-server.mjs";

mock.module("next/cache", () => ({ cacheLife() {} }));
mock.module("next/server", () => ({ connection: async () => {} }));
const LIMIT_IN_MILLISECONDS = 2000;

const [directory, source = "di", dayCount = "12"] = process.argv.slice(2);
if (!directory) throw new Error("Usage: bun measure-curve-day.mjs RELEASE_DIRECTORY [di|tesouro] [DAYS]");
const release = serveRelease(directory);
process.env.SNAPSHOT_URL = release.url;
const { getLatestManifestPath } = await import("../../server/snapshot");
const { getCurveDayAt, getCurveHistoryAt, getCurveReleaseAt } = await import("../../server/rate-curve");
const { chosenPoint } = await import("../domain/curve-query");
const { curvePoints } = await import("../domain/rate-curve");
const { publishedDayBefore } = await import("../domain/rate-page-query");

async function firstVisit(manifestPath, days, day) {
  release.requests.length = 0;
  const started = performance.now();
  const visited = [day, ...[1, 30, 365].flatMap((distance) => publishedDayBefore(day, distance, days) ?? [])];
  const read = await Promise.all([...new Set(visited)].map((visitedDay) => getCurveDayAt(manifestPath, source, visitedDay)));
  if (read.includes(null)) throw new Error(`${day} or a day it compares with could not be read`);
  const [shown] = read;
  const chosen = chosenPoint(curvePoints(shown).nominal, "");
  if (!chosen) throw new Error(`${day} has no curve`);
  const history = await getCurveHistoryAt(manifestPath, source, "nominal", chosen.key);
  if (history === null) throw new Error(`The history of ${chosen.key} could not be read`);
  const milliseconds = Math.round(performance.now() - started);
  return { day, milliseconds, requests: release.requests.length, bytes: release.requests.reduce((total, { bytes }) => total + bytes, 0) };
}

try {
  const manifestPath = await getLatestManifestPath();
  const { days } = await getCurveReleaseAt(manifestPath, source);
  if (!days.length) throw new Error(`The release has no readable day of ${source}`);
  const count = Math.min(Number(dayCount), days.length);
  const visits = [];
  // Days spread over the whole release, the oldest first.
  for (let index = 0; index < count; index++) visits.push(await firstVisit(manifestPath, days, days[Math.floor((index * (days.length - 1)) / Math.max(1, count - 1))]));
  console.table(visits);
  const worst = Math.max(...visits.map(({ milliseconds }) => milliseconds));
  if (worst > LIMIT_IN_MILLISECONDS) {
    console.error(`A first visit takes ${worst} ms, over the limit of ${LIMIT_IN_MILLISECONDS}. The day has to be prepared beforehand.`);
    process.exitCode = 1;
  }
} finally {
  release.stop();
}
