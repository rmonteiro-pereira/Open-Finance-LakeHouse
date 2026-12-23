/*
 * Usage: taskset -c 0 bun measure-curve-day.mjs RELEASE_DIRECTORY [di|tesouro] [DAYS]
 *
 * Measures the first visit to a day of the curve page from a local release, in each view and with the history of each curve.
 * A visit reads what the page reads: the days it compares together with the Copom decisions, and then the history of one maturity.
 * None of these answers is cached. The manifest and the footers of the files are kept, as the server keeps them, so only the first visit reads them.
 * It reads through the site's own readers and their request limiter. The days and slopes of the release are read once before,
 * as the server does when the release arrives.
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
const { getCopomDecisionsAt } = await import("../../server/copom-decisions");
const { chosenPoint, CURVE_VIEWS } = await import("../domain/curve-query");
const { CURVE_NAMES, curvePoints } = await import("../domain/rate-curve");
const { publishedDayBefore } = await import("../domain/rate-page-query");

/** The calendar days back that each view reads. Both need the first three for the figures and the slopes. In the worst case the reader also pins four other days. */
const DISTANCES = { three: [1, 30, 365], many: [1, 30, 365, 7, 90, 180, 270] };

async function firstVisit(manifestPath, days, { day, view, curve }) {
  release.requests.length = 0;
  const started = performance.now();
  const visited = [day, ...DISTANCES[view].flatMap((distance) => publishedDayBefore(day, distance, days) ?? [])];
  const [read] = await Promise.all([Promise.all([...new Set(visited)].map((visitedDay) => getCurveDayAt(manifestPath, source, visitedDay))), getCopomDecisionsAt(manifestPath)]);
  if (read.includes(null)) throw new Error(`${day} or a day it compares with could not be read`);
  const chosen = chosenPoint(curvePoints(read[0])[curve], "");
  const history = chosen ? await getCurveHistoryAt(manifestPath, source, curve, chosen.key) : [];
  if (history === null) throw new Error(`The history of ${chosen.key} could not be read`);
  const milliseconds = Math.round(performance.now() - started);
  return { view, curve, day, milliseconds, hasHistory: Boolean(chosen), requests: release.requests.length, bytes: release.requests.reduce((total, { bytes }) => total + bytes, 0) };
}

/** Days spread over the whole release, the oldest first. */
function sampleDays(days) {
  const count = Math.min(Number(dayCount), days.length);
  return Array.from({ length: count }, (_, index) => days[Math.floor((index * (days.length - 1)) / Math.max(1, count - 1))]);
}

/** The slowest visit of each view and curve, with how many of its days had a history to read. */
function slowestVisits(visits) {
  const groups = Map.groupBy(visits, ({ view, curve }) => `${view} ${curve}`);
  return [...groups.values()].map((group) => {
    const { view, curve, day, milliseconds, requests, bytes } = group.reduce((worst, visit) => (visit.milliseconds > worst.milliseconds ? visit : worst));
    return { view, curve, day, milliseconds, requests, bytes, histories: `${group.filter(({ hasHistory }) => hasHistory).length} of ${group.length}` };
  });
}

try {
  const manifestPath = await getLatestManifestPath();
  const { days } = await getCurveReleaseAt(manifestPath, source);
  if (!days.length) throw new Error(`The release has no readable day of ${source}`);
  const visits = [];
  for (const view of CURVE_VIEWS) {
    for (const curve of CURVE_NAMES) {
      for (const day of sampleDays(days)) visits.push(await firstVisit(manifestPath, days, { day, view, curve }));
    }
  }
  console.log("The first visit, which also reads the manifest and the footers:", visits[0].milliseconds, "ms");
  console.table(slowestVisits(visits));
  const worst = Math.max(...visits.map(({ milliseconds }) => milliseconds));
  if (worst > LIMIT_IN_MILLISECONDS) {
    console.error(`A first visit takes ${worst} ms, over the limit of ${LIMIT_IN_MILLISECONDS}. The day has to be prepared beforehand.`);
    process.exitCode = 1;
  }
} finally {
  release.stop();
}
