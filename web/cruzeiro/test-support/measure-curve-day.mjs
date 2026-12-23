/*
 * Usage: taskset -c 0 bun measure-curve-day.mjs RELEASE_DIRECTORY [di|tesouro] [DAYS]
 *
 * Measures what the first visitor to a view of the curve page waits for, from a local release, in five situations:
 * - unprepared: a release whose days and slopes are known, and nothing else. It is what a visit cost without the preparation;
 * - prepared: the last day of a release after its preparation;
 * - old days: an old day of a prepared release, with every day it compares and four pinned ones also asked for the first time;
 * - during: the same, while the next release is being prepared;
 * - restart: nothing is known. The start-up warm-up reads the page before the server says that it is ready, so a visitor seldom meets this.
 * A visit reads what the page reads: its days together with the Copom decisions, and then the history of one maturity.
 * The reads go through the site's own readers and their request limiter, and `kept-reads.mjs` stands in for the cache of Next.
 * The network of the cluster and the drawing of the page are not here: measure them with a built page.
 */
import { mock } from "bun:test";
import { expire, forgetEverything } from "./kept-reads.mjs";
import { oldDays, reportSituations, serveVersions, slowest } from "./versioned-release.mjs";

mock.module("next/cache", () => ({ cacheLife() {} }));
mock.module("next/server", () => ({ connection: async () => {} }));

const [directory, source = "di", dayCount = "6"] = process.argv.slice(2);
if (!directory) throw new Error("Usage: bun measure-curve-day.mjs RELEASE_DIRECTORY [di|tesouro] [DAYS]");
const versions = serveVersions(directory);
const { getLatestManifestPath } = await import("../../server/snapshot");
const { getCurveDayAt, getCurveHistoryAt, getCurveReleaseAt, getCurveReleasePath } = await import("../../server/rate-curve");
const { getCopomDecisionsAt } = await import("../../server/copom-decisions");
const { chosenPoint, CURVE_VIEWS } = await import("../domain/curve-query");
const { CURVE_NAMES, curvePoints } = await import("../domain/rate-curve");
const { publishedDayBefore } = await import("../domain/rate-page-query");

/** The calendar days back that each view reads. Both need the first three for the figures and the slopes. */
const DISTANCES = { three: [1, 30, 365], many: [1, 7, 30, 365] };
/** The heaviest page that a reader can ask for compares by none of the distances and has four other days pinned. */
const PINNED_DISTANCES = [1, 30, 365, 60, 90, 180, 270];

function publishNext() {
  versions.publishNext();
  // Next would give the previous release until this one is ready. Here the preparation itself is what has to be waited for.
  expire("currentCurvePath");
}

/** Make the reads of one page. */
async function readPage(manifestPath, days, { day, distances, curve }) {
  const visited = [day, ...distances.flatMap((distance) => publishedDayBefore(day, distance, days) ?? [])];
  const [read] = await Promise.all([Promise.all([...new Set(visited)].map((visitedDay) => getCurveDayAt(manifestPath, source, visitedDay))), getCopomDecisionsAt(manifestPath)]);
  if (read.includes(null)) throw new Error(`${day} or a day it compares with could not be read`);
  const chosen = chosenPoint(curvePoints(read[0])[curve], "");
  const history = chosen ? await getCurveHistoryAt(manifestPath, source, curve, chosen.key) : [];
  if (history === null) throw new Error(`The history of ${chosen.key} could not be read`);
}

const visit = (manifestPath, days, view) => versions.measure(() => readPage(manifestPath, days, view));

/** A release after its preparation. */
async function prepared() {
  publishNext();
  const manifestPath = await getCurveReleasePath();
  const { days } = await getCurveReleaseAt(manifestPath, source);
  return { manifestPath, days };
}

async function unpreparedVisit(options) {
  versions.publishNext();
  const manifestPath = await getLatestManifestPath();
  const { days } = await getCurveReleaseAt(manifestPath, source);
  return visit(manifestPath, days, { day: days.at(-1), ...options });
}

async function preparedVisit(options) {
  const { manifestPath, days } = await prepared();
  return visit(manifestPath, days, { day: days.at(-1), ...options });
}

/** Each visit has a prepared release of its own, so that no day was asked for before. */
async function oldDayVisit(day, curve) {
  const { manifestPath, days } = await prepared();
  return visit(manifestPath, days, { day, distances: PINNED_DISTANCES, curve });
}

/** The same visit, some time after the preparation of the next release began. */
async function visitDuringPreparation(day, curve, delay) {
  const { manifestPath, days } = await prepared();
  publishNext();
  const preparation = getCurveReleasePath();
  await new Promise((resolve) => setTimeout(resolve, delay));
  const { milliseconds } = await visit(manifestPath, days, { day, distances: PINNED_DISTANCES, curve });
  await preparation;
  return { milliseconds, requests: "shared" };
}

async function visitAfterRestart(options) {
  versions.publishNext();
  forgetEverything();
  return versions.measure(async () => {
    const manifestPath = await getCurveReleasePath();
    const { days } = await getCurveReleaseAt(manifestPath, source);
    await readPage(manifestPath, days, { day: days.at(-1), ...options });
  });
}

async function preparation() {
  publishNext();
  return versions.measure(getCurveReleasePath);
}

try {
  const results = {};
  const { days } = await prepared();
  if (!days.length) throw new Error(`The release has no readable day of ${source}`);
  console.log("The preparation of a release:", await slowest([preparation, preparation, preparation]));
  for (const view of CURVE_VIEWS) {
    const everyCurve = (makeVisit) => slowest(CURVE_NAMES.map((curve) => () => makeVisit({ distances: DISTANCES[view], curve })));
    results[`unprepared, ${view}`] = await everyCurve(unpreparedVisit);
    results[`prepared, ${view}`] = await everyCurve(preparedVisit);
    results[`restart, ${view}`] = await everyCurve(visitAfterRestart);
  }
  const pinnedVisits = oldDays(days, Number(dayCount)).flatMap((day) => CURVE_NAMES.map((curve) => [day, curve]));
  results["unprepared, four pinned"] = await slowest(CURVE_NAMES.map((curve) => () => unpreparedVisit({ distances: PINNED_DISTANCES, curve })));
  results["old days, four pinned"] = await slowest(
    pinnedVisits.map(
      ([day, curve]) =>
        () =>
          oldDayVisit(day, curve),
    ),
  );
  results["during, four pinned"] = await slowest(
    pinnedVisits.map(
      ([day, curve], index) =>
        () =>
          visitDuringPreparation(day, curve, (index % 6) * 150),
    ),
  );
  reportSituations(results);
} finally {
  versions.stop();
}
