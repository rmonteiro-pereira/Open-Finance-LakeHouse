/*
 * Usage: taskset -c 0 bun measure-copom-day.mjs RELEASE_DIRECTORY [DAYS]
 *
 * Measures what a visitor of the Copom page waits for, from a local release, in five situations:
 * - unprepared: a new release of which nothing is known. It is what a visit cost without the preparation;
 * - prepared: the last day of a release after its preparation;
 * - old days: an old day of a prepared release, with four other days that nobody asked for either;
 * - during: the same, while the next release is being prepared;
 * - restart: nothing is known. The start-up warm-up reads the page before the server says that it is ready, so a visitor seldom meets this.
 * A visit reads what the page reads: the days it compares beside the effective Selic, and then the histories of its two meetings.
 * It also fails when the tables that the server reads whole have grown too large for that.
 * The network of the cluster and the drawing of the page are not here: measure them with a built page.
 * The effective Selic comes from the observations of every series, so a small local release makes that part look faster than it is.
 */
import { mock } from "bun:test";
import { expire, forgetEverything } from "./kept-reads.mjs";
import { oldDays, reportSituations, serveVersions, slowest } from "./versioned-release.mjs";

mock.module("next/cache", () => ({ cacheLife() {} }));
mock.module("next/server", () => ({ connection: async () => {} }));
/** The tables of the page that grow with each day. The server brings each file whole and keeps it. */
const WHOLE_TABLES = ["mart_copom_survey", "mart_copom_meeting_daily", "mart_copom_option_prices"];
/**
 * The first year of days takes 59 kB in 16,000 rows, and each year adds about as much, so this is the size after four years.
 * A meeting decodes the whole file on each visit, so the time of a visit grows with it. Decoding and checking four years of all three takes about a tenth of a second,
 * still less than two requests to the store. Above it, measure again whether to read the files in ranges or to publish fewer days.
 */
const WHOLE_TABLES_LIMIT_IN_BYTES = 240_000;
/** With the chosen day, five days, the most that the page compares. The second set leads to days that no preparation reads. */
const EVERY_COMPARISON = [7, 30, 91, 365];
const PINNED_DAYS = [45, 60, 120, 200];

const [directory, dayCount = "12"] = process.argv.slice(2);
if (!directory) throw new Error("Usage: bun measure-copom-day.mjs RELEASE_DIRECTORY [DAYS]");
const versions = serveVersions(directory);
const { getLatestManifestPath } = await import("../../server/snapshot");
const { getCopomDayAt, getCopomReleaseAt, getEffectiveSelicAt, getMeetingRecordAt } = await import("../../server/copom-expectations");
const { getCopomReleasePath } = await import("../../server/copom-release");
const { copomSources, meetingsAhead, surveyPublishedBy, yearEndMeeting } = await import("../domain/copom-day");
const { comparedDays } = await import("../domain/rate-page-query");

/** The size of the tables that are read whole, as the manifest gives it. */
async function wholeTablesSize(manifestPath) {
  const { marts } = await (await fetch(new URL(manifestPath, process.env.SNAPSHOT_URL))).json();
  return marts.filter(({ name }) => WHOLE_TABLES.includes(name)).reduce((total, { bytes }) => total + bytes, 0);
}

async function readView(manifestPath, release, day, distances) {
  const sources = copomSources(release);
  const visited = comparedDays(day, distances, [], release.days);
  const read = await Promise.all(visited.map((visitedDay) => getCopomDayAt(manifestPath, visitedDay, surveyPublishedBy(release.surveys, visitedDay)?.day ?? null, sources)));
  if (read.some(({ hasFailed }) => hasFailed)) throw new Error(`${day} or a day it compares with could not be read`);
  const [nextMeeting] = meetingsAhead(read[0]);
  await Promise.all([...new Set([nextMeeting.key, yearEndMeeting(day)])].map((meeting) => getMeetingRecordAt(manifestPath, meeting, sources)));
}

/** Everything that the page reads of a release, in the order it does. Without a day it opens on the last one. */
async function openPage(manifestPath, { day, distances = EVERY_COMPARISON } = {}) {
  const release = await getCopomReleaseAt(manifestPath);
  if (release.hasFailed || !release.days.length || !release.decisions.length) throw new Error("The release has no readable day or decision");
  const readEffectiveSelic = () => (release.tradeDays.length ? getEffectiveSelicAt(manifestPath, release.days[0]) : null);
  const [rates] = await Promise.all([readEffectiveSelic(), readView(manifestPath, release, day ?? release.days.at(-1), distances)]);
  if (rates?.length === 0) throw new Error("The release has no effective Selic");
}

/** Next would give the previous release until this one is ready. Here the preparation itself is what has to be waited for. */
function prepareNext() {
  versions.publishNext();
  expire("currentCopomPath");
  return getCopomReleasePath();
}

async function visitUnprepared() {
  versions.publishNext();
  return versions.measure(async () => openPage(await getLatestManifestPath()));
}

async function visitPrepared(view) {
  const manifestPath = await prepareNext();
  return versions.measure(() => openPage(manifestPath, view));
}

/** The same visit, some time after the preparation of the next release began. */
async function visitDuringPreparation(view, delay) {
  const manifestPath = await prepareNext();
  const preparation = prepareNext();
  await new Promise((resolve) => setTimeout(resolve, delay));
  const { milliseconds } = await versions.measure(() => openPage(manifestPath, view));
  await preparation;
  return { milliseconds, requests: "shared" };
}

async function visitAfterRestart() {
  versions.publishNext();
  forgetEverything();
  return versions.measure(async () => openPage(await getCopomReleasePath()));
}

/** The slowest of three, because one visit is too short to be told from noise. */
const slowestOfThree = (makeVisit) => slowest([makeVisit, makeVisit, makeVisit]);

try {
  const manifestPath = await prepareNext();
  const { days } = await getCopomReleaseAt(manifestPath);
  const oldViews = oldDays(days, Number(dayCount)).map((day) => ({ day, distances: PINNED_DAYS }));
  console.log("The preparation of a release:", await slowestOfThree(() => versions.measure(prepareNext)));
  reportSituations({
    unprepared: await slowestOfThree(visitUnprepared),
    prepared: await slowestOfThree(visitPrepared),
    "old days": await slowest(oldViews.map((view) => () => visitPrepared(view))),
    during: await slowest(oldViews.map((view, index) => () => visitDuringPreparation(view, (index % 6) * 100))),
    restart: await slowestOfThree(visitAfterRestart),
  });
  const wholeSize = await wholeTablesSize(manifestPath);
  console.log(`The tables read whole have ${wholeSize} bytes, of at most ${WHOLE_TABLES_LIMIT_IN_BYTES}.`);
  if (wholeSize > WHOLE_TABLES_LIMIT_IN_BYTES) {
    console.error("The tables have grown too large to be read whole. Measure again whether to read them in ranges.");
    process.exitCode = 1;
  }
} finally {
  versions.stop();
}
