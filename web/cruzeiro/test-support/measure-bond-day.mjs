/*
 * Usage: taskset -c 0 bun measure-bond-day.mjs RELEASE_DIRECTORY [DAYS]
 *
 * Measures the first visit to a day: the two days that the bonds page reads, with nothing cached, from a local release.
 * It reads through the site's own reader and its request limiter, with and without the slice in the order of the days.
 * The network of the cluster and the drawing of the page are not here: measure them with the first request to a built page.
 */
import { mock } from "bun:test";
import { serveRelease } from "./release-server.mjs";

mock.module("next/cache", () => ({ cacheLife() {} }));
const LIMIT_IN_MILLISECONDS = 2000;
const COMPARED_DAYS_BACK = 21;
const DAY_SLICE = "mart_yield_curve_by_day";

const [directory, dayCount = "12"] = process.argv.slice(2);
if (!directory) throw new Error("Usage: bun measure-bond-day.mjs RELEASE_DIRECTORY [DAYS]");
let hidesDaySlice = false;

function changeManifest(manifest) {
  return hidesDaySlice ? { ...manifest, marts: manifest.marts.filter((mart) => mart.name !== DAY_SLICE) } : manifest;
}
const release = serveRelease(directory, { changeManifest });
process.env.SNAPSHOT_URL = release.url;
const { getLatestManifestPath, readTreasuryDay, readTreasurySummary } = await import("../../server/snapshot");

/** Days spread over the whole release, the oldest first. */
function sampleDays(days) {
  const count = Math.min(Number(dayCount), days.length);
  return Array.from({ length: count }, (_, index) => Math.floor((index * (days.length - 1)) / Math.max(1, count - 1)));
}

async function firstVisit(manifestPath, days, index) {
  release.requests.length = 0;
  const started = performance.now();
  const visited = [days[index], days[Math.max(0, index - COMPARED_DAYS_BACK)]];
  const [shown] = await Promise.all(visited.map((day) => readTreasuryDay(manifestPath, day)));
  if (!shown.quotes.length) throw new Error(`${days[index]} has no quotes`);
  const milliseconds = performance.now() - started;
  return { milliseconds, requests: release.requests.length, bytes: release.requests.reduce((total, { bytes }) => total + bytes, 0) };
}

/** The middle and the worst of the visits. */
function summary(visits) {
  const ordered = (name) => visits.map((visit) => visit[name]).sort((first, second) => first - second);
  const middle = (name) => Math.round(ordered(name)[Math.floor(visits.length / 2)]);
  const worst = (name) => Math.round(ordered(name).at(-1));
  return { "ms, middle": middle("milliseconds"), "ms, worst": worst("milliseconds"), "requests, worst": worst("requests"), "bytes, middle": middle("bytes"), "bytes, worst": worst("bytes") };
}

try {
  const manifestPath = await getLatestManifestPath();
  const { quoteDays } = await readTreasurySummary(manifestPath);
  const results = {};
  for (const hidden of [false, true]) {
    hidesDaySlice = hidden;
    const visits = [];
    for (const index of sampleDays(quoteDays)) visits.push(await firstVisit(manifestPath, quoteDays, index));
    results[hidden ? "without the day slice" : "with the day slice"] = summary(visits);
  }
  console.table(results);
  if (results["with the day slice"]["ms, worst"] > LIMIT_IN_MILLISECONDS) {
    console.error(`A first visit takes over ${LIMIT_IN_MILLISECONDS} ms. The day has to be prepared beforehand.`);
    process.exitCode = 1;
  }
} finally {
  release.stop();
}
