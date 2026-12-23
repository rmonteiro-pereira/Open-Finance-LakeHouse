/*
 * Lets a script measure what a visitor waits for when a local release is new, was prepared or is about to be replaced.
 * The same files under another address are another release, of which the readers of the site know nothing.
 * Import `kept-reads.mjs` before the server modules, and `SNAPSHOT_URL` is set here, so call this before importing them too.
 */
import { serveRelease } from "./release-server.mjs";

export const LIMIT_IN_MILLISECONDS = 2000;

export function serveVersions(directory) {
  let version = 0;
  const asVersion = (path) => `${path}?version=${version}`;
  const server = serveRelease(directory, {
    changeLatest: ({ manifest }) => ({ manifest: asVersion(manifest) }),
    changeManifest: (manifest) => ({ ...manifest, marts: manifest.marts.map((mart) => ({ ...mart, path: asVersion(mart.path) })) }),
  });
  process.env.SNAPSHOT_URL = server.url;
  return {
    publishNext: () => void version++,
    /** Say how long some reads took and how many requests started meanwhile. */
    async measure(read) {
      const requestsBefore = server.requests.length;
      const started = performance.now();
      await read();
      return { milliseconds: Math.round(performance.now() - started), requests: server.requests.length - requestsBefore };
    },
    stop: server.stop,
  };
}

/** The slowest of some visits, made one after the other. */
export async function slowest(visits) {
  let worst = { milliseconds: 0, requests: 0 };
  for (const makeVisit of visits) {
    const cost = await makeVisit();
    if (cost.milliseconds >= worst.milliseconds) worst = cost;
  }
  return worst;
}

/** Days spread over the whole release, the oldest first, without the last one. */
export function oldDays(days, limit) {
  const count = Math.min(limit, days.length - 1);
  return Array.from({ length: count }, (_, index) => days[Math.floor((index * (days.length - 2)) / Math.max(1, count - 1))]);
}

/** Print the cost of each situation, and fail when one is over the limit. */
export function reportSituations(situations) {
  console.table(situations);
  const tooSlow = Object.entries(situations).filter(([, { milliseconds }]) => milliseconds > LIMIT_IN_MILLISECONDS);
  for (const [situation, { milliseconds }] of tooSlow) console.error(`${situation}: ${milliseconds} ms, over the limit of ${LIMIT_IN_MILLISECONDS}.`);
  if (tooSlow.length) process.exitCode = 1;
}
