// Reads one day from real files with several row groups. bond_day_files.py writes them with the publisher's own layouts.
import { expect, mock } from "bun:test";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { largeParquet } from "./large-parquet.mjs";
import { serveRelease } from "./release-server.mjs";

mock.module("next/cache", () => ({ cacheLife() {} }));
const FIRST_DAY = "2021-09-13";
const DAY_COUNT = 480;
const BONDS_A_DAY = 60;
const ROWS_IN_A_GROUP = 8192;
const smallFiles = path.join(import.meta.dir, "bond-day-files");
// The rows are those of the small files. Only a large file is read in ranges, and ranges are what this case counts.
const directory = fs.mkdtempSync(path.join(os.tmpdir(), "bond-days-"));
for (const name of fs.readdirSync(smallFiles)) fs.writeFileSync(path.join(directory, name), largeParquet(fs.readFileSync(path.join(smallFiles, name))));
const slice = { redistribution: "derived", download: false, inputs: ["tesouro_direto"] };
const licences = { mart_yield_curve: slice, mart_yield_curve_by_day: slice, mart_treasury_bond_daily: { ...slice, redistribution: "open", download: true } };

function manifestWith(names) {
  const marts = names.map((name) => ({ name, path: `${name}.parquet`, bytes: fs.statSync(path.join(directory, `${name}.parquet`)).size, ...licences[name] }));
  return { generated_at: "2026-12-18T00:00:00Z", marts };
}
let manifest;
const release = serveRelease(directory, { changeManifest: () => manifest });
process.env.SNAPSHOT_URL = release.url;
const { readTreasuryDay } = await import("../../server/snapshot");

/** Read a day and count the requests and bytes of each file. The address names the tables, because the reader keeps the manifest of each address. */
async function costOf(day, names) {
  manifest = manifestWith(names);
  release.requests.length = 0;
  const rows = await readTreasuryDay(`manifest.json?tables=${names.length}`, day);
  const quotes = release.requests.filter(({ path: file }) => file.includes("yield_curve"));
  return { rows, requests: quotes.length, bytes: quotes.reduce((total, { bytes }) => total + bytes, 0), file: quotes[0].path };
}
const dayAt = (index) => new Date(Date.parse(FIRST_DAY) + index * 86_400_000).toISOString().slice(0, 10);
const sorted = (quotes) => quotes.map((quote) => JSON.stringify(quote)).sort();

try {
  const everyTable = Object.keys(licences);
  const withoutDaySlice = everyTable.filter((name) => name !== "mart_yield_curve_by_day");
  // The first group ends inside this day, so its rows are in two groups.
  const splitDay = Math.floor(ROWS_IN_A_GROUP / BONDS_A_DAY);
  // Two requests find the footer, which the first day read leaves for the others. Each row group with the day is one more.
  for (const [index, groups, footerRequests] of [
    [0, 1, 2],
    [splitDay, 2, 0],
    [DAY_COUNT - 1, 1, 0],
  ]) {
    const day = dayAt(index);
    const byDay = await costOf(day, everyTable);
    expect(byDay.file).toBe("/mart_yield_curve_by_day.parquet");
    expect(byDay.rows.quotes).toHaveLength(BONDS_A_DAY);
    expect(byDay.rows.bondDays).toHaveLength(BONDS_A_DAY);
    expect(byDay.rows.quotes.every((quote) => quote.date === day && quote.sell_price === 500 + index)).toBe(true);
    expect(byDay.requests).toBe(footerRequests + groups);

    const byBond = await costOf(day, withoutDaySlice);
    expect(byBond.file).toBe("/mart_yield_curve.parquet");
    expect(sorted(byBond.rows.quotes)).toEqual(sorted(byDay.rows.quotes));
    expect(byBond.requests).toBeGreaterThan(byDay.requests);
  }
} finally {
  release.stop();
  fs.rmSync(directory, { recursive: true });
}
