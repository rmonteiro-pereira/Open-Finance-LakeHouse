// The readers of the curve ask only for the tables they may show, and an older release has no curve.
import { expect, mock } from "bun:test";

mock.module("next/cache", () => ({ cacheLife() {} }));
mock.module("next/server", () => ({ connection: async () => {} }));
const day = new Date("2026-12-18");
const rowsByFile = {
  "/terms.parquet": [2, 5].map((years) => ({ trade_date: day, term_years: years, term_date: new Date("2031-12-19"), nominal_rate: 13 + years / 10, real_rate: 7.5, implied_inflation: 5.5 })),
  "/bonds.parquet": [
    { trade_date: day, bond_key: "LTN:2028-01-01", maturity: new Date("2028-01-01"), rate: 13.5, drawn_on_curve: "nominal", implied_inflation: 5.4, forward_rate: 13.5 },
    { trade_date: day, bond_key: "LFT:2031-03-01", maturity: new Date("2031-03-01"), rate: 0.1, drawn_on_curve: null, implied_inflation: null, forward_rate: null },
  ],
};
const contractRow = {
  trade_date: day,
  symbol: "DI1F29",
  expiry: new Date("2029-01-02"),
  rate: 21.5,
  contracts_traded: 34567n,
  drawn_on_curve: "nominal",
  implied_inflation: null,
  forward_rate: 21.5,
};
rowsByFile["/contracts.parquet"] = [contractRow];
const asked = [];
/** The size by which the stub of the Parquet reader knows the file with an invalid row. */
const BROKEN_FILE_BYTES = 2;
let paths = [];
let releaseCount = 0;
let footerReads = 0;
/** The columns of a read tell which file it is. */
function fileOf(columns) {
  if (columns.includes("term_years")) return "/terms.parquet";
  return columns.includes("symbol") ? "/contracts.parquet" : "/bonds.parquet";
}
mock.module("hyparquet", () => ({
  parquetMetadataAsync: async () => {
    footerReads++;
    return { row_groups: [] };
  },
  parquetRead() {},
  parquetScan: async ({ columns, pruningFilter }) => {
    asked.push({ columns, pruningFilter });
    const rows = rowsByFile[fileOf(columns)];
    return { ranges: [{ rowStart: 0, rowEnd: rows.length }], readColumn: ({ column }) => rows.map((row) => row[column]) };
  },
  parquetReadObjects: async ({ file, columns }) => {
    const rows = rowsByFile[fileOf(columns)];
    return file.byteLength === BROKEN_FILE_BYTES ? [{ ...rows[0], nominal_rate: "not a rate" }] : rows;
  },
}));
const { readPublishedTable } = await import("../../server/snapshot");
const { CURVE_TABLES } = await import("../domain/rate-curve-rows");
const { getCurveDayAt, getCurveHistoryAt, getCurveReleaseAt, getCurveReleasesAt } = await import("../../server/rate-curve");
const open = { bytes: 1, redistribution: "open", download: true, inputs: ["tesouro_direto"] };
const terms = { ...open, name: "mart_treasury_curve_terms", path: "terms.parquet" };
const bonds = { ...open, name: "mart_treasury_bond_daily", path: "bonds.parquet" };
const slice = { bytes: 1, redistribution: "derived", download: false, inputs: ["b3_deriv_quotes"] };
const futureTerms = { ...slice, name: "mart_rate_futures_curve_terms", path: "future-terms.parquet" };
const contracts = { ...slice, name: "mart_rate_futures_daily", path: "contracts.parquet" };
const originalFetch = globalThis.fetch;
process.env.SNAPSHOT_URL = "http://localhost:8766";

/** Publish a release under a name of its own, because the reader keeps what it knows about one. */
function publish(marts) {
  const manifestPath = `manifest-${++releaseCount}.json`;
  paths = [];
  globalThis.fetch = async (url) => {
    const path = new URL(url).pathname;
    paths.push(path);
    return path === `/${manifestPath}` ? Response.json({ marts, generated_at: "2026-12-19T00:00:00Z" }) : new Response(new ArrayBuffer(path.includes("broken") ? BROKEN_FILE_BYTES : 1));
  };
  return manifestPath;
}

try {
  const release = publish([terms, bonds]);
  expect(await getCurveReleaseAt(release, "tesouro")).toEqual({ days: ["2026-12-18"], slopes: { "1-2": [null], "2-5": [30], "5-10": [null] }, daysWithoutReal: 0 });
  const read = await getCurveDayAt(release, "tesouro", "2026-12-18");
  expect(read.terms.map(({ years, nominal }) => [years, nominal])).toEqual([
    [2, 13.2],
    [5, 13.5],
  ]);
  expect(read.instruments.map(({ key, drawnOn }) => [key, drawnOn])).toEqual([
    ["LTN:2028-01-01", "nominal"],
    ["LFT:2031-03-01", null],
  ]);
  expect(await getCurveHistoryAt(release, "tesouro", "implied", "LTN:2028-01-01")).toEqual([["2026-12-18", 13.5, 5.4, null]]);
  expect(asked.map(({ pruningFilter }) => pruningFilter)).toEqual([{ trade_date: { $eq: day } }, { trade_date: { $eq: day } }, { bond_key: { $eq: "LTN:2028-01-01" } }]);

  // Another day of the same release asks again for neither the manifest nor the footers.
  const requestsSoFar = paths.filter((path) => path === `/${release}`).length;
  const footersSoFar = footerReads;
  await getCurveDayAt(release, "tesouro", "2026-12-17");
  expect([requestsSoFar, footersSoFar]).toEqual([1, 2]);
  expect(paths.filter((path) => path === `/${release}`)).toHaveLength(1);
  expect(footerReads).toBe(footersSoFar);

  // A manifest that could not be read is asked for again.
  const flaky = publish([terms, bonds]);
  const working = globalThis.fetch;
  globalThis.fetch = async () => new Response(null, { status: 404 });
  await expect(readPublishedTable(flaky, CURVE_TABLES.tesouro.terms)).rejects.toThrow("404");
  globalThis.fetch = working;
  expect(await readPublishedTable(flaky, CURVE_TABLES.tesouro.terms)).toHaveLength(2);

  // The futures are read only as the slices released for the screen.
  const futures = publish([futureTerms, contracts]);
  expect((await getCurveReleaseAt(futures, "di")).days).toEqual(["2026-12-18"]);
  expect((await getCurveDayAt(futures, "di", "2026-12-18")).instruments.map(({ key, contracts: traded }) => [key, traded])).toEqual([["DI1F29", 34567]]);
  expect(await getCurveHistoryAt(futures, "di", "nominal", "DI1F29")).toEqual([["2026-12-18", 21.5, null, 34567]]);

  // One invalid row of B3 takes away that source alone, and says so in the log.
  const both = publish([terms, bonds, { ...futureTerms, path: "broken-terms.parquet" }, contracts]);
  const originalError = console.error;
  const logged = [];
  console.error = (line) => logged.push(JSON.parse(line));
  const sources = await getCurveReleasesAt(both);
  console.error = originalError;
  expect(sources.di).toMatchObject({ days: [], hasFailed: true });
  expect(sources.tesouro).toMatchObject({ days: ["2026-12-18"], hasFailed: false });
  expect(logged.map(({ event, curveSource }) => [event, curveSource])).toEqual([["curve_source_unavailable", "di"]]);

  const downloadable = publish([futureTerms, contracts].map((mart) => ({ ...mart, redistribution: "open", download: true })));
  expect((await getCurveReleaseAt(downloadable, "di")).days).toEqual([]);
  expect((await getCurveDayAt(downloadable, "di", "2026-12-18")).instruments).toEqual([]);
  expect(paths).toEqual([`/${downloadable}`]);

  // A release from before the curves, and one where their tables have another licence, ask for no other file.
  for (const marts of [[], [{ ...terms, redistribution: "private" }, { ...bonds, inputs: ["tesouro_direto", "excluded_source"] }]]) {
    const older = publish(marts);
    expect((await getCurveReleaseAt(older, "tesouro")).days).toEqual([]);
    expect((await getCurveDayAt(older, "tesouro", "2026-12-18")).instruments).toEqual([]);
    expect(paths).toEqual([`/${older}`]);
  }
} finally {
  globalThis.fetch = originalFetch;
}
