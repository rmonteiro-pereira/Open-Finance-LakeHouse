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
const asked = [];
let paths = [];
let releaseCount = 0;
/** The columns of a read tell which file it is. */
const fileOf = (columns) => (columns.includes("term_years") ? "/terms.parquet" : "/bonds.parquet");
mock.module("hyparquet", () => ({
  parquetMetadataAsync: async () => ({ row_groups: [] }),
  parquetRead() {},
  parquetScan: async ({ columns, pruningFilter }) => {
    asked.push({ columns, pruningFilter });
    const rows = rowsByFile[fileOf(columns)];
    return { ranges: [{ rowStart: 0, rowEnd: rows.length }], readColumn: ({ column }) => rows.map((row) => row[column]) };
  },
  parquetReadObjects: async ({ columns }) => rowsByFile[fileOf(columns)],
}));
const { getCurveDayAt, getCurveHistoryAt, getCurveReleaseAt } = await import("../../server/rate-curve");
const open = { bytes: 1, redistribution: "open", download: true, inputs: ["tesouro_direto"] };
const terms = { ...open, name: "mart_treasury_curve_terms", path: "terms.parquet" };
const bonds = { ...open, name: "mart_treasury_bond_daily", path: "bonds.parquet" };
const originalFetch = globalThis.fetch;
process.env.SNAPSHOT_URL = "http://localhost:8766";

/** Publish a release under a name of its own, because the reader keeps what it knows about one. */
function publish(marts) {
  const manifestPath = `manifest-${++releaseCount}.json`;
  paths = [];
  globalThis.fetch = async (url) => {
    const path = new URL(url).pathname;
    paths.push(path);
    return path === `/${manifestPath}` ? Response.json({ marts, generated_at: "2026-12-19T00:00:00Z" }) : new Response(new ArrayBuffer(1));
  };
  return manifestPath;
}

try {
  const release = publish([terms, bonds]);
  expect(await getCurveReleaseAt(release, "tesouro")).toEqual({ days: ["2026-12-18"], slopes: { "1-2": [null], "2-5": [30], "5-10": [null] } });
  const read = await getCurveDayAt(release, "tesouro", "2026-12-18");
  expect(read.terms.map(({ years, nominal }) => [years, nominal])).toEqual([
    [2, 13.2],
    [5, 13.5],
  ]);
  expect(read.instruments.map(({ key, drawnOn }) => [key, drawnOn])).toEqual([
    ["LTN:2028-01-01", "nominal"],
    ["LFT:2031-03-01", null],
  ]);
  expect(await getCurveHistoryAt(release, "tesouro", "implied", "LTN:2028-01-01")).toEqual([["2026-12-18", 13.5, 5.4]]);
  expect(asked.map(({ pruningFilter }) => pruningFilter)).toEqual([{ trade_date: { $eq: day } }, { trade_date: { $eq: day } }, { bond_key: { $eq: "LTN:2028-01-01" } }]);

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
