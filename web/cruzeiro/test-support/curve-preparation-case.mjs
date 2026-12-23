// A new release is read for its first visitors before it takes the place of the previous one, once and one read at a time.
import { expect, mock } from "bun:test";
import { finishRenewals, forgetEverything, renew } from "./kept-reads.mjs";

mock.module("next/cache", () => ({ cacheLife() {} }));
mock.module("next/server", () => ({ connection: async () => {} }));
const DAYS = ["2025-12-17", "2026-11-17", "2026-12-11", "2026-12-17", "2026-12-18"];
const OLD_DAY = "2026-01-05";
const PUBLISHED = [DAYS[0], OLD_DAY, ...DAYS.slice(1)];

/** The three curves have a bond each, so that every history is a read of its own. */
function rowsOf(day) {
  const row = (key, changes) => ({ day, key, maturity: key.slice(-10), rate: 13, drawnOn: null, impliedInflation: null, forwardRate: null, hasCoupons: false, contracts: null, ...changes });
  return [row("LTN:2032-01-01", { drawnOn: "nominal" }), row("NTN-B Principal:2035-05-15", { drawnOn: "real" }), row("LTN:2036-01-01", { impliedInflation: 5 })];
}

/** Made-up contracts, one on the nominal curve and one on the real curve. */
function contractsOf(day) {
  const contract = (key, drawnOn) => ({ ...rowsOf(day)[0], key, maturity: "2029-01-02", rate: 20, drawnOn, contracts: 10 });
  return [contract("DI1F29", "nominal"), contract("DAPF29", "real")];
}

let release;
let reads = [];
let active = 0;
let mostActive = 0;
const termsOf = (days) => days.map((day) => ({ day, years: 2, date: "2028-12-20", nominal: 13, real: null, implied: null }));
/** Record a read, and fail when the release says so. */
async function read(name, answer) {
  reads.push(name);
  mostActive = Math.max(mostActive, ++active);
  await new Promise((resolve) => setTimeout(resolve, 1));
  active--;
  if (release.broken.includes(name)) throw new Error(`${name} is broken`);
  return answer;
}
mock.module("../../server/snapshot", () => ({
  getLatestManifestPath: async () => release.path,
  // The curve never reads these two, but the module of the bonds asks for their names.
  readTreasuryDay() {},
  readTreasurySummary() {},
  readCopomDecisions: () => read("decisions", []),
  readTreasuryRelease: (_path, key) => read(`history ${key}`, { generatedAt: "", quotes: [], flows: [] }),
  async readPublishedTable(_path, table, filter) {
    if (table === SURVEY_TABLE) return read("survey", []);
    const isTerms = table.columns.includes("term_years");
    const isFutures = table === CURVE_TABLES.di.terms || table === CURVE_TABLES.di.instruments;
    const name = (what) => (isFutures ? `futures ${what}` : what);
    if (isTerms) return filter ? [] : read(name("terms"), termsOf(isFutures ? release.futureDays : release.days));
    if (filter.column !== "trade_date") return read(name(`history ${filter.value}`), []);
    const day = filter.value.toISOString().slice(0, 10);
    return read(name(`day ${day}`), isFutures ? contractsOf(day) : rowsOf(day));
  },
}));
const { SURVEY_TABLE } = await import("../domain/copom-rows");
const { CURVE_TABLES } = await import("../domain/rate-curve-rows");
const { getCurveDayAt, getCurveHistoryAt, getCurveReleasePath, getCurveReleasesAt } = await import("../../server/rate-curve");
const { getCopomDecisionsAt } = await import("../../server/copom-decisions");

let releaseCount = 0;
/** Publish a release and let the page look for it, as after the ten minutes for which its address is kept. */
function publish({ broken = [], days = PUBLISHED, futureDays = [] } = {}) {
  release = { path: `release-${++releaseCount}.json`, broken, days, futureDays };
  reads = [];
  mostActive = 0;
  renew("currentCurvePath");
  return release.path;
}
const HISTORIES = ["history LTN:2032-01-01", "history NTN-B Principal:2035-05-15", "history LTN:2036-01-01"];
/** The last day, then the published days one day, a month, a year and a week before it. */
const OPENING_DAYS = [4, 3, 1, 0, 2].map((index) => `day ${DAYS[index]}`);
const OPENING_READS = ["futures terms", "terms", "decisions", "survey", ...OPENING_DAYS, ...HISTORIES];
const LAST_DAY = `day ${DAYS[4]}`;

/** The release that a visitor gets while the page looks for the new one, and the one that the next visitor gets. */
async function visitTwice() {
  const first = await getCurveReleasePath();
  await finishRenewals();
  const readsOfPreparation = [...reads];
  const second = await getCurveReleasePath();
  await finishRenewals();
  return { first, second, readsOfPreparation };
}

const originalError = console.error;
const logged = [];
console.error = (line) => logged.push(JSON.parse(line));
try {
  const path = publish();
  // Two visitors who arrive together share one preparation.
  expect(await Promise.all([getCurveReleasePath(), getCurveReleasePath()])).toEqual([path, path]);
  expect(reads).toEqual(OPENING_READS);
  expect(mostActive).toBe(1);

  // What the page opens with, in both views and on every curve, is already there. An old day is not.
  await Promise.all([getCurveReleasesAt(path), getCopomDecisionsAt(path), ...DAYS.map((day) => getCurveDayAt(path, "tesouro", day))]);
  for (const [curve, key] of [
    ["nominal", "LTN:2032-01-01"],
    ["real", "NTN-B Principal:2035-05-15"],
    ["implied", "LTN:2036-01-01"],
  ]) {
    await getCurveHistoryAt(path, "tesouro", curve, key);
  }
  expect(reads).toHaveLength(OPENING_READS.length);
  await getCurveDayAt(path, "tesouro", OLD_DAY);
  expect(reads.slice(OPENING_READS.length)).toEqual([`day ${OLD_DAY}`]);

  // The address is looked for again every ten minutes, and the same release is not read again.
  reads = [];
  renew("currentCurvePath");
  expect(await visitTwice()).toEqual({ first: path, second: path, readsOfPreparation: [] });

  // A failure stops no other read. One that the opening does not need does not hold the release back.
  const withoutImplied = publish({ broken: ["history LTN:2036-01-01"] });
  expect(await visitTwice()).toEqual({ first: path, second: withoutImplied, readsOfPreparation: OPENING_READS });
  expect(logged.map(({ part, key }) => [part, key])).toEqual([["history", "LTN:2036-01-01"]]);

  // Without the survey the page only cannot tell that the rate of a meeting is late.
  const withoutSurvey = publish({ broken: ["survey"] });
  expect(await visitTwice()).toEqual({ first: withoutImplied, second: withoutSurvey, readsOfPreparation: OPENING_READS });

  // Without something that the page needs to open, the release is refused, and the previous one stays.
  for (const broken of ["decisions", `day ${DAYS[0]}`, "history LTN:2032-01-01"]) {
    publish({ broken: [broken] });
    expect(await visitTwice()).toEqual({ first: withoutSurvey, second: withoutSurvey, readsOfPreparation: OPENING_READS });
  }

  // The page opens on the futures when the release carries them, so a failure there refuses the release even with the Tesouro in order. Both are read.
  const futureDays = PUBLISHED;
  for (const broken of [`futures ${LAST_DAY}`, "futures terms"]) {
    publish({ futureDays, broken: [broken] });
    expect(await visitTwice()).toMatchObject({ first: withoutSurvey, second: withoutSurvey });
    expect(reads).toContain(LAST_DAY);
  }
  // The reverse does not: the page opens on the futures, and says that the Tesouro could not be read when someone chooses it.
  let previous = withoutSurvey;
  for (const broken of [LAST_DAY, "terms"]) {
    const withFutures = publish({ futureDays, broken: [broken] });
    expect(await visitTwice()).toMatchObject({ first: previous, second: withFutures });
    expect(reads).toContain(`futures ${LAST_DAY}`);
    previous = withFutures;
  }

  // With no previous release, as after a restart, the page opens on what can be read of the latest one.
  for (const broken of [LAST_DAY, "decisions", "terms"]) {
    forgetEverything();
    const latest = publish({ broken: [broken] });
    expect(await getCurveReleasePath()).toBe(latest);
    expect((await getCurveReleasesAt(latest)).tesouro.hasFailed).toBe(broken === "terms");
  }
  // The refusal was not kept, so the page takes the next good release at once.
  const repaired = publish();
  expect(await getCurveReleasePath()).toBe(repaired);

  // A release without any curve is not a failure, and there is nothing else to read in it.
  const withoutCurves = publish({ days: [] });
  expect(await visitTwice()).toEqual({ first: repaired, second: withoutCurves, readsOfPreparation: ["futures terms", "terms", "decisions", "survey"] });
} finally {
  console.error = originalError;
}
