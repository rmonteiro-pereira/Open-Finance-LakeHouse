// The readers of the Copom page ask only for the tables they may show, and a mistake in one table leaves the others on the page.
import { expect, mock } from "bun:test";

// The reader spaces its requests to the store. This case makes many of them and does not test the pause, so it does not wait for it.
const { setTimeout: startTimer } = globalThis;
globalThis.setTimeout = (run) => startTimer(run, 0);

const lives = [];
mock.module("next/cache", () => ({ cacheLife: (life) => lives.push(life) }));
mock.module("next/server", () => ({ connection: async () => {} }));
let isPreparedReleaseLost = false;
const effectiveSelic = [
  ["2030-12-10", 10.1],
  ["2030-12-12", 9.9],
  ["2030-12-20", 9.9],
];
mock.module("../../server/series-release", () => ({
  async getPreparedReleaseAt() {
    if (isPreparedReleaseLost) throw new Error("the observations were not found");
    return { series: [{ key: "over", points: effectiveSelic }] };
  },
}));

const day = (text) => new Date(text);
const outlook = {
  trade_date: day("2030-12-20"),
  meeting: "R1/2031",
  meeting_date: day("2031-01-29"),
  di_rate: 10.034900000001,
  di_missing: null,
  largest_fit_error: 0.5,
  cut: 20,
  keep: 70,
  hike: null,
  total: 90,
  contracts_traded: 12n,
  chance_missing: null,
};
const rows = {
  survey: [
    { survey_date: day("2030-12-06"), published_date: day("2030-12-09"), meeting: "R8/2030", meeting_date: day("2030-12-11"), median: 10, minimum: 9, maximum: 11 },
    { survey_date: day("2030-12-13"), published_date: day("2030-12-16"), meeting: "R1/2031", meeting_date: day("2031-01-29"), median: 10, minimum: 9, maximum: 11 },
    { survey_date: day("2030-12-13"), published_date: day("2030-12-16"), meeting: "R1/2032", meeting_date: null, median: 9, minimum: 8, maximum: 10 },
    { survey_date: day("2030-12-18"), published_date: day("2030-12-23"), meeting: "R1/2031", meeting_date: day("2031-01-29"), median: 9.5, minimum: 9, maximum: 11 },
  ],
  outlooks: [
    { ...outlook, trade_date: day("2030-12-10") },
    outlook,
    { ...outlook, meeting: "R2/2031", meeting_date: null, di_rate: null, di_missing: "a_new_reason", total: null, chance_missing: "calendar_not_published" },
  ],
  prices: [
    { trade_date: day("2030-12-10"), meeting: "R1/2031", change: -25, price: 35 },
    { trade_date: day("2030-12-20"), meeting: "R1/2031", change: -25, price: 20 },
  ],
  eves: [{ meeting: "R8/2030", trade_date: day("2030-12-10"), chance: 61.5, chance_missing: null }],
  decisions: [{ meeting: "R8/2030", meeting_date: day("2030-12-11"), effective_date: day("2030-12-12"), selic_target: 10, previous_target: 10.25, in_force_since: day("2030-12-12") }],
};
/** The columns of a read tell which table it is. */
function tableOf(columns) {
  if (columns.includes("published_date")) return "survey";
  if (columns.includes("di_rate")) return "outlooks";
  if (columns.includes("change")) return "prices";
  return columns.includes("selic_target") ? "decisions" : "eves";
}
/** The tables whose files the store fails to give. */
const lostFiles = new Set();
function rowsOf(columns) {
  const table = tableOf(columns);
  if (lostFiles.has(table)) throw new Error(`${table} was not found`);
  return rows[table];
}
mock.module("hyparquet", () => ({
  parquetMetadataAsync: async () => ({ row_groups: [] }),
  parquetRead() {},
  // The scan gives every row, as a file with a single row group does, and the reader has to pick those of the day or meeting.
  parquetScan: async ({ columns }) => {
    const table = rowsOf(columns);
    return { ranges: [{ rowStart: 0, rowEnd: table.length }], readColumn: ({ column }) => table.map((row) => row[column]) };
  },
  parquetReadObjects: async ({ columns }) => rowsOf(columns),
}));
const { getCopomDecisionsAt } = await import("../../server/copom-decisions");
const { getCopomDayAt, getCopomReleaseAt, getEffectiveSelicAt, getMeetingRecordAt } = await import("../../server/copom-expectations");

const survey = { name: "mart_copom_survey", path: "survey.parquet", bytes: 1, redistribution: "open", download: true, inputs: ["focus_selic_por_reuniao"] };
const decisions = { name: "mart_copom_decisions", path: "decisions.parquet", bytes: 1, redistribution: "open", download: true, inputs: ["selic_meta"] };
const slice = { bytes: 1, redistribution: "derived", download: false };
const fromB3 = [
  { ...slice, name: "mart_copom_meeting_daily", path: "outlooks.parquet", inputs: ["b3_deriv_quotes", "selic_meta", "over"] },
  { ...slice, name: "mart_copom_option_prices", path: "prices.parquet", inputs: ["b3_deriv_quotes"] },
  { ...slice, name: "mart_copom_decision_eve", path: "eves.parquet", inputs: ["b3_deriv_quotes", "selic_meta", "over", "focus_selic_por_reuniao"] },
];
const ALL_SOURCES = { focus: true, b3: true };
const FOCUS_ONLY = { focus: true, b3: false };
const FAILED_READ_LIFE = { stale: 30, revalidate: 600, expire: 600 };
const originalFetch = globalThis.fetch;
const originalError = console.error;
process.env.SNAPSHOT_URL = "http://localhost:8766";

let releaseCount = 0;
let paths = [];
/** Publish a release under a name of its own, because the reader keeps what it knows about one. */
function publish(marts) {
  const manifestPath = `manifest-${++releaseCount}.json`;
  paths = [];
  globalThis.fetch = async (url) => {
    const path = new URL(url).pathname;
    paths.push(path);
    if (path === "/latest.json") return Response.json({ manifest: manifestPath });
    return path === `/${manifestPath}` ? Response.json({ marts, generated_at: "2030-12-21T00:00:00Z" }) : new Response(new ArrayBuffer(1));
  };
  return manifestPath;
}

try {
  const release = publish([survey, decisions, ...fromB3]);
  const summary = await getCopomReleaseAt(release);
  expect(summary).toMatchObject({ days: ["2030-12-10", "2030-12-20"], tradeDays: ["2030-12-10", "2030-12-20"], undecidedMeeting: null, hasFailed: false });
  expect(summary.decisions.map(({ meeting }) => meeting)).toEqual(["R8/2030"]);
  // The survey of 18 December came out after the last trade date.
  expect(summary.surveys).toEqual([
    { day: "2030-12-06", publishedDay: "2030-12-09" },
    { day: "2030-12-13", publishedDay: "2030-12-16" },
  ]);
  expect(summary.eves).toEqual([{ meeting: "R8/2030", date: "2030-12-11", target: 10, change: -25, median: 10, chance: 61.5, chanceMissing: null }]);

  const shown = await getCopomDayAt(release, "2030-12-20", "2030-12-13", ALL_SOURCES);
  expect(shown.forecasts.map(({ meeting, date }) => [meeting, date])).toEqual([
    ["R1/2031", "2031-01-29"],
    ["R1/2032", null],
  ]);
  expect(shown.outlooks[0]).toEqual({ meeting: "R1/2031", date: "2031-01-29", di: 10.0349, diMissing: null, cut: 20, keep: 70, hike: null, total: 90, contracts: 12, chanceMissing: null });
  // A reason that the page does not know yet is no mistake in the table.
  expect(shown.outlooks[1].diMissing).toBe("a_new_reason");
  expect(shown.prices).toEqual([{ meeting: "R1/2031", change: -25, price: 20 }]);
  expect(shown.largestFitError).toBe(0.5);
  expect(shown.focusUnavailable).toBe(false);
  expect(shown.hasFailed).toBe(false);
  // An earlier day has only its own rows, although the files in memory also hold those of the days after it.
  const earlier = await getCopomDayAt(release, "2030-12-10", "2030-12-06", ALL_SOURCES);
  expect(earlier.forecasts.map(({ meeting }) => meeting)).toEqual(["R8/2030"]);
  expect(earlier.outlooks.map(({ meeting }) => meeting)).toEqual(["R1/2031"]);
  expect(earlier.prices).toEqual([{ meeting: "R1/2031", change: -25, price: 35 }]);
  expect((await getCopomDayAt(release, "2030-12-10", null, ALL_SOURCES)).forecasts).toEqual([]);

  const record = await getMeetingRecordAt(release, "R1/2031", ALL_SOURCES);
  expect(record.forecasts.map(({ surveyDay }) => surveyDay)).toEqual(["2030-12-13", "2030-12-18"]);
  expect(record.outlooks.map((row) => row.day)).toEqual(["2030-12-10", "2030-12-20"]);
  expect(record.unavailable).toEqual({ focus: false, b3: false });
  // The release, its days and its meetings share one request for each file.
  expect(paths.filter((path) => path.endsWith(".parquet")).sort()).toEqual(["/decisions.parquet", "/eves.parquet", "/outlooks.parquet", "/prices.parquet", "/survey.parquet"]);
  expect(await getEffectiveSelicAt(release, "2030-12-12")).toEqual([
    ["2030-12-10", 10.1],
    ["2030-12-12", 9.9],
    ["2030-12-20", 9.9],
  ]);

  // Without B3's tables the days are those on which a survey came out, and the eve still has the survey.
  for (const marts of [
    [survey, decisions],
    [survey, decisions, ...fromB3.map((mart) => ({ ...mart, redistribution: "open", download: true }))],
  ]) {
    const open = publish(marts);
    const openSummary = await getCopomReleaseAt(open);
    expect(openSummary).toMatchObject({ days: ["2030-12-09", "2030-12-16", "2030-12-23"], tradeDays: [], hasFailed: false });
    expect(openSummary.eves).toMatchObject([{ meeting: "R8/2030", median: 10, chance: null }]);
    expect(await getCopomDayAt(open, "2030-12-16", "2030-12-13", FOCUS_ONLY)).toMatchObject({ outlooks: [], prices: [], largestFitError: null });
    expect(paths.filter((path) => /outlooks|prices|eves/.test(path))).toEqual([]);
  }
  expect((await getCopomReleaseAt(publish([]))).days).toEqual([]);

  // The rate of the decision of 11 December is not in its table yet. The survey says that the meeting was held, with B3's tables and without them.
  const [lastDecision] = rows.decisions;
  rows.decisions = [{ ...lastDecision, meeting: "R7/2030", meeting_date: day("2030-10-30"), effective_date: day("2030-10-31"), selic_target: 10.25 }];
  expect((await getCopomReleaseAt(publish([survey, decisions, ...fromB3]))).undecidedMeeting).toBe("2030-12-11");
  expect((await getCopomReleaseAt(publish([survey, decisions]))).undecidedMeeting).toBe("2030-12-11");
  rows.decisions = [lastDecision];
  // The table of the eves needs Focus, and can be missing alone.
  expect((await getCopomReleaseAt(publish([survey, decisions, ...fromB3.slice(0, 2)]))).eves).toMatchObject([{ median: 10, chance: null, chanceMissing: "not_available" }]);

  expect(lives.every((life) => life === "max")).toBe(true);

  // One wrong row takes only its own table off the page. The log names it, and the failure is kept for ten minutes.
  const errors = [];
  const failures = () => errors.map(({ event, part, table }) => [event, part, table]);
  const everyMart = [survey, decisions, ...fromB3];
  /** Forget the log and the lives of what was read before. */
  function startAgain() {
    errors.length = 0;
    lives.length = 0;
  }
  console.error = (line) => errors.push(JSON.parse(line));
  startAgain();
  rows.eves[0].chance = 140;
  const badEves = publish(everyMart);
  const withBadEves = await getCopomReleaseAt(badEves);
  expect(withBadEves).toMatchObject({ days: ["2030-12-10", "2030-12-20"], hasFailed: true, canOpen: true });
  expect(withBadEves.eves[0]).toMatchObject({ chance: null, chanceMissing: "not_available" });
  expect(failures()).toEqual([["copom_table_unavailable", "release", "eves"]]);
  expect(lives).toEqual(["max", FAILED_READ_LIFE]);
  rows.eves[0].chance = 61.5;

  // A bad row of the survey leaves the days, the estimates and the chances of B3.
  rows.survey[1].median = "high";
  startAgain();
  const badSurvey = publish(everyMart);
  expect(await getCopomReleaseAt(badSurvey)).toMatchObject({ days: ["2030-12-10", "2030-12-20"], surveys: [], hasFailed: true });
  expect(await getCopomDayAt(badSurvey, "2030-12-20", "2030-12-13", ALL_SOURCES)).toMatchObject({ focusUnavailable: true, forecasts: [], prices: [{ price: 20 }] });
  expect(await getMeetingRecordAt(badSurvey, "R1/2031", ALL_SOURCES)).toMatchObject({ forecasts: [], unavailable: { focus: true, b3: false } });
  expect(new Set(errors.map(({ table }) => table))).toEqual(new Set(["survey"]));
  // Without B3's tables nothing is left, and the release says that it failed, so it is not taken for one without Focus.
  const onlyBadSurvey = publish([survey, decisions]);
  expect(await getCopomReleaseAt(onlyBadSurvey)).toMatchObject({ days: [], hasFailed: true });
  rows.survey[1].median = 10;

  // A bad row of the estimates leaves Focus, whose days take the place of the trade dates.
  rows.outlooks[0].di_rate = "high";
  startAgain();
  const badOutlooks = publish(everyMart);
  expect(await getCopomReleaseAt(badOutlooks)).toMatchObject({ days: ["2030-12-09", "2030-12-16", "2030-12-23"], tradeDays: [], hasFailed: true, canOpen: false });
  // The broken table is not asked for again on each day of that release.
  startAgain();
  expect((await getCopomDayAt(badOutlooks, "2030-12-16", "2030-12-13", FOCUS_ONLY)).forecasts).toHaveLength(2);
  expect(await getMeetingRecordAt(badOutlooks, "R1/2031", FOCUS_ONLY)).toMatchObject({ outlooks: [], unavailable: { focus: false, b3: true } });
  expect(errors).toEqual([]);
  // A failure that shows only on a day or on a meeting is logged with it, and the other tables stay.
  startAgain();
  expect(await getCopomDayAt(badOutlooks, "2030-12-10", "2030-12-06", ALL_SOURCES)).toMatchObject({ outlooks: [], largestFitError: null, focusUnavailable: false });
  expect((await getMeetingRecordAt(badOutlooks, "R1/2031", ALL_SOURCES)).unavailable).toEqual({ focus: false, b3: true });
  expect(errors.map(({ part, table, key }) => [part, table, key])).toEqual([
    ["day", "meetings", "2030-12-10"],
    ["meeting", "meetings", "R1/2031"],
  ]);
  expect(lives).toEqual(["max", FAILED_READ_LIFE, "max", FAILED_READ_LIFE]);
  rows.outlooks[0].di_rate = outlook.di_rate;
  // The failure is not kept with the file, so the same release shows the table as soon as it can be read.
  expect((await getCopomDayAt(badOutlooks, "2030-12-10", "2030-12-06", ALL_SOURCES)).outlooks).toHaveLength(1);

  // A lost file of option prices takes only the prices.
  lostFiles.add("prices");
  startAgain();
  const withoutPrices = await getCopomDayAt(publish(everyMart), "2030-12-20", "2030-12-13", ALL_SOURCES);
  expect(withoutPrices.prices).toEqual([]);
  expect(withoutPrices.hasFailed).toBe(true);
  expect(withoutPrices.outlooks).toHaveLength(2);
  expect(withoutPrices.forecasts).toHaveLength(2);
  expect(failures()).toEqual([["copom_table_unavailable", "day", "option prices"]]);
  lostFiles.clear();

  // Decisions that cannot be read leave the days, and an effective Selic that cannot be read leaves out the gap.
  lostFiles.add("decisions");
  expect(await getCopomReleaseAt(publish(everyMart))).toMatchObject({ days: ["2030-12-10", "2030-12-20"], decisions: null, undecidedMeeting: null, eves: [], hasFailed: true, canOpen: false });
  lostFiles.clear();
  startAgain();
  isPreparedReleaseLost = true;
  expect(await getEffectiveSelicAt(release, "2030-12-12")).toEqual([]);
  expect(failures()).toEqual([["copom_table_unavailable", "release", "effective Selic"]]);
  expect(lives).toEqual(["max", FAILED_READ_LIFE]);

  // Curva and Títulos get the decisions and the meeting dates. Each table fails on its own, for ten minutes, and never as an error of the page.
  startAgain();
  const forOtherPages = publish(everyMart);
  expect(await getCopomDecisionsAt(forOtherPages)).toMatchObject({ decisions: [{ meeting: "R8/2030" }], meetingDates: ["2030-12-11", "2031-01-29"] });
  expect(await getCopomDecisionsAt(publish([]))).toEqual({ decisions: [], meetingDates: [] });
  expect(lives).toEqual(["max", "max"]);
  for (const [lost, about] of [
    ["decisions", { decisions: null, meetingDates: ["2030-12-11", "2031-01-29"] }],
    ["survey", { decisions: [{ meeting: "R8/2030" }], meetingDates: null }],
  ]) {
    lostFiles.add(lost);
    startAgain();
    expect(await getCopomDecisionsAt(publish(everyMart))).toMatchObject(about);
    expect(failures()).toEqual([["copom_table_unavailable", "decisions", lost]]);
    expect(lives).toEqual(["max", FAILED_READ_LIFE]);
    lostFiles.clear();
  }

  // A release of which nothing can be read says so.
  const unreachable = publish([survey]);
  globalThis.fetch = async (url) => (new URL(url).pathname === "/latest.json" ? Response.json({ manifest: unreachable }) : new Response(null, { status: 404 }));
  expect(await getCopomReleaseAt(unreachable)).toMatchObject({ days: [], decisions: null, hasFailed: true });
} finally {
  globalThis.fetch = originalFetch;
  console.error = originalError;
}
