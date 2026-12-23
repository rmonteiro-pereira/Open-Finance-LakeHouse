// A new release is read for the first visitors of the Copom page before it takes the place of the previous one, once and one request at a time.
import { expect, mock } from "bun:test";
import { finishRenewals, forgetEverything, renew } from "./kept-reads.mjs";

mock.module("next/cache", () => ({ cacheLife() {} }));
mock.module("next/server", () => ({ connection: async () => {} }));
const LAST_DAY = "2030-12-20";
/** The last day, then the published days a week, a month, three months and a year before it. */
const OPENING_DAYS = [LAST_DAY, "2030-12-13", "2030-11-20", "2030-09-20", "2029-12-20"];
const OLD_DAY = "2030-02-05";
const PUBLISHED = [...OPENING_DAYS, OLD_DAY].sort();
const NEXT = { meeting: "R1/2031", date: "2031-01-29" };
const YEAR_END = { meeting: "R8/2031", date: "2031-12-10" };
const SURVEY = [NEXT, YEAR_END].map((meeting) => ({ ...meeting, surveyDay: "2029-12-14", publishedDay: "2029-12-17", median: 10, lowest: 9, highest: 11 }));
const OUTLOOKS = PUBLISHED.flatMap((day) =>
  [NEXT, YEAR_END].map((meeting) => ({ ...meeting, day, di: 10, diMissing: null, largestFitError: 0.5, cut: 20, keep: 70, hike: 9, total: 99, contracts: 12, chanceMissing: null })),
);
const DECISION = { meeting: "R8/2030", meeting_date: "2030-12-11", effective_date: "2030-12-12", selic_target: 10, previous_target: 10.25, in_force_since: "2030-12-12" };

let release;
/** The files asked of the store, and every read with its day or meeting. */
let requests = [];
let reads = [];
let active = 0;
let mostActive = 0;

async function request(name, answer) {
  requests.push(name);
  mostActive = Math.max(mostActive, ++active);
  await new Promise((resolve) => setTimeout(resolve, 1));
  active--;
  if (release.broken.includes(name)) throw new Error(`${name} is broken`);
  return answer;
}

/** The files of a release that are already in memory, as the real reader keeps them. */
let files = new Map();
function fileOf(name, rows) {
  const file = files.get(name) ?? request(name, rows);
  files.set(name, file);
  file.catch(() => files.delete(name));
  return file;
}

const FILTERED_FIELDS = { survey_date: "surveyDay", trade_date: "day", meeting: "meeting" };
mock.module("../../server/snapshot", () => ({
  getLatestManifestPath: async () => release.path,
  readCopomDecisions: () => fileOf("decisions", [DECISION]),
  async readPublishedTable(_path, table, filter) {
    const name = TABLE_NAMES.get(table);
    if (!release.tables.includes(name)) return [];
    const value = filter?.value instanceof Date ? filter.value.toISOString().slice(0, 10) : (filter?.value ?? "whole");
    reads.push(`${name} ${value}`);
    const rows = await fileOf(name, ROWS[name]);
    if (release.broken.includes(`${name} ${value}`)) throw new Error(`${name} of ${value} is broken`);
    return filter ? rows.filter((row) => row[FILTERED_FIELDS[filter.column]] === value) : rows;
  },
}));
mock.module("../../server/series-release", () => ({ getPreparedReleaseAt: () => request("effective Selic", { series: [{ key: "over", points: [[LAST_DAY, 9.9]] }] }) }));
const { SURVEY_TABLE, OUTLOOK_TABLE, OPTION_PRICE_TABLE, EVE_TABLE } = await import("../domain/copom-rows");
const TABLE_NAMES = new Map([
  [SURVEY_TABLE, "survey"],
  [OUTLOOK_TABLE, "meetings"],
  [EVE_TABLE, "eves"],
  [OPTION_PRICE_TABLE, "prices"],
]);
const ROWS = { survey: SURVEY, meetings: OUTLOOKS, eves: [], prices: [] };
const EVERY_TABLE = [...TABLE_NAMES.values()];
const { getCopomDayAt, getCopomReleaseAt, getEffectiveSelicAt, getMeetingRecordAt } = await import("../../server/copom-expectations");
const { getCopomReleasePath } = await import("../../server/copom-release");
const { preparedOrLatestPath, preparedReleasePath } = await import("../../server/release-path");

let releaseCount = 0;
/** Publish a release and let the page look for it, as after the ten minutes for which its address is kept. */
function publish({ broken = [], tables = EVERY_TABLE } = {}) {
  release = { path: `release-${++releaseCount}.json`, broken, tables };
  files = new Map();
  [requests, reads, mostActive] = [[], [], 0];
  renew("currentCopomPath");
  return release.path;
}

/** The release that a visitor gets while the page looks for the new one, and the one that the next visitor gets. */
async function visitTwice() {
  const first = await getCopomReleasePath();
  await finishRenewals();
  const second = await getCopomReleasePath();
  await finishRenewals();
  return { first, second };
}

const REQUESTS = ["survey", "meetings", "eves", "decisions", "effective Selic", "prices"];
const originalError = console.error;
const logged = [];
console.error = (line) => logged.push(JSON.parse(line));
try {
  const path = publish();
  // Two visitors who arrive together share one preparation.
  expect(await Promise.all([getCopomReleasePath(), getCopomReleasePath()])).toEqual([path, path]);
  expect(requests).toEqual(REQUESTS);
  expect(mostActive).toBe(1);
  expect(reads.filter((name) => name.startsWith("prices"))).toEqual(OPENING_DAYS.map((day) => `prices ${day}`));
  expect(reads.filter((name) => name.startsWith("meetings R"))).toEqual(["meetings R1/2031", "meetings R8/2031"]);

  // What the page opens with, with any of its comparisons, is already there. An old day is not, but its file is.
  const { days } = await getCopomReleaseAt(path);
  const sources = { focus: true, b3: true };
  const readsOfPreparation = reads.length;
  await Promise.all(OPENING_DAYS.map((day) => getCopomDayAt(path, day, "2029-12-14", sources)));
  await Promise.all([NEXT, YEAR_END].map(({ meeting }) => getMeetingRecordAt(path, meeting, sources)));
  await getEffectiveSelicAt(path, days[0]);
  expect(reads).toHaveLength(readsOfPreparation);
  await getCopomDayAt(path, OLD_DAY, "2029-12-14", sources);
  expect(reads.length).toBeGreaterThan(readsOfPreparation);
  expect(requests).toEqual(REQUESTS);

  // The address is looked for again every ten minutes, and the same release is not read again.
  requests = [];
  renew("currentCopomPath");
  expect(await visitTwice()).toEqual({ first: path, second: path });
  expect(requests).toEqual([]);

  // A part that the page can open without does not hold newer rates back. The failure is logged, and the other parts are read all the same.
  let previous = path;
  for (const broken of ["eves", "effective Selic", "survey", "prices", `prices ${LAST_DAY}`, "meetings 2029-12-20", "meetings R8/2031"]) {
    logged.length = 0;
    const withoutPart = publish({ broken: [broken] });
    expect(await visitTwice()).toEqual({ first: previous, second: withoutPart });
    expect(logged.length).toBeGreaterThan(0);
    expect(requests).toContain("prices");
    // The page has a sentence for this reason, and does not say that the eve had no option.
    const [eve] = (await getCopomReleaseAt(withoutPart)).eves;
    if (broken === "eves") expect(eve).toMatchObject({ target: 10, chance: null, chanceMissing: "not_available" });
    previous = withoutPart;
  }

  // Without something that the page cannot open without, the release is refused, and the previous one stays.
  const focusOnly = ["survey"];
  for (const { broken, tables } of [
    { broken: "meetings" },
    { broken: `meetings ${LAST_DAY}` },
    { broken: "decisions" },
    { broken: "survey", tables: focusOnly },
    { broken: "survey 2029-12-14", tables: focusOnly },
    { broken: "decisions", tables: focusOnly },
  ]) {
    logged.length = 0;
    publish({ broken: [broken], tables });
    expect(await visitTwice()).toEqual({ first: previous, second: previous });
    expect(logged.length).toBeGreaterThan(0);
  }

  // Tables that the release does not carry cost nothing and are no failure.
  const focusAlone = publish({ tables: focusOnly });
  expect(await visitTwice()).toEqual({ first: previous, second: focusAlone });
  expect(requests).toEqual(["survey", "decisions"]);
  const withoutExpectations = publish({ tables: [] });
  expect(await visitTwice()).toEqual({ first: focusAlone, second: withoutExpectations });

  // With no previous release, as after a restart, the page opens on what can be read of the latest one.
  for (const broken of ["survey", "meetings", "decisions"]) {
    forgetEverything();
    const latest = publish({ broken: [broken] });
    expect(await getCopomReleasePath()).toBe(latest);
    expect(await getCopomReleaseAt(latest)).toMatchObject({ hasFailed: true });
    expect((await getCopomReleaseAt(latest)).days.length).toBeGreaterThan(0);
  }
  // Only a refusal leads to the latest release. In production the refusal arrives as another error, which keeps its digest alone.
  const refusal = await preparedReleasePath(async () => false).catch((error) => error);
  const inProduction = Object.assign(new Error("An error occurred in the Server Components render."), { digest: refusal.digest });
  for (const error of [refusal, inProduction]) expect(await preparedOrLatestPath(() => Promise.reject(error))).toBe(release.path);
  for (const mistake of [new TypeError("days is undefined"), Object.assign(new Error("An error occurred in the Server Components render."), { digest: "123" })]) {
    await expect(preparedOrLatestPath(() => Promise.reject(mistake))).rejects.toBe(mistake);
  }
  // The refusal was not kept, so the page takes the next good release at once.
  const repaired = publish();
  expect(await getCopomReleasePath()).toBe(repaired);
} finally {
  console.error = originalError;
}
