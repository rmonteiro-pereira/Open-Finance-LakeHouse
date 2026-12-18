// Measures what a cache renewal and a release change cost the pages, at the dev pod limits (300m CPU, 256 MiB, no swap).
// Usage: bun cruzeiro/test-support/measure-renewal.mjs [SNAPSHOT_URL] [--fail-real-interest]   (run from web/, after `bun run cruzeiro:build`)
// The site reads the snapshot through a local stub that forwards to SNAPSHOT_URL and can switch `latest.json` to a second release
// name that points at the same files. The server runs under a systemd scope and renews its cache every REVALIDATE_SECONDS.
import { spawn, spawnSync } from "node:child_process";

const REAL_SNAPSHOT_URL = (process.argv[2] ?? "https://ofl.vanir.dev.br").replace(/\/+$/, "");
// Pass `--fail-real-interest` to make the stub answer 503 for the optional real-interest table.
const FAIL_REAL_INTEREST = process.argv.includes("--fail-real-interest");
// In that mode the table comes back at this round and the release does not change, so the test shows only the renewal of pages prepared without it.
const TABLE_RECOVERS_AT_ROUND = 8;
let realInterestFails = FAIL_REAL_INTEREST;
const PORT = 3937;
const STUB_PORT = 3938;
const SCOPE_NAME = "cruzeiro-renewal-measure";
const REVALIDATE_SECONDS = 40;
const ROUNDS = 24;
const ROUND_PAUSE_MS = 6000;
const SWITCH_AT_ROUND = 6;
const PAGE_DEADLINE_MS = 60_000;
const SERIES_PAGES_TO_VISIT = 40;
const COMPARISONS_TO_VISIT = 20;
const STOCK_CODES = ["PETR4", "PETR3", "PRIO3", "VALE3", "GGBR4", "SUZB3", "ITUB4", "BBDC4", "BBAS3", "ITSA4", "B3SA3", "ABEV3", "MGLU3", "RENT3", "WEGE3"];
const FIRST_RELEASE = "release-a";
const SECOND_RELEASE = "release-b";

let currentRelease = FIRST_RELEASE;

/** Answers `latest.json` and the manifest with the current release name, and forwards every other file to the real snapshot. */
function startSnapshotStub() {
  return Bun.serve({
    port: STUB_PORT,
    async fetch(request) {
      const path = new URL(request.url).pathname;
      if (path === "/latest.json") return Response.json({ run_id: currentRelease, manifest: `${currentRelease}/manifest.json` });
      if (path.endsWith("/manifest.json") && path.startsWith("/release-")) {
        const real = await (await fetch(`${REAL_SNAPSHOT_URL}/latest.json`)).json();
        const manifest = await (await fetch(`${REAL_SNAPSHOT_URL}/${real.manifest}`)).json();
        // The second release is published a day and a half later, so the pages that print the publication date show which release they were drawn from.
        const generatedAt = path.startsWith(`/${SECOND_RELEASE}/`) ? new Date(Date.parse(manifest.generated_at) + 36 * 3600 * 1000).toISOString() : manifest.generated_at;
        return Response.json({ ...manifest, run_id: path.split("/")[1], generated_at: generatedAt });
      }
      if (realInterestFails && path.includes("mart_real_interest")) return new Response(null, { status: 503 });
      const forwarded = await fetch(REAL_SNAPSHOT_URL + path);
      return new Response(await forwarded.arrayBuffer(), { status: forwarded.status, headers: { "content-type": forwarded.headers.get("content-type") ?? "" } });
    },
  });
}

const scope = [
  "systemd-run", "--user", "--scope", "-q", `--unit=${SCOPE_NAME}`, "-p", "MemoryMax=256M", "-p", "MemorySwapMax=0", "-p", "CPUQuota=30%",
  "env", `PORT=${PORT}`, `SNAPSHOT_URL=http://127.0.0.1:${STUB_PORT}`, `CRUZEIRO_CACHE_REVALIDATE_SECONDS=${REVALIDATE_SECONDS}`,
  "bun", "run", "cruzeiro:start",
];
const origin = `http://127.0.0.1:${PORT}`;

async function timeRequest(path) {
  const started = performance.now();
  try {
    const response = await fetch(origin + path, { signal: AbortSignal.timeout(PAGE_DEADLINE_MS) });
    const body = await response.text();
    return { status: response.status, seconds: (performance.now() - started) / 1000, body };
  } catch (error) {
    return { status: error.name, seconds: (performance.now() - started) / 1000, body: "" };
  }
}

function describe(result) {
  return `${result.status} ${result.seconds.toFixed(2)}s`;
}

async function waitUntilReady() {
  for (let attempt = 0; attempt < 240; attempt++) {
    const answer = await fetch(`${origin}/readyz`).then((response) => response.status, () => 0);
    if (answer === 200) return;
    await new Promise((resolve) => setTimeout(resolve, 500));
  }
  throw new Error("the server never became ready");
}

function memoryPeakMiB() {
  const peak = spawnSync("systemctl", ["--user", "show", `${SCOPE_NAME}.scope`, "-p", "MemoryPeak", "--value"], { encoding: "utf8" }).stdout.trim();
  return Number(peak) / 1024 / 1024;
}

/** Visits many different pages, so the cache holds as many entries as a busy day would add. Returns the slowest answer. */
async function visitManyPages() {
  const latest = await (await fetch(`${REAL_SNAPSHOT_URL}/latest.json`)).json();
  const manifest = await (await fetch(`${REAL_SNAPSHOT_URL}/${latest.manifest}`)).json();
  const catalog = await (await fetch(`${REAL_SNAPSHOT_URL}/${manifest.catalog}`)).json();
  const keys = catalog.series.filter((series) => series.redistribution === "open").map((series) => series.key);
  const uniqueKeys = [...new Set(keys)];
  const paths = [];
  for (const key of uniqueKeys.slice(0, SERIES_PAGES_TO_VISIT)) paths.push(`/series/${key}`);
  for (const code of STOCK_CODES) paths.push(`/acoes/${code}`);
  for (let index = 0; index < COMPARISONS_TO_VISIT; index++) {
    const mix = [uniqueKeys[index % uniqueKeys.length], uniqueKeys[(index * 3 + 1) % uniqueKeys.length], uniqueKeys[(index * 7 + 2) % uniqueKeys.length]];
    paths.push(`/comparar?series=${[...new Set(mix)].join(",")}`);
  }
  let slowest = 0;
  for (const path of paths) slowest = Math.max(slowest, (await timeRequest(path)).seconds);
  console.log(`visited ${paths.length} pages (${uniqueKeys.slice(0, SERIES_PAGES_TO_VISIT).length} series, ${STOCK_CODES.length} stocks, ${COMPARISONS_TO_VISIT} comparisons), slowest ${slowest.toFixed(2)}s, scope peak ${memoryPeakMiB().toFixed(0)} MiB`);
}

const PUBLICATION_PATTERN = /Publicação: (?:<!-- -->)?(\d{2}\/\d{2}\/\d{4}, \d{2}:\d{2})/;
const PAGES_PRINTING_PUBLICATION = ["/series", "/series/ipca", "/series/selic_meta", "/series/usd_brl"];

/** The publication date a page printed, which names the release it was drawn from. */
function publicationOf(page) {
  return PUBLICATION_PATTERN.exec(page.body)?.[1] ?? "none";
}

function servedRelease(connectPage) {
  if (connectPage.body.includes(SECOND_RELEASE)) return SECOND_RELEASE;
  return connectPage.body.includes(FIRST_RELEASE) ? FIRST_RELEASE : "unknown";
}

const REAL_INTEREST_MISSING_NOTE = "Juro real indisponível";
let realInterestShownAtRound = null;

/** The selic_meta page prints a note while the real-interest table is missing; the round in which the note first disappears is when the page renewed. */
function noteRealInterest(round, pages) {
  const selicPage = pages[PAGES_PRINTING_PUBLICATION.indexOf("/series/selic_meta")];
  const missing = selicPage.body.includes(REAL_INTEREST_MISSING_NOTE);
  console.log(`   selic_meta page ${missing ? "says the real interest is unavailable" : "shows the real interest"} (round ${round})`);
  if (!missing && realInterestShownAtRound === null) realInterestShownAtRound = round;
}

const firstPublication = new Map();
const changedAtRound = new Map();

/** Remembers the publication each page showed first and the round in which it first showed another one. */
function noteFirstChanges(round, pages) {
  pages.forEach((page, index) => {
    const path = PAGES_PRINTING_PUBLICATION[index];
    const publication = publicationOf(page);
    if (!firstPublication.has(path)) firstPublication.set(path, publication);
    if (publication !== firstPublication.get(path) && !changedAtRound.has(path)) changedAtRound.set(path, round);
  });
}

async function runRounds() {
  const startedAt = Date.now();
  const healthSeconds = [];
  const poller = setInterval(async () => healthSeconds.push((await timeRequest("/healthz")).seconds), 1000);
  console.log(`renewal every ${REVALIDATE_SECONDS}s; columns: /  /series  /acoes  /conectar (release shown)`);
  let slowestPage = 0;
  for (let round = 0; round < ROUNDS; round++) {
    if (FAIL_REAL_INTEREST && round === TABLE_RECOVERS_AT_ROUND) {
      realInterestFails = false;
      console.log("-- the real-interest table is available again");
    }
    if (!FAIL_REAL_INTEREST && round === SWITCH_AT_ROUND) {
      currentRelease = SECOND_RELEASE;
      console.log("-- latest.json now names the second release");
    }
    const results = [];
    for (const path of ["/", "/series", "/acoes", "/conectar"]) results.push(await timeRequest(path));
    const seriesPages = [];
    for (const path of PAGES_PRINTING_PUBLICATION) seriesPages.push(await timeRequest(path));
    noteFirstChanges(round, seriesPages);
    if (FAIL_REAL_INTEREST) noteRealInterest(round, seriesPages);
    slowestPage = Math.max(slowestPage, ...results.map((result) => result.seconds), ...seriesPages.map((result) => result.seconds));
    const elapsed = String(Math.round((Date.now() - startedAt) / 1000)).padStart(3);
    console.log(`t=${elapsed}s  ${results.slice(0, 3).map(describe).join("   ")}   ${describe(results[3])} ${servedRelease(results[3])}`);
    await new Promise((resolve) => setTimeout(resolve, ROUND_PAUSE_MS));
  }
  clearInterval(poller);
  for (const path of PAGES_PRINTING_PUBLICATION) console.log(`${path}: ${changedAtRound.has(path) ? `shows the second release from round ${changedAtRound.get(path)} (switch at round ${SWITCH_AT_ROUND})` : "never changed"}`);
  if (FAIL_REAL_INTEREST) console.log(`real interest shown from round ${realInterestShownAtRound} (table back at round ${TABLE_RECOVERS_AT_ROUND}, snapshot period ${REVALIDATE_SECONDS}s)`);
  console.log(`slowest page ${slowestPage.toFixed(2)}s; /healthz ${healthSeconds.length} polls, slowest ${Math.max(...healthSeconds).toFixed(2)}s`);
  console.log(`memory peak of the scope: ${memoryPeakMiB().toFixed(0)} MiB of 256`);
}

const stub = startSnapshotStub();
const server = spawn(scope[0], scope.slice(1), { stdio: "inherit" });
try {
  await waitUntilReady();
  await visitManyPages();
  await runRounds();
} finally {
  spawn("systemctl", ["--user", "stop", `${SCOPE_NAME}.scope`]);
  server.kill("SIGTERM");
  stub.stop(true);
}
