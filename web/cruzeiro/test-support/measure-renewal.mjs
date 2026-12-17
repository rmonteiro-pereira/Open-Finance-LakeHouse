// Measures what a cache renewal costs the pages, at the dev pod limits (300m CPU, 256 MiB, no swap).
// Usage: bun cruzeiro/test-support/measure-renewal.mjs [SNAPSHOT_URL]   (run from web/, after `bun run cruzeiro:build`)
// The server runs under a systemd scope with those limits and renews its cache every REVALIDATE_SECONDS.
import { spawn, spawnSync } from "node:child_process";

const SNAPSHOT_URL = process.argv[2] ?? "https://ofl.vanir.dev.br";
const PORT = 3917;
const SCOPE_NAME = "cruzeiro-renewal-measure";
const REVALIDATE_SECONDS = 40;
const PAGES = ["/", "/series", "/acoes", "/healthz"];
const ROUNDS_AFTER_WARM = 14;
const ROUND_PAUSE_MS = 6000;
const PAGE_DEADLINE_MS = 60_000;

const scope = [
  "systemd-run", "--user", "--scope", "-q", `--unit=${SCOPE_NAME}`, "-p", "MemoryMax=256M", "-p", "MemorySwapMax=0", "-p", "CPUQuota=30%",
  "env", `PORT=${PORT}`, `SNAPSHOT_URL=${SNAPSHOT_URL}`, `CRUZEIRO_CACHE_REVALIDATE_SECONDS=${REVALIDATE_SECONDS}`,
  "bun", "run", "cruzeiro:start",
];
const server = spawn(scope[0], scope.slice(1), { stdio: "inherit" });
const origin = `http://127.0.0.1:${PORT}`;

async function timeRequest(path) {
  const started = performance.now();
  try {
    const response = await fetch(origin + path, { signal: AbortSignal.timeout(PAGE_DEADLINE_MS) });
    await response.arrayBuffer();
    return `${response.status} ${((performance.now() - started) / 1000).toFixed(2)}s`;
  } catch (error) {
    return `ERR ${error.name} ${((performance.now() - started) / 1000).toFixed(2)}s`;
  }
}

async function waitUntilReady() {
  for (let attempt = 0; attempt < 240; attempt++) {
    const answer = await fetch(`${origin}/readyz`).then((response) => response.status, () => 0);
    if (answer === 200) return;
    await new Promise((resolve) => setTimeout(resolve, 500));
  }
  throw new Error("the server never became ready");
}

// Health checks run on their own every second, as a probe would, in parallel with the page requests.
const healthSamples = [];
function pollHealth() {
  return setInterval(async () => {
    const reading = await timeRequest("/healthz");
    healthSamples.push({ at: Date.now(), reading });
  }, 1000);
}

try {
  await waitUntilReady();
  const startedAt = Date.now();
  const poller = pollHealth();
  console.log(`ready; renewal every ${REVALIDATE_SECONDS}s; columns: ${PAGES.slice(0, 3).join("  ")}`);
  for (let round = 0; round < ROUNDS_AFTER_WARM; round++) {
    const readings = [];
    for (const path of PAGES.slice(0, 3)) readings.push(await timeRequest(path));
    console.log(`t=${String(Math.round((Date.now() - startedAt) / 1000)).padStart(3)}s  ${readings.join("   ")}`);
    await new Promise((resolve) => setTimeout(resolve, ROUND_PAUSE_MS));
  }
  clearInterval(poller);
  const seconds = healthSamples.map((sample) => Number(sample.reading.split(" ")[1].replace("s", "")));
  const failures = healthSamples.filter((sample) => !sample.reading.startsWith("200")).length;
  console.log(`/healthz: ${healthSamples.length} polls, slowest ${Math.max(...seconds).toFixed(2)}s, not-200 ${failures}`);
  const peak = spawnSync("systemctl", ["--user", "show", `${SCOPE_NAME}.scope`, "-p", "MemoryPeak", "--value"], { encoding: "utf8" }).stdout.trim();
  console.log(`memory peak of the scope: ${(Number(peak) / 1024 / 1024).toFixed(0)} MiB of 256`);
} finally {
  spawn("systemctl", ["--user", "stop", `${SCOPE_NAME}.scope`]);
  server.kill("SIGTERM");
}
