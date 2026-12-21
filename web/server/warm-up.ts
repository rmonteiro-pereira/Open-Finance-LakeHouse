import { treasuryBondPath } from "../cruzeiro/domain/treasury-bonds";

// Fills the snapshot caches once at server start by asking the server for its own heavy pages, one at a time.
// A page is the only way to fill the caches: a cached read cannot run outside a request.
// The reads run in sequence because on a small server (15% of a CPU) concurrent cold reads starve the health check.

type WarmState = { ready: boolean };

// The instrumentation hook and the route handlers are bundled apart, so the flag lives on globalThis to be shared.
const state: WarmState = ((globalThis as { __cruzeiroWarm?: WarmState }).__cruzeiroWarm ??= { ready: false });

// One page per cached read: the catalog (home), the observations (series), the prices (stock list), the treasury summary.
const WARM_PATHS = ["/", "/series", "/acoes", "/renda-fixa"];
const LISTEN_POLL_MS = 250;
const LISTEN_GIVE_UP_MS = 60_000;
const PAGE_DEADLINE_MS = 60_000;

// Limit overlapping cold renders and give visitors CPU time between them on a small pod.
const BOND_WARMUP_CONCURRENCY = 1;
const BOND_WARMUP_PAUSE_MS = 1_000;

/** Whether the first reads finished, or gave up: a failed read is retried by the first page that needs it. */
export function isWarm(): boolean {
  return state.ready;
}

async function waitUntilListening(origin: string): Promise<boolean> {
  const giveUpAt = Date.now() + LISTEN_GIVE_UP_MS;
  while (Date.now() < giveUpAt) {
    const answered = await fetch(`${origin}/healthz`, { signal: AbortSignal.timeout(2000) }).then(
      () => true,
      () => false,
    );
    if (answered) return true;
    await new Promise((resolve) => setTimeout(resolve, LISTEN_POLL_MS));
  }
  return false;
}

/** Ask the server for each heavy page in turn, then report ready. Never throws: a page that fails is read again when a visitor asks. */
export async function warmSnapshotCaches(): Promise<void> {
  const origin = `http://127.0.0.1:${process.env.PORT ?? "3000"}`;
  if (await waitUntilListening(origin)) {
    for (const path of WARM_PATHS) {
      await fetch(`${origin}${path}`, { signal: AbortSignal.timeout(PAGE_DEADLINE_MS) }).then(
        (response) => response.arrayBuffer(),
        (error: unknown) => console.error(`warm-up of ${path} failed`, error),
      );
    }
  }
  state.ready = true;
}

let latestBondRelease: string | undefined;
let pendingBonds: string[] = [];
let warmingBonds = false;

/** Renew the background queue when the snapshot cache discovers a new release. */
export function scheduleBondWarmup(releasePath: string, bondKeys: string[]): void {
  if (latestBondRelease === releasePath) return;
  latestBondRelease = releasePath;
  pendingBonds = [...new Set(bondKeys)];
  if (!warmingBonds) void warmBondPages();
}

async function warmBondPages(): Promise<void> {
  warmingBonds = true;
  const origin = `http://127.0.0.1:${process.env.PORT ?? "3000"}`;
  try {
    while (!isWarm()) await new Promise((resolve) => setTimeout(resolve, LISTEN_POLL_MS));
    while (pendingBonds.length) {
      const batch = pendingBonds.splice(0, BOND_WARMUP_CONCURRENCY);
      await Promise.all(batch.map((bondKey) => warmBondPage(origin, bondKey)));
      // Keep the pause after the last request too, in case a new release is queued immediately.
      await new Promise((resolve) => setTimeout(resolve, BOND_WARMUP_PAUSE_MS));
    }
  } finally {
    warmingBonds = false;
  }
}

async function warmBondPage(origin: string, bondKey: string): Promise<void> {
  const path = treasuryBondPath(bondKey);
  try {
    const response = await fetch(`${origin}${path}`, { signal: AbortSignal.timeout(PAGE_DEADLINE_MS) });
    await response.arrayBuffer();
    if (!response.ok) throw new Error(`HTTP ${response.status}`);
  } catch (error) {
    console.error(`warm-up of ${path} failed`, error);
  }
}
