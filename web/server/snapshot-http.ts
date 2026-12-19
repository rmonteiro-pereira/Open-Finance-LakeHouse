import type { AsyncBuffer } from "hyparquet";

const MAX_IN_FLIGHT = 6;
const START_INTERVAL_MS = 70;
const MAX_ATTEMPTS = 4;
const sleep = (milliseconds: number) => new Promise<void>((resolve) => setTimeout(resolve, milliseconds));

type SnapshotBody = { status: number; bytes: ArrayBuffer };
type SnapshotRequest = (url: string, headers?: HeadersInit, signal?: AbortSignal) => Promise<SnapshotBody>;

/** Share admission across JSON, whole-file and range reads, including retries and body consumption. */
export function createSnapshotRequest(fetchBody: typeof fetch = (...args) => fetch(...args)): SnapshotRequest {
  let active = 0;
  let lastStarted = -Infinity;
  const waiting: (() => void)[] = [];
  // Serial admission spaces starts even when a busy event loop delays several timers together.
  let admission = Promise.resolve();

  async function acquire() {
    if (active >= MAX_IN_FLIGHT) await new Promise<void>((resolve) => waiting.push(resolve));
    else active++;
    const turn = admission.then(async () => {
      const delay = START_INTERVAL_MS - (performance.now() - lastStarted);
      if (delay > 0) await sleep(delay);
      lastStarted = performance.now();
    });
    admission = turn;
    await turn;
  }

  function release() {
    const next = waiting.shift();
    if (next) next();
    else active--;
  }

  return async (url, headers, signal) => {
    for (let attempt = 0; ; attempt++) {
      await acquire();
      try {
        const timeout = AbortSignal.timeout(30_000);
        const response = await fetchBody(url, {
          headers,
          signal: signal ? AbortSignal.any([signal, timeout]) : timeout,
          redirect: "error",
          cache: "no-store",
        });
        const retryable = response.status === 429 || response.status >= 500;
        if (!response.ok) {
          await response.body?.cancel();
          if (!retryable || attempt === MAX_ATTEMPTS - 1) throw new Error(`snapshot: ${url} answered ${response.status}`);
        } else {
          return { status: response.status, bytes: await response.arrayBuffer() };
        }
      } finally {
        release();
      }
      await sleep(100 * 2 ** attempt);
    }
  };
}

/** All snapshot readers in this process share the public endpoint's request budget. */
const processSnapshot = globalThis as typeof globalThis & { __oflSnapshotRequest?: SnapshotRequest };
export const requestSnapshot = (processSnapshot.__oflSnapshotRequest ??= createSnapshotRequest());

/** Cache successful byte ranges locally to a read, removing rejected promises before another slice can reuse them. */
export function snapshotRangeBuffer(url: string, byteLength: number, request: SnapshotRequest = requestSnapshot): AsyncBuffer {
  const ranges = new Map<string, { start: number; end: number; data: Promise<ArrayBuffer> }>();
  let whole: ArrayBuffer | undefined;

  return {
    byteLength,
    async slice(start, end = byteLength) {
      if (whole) return whole.slice(start, end);
      for (const range of ranges.values()) {
        if (start >= range.start && end <= range.end) return (await range.data).slice(start - range.start, end - range.start);
      }
      const key = `${start}:${end}`;
      const data = request(url, { Range: `bytes=${start}-${end - 1}` })
        .then(({ status, bytes }) => {
          if (status === 200) {
            whole = bytes;
            return bytes.slice(start, end);
          }
          if (status !== 206) throw new Error(`snapshot: ${url} returned unexpected range status ${status}`);
          return bytes;
        })
        .catch((error) => {
          ranges.delete(key);
          throw error;
        });
      ranges.set(key, { start, end, data });
      return data;
    },
  };
}
