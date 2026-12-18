// Cache handler for `use cache` that keeps serving an entry after its `revalidate` time, until its `expire` time.
// Next then renews the entry in the background, so the visitor who arrives just after the renewal time does not wait for it.
// Next's built-in handler drops an entry at `revalidate`, which made that visitor wait for the whole snapshot read (seconds at 300m of CPU).
// Entries live in memory only, never past their expire time, and never beyond a total byte budget: the least recently read entries go first.
// An entry larger than the whole budget is not stored. The site never invalidates by tag.

import { positiveInteger } from "./positive-integer.mjs";

const DEFAULT_MAX_BYTES = 64 * 1024 * 1024;
// An entry evicted after being read this recently was still in use, so the budget is too small. Older ones belong to a release that was replaced and go quietly.
const RECENTLY_READ_MS = 10 * 60 * 1000;

function streamOf(bytes) {
  return new ReadableStream({
    start(controller) {
      controller.enqueue(bytes);
      controller.close();
    },
  });
}

function logRefusal(event) {
  console.warn(JSON.stringify({ level: "warn", source: "stale-while-revalidate-cache", ...event }));
}

/** `log` receives one object per entry refused for size or evicted while still being read, the two signs the budget is too small. */
export function createStaleWhileRevalidateCache(maxBytes, log = logRefusal) {
  // A Map iterates in insertion order, so the first key is the least recently used one.
  const entries = new Map();
  let totalBytes = 0;

  function remove(key) {
    const stored = entries.get(key);
    if (!stored) return;
    totalBytes -= stored.value.byteLength;
    entries.delete(key);
  }

  function dropExpired(now) {
    for (const [key, stored] of [...entries]) {
      if (now > stored.timestamp + stored.expire * 1000) remove(key);
    }
  }

  function dropLeastRecentlyUsedUntilItFits(incomingBytes, now) {
    for (const [key, stored] of [...entries]) {
      if (totalBytes + incomingBytes <= maxBytes) return;
      if (now - stored.lastReadAt < RECENTLY_READ_MS) log({ event: "evicted_fresh_entry", key, bytes: stored.value.byteLength, maxBytes });
      remove(key);
    }
  }

  return {
    async get(cacheKey) {
      const stored = entries.get(cacheKey);
      if (!stored) return undefined;
      entries.delete(cacheKey);
      stored.lastReadAt = Date.now();
      entries.set(cacheKey, stored);
      return { ...stored, value: streamOf(stored.value) };
    },

    async set(cacheKey, pendingEntry) {
      const entry = await pendingEntry;
      const value = new Uint8Array(await new Response(entry.value).arrayBuffer());
      remove(cacheKey);
      if (value.byteLength > maxBytes) {
        log({ event: "entry_larger_than_budget", key: cacheKey, bytes: value.byteLength, maxBytes });
        return;
      }
      const now = Date.now();
      dropExpired(now);
      dropLeastRecentlyUsedUntilItFits(value.byteLength, now);
      entries.set(cacheKey, { ...entry, value, lastReadAt: now });
      totalBytes += value.byteLength;
    },

    async refreshTags() {},

    async getExpiration() {
      return 0;
    },

    async updateTags() {
      throw new Error("tag invalidation not supported: this cache never expects revalidateTag, updateTag or revalidatePath.");
    },
  };
}

export default createStaleWhileRevalidateCache(positiveInteger("CRUZEIRO_CACHE_MAX_BYTES", DEFAULT_MAX_BYTES));
