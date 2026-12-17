// Cache handler for `use cache` that keeps serving an entry after its `revalidate` time, until its `expire` time.
// Next then renews the entry in the background, so the visitor who arrives just after the renewal time does not wait for it.
// Next's built-in handler drops an entry at `revalidate`, which made that visitor wait for the whole snapshot read (seconds at 300m of CPU).
// Entries live in memory only, never past their expire time, and never beyond a total byte budget: the least recently read entries go first.
// An entry larger than the whole budget is not stored. The site never invalidates by tag.

const DEFAULT_MAX_BYTES = 64 * 1024 * 1024;

function streamOf(bytes) {
  return new ReadableStream({
    start(controller) {
      controller.enqueue(bytes);
      controller.close();
    },
  });
}

export function createStaleWhileRevalidateCache(maxBytes) {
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

  function dropLeastRecentlyUsedUntilItFits(incomingBytes) {
    for (const key of [...entries.keys()]) {
      if (totalBytes + incomingBytes <= maxBytes) return;
      remove(key);
    }
  }

  return {
    async get(cacheKey) {
      const stored = entries.get(cacheKey);
      if (!stored) return undefined;
      entries.delete(cacheKey);
      entries.set(cacheKey, stored);
      return { ...stored, value: streamOf(stored.value) };
    },

    async set(cacheKey, pendingEntry) {
      const entry = await pendingEntry;
      const value = new Uint8Array(await new Response(entry.value).arrayBuffer());
      remove(cacheKey);
      if (value.byteLength > maxBytes) return;
      dropExpired(Date.now());
      dropLeastRecentlyUsedUntilItFits(value.byteLength);
      entries.set(cacheKey, { ...entry, value });
      totalBytes += value.byteLength;
    },

    async refreshTags() {},

    async getExpiration() {
      return 0;
    },

    async updateTags() {},
  };
}

export default createStaleWhileRevalidateCache(Number(process.env.CRUZEIRO_CACHE_MAX_BYTES ?? DEFAULT_MAX_BYTES));
