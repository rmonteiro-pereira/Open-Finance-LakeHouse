// Cache handler for `use cache` that keeps serving an entry after its `revalidate` time, until its `expire` time.
// Next then renews the entry in the background, so the visitor who arrives just after the renewal time does not wait for it.
// Next's built-in handler drops an entry at `revalidate`, which made that visitor wait for the whole snapshot read (seconds at 300m of CPU).
// Entries live in memory only; the site has a handful of keys and never invalidates by tag.

const entries = new Map();

function streamOf(bytes) {
  return new ReadableStream({
    start(controller) {
      controller.enqueue(bytes);
      controller.close();
    },
  });
}

function dropExpired(now) {
  for (const [key, stored] of entries) {
    if (now > stored.timestamp + stored.expire * 1000) entries.delete(key);
  }
}

const handler = {
  async get(cacheKey) {
    const stored = entries.get(cacheKey);
    if (!stored) return undefined;
    return { ...stored, value: streamOf(stored.value) };
  },

  async set(cacheKey, pendingEntry) {
    const entry = await pendingEntry;
    const value = new Uint8Array(await new Response(entry.value).arrayBuffer());
    dropExpired(Date.now());
    entries.set(cacheKey, { ...entry, value });
  },

  async refreshTags() {},

  async getExpiration() {
    return 0;
  },

  async updateTags() {},
};

export default handler;
