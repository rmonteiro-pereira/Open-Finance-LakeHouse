import path from "node:path";
import { fileURLToPath } from "node:url";
import { positiveInteger } from "./positive-integer.mjs";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");

const securityHeaders = [
  { key: "Content-Security-Policy", value: "frame-ancestors 'none'" },
  { key: "X-Content-Type-Options", value: "nosniff" },
  { key: "Referrer-Policy", value: "strict-origin-when-cross-origin" },
];

// The snapshot changes once a day; ten minutes is how late the site may notice.
// `CRUZEIRO_CACHE_REVALIDATE_SECONDS` shortens it for the renewal measurement; Next reads it when the config loads, so set it at build time for a standalone server.
const snapshotRevalidateSeconds = positiveInteger("CRUZEIRO_CACHE_REVALIDATE_SECONDS", 600);

export default {
  output: "standalone",
  // The snapshot reader in ../server uses `use cache`, which Next only accepts with cache components on.
  cacheComponents: true,
  partialPrefetching: true,
  cacheLife: { snapshot: { stale: 300, revalidate: snapshotRevalidateSeconds, expire: 86400 } },
  // Serves an entry past its revalidate time while a fresh one is read in the background.
  cacheHandlers: { default: path.join(path.dirname(fileURLToPath(import.meta.url)), "stale-while-revalidate-cache.mjs") },
  outputFileTracingRoot: root,
  turbopack: { root },
  async headers() {
    return [{ source: "/:path*", headers: securityHeaders }];
  },
};
