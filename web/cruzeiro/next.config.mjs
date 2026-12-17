import path from "node:path";
import { fileURLToPath } from "node:url";
import { SNAPSHOT_CACHE_PROFILE } from "../server/snapshot-cache-profile.mjs";
import { positiveInteger } from "./positive-integer.mjs";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");

const securityHeaders = [
  { key: "Content-Security-Policy", value: "frame-ancestors 'none'" },
  { key: "X-Content-Type-Options", value: "nosniff" },
  { key: "Referrer-Policy", value: "strict-origin-when-cross-origin" },
];

// `CRUZEIRO_CACHE_REVALIDATE_SECONDS` shortens the renewal period for the renewal measurement; Next reads it when the config loads, so set it at build time for a standalone server.
const snapshotRevalidateSeconds = positiveInteger("CRUZEIRO_CACHE_REVALIDATE_SECONDS", SNAPSHOT_CACHE_PROFILE.revalidate);

export default {
  output: "standalone",
  // The snapshot reader in ../server uses `use cache`, which Next only accepts with cache components on.
  cacheComponents: true,
  partialPrefetching: true,
  cacheLife: { snapshot: { ...SNAPSHOT_CACHE_PROFILE, revalidate: snapshotRevalidateSeconds } },
  // Serves an entry past its revalidate time while a fresh one is read in the background.
  cacheHandlers: { default: path.join(path.dirname(fileURLToPath(import.meta.url)), "stale-while-revalidate-cache.mjs") },
  outputFileTracingRoot: root,
  turbopack: { root },
  async headers() {
    return [{ source: "/:path*", headers: securityHeaders }];
  },
};
