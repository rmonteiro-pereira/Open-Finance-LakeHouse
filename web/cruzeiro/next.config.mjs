import path from "node:path";
import { fileURLToPath } from "node:url";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
export default {
  output: "standalone",
  // The snapshot reader in ../server uses `use cache`, which Next only accepts with cache components on.
  cacheComponents: true,
  partialPrefetching: true,
  outputFileTracingRoot: root,
  turbopack: { root },
};
