import type { NextConfig } from "next";

const nextConfig: NextConfig = {
  /* config options here */
  cacheComponents: true,
  partialPrefetching: true,
  // The shared snapshot readers in server/ name this profile; cruzeiro/next.config.mjs defines it too, with a period it can shorten for measuring.
  cacheLife: { snapshot: { stale: 300, revalidate: 600, expire: 86400 } },
};

export default nextConfig;
