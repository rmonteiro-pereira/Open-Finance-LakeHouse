import type { NextConfig } from "next";
import { SNAPSHOT_CACHE_PROFILE } from "./server/snapshot-cache-profile.mjs";

const nextConfig: NextConfig = {
  /* config options here */
  cacheComponents: true,
  partialPrefetching: true,
  // The shared snapshot readers in server/ name this profile, so every app that imports them defines it.
  cacheLife: { snapshot: SNAPSHOT_CACHE_PROFILE },
};

export default nextConfig;
