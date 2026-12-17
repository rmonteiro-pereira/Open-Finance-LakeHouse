// The `snapshot` cache profile that the readers in this folder name through `cacheLife("snapshot")`.
// Every app that imports those readers must define it in its Next config, or its typed `cacheLife` and its build reject the name.
// The snapshot changes once a day; ten minutes is how late a site may notice.
export const SNAPSHOT_CACHE_PROFILE = { stale: 300, revalidate: 600, expire: 86400 };
