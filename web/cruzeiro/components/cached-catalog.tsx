import { cacheLife } from "next/cache";
import { getPreparedReleaseAt } from "../../server/series-release";
import { publicationLabel } from "../domain/numbers";
import { parseQuery } from "../domain/query";
import { Catalog } from "./catalog";

/**
 * The catalog with no filter, search or selection, drawn once per release and then served from the cache.
 * It takes only the release path, which is the whole key, and holds nothing about the visitor: the follow and save buttons read the session in the browser.
 */
export async function CachedCatalog({ releasePath }: { releasePath: string }) {
  "use cache";
  cacheLife("max");

  const release = await getPreparedReleaseAt(releasePath);
  if (release.renewsEarly) cacheLife("snapshot");
  const query = parseQuery(
    {},
    release.series.map((item) => item.key),
    "catalog",
  );
  return <Catalog series={release.series} query={query} publication={publicationLabel(release.generatedAt)} />;
}
