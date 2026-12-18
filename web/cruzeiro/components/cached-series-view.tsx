import { cacheLife } from "next/cache";
import { getPreparedReleaseAt } from "../../server/series-release";
import type { SeriesViewRequest } from "../domain/series-view-request";
import { SeriesView } from "./series-view";

/**
 * A series page body drawn once per release and request, then served from the cache.
 * Everything it shows is a function of the release and of the request, so it holds nothing about the visitor:
 * the follow button and the header read the session in the browser, and the address state wraps this component from outside.
 * The arguments are plain strings and numbers on purpose: they are the cache key, and the series themselves are read inside from the release's own entry.
 */
export async function CachedSeriesView({ releasePath, request }: { releasePath: string; request: SeriesViewRequest }) {
  "use cache";
  cacheLife("max");

  const release = await getPreparedReleaseAt(releasePath);
  if (release.renewsEarly) cacheLife("snapshot");
  const item = release.series.find((entry) => entry.key === request.seriesKey);
  if (!item) throw new Error(`series ${request.seriesKey} is not in release ${release.runId}`);
  return <SeriesView item={item} series={release.series} period={request.period} query={{ tab: request.tab }} generatedAt={release.generatedAt} />;
}
