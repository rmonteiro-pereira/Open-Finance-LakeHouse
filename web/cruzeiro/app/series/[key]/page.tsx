import { UrlState } from "../../../components/url-controls";
import { connection } from "next/server";
import { notFound } from "next/navigation";
import { getPreparedReleaseAt, getReleasePath, getSeriesKeys } from "../../../../server/series-release";
import { withheldKeys } from "../../../domain/series";
import { parsePeriod, type ParsedQuery, type Query } from "../../../domain/query";
import type { Period } from "../../../domain/numbers";
import { ScreenState, StateNotice } from "../../../components/screen-state";
import { field, parseQuery } from "../../../domain/query";
import { SeriesView } from "../../../components/series-view";
import { CachedSeriesView } from "../../../components/cached-series-view";
import { cacheableSeriesView } from "../../../domain/series-view-request";

/** A public series; withheld and unknown keys resolve to not found. */
export default async function SeriesPage({ params, searchParams }: { params: Promise<{ key: string }>; searchParams: Promise<Query> }) {
  const { key } = await params;
  if (withheldKeys.has(key)) notFound();
  const rawQuery = await searchParams;

  const releasePath = await getReleasePath();
  const keys = await getSeriesKeys(releasePath);
  if (!keys.includes(key)) notFound();
  const query = parseQuery(rawQuery, keys, "series");
  if (["loading", "error", "empty"].includes(field(query, "state"))) return <ScreenState query={query} path={`/series/${key}`} />;
  await connection();
  const period = parsePeriod(query);
  const cacheableRequest = cacheableSeriesView(key, period, query, new Date().getUTCFullYear());
  return (
    <UrlState query={query}>
      <StateNotice query={query} path={`/series/${key}`} />
      {cacheableRequest ? <CachedSeriesView releasePath={releasePath} request={cacheableRequest} /> : await drawSeriesView(releasePath, key, period, query)}
    </UrlState>
  );
}

/** A page with a comparison or second line of the visitor's choosing is drawn for that request only. */
async function drawSeriesView(releasePath: string, key: string, period: Period, query: ParsedQuery) {
  const { series, generatedAt } = await getPreparedReleaseAt(releasePath);
  const item = series.find((entry) => entry.key === key);
  if (!item) notFound();
  return <SeriesView item={item} series={series} period={period} query={query} generatedAt={generatedAt} />;
}
