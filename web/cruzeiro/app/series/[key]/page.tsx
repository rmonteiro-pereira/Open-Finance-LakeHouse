import { UrlState } from "../../../components/url-controls";
import { connection } from "next/server";
import { notFound } from "next/navigation";
import { getPublicSnapshot } from "../../../../server/snapshot";
import { prepareSeries, withheldKeys } from "../../../domain/series";
import { parsePeriod, type Query } from "../../../domain/query";
import { ScreenState, StateNotice } from "../../../components/screen-state";
import { field, parseQuery } from "../../../domain/query";
import { SeriesView } from "../../../components/series-view";

/** A public series; withheld and unknown keys resolve to not found. */
export default async function SeriesPage({ params, searchParams }: { params: Promise<{ key: string }>; searchParams: Promise<Query> }) {
  const { key } = await params;
  if (withheldKeys.has(key)) notFound();
  const rawQuery = await searchParams;

  const snapshot = await getPublicSnapshot();
  const series = prepareSeries(snapshot);
  const query = parseQuery(
    rawQuery,
    series.map((item) => item.key),
    "series",
  );
  const item = series.find((entry) => entry.key === key);
  if (!item) notFound();
  if (["loading", "error", "empty"].includes(field(query, "state"))) return <ScreenState query={query} path={`/series/${key}`} />;
  await connection();
  return (
    <UrlState query={query}>
      <StateNotice query={query} path={`/series/${key}`} />
      <SeriesView item={item} series={series} period={parsePeriod(query)} query={query} generatedAt={snapshot.manifest.generated_at} />
    </UrlState>
  );
}
