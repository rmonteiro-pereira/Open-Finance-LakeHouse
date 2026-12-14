import { notFound } from "next/navigation";
import { getPublicSnapshot } from "../../../../server/snapshot";
import { prepareSeries, withheldKeys } from "../../../domain/series";
import { parsePeriod, type Query } from "../../../domain/query";
import { ScreenState, StateNotice } from "../../../components/screen-state";
import { field } from "../../../domain/query";
import { SeriesView } from "../../../components/series-view";

/** A public series; withheld and unknown keys resolve to not found. */
export default async function SeriesPage({ params, searchParams }: { params: Promise<{ key: string }>; searchParams: Promise<Query> }) {
  const { key } = await params;
  if (withheldKeys.has(key)) notFound();
  const query = await searchParams;
  const snapshot = await getPublicSnapshot();
  const series = prepareSeries(snapshot);
  const item = series.find((entry) => entry.key === key);
  if (!item) notFound();
  if (["loading", "error", "empty"].includes(field(query, "state"))) return <ScreenState query={query} path={`/series/${key}`} />;
  return (
    <>
      <StateNotice query={query} path={`/series/${key}`} />
      <SeriesView item={item} series={series} period={parsePeriod(query)} query={query} generatedAt={snapshot.manifest.generated_at} />
    </>
  );
}
