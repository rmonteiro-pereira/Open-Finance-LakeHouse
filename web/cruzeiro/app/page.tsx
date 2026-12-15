import { getPublicSnapshot } from "../../server/snapshot";
import { prepareSeries } from "../domain/series";
import { Entry } from "../components/entry";
import { ScreenState, StateNotice } from "../components/screen-state";
import { field, parseQuery, type Query } from "../domain/query";

/** Search and entry points use the catalog of the pinned public release. */
export default async function HomePage({ searchParams }: { searchParams: Promise<Query> }) {
  const query = parseQuery(await searchParams, [], "public");
  if (["loading", "error", "empty"].includes(field(query, "state"))) return <ScreenState query={query} path="/" />;
  const snapshot = await getPublicSnapshot();
  const series = prepareSeries(snapshot).filter((item) => item.layer !== "ouro");
  const sources = new Set(series.map((item) => item.sourceLabel)).size;
  const layers = ["bronze", "prata", "ouro"];
  return (
    <>
      <StateNotice query={query} path="/" />
      <Entry count={series.length} sources={sources} layers={layers.length} />
    </>
  );
}
