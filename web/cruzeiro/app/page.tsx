import { getCatalogIndex } from "../../server/snapshot";
import { homeFigures } from "../domain/series";
import { Entry } from "../components/entry";
import { ScreenState, StateNotice } from "../components/screen-state";
import { field, parseQuery, type Query } from "../domain/query";

/** Search and entry points use the catalog of the pinned public release, and never download observations. */
export default async function HomePage({ searchParams }: { searchParams: Promise<Query> }) {
  const query = parseQuery(await searchParams, [], "public");
  if (["loading", "error", "empty"].includes(field(query, "state"))) return <ScreenState query={query} path="/" />;
  const figures = homeFigures(await getCatalogIndex());
  const layers = ["bronze", "prata", "ouro"];
  return (
    <>
      <StateNotice query={query} path="/" />
      <Entry count={figures.series} sources={figures.sources} layers={layers.length} />
    </>
  );
}
