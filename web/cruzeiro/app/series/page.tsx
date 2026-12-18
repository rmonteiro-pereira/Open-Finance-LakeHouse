import { UrlState } from "../../components/url-controls";
import { getPreparedRelease, getReleasePath, getSeriesKeys } from "../../../server/series-release";
import type { Query } from "../../domain/query";
import { ScreenState, StateNotice } from "../../components/screen-state";
import { field, isPlainCatalogAddress, parseQuery } from "../../domain/query";
import { Catalog } from "../../components/catalog";
import { publicationLabel } from "../../domain/numbers";
import { CachedCatalog } from "../../components/cached-catalog";

/** Public live catalog with shareable filters and detail selection. */
export default async function CatalogPage({ searchParams }: { searchParams: Promise<Query> }) {
  const rawQuery = await searchParams;

  if (["loading", "error", "empty"].includes(field(rawQuery, "state"))) return <ScreenState query={parseQuery(rawQuery, [], "public")} path="/series" />;
  if (isPlainCatalogAddress(rawQuery)) return <PlainCatalog />;
  const { series, generatedAt } = await getPreparedRelease();
  const query = parseQuery(
    rawQuery,
    series.map((item) => item.key),
    "catalog",
  );
  const publication = publicationLabel(generatedAt);
  return (
    <UrlState query={query}>
      <StateNotice query={query} path="/series" />
      <Catalog series={series} query={query} publication={publication} />
    </UrlState>
  );
}

/** The catalog with no filters is the same for everyone, so it is drawn once per release. */
async function PlainCatalog() {
  const releasePath = await getReleasePath();
  // This query is only for the address state around the cached catalog, which parses the same empty address itself.
  const query = parseQuery({}, await getSeriesKeys(releasePath), "catalog");
  return (
    <UrlState query={query}>
      <StateNotice query={query} path="/series" />
      <CachedCatalog releasePath={releasePath} />
    </UrlState>
  );
}
