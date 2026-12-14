import { UrlState } from "../../components/url-controls";
import { getPublicSnapshot } from "../../../server/snapshot";
import { prepareSeries } from "../../domain/series";
import type { Query } from "../../domain/query";
import { ScreenState, StateNotice } from "../../components/screen-state";
import { field, parseQuery } from "../../domain/query";
import { Catalog } from "../../components/catalog";

/** Public live catalog with shareable filters and detail selection. */
export default async function CatalogPage({ searchParams }: { searchParams: Promise<Query> }) {
  const rawQuery = await searchParams;

  if (["loading", "error", "empty"].includes(field(rawQuery, "state"))) return <ScreenState query={parseQuery(rawQuery, [], "public")} path="/series" />;
  const snapshot = await getPublicSnapshot();
  const series = prepareSeries(snapshot);
  const query = parseQuery(
    rawQuery,
    series.map((item) => item.key),
    "catalog",
  );
  const publication = new Intl.DateTimeFormat("pt-BR", { dateStyle: "short", timeStyle: "short", timeZone: "America/Sao_Paulo" }).format(new Date(snapshot.manifest.generated_at));
  return (
    <UrlState query={query}>
      <StateNotice query={query} path="/series" />
      <Catalog series={series} query={query} publication={publication} />
    </UrlState>
  );
}
