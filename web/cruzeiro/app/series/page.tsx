import { getPublicSnapshot } from "../../../server/snapshot";
import { prepareSeries } from "../../domain/series";
import type { Query } from "../../domain/query";
import { ScreenState, StateNotice } from "../../components/screen-state";
import { field } from "../../domain/query";
import { Catalog } from "../../components/catalog";

/** Public live catalog with shareable filters and detail selection. */
export default async function CatalogPage({ searchParams }: { searchParams: Promise<Query> }) {
  const query = await searchParams;
  if (["loading", "error", "empty"].includes(field(query, "state"))) return <ScreenState query={query} path="/series" />;
  const snapshot = await getPublicSnapshot();
  const publication = new Intl.DateTimeFormat("pt-BR", { dateStyle: "short", timeStyle: "short", timeZone: "America/Sao_Paulo" }).format(new Date(snapshot.manifest.generated_at));
  return (
    <>
      <StateNotice query={query} path="/series" />
      <Catalog series={prepareSeries(snapshot)} query={query} publication={publication} />
    </>
  );
}
