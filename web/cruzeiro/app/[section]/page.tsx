import { UrlState } from "../../components/url-controls";
import { Comparison } from "../../components/comparison";
import { Connect } from "../../components/connect";
import { getPublicSnapshot } from "../../../server/snapshot";
import { prepareSeries } from "../../domain/series";
import { Panel } from "../../components/panel";
import { ScreenState, StateNotice } from "../../components/screen-state";
import { field, parseQuery, type Query } from "../../domain/query";
import { notFound } from "next/navigation";
import { readStockCodes, readStockHistory } from "../../../server/stock-prices";
import { stockAsSeries } from "../../domain/stock-series";
import type { DisplaySeries } from "../../domain/series";

/** The watchlist stocks as comparable series. Empty while the release has no prices. */
async function readStockSeries(): Promise<DisplaySeries[]> {
  const companies = (await readStockCodes().catch(() => null)) ?? [];
  const histories = await Promise.all(companies.map((company) => readStockHistory(company.code)));
  return companies.flatMap((company, index) => (histories[index] ? [stockAsSeries(company, histories[index])] : []));
}
/** Public overview, comparison and connection routes share one snapshot reader. */
export default async function PublicSectionPage({ params, searchParams }: { params: Promise<{ section: string }>; searchParams: Promise<Query> }) {
  const { section } = await params;
  if (!["painel", "comparar", "conectar"].includes(section)) notFound();
  const rawQuery = await searchParams;

  const path = `/${section}`;
  if (["loading", "error", "empty"].includes(field(rawQuery, "state"))) return <ScreenState query={parseQuery(rawQuery, [], "public")} path={path} />;
  const snapshot = await getPublicSnapshot();
  const series = prepareSeries(snapshot);
  const comparable = section === "comparar" ? [...series, ...(await readStockSeries())] : series;
  const query = parseQuery(
    rawQuery,
    comparable.map((item) => item.key),
    section === "comparar" ? "comparison" : "public",
  );
  const publication = new Intl.DateTimeFormat("pt-BR", { dateStyle: "short", timeStyle: "short", timeZone: "America/Sao_Paulo" }).format(new Date(snapshot.manifest.generated_at));
  let content = <Panel series={series} query={query} publication={publication} />;
  if (section === "comparar") content = <Comparison series={comparable} query={query} />;
  if (section === "conectar") content = <Connect tab={field(query, "tab")} series={series} snapshotId={snapshot.manifest.run_id} />;
  return (
    <UrlState query={query}>
      <StateNotice query={query} path={path} />
      {content}
    </UrlState>
  );
}
