import { getPreparedRelease } from "../../../server/series-release";
import { Panel } from "../../components/panel";
import { ScreenState, StateNotice } from "../../components/screen-state";
import { UrlState } from "../../components/url-controls";
import { publicationLabel } from "../../domain/numbers";
import { field, parseQuery, type Query } from "../../domain/query";

/** Public overview of the current snapshot. */
export default async function PanelPage({ searchParams }: { searchParams: Promise<Query> }) {
  const rawQuery = await searchParams;
  const path = "/painel";
  if (["loading", "error", "empty"].includes(field(rawQuery, "state"))) return <ScreenState query={parseQuery(rawQuery, [], "public")} path={path} />;
  const { series, generatedAt } = await getPreparedRelease();
  const query = parseQuery(rawQuery, series.map((item) => item.key), "public");
  return (
    <UrlState query={query}>
      <StateNotice query={query} path={path} />
      <Panel series={series} query={query} publication={publicationLabel(generatedAt)} />
    </UrlState>
  );
}
