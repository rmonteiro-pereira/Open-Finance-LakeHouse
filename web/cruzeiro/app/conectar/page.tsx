import { getPreparedRelease } from "../../../server/series-release";
import { Connect } from "../../components/connect";
import { ScreenState, StateNotice } from "../../components/screen-state";
import { field, parseQuery, type Query } from "../../domain/query";

/** Public API and MCP connection guide. */
export default async function ConnectionPage({ searchParams }: { searchParams: Promise<Query> }) {
  const rawQuery = await searchParams;
  const path = "/conectar";
  if (["loading", "error", "empty"].includes(field(rawQuery, "state"))) return <ScreenState query={parseQuery(rawQuery, [], "public")} path={path} />;
  const { series, runId } = await getPreparedRelease();
  const query = parseQuery(rawQuery, series.map((item) => item.key), "public");
  return (
    <>
      <StateNotice query={query} path={path} />
      <Connect tab={field(query, "tab")} series={series} snapshotId={runId} />
    </>
  );
}
