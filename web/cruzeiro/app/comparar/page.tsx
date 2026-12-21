import { readStockMonthEnds } from "../../../server/stock-prices";
import { getPreparedRelease } from "../../../server/series-release";
import { Comparison } from "../../components/comparison";
import { ScreenState, StateNotice } from "../../components/screen-state";
import { UrlState } from "../../components/url-controls";
import { field, parseQuery, type Query } from "../../domain/query";
import { companyForCode } from "../../domain/stock-companies";
import { stockAsSeries } from "../../domain/stock-series";

/** Shareable comparison of series and stocks on a common monthly base. */
export default async function ComparisonPage({ searchParams }: { searchParams: Promise<Query> }) {
  const rawQuery = await searchParams;
  const path = "/comparar";
  if (["loading", "error", "empty"].includes(field(rawQuery, "state"))) return <ScreenState query={parseQuery(rawQuery, [], "public")} path={path} />;
  const [{ series }, monthEnds] = await Promise.all([getPreparedRelease(), readStockMonthEnds().catch(() => null)]);
  const stocks = Object.entries(monthEnds ?? {}).map(([code, points]) => stockAsSeries(companyForCode(code), points));
  const comparable = [...series, ...stocks];
  const query = parseQuery(rawQuery, comparable.map((item) => item.key), "comparison");
  return (
    <UrlState query={query}>
      <StateNotice query={query} path={path} />
      <Comparison series={comparable} query={query} />
    </UrlState>
  );
}
