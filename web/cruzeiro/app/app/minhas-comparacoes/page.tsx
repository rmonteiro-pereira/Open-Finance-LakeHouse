import { SavedComparisonFlow } from "../../../components/saved-flow";
import { stockKey } from "../../../domain/stock-series";
import { watchlistCompanies } from "../../../domain/stock-companies";
import { getPreparedRelease } from "../../../../server/series-release";

/** Minhas comparações. Names come from the published catalog and the fixed stock watchlist. */
export default async function SavedComparisonsPage() {
  const snapshot = await getPreparedRelease().catch(() => null);
  const names = Object.fromEntries((snapshot?.series ?? []).map((item) => [item.key, item.label]));
  for (const company of watchlistCompanies()) names[stockKey(company.code)] = company.name;
  return <SavedComparisonFlow names={names} />;
}
