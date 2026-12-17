import { SavedComparisonFlow } from "../../../components/saved-flow";
import { prepareSeries } from "../../../domain/series";
import { stockKey } from "../../../domain/stock-series";
import { watchlistCompanies } from "../../../domain/stock-companies";
import { getPublicSnapshot } from "../../../../server/snapshot";

/** Minhas comparações. Names come from the published catalog and the fixed stock watchlist. */
export default async function SavedComparisonsPage() {
  const snapshot = await getPublicSnapshot().catch(() => null);
  const names = Object.fromEntries((snapshot ? prepareSeries(snapshot) : []).map((item) => [item.key, item.label]));
  for (const company of watchlistCompanies()) names[stockKey(company.code)] = company.name;
  return <SavedComparisonFlow names={names} />;
}
