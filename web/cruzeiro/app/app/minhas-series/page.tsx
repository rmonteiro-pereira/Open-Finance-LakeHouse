import { SavedSeriesFlow } from "../../../components/saved-flow";
import { seriesCards, stockCards } from "../../../domain/saved-view";
import { prepareSeries } from "../../../domain/series";
import { getPublicSnapshot } from "../../../../server/snapshot";
import { readStockSummaries } from "../../../../server/stock-prices";

/** Minhas séries. The followed keys come from the account service; names and values come from the published catalog and the stock readers. */
export default async function SavedSeriesPage() {
  const [snapshot, stocks] = await Promise.all([getPublicSnapshot().catch(() => null), readStockSummaries().catch(() => null)]);
  const cards = { ...(snapshot ? seriesCards(prepareSeries(snapshot)) : {}), ...(stocks ? stockCards(stocks) : {}) };
  return <SavedSeriesFlow cards={cards} />;
}
