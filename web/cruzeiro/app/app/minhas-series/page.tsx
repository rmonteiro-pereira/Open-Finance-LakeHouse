import { SavedSeriesFlow } from "../../../components/saved-flow";
import { seriesCards, stockCards } from "../../../domain/saved-view";
import { getPreparedRelease } from "../../../../server/series-release";
import { readStockSummaries } from "../../../../server/stock-prices";

/** Minhas séries. The followed keys come from the account service; names and values come from the published catalog and the stock readers. */
export default async function SavedSeriesPage() {
  const [snapshot, stocks] = await Promise.all([getPreparedRelease().catch(() => null), readStockSummaries().catch(() => null)]);
  const cards = { ...(snapshot ? seriesCards(snapshot.series) : {}), ...(stocks ? stockCards(stocks) : {}) };
  return <SavedSeriesFlow cards={cards} />;
}
