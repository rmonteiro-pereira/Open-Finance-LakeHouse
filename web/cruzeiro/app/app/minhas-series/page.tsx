import { SavedSeriesFlow } from "../../../components/saved-flow";
import { seriesCards } from "../../../domain/saved-view";
import { prepareSeries } from "../../../domain/series";
import { getPublicSnapshot } from "../../../../server/snapshot";

/** Minhas séries. The followed keys come from the account service; names and values come from the published catalog. */
export default async function SavedSeriesPage() {
  const snapshot = await getPublicSnapshot().catch(() => null);
  const cards = snapshot ? seriesCards(prepareSeries(snapshot)) : {};
  return <SavedSeriesFlow cards={cards} />;
}
