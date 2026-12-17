import { SavedComparisonFlow } from "../../../components/saved-flow";
import { prepareSeries } from "../../../domain/series";
import { getPublicSnapshot } from "../../../../server/snapshot";

/** Minhas comparações. Series names come from the published catalog. */
export default async function SavedComparisonsPage() {
  const snapshot = await getPublicSnapshot().catch(() => null);
  const names = Object.fromEntries((snapshot ? prepareSeries(snapshot) : []).map((item) => [item.key, item.label]));
  return <SavedComparisonFlow names={names} />;
}
