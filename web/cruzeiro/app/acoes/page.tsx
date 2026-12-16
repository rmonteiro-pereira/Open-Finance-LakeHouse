import type { Metadata } from "next";
import { readStockSummaries } from "../../../server/stock-prices";
import { ScreenState } from "../../components/screen-state";
import { StockList } from "../../components/stock-list";

export const metadata: Metadata = { title: "Ações · Cruzeiro" };

/** The stocks of the current release. While the release has no prices, the page shows the unavailable state. */
export default async function StocksPage() {
  const summaries = await readStockSummaries();
  if (!summaries) return <ScreenState query={{ state: "empty" }} path="/acoes" />;
  return <StockList summaries={summaries} />;
}
