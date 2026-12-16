import type { Metadata } from "next";
import { readStockPrices } from "../../../server/stock-prices";
import { ScreenState } from "../../components/screen-state";
import { StockList } from "../../components/stock-list";
import { summarizeStock } from "../../domain/stock-figures";

export const metadata: Metadata = { title: "Ações · Cruzeiro" };

/** The stocks of the current release. While the release has no prices, the page shows the unavailable state. */
export default async function StocksPage() {
  const prices = await readStockPrices();
  if (!prices) return <ScreenState query={{ state: "empty" }} path="/acoes" />;
  const summaries = prices.companies.map((company) => summarizeStock(company, prices.history(company.code) ?? []));
  return <StockList summaries={summaries.filter((summary) => summary.last)} />;
}
