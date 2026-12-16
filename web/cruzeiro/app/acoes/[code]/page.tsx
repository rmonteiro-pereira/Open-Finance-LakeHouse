import type { Metadata } from "next";
import { notFound } from "next/navigation";
import { readStockCodes, readStockHistory } from "../../../../server/stock-prices";
import { ScreenState } from "../../../components/screen-state";
import { StockPage } from "../../../components/stock-page";
import { companyForCode, isWatchlistCode } from "../../../domain/stock-companies";

/** One stock, opened on the chart. Unknown codes are not found; a release without prices shows the unavailable state. */
export default async function StockRoute({ params }: { params: Promise<{ code: string }> }) {
  const code = (await params).code.toUpperCase();
  const companies = await readStockCodes();
  if (!companies) return <ScreenState query={{ state: "empty" }} path="/acoes" />;
  const history = await readStockHistory(code);
  if (!history?.length) notFound();
  return <StockPage company={companyForCode(code)} companies={companies} history={history} />;
}

export async function generateMetadata({ params }: { params: Promise<{ code: string }> }): Promise<Metadata> {
  const code = (await params).code.toUpperCase();
  if (!isWatchlistCode(code)) return {};
  return { title: `${companyForCode(code).name} · Cruzeiro` };
}
