import type { Metadata } from "next";
import { notFound } from "next/navigation";
import { readStockPrices } from "../../../../server/stock-prices";
import { ScreenState } from "../../../components/screen-state";
import { StockPage } from "../../../components/stock-page";
import { companyForCode } from "../../../domain/stock-companies";

/** One stock, opened on the chart. Unknown codes are not found; a release without prices shows the unavailable state. */
export default async function StockRoute({ params }: { params: Promise<{ code: string }> }) {
  const { code } = await params;
  const prices = await readStockPrices();
  if (!prices) return <ScreenState query={{ state: "empty" }} path="/acoes" />;
  const history = prices.history(code);
  if (!history?.length) notFound();
  const company = prices.companies.find((item) => item.code === code.toUpperCase()) ?? companyForCode(code.toUpperCase());
  return <StockPage company={company} companies={prices.companies} history={history} />;
}

export async function generateMetadata({ params }: { params: Promise<{ code: string }> }): Promise<Metadata> {
  const { code } = await params;
  const company = companyForCode(code.toUpperCase());
  return { title: `${company.name} · Cruzeiro` };
}
