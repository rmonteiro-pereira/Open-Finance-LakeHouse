import type { Metadata } from "next";
import { getTreasuryReleasePath } from "../../../../server/treasury-prices";
import { BondsLoading } from "../../../components/bonds-loading";
import { BondsPage } from "../../../components/bonds-page";
import { field, type Query } from "../../../domain/query";

export const metadata: Metadata = { title: "Títulos · Renda fixa · Cruzeiro" };

/** The rates and prices of every Tesouro Direto bond on one day. The address holds every choice of the page. */
export default async function BondsRoute({ searchParams }: { searchParams: Promise<Query> }) {
  const query = await searchParams;
  if (field(query, "state") === "loading") return <BondsLoading />;
  return <BondsPage releasePath={await getTreasuryReleasePath()} query={query} />;
}
