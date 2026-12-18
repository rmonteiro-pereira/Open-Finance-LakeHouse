import type { Metadata } from "next";
import { getTreasuryReleasePath } from "../../../server/treasury-prices";
import { CachedTreasuryList } from "../../components/cached-treasury";

export const metadata: Metadata = { title: "Renda fixa · Cruzeiro" };

/** Public Tesouro list and yield curve from one published snapshot. */
export default async function TreasuryPage({ searchParams }: { searchParams: Promise<Record<string, string | string[] | undefined>> }) {
  const releasePath = await getTreasuryReleasePath();
  const query = await searchParams;
  const product = typeof query.product === "string" ? query.product : "";
  const indexer = typeof query.indexer === "string" ? query.indexer : "Todos";
  const today = new Date().toISOString().slice(0, 10);
  return <CachedTreasuryList releasePath={releasePath} today={today} product={product} indexer={indexer} />;
}
