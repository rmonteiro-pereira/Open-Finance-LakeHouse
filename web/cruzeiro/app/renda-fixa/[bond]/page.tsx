import type { Metadata } from "next";
import { notFound } from "next/navigation";
import { getTreasuryReleasePath } from "../../../../server/treasury-prices";
import { CachedTreasuryBond } from "../../../components/cached-treasury";
import { parseBondAddress } from "../../../domain/treasury-bonds";
import type { Period } from "../../../domain/numbers";

type RouteProps = { params: Promise<{ bond: string }>; searchParams: Promise<Record<string, string | string[] | undefined>> };

/** A bond key is validated at the address boundary, before the snapshot is asked for its history. */
export default async function TreasuryBondPage({ params, searchParams }: RouteProps) {
  const identity = parseBondAddress((await params).bond);
  if (!identity) notFound();
  const releasePath = await getTreasuryReleasePath();
  const periodValue = (await searchParams).period;
  const period: Period = typeof periodValue === "string" && ["Tudo", "2A", "1A", "6M"].includes(periodValue) ? (periodValue as Period) : "6M";
  const today = new Date().toISOString().slice(0, 10);
  return <CachedTreasuryBond releasePath={releasePath} today={today} bondKey={identity.key} period={period} />;
}

/** Metadata uses only the public address identity. */
export async function generateMetadata({ params }: RouteProps): Promise<Metadata> {
  const identity = parseBondAddress((await params).bond);
  return identity ? { title: `${identity.family} ${identity.maturity} · Cruzeiro` } : {};
}
