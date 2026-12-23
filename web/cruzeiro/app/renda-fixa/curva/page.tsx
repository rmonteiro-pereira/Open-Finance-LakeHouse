import type { Metadata } from "next";
import { getCurveReleasePath } from "../../../../server/rate-curve";
import { CurveLoading } from "../../../components/curve-loading";
import { CurvePage } from "../../../components/curve-page";
import { field, type Query } from "../../../domain/query";

export const metadata: Metadata = { title: "Curva de juros · Renda fixa · Cruzeiro" };

/** The interest rate curves of one day and how they moved. The address holds every choice of the page. */
export default async function CurveRoute({ searchParams }: { searchParams: Promise<Query> }) {
  const query = await searchParams;
  if (field(query, "state") === "loading") return <CurveLoading />;
  return <CurvePage releasePath={await getCurveReleasePath()} query={query} />;
}
