import type { Metadata } from "next";
import { getCopomReleasePath } from "../../../../server/copom-release";
import { CopomLoading } from "../../../components/copom-loading";
import { CopomPage } from "../../../components/copom-page";
import { field, type Query } from "../../../domain/query";

export const metadata: Metadata = { title: "Copom · Renda fixa · Cruzeiro" };

/** What Focus, the DI futures and the Copom options expect of each meeting. The address holds every choice of the page. */
export default async function CopomRoute({ searchParams }: { searchParams: Promise<Query> }) {
  const query = await searchParams;
  if (field(query, "state") === "loading") return <CopomLoading />;
  return <CopomPage releasePath={await getCopomReleasePath()} query={query} />;
}
