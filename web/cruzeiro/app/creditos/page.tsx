import type { Metadata } from "next";
import { Credits } from "../../components/credits";

export const metadata: Metadata = { title: "Créditos e licenças · Cruzeiro" };

/** Credits for third-party software, fonts and data. */
export default function CreditsPage() {
  return <Credits />;
}
