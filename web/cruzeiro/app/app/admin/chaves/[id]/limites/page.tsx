import { KeyLimitsFlow } from "../../../../../../components/admin-keys";

/** Alterar limites of one key. */
export default async function KeyLimitsPage({ params }: { params: Promise<{ id: string }> }) {
  const { id } = await params;
  return <KeyLimitsFlow id={id} />;
}
