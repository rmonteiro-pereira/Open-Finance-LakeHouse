import { RenewKeyFlow } from "../../../../../components/key-flow";

/** Renovar chave. */
export default async function RenewKeyPage({ params }: { params: Promise<{ id: string }> }) {
  const { id } = await params;
  return <RenewKeyFlow id={id} />;
}
