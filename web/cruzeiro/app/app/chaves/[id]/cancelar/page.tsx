import { CancelKeyFlow } from "../../../../../components/key-flow";

/** Cancelar chave. */
export default async function CancelKeyPage({ params }: { params: Promise<{ id: string }> }) {
  const { id } = await params;
  return <CancelKeyFlow id={id} />;
}
