import { CancelAnyKeyFlow } from "../../../../../../components/admin-keys";

/** Confirmation to cancel one key of any person. */
export default async function CancelAnyKeyPage({ params }: { params: Promise<{ id: string }> }) {
  const { id } = await params;
  return <CancelAnyKeyFlow id={id} />;
}
