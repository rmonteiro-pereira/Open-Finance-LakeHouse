import { RequestDecisionFlow } from "../../../../../../components/admin-requests";

/** Confirmation to approve one waiting request. */
export default async function RequestDecisionPage({ params }: { params: Promise<{ id: string }> }) {
  const { id } = await params;
  return <RequestDecisionFlow id={id} decision="approve" />;
}
