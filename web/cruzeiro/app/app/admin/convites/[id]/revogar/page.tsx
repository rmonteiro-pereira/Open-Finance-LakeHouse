import { RevokeInviteFlow } from "../../../../../../components/admin-invites";

/** Confirmation to revoke one invitation. */
export default async function RevokeInvitePage({ params }: { params: Promise<{ id: string }> }) {
  const { id } = await params;
  return <RevokeInviteFlow id={id} />;
}
