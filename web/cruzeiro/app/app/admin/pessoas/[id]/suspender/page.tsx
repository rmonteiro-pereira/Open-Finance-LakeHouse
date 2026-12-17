import { PersonChangeFlow } from "../../../../../../components/admin-people";

/** Confirmation of one change to a person: suspend. */
export default async function PersonChangePage({ params }: { params: Promise<{ id: string }> }) {
  const { id } = await params;
  return <PersonChangeFlow id={id} change="suspend" />;
}
