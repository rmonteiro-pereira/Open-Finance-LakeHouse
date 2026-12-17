import { connection } from "next/server";
import { DeleteAccountFlow } from "../../../../components/account-flow";
import { signOutAddress } from "../../../../domain/account";

/** Excluir conta, with its confirmation. */
export default async function DeleteAccountRoute() {
  await connection();
  return <DeleteAccountFlow signOutHref={signOutAddress(process.env.CRUZEIRO_SIGN_OUT_URL)} />;
}
