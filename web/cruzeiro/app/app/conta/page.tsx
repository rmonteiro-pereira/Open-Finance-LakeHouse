import { connection } from "next/server";
import { AccountPage } from "../../../components/account-flow";
import { signOutAddress } from "../../../domain/account";

/** Minha conta. The sign-out address belongs to the platform, so it is read from the environment at request time. */
export default async function AccountRoute() {
  await connection();
  return <AccountPage signOutHref={signOutAddress(process.env.CRUZEIRO_SIGN_OUT_URL)} />;
}
