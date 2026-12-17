"use client";

import { useRouter } from "next/navigation";
import { useEffect, useRef, useState, useSyncExternalStore } from "react";
import { accessStage, inviteCredential, mayAskAgain, type Failure, type Person } from "../domain/account";
import { acceptInvite, deleteAccount, requestAccess } from "../domain/account-client";
import { AccountScreen, DeleteScreen, ErrorScreen, InviteScreen, LastOwnerScreen, LoadingScreen, PendingScreen, RefusedScreen, RequestScreen, SuspendedScreen, VisitorScreen } from "./account-screens";
import { useSession } from "./use-session";

const browserFetch = (input: string, init?: RequestInit) => fetch(input, init);

function signInHref(destination: string) {
  return `/app/entrar?next=${encodeURIComponent(destination)}`;
}

/** Access page: a visitor signs in, a new person asks for access, and an admitted member goes to the account. */
export function AccessFlow() {
  const router = useRouter();
  const { session, reload } = useSession();
  const [asking, setAsking] = useState(false);
  const [reason, setReason] = useState("");
  const [busy, setBusy] = useState(false);
  const [failure, setFailure] = useState<Failure | null>(null);
  const admitted = session?.kind === "person" && accessStage(session.person) === "member";
  useEffect(() => {
    if (admitted) router.replace("/app/conta");
  }, [admitted, router]);
  async function submitRequest() {
    setBusy(true);
    setFailure(null);
    const outcome = await requestAccess(browserFetch, reason);
    setBusy(false);
    if (outcome.ok) {
      setAsking(false);
      reload();
    } else setFailure(outcome.failure);
  }
  if (!session || admitted) return <LoadingScreen />;
  if (session.kind === "failed") return <ErrorScreen failure={session.failure} onRetry={reload} />;
  if (session.kind === "visitor") return <VisitorScreen signInHref={signInHref("/app/acesso")} onBack={() => router.back()} />;
  const stage = accessStage(session.person);
  if (stage === "pending") return <PendingScreen />;
  if (stage === "suspended") return <SuspendedScreen />;
  if (stage === "unavailable") return <ErrorScreen failure={{ code: "unavailable", message: "Esta conta foi excluída e não pode mais entrar. Entre com outra conta do Google." }} onRetry={reload} />;
  if (stage === "refused" && !asking) {
    return <RefusedScreen retryAt={session.person.access_request?.can_request_at} canAskAgain={mayAskAgain(session.person, new Date())} onAskAgain={() => setAsking(true)} />;
  }
  return <RequestScreen person={session.person} reason={reason} busy={busy} failure={failure} onReason={setReason} onSubmit={submitRequest} />;
}

/** Minha conta: the member's data. Anyone not yet admitted goes to the access page. */
export function AccountPage({ signOutHref }: { signOutHref: string | null }) {
  const router = useRouter();
  const { session, reload } = useSession();
  const member = memberOf(session);
  useEffect(() => {
    if (session && session.kind !== "failed" && !member) router.replace("/app/acesso");
  }, [session, member, router]);
  if (!session || (session.kind !== "failed" && !member)) return <LoadingScreen />;
  if (session.kind === "failed") return <ErrorScreen failure={session.failure} onRetry={reload} />;
  return <AccountScreen person={member as Person} signOutHref={signOutHref} />;
}

function memberOf(session: ReturnType<typeof useSession>["session"]): Person | null {
  if (session?.kind !== "person") return null;
  return accessStage(session.person) === "member" ? session.person : null;
}

/** Excluir conta: confirms, erases and leaves the account area. The last owner is stopped by the API. */
export function DeleteAccountFlow({ signOutHref }: { signOutHref: string | null }) {
  const router = useRouter();
  const { session, reload } = useSession();
  const [busy, setBusy] = useState(false);
  const [failure, setFailure] = useState<Failure | null>(null);
  const member = memberOf(session);
  useEffect(() => {
    if (session && session.kind !== "failed" && !member) router.replace("/app/acesso");
  }, [session, member, router]);
  async function confirm() {
    setBusy(true);
    setFailure(null);
    const outcome = await deleteAccount(browserFetch);
    if (outcome.ok) {
      // The platform session outlives the account, so leave through its sign-out when one is configured.
      window.location.assign(signOutHref ?? "/");
      return;
    }
    setBusy(false);
    setFailure(outcome.failure);
  }
  if (!session || (session.kind !== "failed" && !member)) return <LoadingScreen />;
  if (session.kind === "failed") return <ErrorScreen failure={session.failure} onRetry={reload} />;
  if (failure?.code === "last_owner") return <LastOwnerScreen person={member as Person} />;
  return <DeleteScreen busy={busy} failure={failure} onConfirm={confirm} />;
}

const INVITE_STORAGE_KEY = "cruzeiro:invite";

/**
 * The invitation secret kept for this tab. A secret in the link's fragment is moved to session storage and removed
 * from the address bar, so it survives the sign-in round trip without staying in history. Repeating the call changes nothing.
 */
function storedInviteCredential(): string | null {
  const fromLink = inviteCredential(window.location.hash);
  if (fromLink) sessionStorage.setItem(INVITE_STORAGE_KEY, fromLink);
  if (window.location.hash) window.history.replaceState(null, "", window.location.pathname);
  return sessionStorage.getItem(INVITE_STORAGE_KEY);
}

const noSubscription = () => () => {};

/** Receber convite: keeps the secret across the sign-in round trip, then accepts it once. */
export function InviteFlow() {
  const router = useRouter();
  const { session } = useSession();
  const credential = useSyncExternalStore(noSubscription, storedInviteCredential, () => undefined);
  const [failure, setFailure] = useState<Failure | null>(null);
  const started = useRef(false);
  const signedIn = session?.kind === "person";
  useEffect(() => {
    if (!signedIn || !credential || started.current) return;
    started.current = true;
    acceptInvite(browserFetch, credential).then((outcome) => {
      if (outcome.ok) {
        sessionStorage.removeItem(INVITE_STORAGE_KEY);
        router.replace("/app/conta");
      } else {
        sessionStorage.removeItem(INVITE_STORAGE_KEY);
        setFailure(outcome.failure);
      }
    });
  }, [signedIn, credential, router]);
  if (credential === undefined || !session) return <LoadingScreen />;
  if (session.kind === "failed") return <ErrorScreen failure={session.failure} onRetry={() => window.location.reload()} />;
  if (!credential && !failure) return <InviteScreen signInHref={null} progress="incomplete" failure={null} />;
  if (failure) return <InviteScreen signInHref={null} progress="failed" failure={failure} />;
  if (session.kind === "visitor") return <InviteScreen signInHref={signInHref("/app/acesso/convite")} progress="waiting" failure={null} />;
  return <InviteScreen signInHref={null} progress="accepting" failure={null} />;
}
