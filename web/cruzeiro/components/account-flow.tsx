"use client";

import { useRouter } from "next/navigation";
import { useEffect, useRef, useState, useSyncExternalStore } from "react";
import { ACCESS_PATH, ACCOUNT_PATH, INVITE_PATH, REQUEST_PATH } from "../domain/account-routes";
import { accessStage, failureFor, inviteCredential, mayAskAgain, signInAddress, type Failure, type InvitePreview } from "../domain/account";
import { INVITE_UNAVAILABLE, acceptStoredInvite, deleteAccount, previewInvite, requestAccess } from "../domain/account-client";
import {
  AccountScreen,
  DeleteScreen,
  ErrorScreen,
  InviteScreen,
  LastOwnerScreen,
  LoadingScreen,
  PendingEntryScreen,
  PendingScreen,
  RefusedScreen,
  RequestScreen,
  SuspendedScreen,
  VisitorScreen,
} from "./account-screens";
import { browserFetch } from "../domain/account-client";
import { useAdmittedMember } from "./use-account-data";
import { noSubscription, useSession } from "./use-session";

/** Access page: a visitor signs in, a new person asks for access, and an admitted member goes to the account. */
export function AccessFlow({ view = "entrada" }: { view?: "entrada" | "pedido" }) {
  const router = useRouter();
  const { session, reload } = useSession();
  const [asking, setAsking] = useState(false);
  const [reason, setReason] = useState("");
  const [busy, setBusy] = useState(false);
  const [failure, setFailure] = useState<Failure | null>(null);
  const admitted = session?.kind === "person" && accessStage(session.person) === "member";
  useEffect(() => {
    if (admitted) router.replace(ACCOUNT_PATH);
  }, [admitted, router]);
  // The buttons that lead here start on a chart, so "Voltar ao gráfico" goes back when the person came from this site, and to the series catalog otherwise.
  function goBackToChart() {
    const cameFromSite = document.referrer.startsWith(window.location.origin) && window.history.length > 1;
    if (cameFromSite) router.back();
    else router.push("/series");
  }
  async function submitRequest() {
    setBusy(true);
    setFailure(null);
    const outcome = await requestAccess(browserFetch, reason);
    setBusy(false);
    if (outcome.ok) {
      setAsking(false);
      reload();
      router.push(REQUEST_PATH);
    } else setFailure(outcome.failure);
  }
  if (!session || admitted) return <LoadingScreen />;
  if (session.kind === "failed") return <ErrorScreen onRetry={reload} />;
  if (session.kind === "visitor") return <VisitorScreen signInHref={signInAddress(ACCESS_PATH)} onBack={goBackToChart} />;
  const stage = accessStage(session.person);
  const requestedAt = session.person.access_request?.requested_at;
  if (stage === "pending") return view === "pedido" ? <PendingScreen requestedAt={requestedAt} /> : <PendingEntryScreen onBack={goBackToChart} />;
  if (stage === "suspended") return <SuspendedScreen />;
  if (stage === "unavailable") return <ErrorScreen onRetry={reload} />;
  if (stage === "refused" && !asking) {
    return <RefusedScreen retryAt={session.person.access_request?.can_request_at} canAskAgain={mayAskAgain(session.person, new Date())} onAskAgain={() => setAsking(true)} />;
  }
  return <RequestScreen person={session.person} reason={reason} busy={busy} failure={failure} onReason={setReason} onSubmit={submitRequest} />;
}

/** Minha conta: the member's data. Anyone not yet admitted goes to the access page. */
export function AccountPage({ signOutHref }: { signOutHref: string | null }) {
  const member = useAdmittedMember();
  if (member.status === "failed") return <ErrorScreen onRetry={member.reload} />;
  if (member.status === "loading") return <LoadingScreen />;
  return <AccountScreen person={member.person} signOutHref={signOutHref} />;
}

/** Excluir conta: confirms, erases and leaves the account area. The last owner is stopped by the API. */
export function DeleteAccountFlow({ signOutHref }: { signOutHref: string | null }) {
  const member = useAdmittedMember();
  const [busy, setBusy] = useState(false);
  const [failure, setFailure] = useState<Failure | null>(null);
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
  if (member.status === "failed") return <ErrorScreen onRetry={member.reload} />;
  if (member.status === "loading") return <LoadingScreen />;
  if (failure?.code === "last_owner") return <LastOwnerScreen person={member.person} />;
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

/** Receber convite: keeps the secret across the sign-in round trip, then accepts it once. */
export function InviteFlow() {
  const router = useRouter();
  const { session, reload } = useSession();
  const credential = useSyncExternalStore(noSubscription, storedInviteCredential, () => undefined);
  const [failure, setFailure] = useState<Failure | null>(null);
  const [preview, setPreview] = useState<InvitePreview | typeof INVITE_UNAVAILABLE | null>(null);
  const started = useRef(false);
  const signedIn = session?.kind === "person";
  useEffect(() => {
    // The preview needs no sign-in, so the invitation is worded for the visitor too. It only words the screen: accepting does not wait for it.
    if (credential) previewInvite(browserFetch, credential).then(setPreview);
  }, [credential]);
  useEffect(() => {
    if (!signedIn || !credential || started.current) return;
    started.current = true;
    acceptStoredInvite(browserFetch, sessionStorage, INVITE_STORAGE_KEY, credential).then((outcome) => {
      if (outcome.ok) {
        // The person's status changed, so the shared session must be read again before the account page trusts it.
        reload();
        router.replace(ACCOUNT_PATH);
      } else {
        setFailure(outcome.failure);
      }
    });
  }, [signedIn, credential, router, reload]);
  if (credential === undefined || !session) return <LoadingScreen />;
  if (session.kind === "failed") return <ErrorScreen onRetry={() => window.location.reload()} />;
  if (!credential && !failure) return <InviteScreen signInHref={null} progress="incomplete" failure={null} />;
  const known = preview === INVITE_UNAVAILABLE ? null : preview;
  if (failure) return <InviteScreen signInHref={null} progress="failed" failure={failure} preview={known} />;
  // A visitor with a used or expired link is told so now, instead of after signing in with Google.
  if (session.kind === "visitor" && preview === INVITE_UNAVAILABLE) return <InviteScreen signInHref={null} progress="failed" failure={failureFor("not_found")} />;
  if (session.kind === "visitor") return <InviteScreen signInHref={signInAddress(INVITE_PATH)} progress="waiting" failure={null} preview={known} />;
  return <InviteScreen signInHref={null} progress="accepting" failure={null} preview={known} />;
}
