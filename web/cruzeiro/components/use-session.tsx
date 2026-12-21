"use client";

import { createContext, useCallback, useContext, useEffect, useMemo, useState, useSyncExternalStore, type ReactNode } from "react";
import type { Session } from "../domain/account-client";
import { hasSignedInNote, rememberSignedIn } from "../domain/signed-in-note";

type SessionState = { session: Session | null; request: () => void; reload: () => void };

/** Without a provider (a test rendering one component) nothing is read and the session stays unknown. */
const SessionContext = createContext<SessionState>({ session: null, request: () => {}, reload: () => {} });

/** A store with nothing to subscribe to, for values read once from the browser. */
export const noSubscription = () => () => {};

/** True when this browser last saw a signed-in person, so public pages show Conta, and Administração for owners. Visitors never have it, so they make no account request on public pages. */
export function useSignedInHint(): boolean {
  return useSyncExternalStore(
    noSubscription,
    () => hasSignedInNote(() => localStorage),
    () => false,
  );
}

/**
 * Reads the signed-in person from /account-api/me once and shares it with the shell, the account area and the follow and save buttons.
 * Nothing is requested until a component asks, so public pages with none of those make no account request.
 */
export function SessionProvider({ children }: { children: ReactNode }) {
  const [session, setSession] = useState<Session | null>(null);
  const [wanted, setWanted] = useState(false);
  const [round, setRound] = useState(0);
  useEffect(() => {
    if (!wanted) return;
    let current = true;
    import("../domain/account-client").then(({ browserFetch, readSession }) => {
      if (!current) return null;
      return readSession(browserFetch);
    }).then((result) => {
      if (!current || !result) return;
      rememberSignedIn(() => localStorage, result);
      setSession(result);
    }).catch(() => {
      // A failed script request leaves the visitor state in place until the next session read.
    });
    return () => {
      current = false;
    };
  }, [wanted, round]);
  const request = useCallback(() => setWanted(true), []);
  // After a change that alters the person's own account, such as asking for access or accepting an invitation, read it again.
  const reload = useCallback(() => {
    setSession(null);
    setWanted(true);
    setRound((value) => value + 1);
  }, []);
  const value = useMemo(() => ({ session, request, reload }), [session, request, reload]);
  return <SessionContext.Provider value={value}>{children}</SessionContext.Provider>;
}

/** The signed-in person as the API reports it. `null` while the answer is on its way. Pass `enabled = false` to leave the account request to others. */
export function useSession(enabled = true): { session: Session | null; reload: () => void } {
  const { session, request, reload } = useContext(SessionContext);
  useEffect(() => {
    if (enabled) request();
  }, [enabled, request]);
  return { session, reload };
}
