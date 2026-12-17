"use client";

import { createContext, useCallback, useContext, useEffect, useMemo, useState, useSyncExternalStore, type ReactNode } from "react";
import { readSession, type Session } from "../domain/account-client";

type SessionState = { session: Session | null; request: () => void; reload: () => void };

/** Without a provider (a test rendering one component) nothing is read and the session stays unknown. */
const SessionContext = createContext<SessionState>({ session: null, request: () => {}, reload: () => {} });

const SIGNED_IN_HINT = "cruzeiro:signed-in";

/** A non-secret note that this browser had a signed-in person, so public pages can show the admin entry without asking every visitor's session. */
function rememberSignedIn(session: Session) {
  try {
    if (session.kind === "person") localStorage.setItem(SIGNED_IN_HINT, "1");
    else if (session.kind === "visitor") localStorage.removeItem(SIGNED_IN_HINT);
  } catch {
    // Storage may be blocked; the hint only saves a request, so losing it is harmless.
  }
}

const noSubscription = () => () => {};

/** True when this browser last saw a signed-in person. Visitors never have it, so they make no account request on public pages. */
export function useSignedInHint(): boolean {
  return useSyncExternalStore(
    noSubscription,
    () => {
      try {
        return localStorage.getItem(SIGNED_IN_HINT) === "1";
      } catch {
        return false;
      }
    },
    () => false,
  );
}

const browserFetch = (input: string, init?: RequestInit) => fetch(input, init);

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
    readSession(browserFetch).then((result) => {
      if (!current) return;
      rememberSignedIn(result);
      setSession(result);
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
