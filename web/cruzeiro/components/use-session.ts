"use client";

import { useCallback, useEffect, useState } from "react";
import { readSession, type Session } from "../domain/account-client";

/** The signed-in person as the API reports it. `null` while the first answer is on its way. */
export function useSession(enabled = true): { session: Session | null; reload: () => void } {
  const [session, setSession] = useState<Session | null>(null);
  const [round, setRound] = useState(0);
  useEffect(() => {
    if (!enabled) return;
    let current = true;
    readSession((input, init) => fetch(input, init)).then((result) => {
      if (current) setSession(result);
    });
    return () => {
      current = false;
    };
  }, [round, enabled]);
  const reload = useCallback(() => {
    setSession(null);
    setRound((value) => value + 1);
  }, []);
  return { session, reload };
}
