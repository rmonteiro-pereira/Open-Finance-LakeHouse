"use client";

import { useRouter } from "next/navigation";
import { useCallback, useEffect, useState } from "react";
import { accessStage, failureFor, type Failure, type Person } from "../domain/account";
import { isAdmin } from "../domain/admin";
import { type ListRead } from "../domain/account-client";
import { useSession } from "./use-session";
import { ACCESS_PATH, ACCOUNT_PATH } from "../domain/account-routes";

export const browserFetch = (input: string, init?: RequestInit) => fetch(input, init);

/** Where the member stands: still being read, unreadable, or admitted. Anyone else is sent to the access page. */
export type MemberState = { status: "loading" } | { status: "failed"; reload: () => void } | { status: "ready"; person: Person };

/** Pages of the account area are for admitted members: a visitor or a person still waiting goes to the access page. */
export function useAdmittedMember(): MemberState {
  const router = useRouter();
  const { session, reload } = useSession();
  const person = session?.kind === "person" && accessStage(session.person) === "member" ? session.person : null;
  const leaves = session !== null && session.kind !== "failed" && person === null;
  useEffect(() => {
    if (leaves) router.replace(ACCESS_PATH);
  }, [leaves, router]);
  if (session?.kind === "failed") return { status: "failed", reload };
  if (!session || leaves || !person) return { status: "loading" };
  return { status: "ready", person };
}

/** Administration is for active owners: a visitor goes to the access page and any other member to their account. */
export function useAdmin(): MemberState {
  const router = useRouter();
  const member = useAdmittedMember();
  const allowed = member.status === "ready" && isAdmin(member.person);
  const turnedAway = member.status === "ready" && !allowed;
  useEffect(() => {
    if (turnedAway) router.replace(ACCOUNT_PATH);
  }, [turnedAway, router]);
  if (member.status !== "ready") return member;
  return allowed ? member : { status: "loading" };
}

/** A list read from the account API, with a way to read it again and to replace it after a change. */
export type LoadedList<T> = { status: "loading"; reload: () => void } | { status: "failed"; failure: Failure; reload: () => void } | { status: "ready"; items: T[]; reload: () => void };

/** Read a list once the caller asks for it (`enabled`) and again when `reload` runs. */
export function useAccountList<T>(load: () => Promise<ListRead<T>>, enabled: boolean): LoadedList<T> {
  const [round, setRound] = useState(0);
  const [result, setResult] = useState<ListRead<T> | null>(null);
  useEffect(() => {
    if (!enabled) return;
    let current = true;
    load().then((read) => {
      if (current) setResult(read);
    });
    return () => {
      current = false;
    };
    // The loader is rebuilt on every render; reading again is driven by `round` and `enabled`.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [round, enabled]);
  // A list already on screen stays there while it is read again, so a notice about the last change is not lost.
  const reload = useCallback(() => setRound((value) => value + 1), []);
  if (!result) return { status: "loading", reload };
  if (result.kind === "failed") return { status: "failed", failure: result.failure, reload };
  if (result.kind === "visitor") return { status: "failed", failure: failureFor("session_ended"), reload };
  return { status: "ready", items: result.items, reload };
}

/** An administration list: waits for an admin, then reads the list. */
export function useAdminList<T>(load: () => Promise<ListRead<T>>): { admin: MemberState; list: LoadedList<T> } {
  const admin = useAdmin();
  const list = useAccountList(load, admin.status === "ready");
  return { admin, list };
}
