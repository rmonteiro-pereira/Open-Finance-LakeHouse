"use client";

import Link from "next/link";
import { lazy, Suspense } from "react";
import { ACCESS_PATH } from "../domain/account-routes";
import { useSession, useSignedInHint } from "./use-session";

const Follow = lazy(() => import("./member-actions").then((module) => ({ default: module.MemberFollowButton })));
const Save = lazy(() => import("./member-actions").then((module) => ({ default: module.MemberSaveComparisonButton })));

/** Visitors can reach the access page without loading the member controls. */
export function FollowButton(props: { seriesKey: string; noun: "série" | "ação" }) {
  const signedInBefore = useSignedInHint();
  const { session } = useSession(signedInBefore);
  const access = (
    <Link prefetch={false} className="btn" href={ACCESS_PATH}>
      Seguir a {props.noun}
    </Link>
  );
  if (session?.kind !== "person" || session.person.status !== "active") return access;
  return (
    <Suspense fallback={access}>
      <Follow {...props} />
    </Suspense>
  );
}

export function SaveComparisonButton(props: { keys: string[]; period: string; mode: string }) {
  const signedInBefore = useSignedInHint();
  const { session } = useSession(signedInBefore);
  const access = (
    <Link prefetch={false} className="btn primary" href={ACCESS_PATH}>
      Salvar comparação
    </Link>
  );
  if (session?.kind !== "person" || session.person.status !== "active") return access;
  return (
    <Suspense fallback={access}>
      <Save {...props} />
    </Suspense>
  );
}
