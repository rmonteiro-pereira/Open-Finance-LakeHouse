"use client";

import { useRouter } from "next/navigation";
import { useState } from "react";
import type { Failure } from "../domain/account";
import { activeKeys, MAX_ACTIVE_KEYS, type ApiKey, type IssuedKey } from "../domain/keys";
import { cancelKey, createKey, listKeys, renewKey } from "../domain/keys-client";
import { CancelKeyScreen, CreateKeyScreen, KeyMissingScreen, KeysAtLimit, KeysEmpty, KeysError, KeysList, KeysLoading, RenewKeyScreen, RevealedKeyScreen } from "./key-screens";
import { browserFetch } from "../domain/account-client";
import { useAccountList, useAdmittedMember } from "./use-account-data";
import { KEYS_PATH } from "../domain/account-routes";

function useKeys() {
  const member = useAdmittedMember();
  const list = useAccountList(() => listKeys(browserFetch), member.status === "ready");
  return { member, list };
}

/** Minhas chaves: empty, list or the ten-key limit. */
export function KeysFlow() {
  const { member, list } = useKeys();
  if (member.status === "failed") return <KeysError onRetry={member.reload} />;
  if (member.status === "loading" || list.status === "loading") return <KeysLoading />;
  if (list.status === "failed") return <KeysError onRetry={list.reload} />;
  const keys = activeKeys(list.items, new Date());
  if (keys.length === 0) return <KeysEmpty />;
  return keys.length >= MAX_ACTIVE_KEYS ? <KeysAtLimit keys={keys} /> : <KeysList keys={keys} />;
}

/** Criar chave, then the key shown once. The credential is kept in component state only. */
export function CreateKeyFlow() {
  const { member, list } = useKeys();
  const [issued, setIssued] = useState<IssuedKey | null>(null);
  const [busy, setBusy] = useState(false);
  const [failure, setFailure] = useState<Failure | null>(null);
  if (issued) return <RevealedKeyScreen credential={issued.credential} />;
  if (member.status === "failed") return <KeysError onRetry={member.reload} />;
  if (member.status === "loading" || list.status === "loading") return <KeysLoading />;
  if (list.status === "failed") return <KeysError onRetry={list.reload} />;
  if (activeKeys(list.items, new Date()).length >= MAX_ACTIVE_KEYS) return <KeysAtLimit keys={activeKeys(list.items, new Date())} />;
  async function create(name: string, scopes: Parameters<typeof createKey>[2], validity: Parameters<typeof createKey>[3]) {
    setBusy(true);
    setFailure(null);
    const answer = await createKey(browserFetch, name, scopes, validity);
    setBusy(false);
    if (answer.ok) setIssued(answer.data);
    else setFailure(answer.failure);
  }
  return <CreateKeyScreen busy={busy} failure={failure} onCreate={create} />;
}

function activeKeyById(items: ApiKey[], id: string): ApiKey | undefined {
  return activeKeys(items, new Date()).find((item) => item.id === id);
}

/** Renovar chave, then the new key shown once. */
export function RenewKeyFlow({ id }: { id: string }) {
  const { member, list } = useKeys();
  const [issued, setIssued] = useState<IssuedKey | null>(null);
  const [busy, setBusy] = useState(false);
  const [failure, setFailure] = useState<Failure | null>(null);
  if (issued) return <RevealedKeyScreen credential={issued.credential} />;
  if (member.status === "failed") return <KeysError onRetry={member.reload} />;
  if (member.status === "loading" || list.status === "loading") return <KeysLoading />;
  if (list.status === "failed") return <KeysError onRetry={list.reload} />;
  const item = activeKeyById(list.items, id);
  if (!item) return <KeyMissingScreen />;
  async function renew(overlapHours: number) {
    setBusy(true);
    setFailure(null);
    const answer = await renewKey(browserFetch, id, overlapHours);
    setBusy(false);
    if (answer.ok) setIssued(answer.data);
    else setFailure(answer.failure);
  }
  return <RenewKeyScreen item={item} busy={busy} failure={failure} onRenew={renew} />;
}

/** Cancelar chave, with its confirmation. */
export function CancelKeyFlow({ id }: { id: string }) {
  const router = useRouter();
  const { member, list } = useKeys();
  const [busy, setBusy] = useState(false);
  const [failure, setFailure] = useState<Failure | null>(null);
  if (member.status === "failed") return <KeysError onRetry={member.reload} />;
  if (member.status === "loading" || list.status === "loading") return <KeysLoading />;
  if (list.status === "failed") return <KeysError onRetry={list.reload} />;
  const item = activeKeyById(list.items, id);
  if (!item) return <KeyMissingScreen />;
  async function cancel() {
    setBusy(true);
    setFailure(null);
    const outcome = await cancelKey(browserFetch, id);
    if (outcome.ok) {
      router.push(KEYS_PATH);
      return;
    }
    setBusy(false);
    setFailure(outcome.failure);
  }
  return <CancelKeyScreen item={item} busy={busy} failure={failure} onCancel={cancel} />;
}
