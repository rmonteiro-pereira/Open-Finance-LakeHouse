"use client";

import Link from "next/link";
import { useRouter } from "next/navigation";
import { useState, type FormEvent } from "react";
import type { Failure } from "../domain/account";
import { firstName, keyValidityAndUse, limitCeilings, readLimits, type HeldKey, type KeyLimits } from "../domain/admin";
import { cancelAnyKey, changeKeyLimits, listAllKeys } from "../domain/admin-client";
import { activeKeys, keyPrefix, limitLines, scopeChips } from "../domain/keys";
import { AccountTitle } from "./account-screens";
import { AdminError, AdminFrame, AdminLoading, AdminMissing, ConfirmScreen, PersonCell } from "./admin-parts";
import { browserFetch } from "../domain/account-client";
import { useAdminList } from "./use-account-data";
import { EmailText } from "./email-text";
import { ADMIN_KEYS_PATH, adminKeyPath } from "../domain/account-routes";

const TITLE = "Chaves de todas as pessoas";

function Chips({ labels }: { labels: string[] }) {
  return (
    <div className="chips">
      {labels.map((label) => (
        <span className="chip" key={label}>
          {label}
        </span>
      ))}
    </div>
  );
}

function HeldKeyRow({ item }: { item: HeldKey }) {
  const limits = limitLines(item);
  const [until, used] = keyValidityAndUse(item);
  const base = adminKeyPath(item.id);
  return (
    <tr>
      <td>
        <PersonCell name={item.holder_name} email={item.holder_email} />
      </td>
      <td>
        <span className="cell-label">Chave</span>
        {item.name}
        <br />
        <code>{keyPrefix(item)}</code>
        <div className="chips permissions-under-name">
          {scopeChips(item).map((label) => (
            <span className="chip" key={label}>
              {label}
            </span>
          ))}
        </div>
      </td>
      <td className="permission-column">
        <span className="cell-label">Permissões</span>
        <Chips labels={scopeChips(item)} />
      </td>
      <td className="mono">
        <span className="cell-label">Limites</span>
        {limits[0]}
        <br />
        {limits[1]}
        <br />
        {limits[2]}
      </td>
      <td>
        <span className="cell-label">Validade e uso</span>
        {until}
        <br />
        {used}
      </td>
      <td>
        <div className="acts">
          <Link className="btn" href={`${base}/limites`}>
            Alterar limites
          </Link>
          <Link className="btn" href={`${base}/cancelar`}>
            Cancelar
          </Link>
        </div>
      </td>
    </tr>
  );
}

/** Every person's active keys, with their limits and last use. */
export function AllKeysList({ keys }: { keys: HeldKey[] }) {
  return (
    <AdminFrame screen="todas-chaves" tab="chaves" wide>
      <AccountTitle title={TITLE} subtitle="Acompanhe o uso e ajuste os limites." />
      <article className="card table-card">
        <h6>Chaves</h6>
        <table className="grid">
          <thead>
            <tr>
              <th scope="col">Pessoa</th>
              <th scope="col">Chave</th>
              <th scope="col" className="permission-column">
                Permissões
              </th>
              <th scope="col">Limites</th>
              <th scope="col">Validade e uso</th>
              <th scope="col">Ações</th>
            </tr>
          </thead>
          <tbody>
            {keys.map((item) => (
              <HeldKeyRow key={item.id} item={item} />
            ))}
          </tbody>
        </table>
      </article>
    </AdminFrame>
  );
}

/** No active key exists. */
export function AllKeysEmpty() {
  return (
    <AdminFrame screen="todas-chaves-vazio" tab="chaves">
      <AccountTitle title={TITLE} subtitle="Acompanhe o uso e ajuste os limites." />
      <article className="card">
        <h6>Nenhuma chave ativa</h6>
        <p>As chaves criadas pelas pessoas aparecerão aqui.</p>
      </article>
    </AdminFrame>
  );
}

/** Chaves: every active key of every person. */
export function AllKeysFlow() {
  const { admin, list } = useAdminList(() => listAllKeys(browserFetch));
  if (admin.status === "failed") return <AdminError tab="chaves" title={TITLE} onRetry={admin.reload} />;
  if (admin.status === "loading" || list.status === "loading") return <AdminLoading tab="chaves" title={TITLE} />;
  if (list.status === "failed") return <AdminError tab="chaves" title={TITLE} onRetry={list.reload} />;
  const keys = activeKeys(list.items, new Date());
  return keys.length === 0 ? <AllKeysEmpty /> : <AllKeysList keys={keys} />;
}

const limitFields: { field: keyof KeyLimits; label: string; unit: string }[] = [
  { field: "requests_per_minute", label: "Consultas por minuto", unit: "por minuto" },
  { field: "requests_per_day", label: "Consultas por dia", unit: "por dia" },
  { field: "files_per_hour", label: "Arquivos por hora", unit: "por hora" },
];

/** The three limits of a key. Validation runs on submit and names the field that is wrong. */
export function LimitsScreen({ item, busy, failure, onSave }: { item: HeldKey; busy: boolean; failure: Failure | null; onSave: (limits: KeyLimits) => void }) {
  const [typed, setTyped] = useState<Record<keyof KeyLimits, string>>({
    requests_per_minute: String(item.requests_per_minute),
    requests_per_day: String(item.requests_per_day),
    files_per_hour: String(item.files_per_hour),
  });
  const [problem, setProblem] = useState<string | null>(null);
  function submit(event: FormEvent) {
    event.preventDefault();
    const read = readLimits(typed);
    setProblem(read.ok ? null : read.message);
    if (read.ok) onSave(read.limits);
  }
  return (
    <AdminFrame screen="limites-chave" tab="chaves">
      <AccountTitle
        title={`Alterar limites da chave ${item.name}`}
        subtitle={
          <>
            {item.holder_name} · <EmailText address={item.holder_email} />
          </>
        }
      />
      <article className="card">
        <form className="request-form" noValidate onSubmit={submit}>
          <h6>Limites de uso</h6>
          {limitFields.map(({ field, label, unit }) => (
            <label key={field}>
              {label}
              <span className="quantity">
                <input type="text" inputMode="numeric" value={typed[field]} onChange={(event) => setTyped({ ...typed, [field]: event.target.value })} />
                <span>{unit}</span>
              </span>
            </label>
          ))}
          <p>
            Você pode definir até {limitCeilings.requests_per_minute} consultas por minuto, {limitCeilings.requests_per_day.toLocaleString("pt-BR")} por dia e {limitCeilings.files_per_hour} arquivos
            por hora. Os novos limites valem para as próximas consultas.
          </p>
          {problem ? <p role="alert">{problem}</p> : null}
          {failure ? <p role="alert">{failure.message}</p> : null}
          <div className="acts">
            <button type="submit" className="btn primary" disabled={busy}>
              {busy ? "Salvando os limites" : "Salvar limites"}
            </button>
            <Link className="btn" href={ADMIN_KEYS_PATH}>
              Voltar
            </Link>
          </div>
        </form>
      </article>
    </AdminFrame>
  );
}

function useHeldKey(id: string) {
  const { admin, list } = useAdminList(() => listAllKeys(browserFetch));
  const item = list.status === "ready" ? activeKeys(list.items, new Date()).find((entry) => entry.id === id) : undefined;
  return { admin, list, item };
}

/** Alterar limites for one key. */
export function KeyLimitsFlow({ id }: { id: string }) {
  const router = useRouter();
  const { admin, list, item } = useHeldKey(id);
  const [busy, setBusy] = useState(false);
  const [failure, setFailure] = useState<Failure | null>(null);
  if (admin.status === "failed") return <AdminError tab="chaves" title={TITLE} onRetry={admin.reload} />;
  if (admin.status === "loading" || list.status === "loading") return <AdminLoading tab="chaves" title={TITLE} />;
  if (list.status === "failed") return <AdminError tab="chaves" title={TITLE} onRetry={list.reload} />;
  if (!item) return <AdminMissing tab="chaves" title={TITLE} backHref={ADMIN_KEYS_PATH} backLabel="Ver chaves" />;
  async function save(limits: KeyLimits) {
    setBusy(true);
    setFailure(null);
    const answer = await changeKeyLimits(browserFetch, id, limits);
    if (answer.ok) {
      router.push(ADMIN_KEYS_PATH);
      return;
    }
    setBusy(false);
    setFailure(answer.failure);
  }
  return <LimitsScreen item={item} busy={busy} failure={failure} onSave={save} />;
}

/** Cancelar a key of any person, with its confirmation. */
export function CancelAnyKeyFlow({ id }: { id: string }) {
  const router = useRouter();
  const { admin, list, item } = useHeldKey(id);
  const [busy, setBusy] = useState(false);
  const [failure, setFailure] = useState<Failure | null>(null);
  if (admin.status === "failed") return <AdminError tab="chaves" title={TITLE} onRetry={admin.reload} />;
  if (admin.status === "loading" || list.status === "loading") return <AdminLoading tab="chaves" title={TITLE} />;
  if (list.status === "failed") return <AdminError tab="chaves" title={TITLE} onRetry={list.reload} />;
  if (!item) return <AdminMissing tab="chaves" title={TITLE} backHref={ADMIN_KEYS_PATH} backLabel="Ver chaves" />;
  async function cancel() {
    setBusy(true);
    setFailure(null);
    const outcome = await cancelAnyKey(browserFetch, id);
    if (outcome.ok) {
      router.push(ADMIN_KEYS_PATH);
      return;
    }
    setBusy(false);
    setFailure(outcome.failure);
  }
  return (
    <ConfirmScreen
      screen="dono-cancelar-chave"
      tab="chaves"
      title={`Cancelar a chave de ${firstName(item.holder_name)}?`}
      subtitle={`${item.name} · início ${keyPrefix(item)}`}
      confirmLabel="Confirmar cancelamento"
      busyLabel="Cancelando"
      danger
      keepLabel="Manter chave"
      keepHref={ADMIN_KEYS_PATH}
      keepPrimary
      busy={busy}
      failure={failure}
      onConfirm={cancel}
    >
      <h6>Confirme o cancelamento</h6>
      <p>As consultas com esta chave vão parar imediatamente. Esta ação não pode ser desfeita.</p>
    </ConfirmScreen>
  );
}
