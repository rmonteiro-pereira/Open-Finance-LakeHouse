"use client";

import Link from "next/link";
import { useRouter } from "next/navigation";
import { useState } from "react";
import { dateTimeText, type Failure } from "../domain/account";
import { ageText, firstName, retryDate, type PendingRequest } from "../domain/admin";
import { approveRequest, listPendingRequests, refuseRequest } from "../domain/admin-client";
import { AccountTitle } from "./account-screens";
import { AdminError, AdminFrame, AdminLoading, AdminMissing, ConfirmScreen, PersonCell } from "./admin-parts";
import { browserFetch } from "../domain/account-client";
import { useAdminList } from "./use-account-data";
import { EmailText } from "./email-text";
import { ADMIN_REQUESTS_PATH, PEOPLE_PATH, requestDecisionPath } from "../domain/account-routes";

const TITLE = "Pedidos de acesso";

/** Nobody is waiting. */
export function RequestsEmpty() {
  return (
    <AdminFrame screen="pedidos-vazio" tab="pedidos">
      <AccountTitle title={TITLE} subtitle="Nenhum pedido aguardando resposta." />
      <article className="card">
        <h6>Tudo em dia</h6>
        <p>Novos pedidos aparecerão aqui.</p>
      </article>
    </AdminFrame>
  );
}

function RequestRow({ item, now }: { item: PendingRequest; now: Date }) {
  return (
    <tr>
      <td>
        <PersonCell name={item.name} email={item.email} />
      </td>
      <td>
        <span className="cell-label">Motivo</span>
        {item.reason}
      </td>
      <td>
        <span className="cell-label">Quando</span>
        {dateTimeText(item.created_at)}
        <p className="meta">{ageText(item.created_at, now)}</p>
      </td>
      <td>
        <div className="acts">
          <Link className="btn primary" href={requestDecisionPath(item.id, "aprovar")}>
            Aprovar
          </Link>
          <Link className="btn" href={requestDecisionPath(item.id, "recusar")}>
            Recusar
          </Link>
        </div>
      </td>
    </tr>
  );
}

/** The people waiting for an answer, with the reason each gave. */
export function RequestsList({ items }: { items: PendingRequest[] }) {
  const now = new Date();
  return (
    <AdminFrame screen="pedidos" tab="pedidos" wide>
      <AccountTitle title={TITLE} subtitle="Veja quem quer usar os dados e por quê." />
      <article className="card table-card">
        <h6>Aguardando resposta</h6>
        <table className="grid">
          <thead>
            <tr>
              <th scope="col">Pessoa</th>
              <th scope="col">Motivo</th>
              <th scope="col">Quando</th>
              <th scope="col">Ações</th>
            </tr>
          </thead>
          <tbody>
            {items.map((item) => (
              <RequestRow key={item.id} item={item} now={now} />
            ))}
          </tbody>
        </table>
      </article>
    </AdminFrame>
  );
}

/** Pedidos: waiting requests, or the empty state. */
export function RequestsFlow() {
  const { admin, list } = useAdminList(() => listPendingRequests(browserFetch));
  if (admin.status === "failed") return <AdminError tab="pedidos" title={TITLE} onRetry={admin.reload} />;
  if (admin.status === "loading" || list.status === "loading") return <AdminLoading tab="pedidos" title={TITLE} />;
  if (list.status === "failed") return <AdminError tab="pedidos" title={TITLE} onRetry={list.reload} />;
  return list.items.length === 0 ? <RequestsEmpty /> : <RequestsList items={list.items} />;
}

type Decision = "approve" | "refuse";

export function RequestDecision({ item, decision, busy, failure, onConfirm }: { item: PendingRequest; decision: Decision; busy: boolean; failure: Failure | null; onConfirm: () => void }) {
  const name = firstName(item.name);
  const email = <EmailText address={item.email} />;
  if (decision === "approve") {
    return (
      <ConfirmScreen
        screen="aprovar-pedido"
        tab="pedidos"
        title={`Aprovar o pedido de ${name}`}
        subtitle={email}
        confirmLabel="Confirmar aprovação"
        busyLabel="Aprovando"
        keepLabel="Voltar"
        keepHref={ADMIN_REQUESTS_PATH}
        busy={busy}
        failure={failure}
        onConfirm={onConfirm}
      >
        <p>
          <strong>{item.name}</strong>
          <br />
          {email}
          <br />
          Pedido enviado {ageText(item.created_at, new Date())}.
        </p>
        <p>Motivo: {item.reason}</p>
        <h6>Acesso como Membro</h6>
        <p>A pessoa poderá baixar dados, criar chaves e conectar programas.</p>
      </ConfirmScreen>
    );
  }
  return (
    <ConfirmScreen
      screen="recusar-pedido"
      tab="pedidos"
      title={`Recusar o pedido de ${name}?`}
      subtitle={email}
      confirmLabel="Confirmar recusa"
      busyLabel="Recusando"
      danger
      keepLabel="Manter pedido"
      keepHref={ADMIN_REQUESTS_PATH}
      keepPrimary
      busy={busy}
      failure={failure}
      onConfirm={onConfirm}
      after={<p className="meta">Após uma recusa, é possível pedir de novo em 30 dias. Pedidos recusados são apagados após 90 dias.</p>}
    >
      <h6>Confirme a recusa</h6>
      <p>Motivo do pedido: {item.reason}</p>
      <p>
        {name} poderá pedir novamente em {retryDate(new Date())}.
      </p>
    </ConfirmScreen>
  );
}

/** Aprovar and Recusar: the confirmation for one waiting request. */
export function RequestDecisionFlow({ id, decision }: { id: string; decision: Decision }) {
  const router = useRouter();
  const { admin, list } = useAdminList(() => listPendingRequests(browserFetch));
  const [busy, setBusy] = useState(false);
  const [failure, setFailure] = useState<Failure | null>(null);
  if (admin.status === "failed") return <AdminError tab="pedidos" title={TITLE} onRetry={admin.reload} />;
  if (admin.status === "loading" || list.status === "loading") return <AdminLoading tab="pedidos" title={TITLE} />;
  if (list.status === "failed") return <AdminError tab="pedidos" title={TITLE} onRetry={list.reload} />;
  const item = list.items.find((entry) => entry.id === id);
  if (!item) return <AdminMissing tab="pedidos" title={TITLE} backHref={ADMIN_REQUESTS_PATH} backLabel="Ver pedidos" />;
  async function confirm() {
    setBusy(true);
    setFailure(null);
    const outcome = decision === "approve" ? await approveRequest(browserFetch, id) : await refuseRequest(browserFetch, id);
    if (outcome.ok) {
      router.push(decision === "approve" ? PEOPLE_PATH : ADMIN_REQUESTS_PATH);
      return;
    }
    setBusy(false);
    setFailure(outcome.failure);
  }
  return <RequestDecision item={item} decision={decision} busy={busy} failure={failure} onConfirm={confirm} />;
}
