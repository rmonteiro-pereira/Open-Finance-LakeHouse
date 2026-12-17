"use client";

import Link from "next/link";
import { useRouter } from "next/navigation";
import { useState, type FormEvent } from "react";
import { dateText, type Failure } from "../domain/account";
import { inviteLink, inviteState, type Invite, type InviteState, type IssuedInvite } from "../domain/admin";
import { createInvite, listInvites, revokeInvite } from "../domain/admin-client";
import { AccountTitle } from "./account-screens";
import { AdminError, AdminFrame, AdminLoading, AdminMissing, ConfirmScreen } from "./admin-parts";
import { CopyButton } from "./copy-button";
import { browserFetch } from "../domain/account-client";
import { useAdmin, useAdminList } from "./use-account-data";
import { EmailText } from "./email-text";
import { ADMIN_INVITES_PATH, ADMIN_NEW_INVITE_PATH, revokeInvitePath } from "../domain/account-routes";

const TITLE = "Convites";
const chipClass: Record<InviteState["kind"], string> = { open: "positive", used: "positive", expired: "neutral", revoked: "danger" };

function InviteRow({ item, now }: { item: Invite; now: Date }) {
  const state = inviteState(item, now);
  return (
    <tr>
      <td>
        <span className="cell-label">Pessoa</span>
        {item.email ? <EmailText address={item.email} /> : "Link aberto (sem e-mail)"}
      </td>
      <td>
        <span className="cell-label">Papel</span>Membro
      </td>
      <td>
        <span className="cell-label">Situação</span>
        <span className={`chip status-chip ${chipClass[state.kind]}`}>{state.text}</span>
      </td>
      <td className={state.kind === "open" ? undefined : "empty-action"}>
        {state.kind === "open" ? (
          <Link className="btn" href={revokeInvitePath(item.id)}>
            Revogar
          </Link>
        ) : null}
      </td>
    </tr>
  );
}

function CreateInviteLink() {
  return (
    <Link className="btn primary" href={ADMIN_NEW_INVITE_PATH}>
      Criar convite
    </Link>
  );
}

/** No invitation was ever created. */
export function InvitesEmpty() {
  return (
    <AdminFrame screen="convites-vazio" tab="convites">
      <AccountTitle title={TITLE} subtitle="Acompanhe os convites enviados." action={<CreateInviteLink />} />
      <article className="card">
        <h6>Nenhum convite ainda</h6>
        <p>Crie um convite para chamar alguém sem esperar um pedido de acesso.</p>
      </article>
    </AdminFrame>
  );
}

export function InvitesList({ items }: { items: Invite[] }) {
  const now = new Date();
  return (
    <AdminFrame screen="convites" tab="convites" wide>
      <AccountTitle title={TITLE} subtitle="Acompanhe os convites enviados." action={<CreateInviteLink />} />
      <article className="card table-card">
        <h6>Todos os convites</h6>
        <table className="grid">
          <thead>
            <tr>
              <th scope="col">Pessoa</th>
              <th scope="col">Papel</th>
              <th scope="col">Situação</th>
              <th scope="col">Ação</th>
            </tr>
          </thead>
          <tbody>
            {items.map((item) => (
              <InviteRow key={item.id} item={item} now={now} />
            ))}
          </tbody>
        </table>
      </article>
    </AdminFrame>
  );
}

/** Convites: every invitation and its situation. Newest first, so a fresh invite is at the top. */
export function InvitesFlow() {
  const { admin, list } = useAdminList(() => listInvites(browserFetch));
  if (admin.status === "failed") return <AdminError tab="convites" title={TITLE} onRetry={admin.reload} />;
  if (admin.status === "loading" || list.status === "loading") return <AdminLoading tab="convites" title={TITLE} />;
  if (list.status === "failed") return <AdminError tab="convites" title={TITLE} onRetry={list.reload} />;
  const newestFirst = [...list.items].sort((a, b) => b.created_at.localeCompare(a.created_at));
  return newestFirst.length === 0 ? <InvitesEmpty /> : <InvitesList items={newestFirst} />;
}

export function CreateInviteForm({ busy, failure, onCreate }: { busy: boolean; failure: Failure | null; onCreate: (email: string) => void }) {
  const [email, setEmail] = useState("");
  function submit(event: FormEvent) {
    event.preventDefault();
    onCreate(email);
  }
  return (
    <AdminFrame screen="criar-convite" tab="convites">
      <AccountTitle title="Criar convite" subtitle="Convide uma pessoa para usar os dados." />
      <article className="card">
        <form className="request-form" noValidate onSubmit={submit}>
          <h6>Quem pode entrar</h6>
          <p>O convite dá acesso como Membro, vale por 7 dias e pode ser usado uma vez.</p>
          <label>
            E-mail da pessoa (opcional)
            <input type="email" value={email} maxLength={320} onChange={(event) => setEmail(event.target.value)} />
          </label>
          <p>Com e-mail, só essa pessoa pode aceitar. Sem e-mail, qualquer pessoa com o link pode aceitar uma vez.</p>
          {failure ? <p role="alert">{failure.message}</p> : null}
          <div className="acts">
            <button type="submit" className="btn primary" disabled={busy}>
              {busy ? "Criando o convite" : "Criar convite"}
            </button>
            <Link className="btn" href={ADMIN_INVITES_PATH}>
              Voltar
            </Link>
          </div>
        </form>
      </article>
    </AdminFrame>
  );
}

/** The link shown once. It lives in this component's props only. */
function RevealedInvite({ issued }: { issued: IssuedInvite }) {
  const link = inviteLink(window.location.origin, issued.credential);
  return (
    <AdminFrame screen="convite-revelado" tab="convites">
      <AccountTitle
        title="Guarde o link do convite"
        subtitle="O link completo só aparece agora."
        action={
          <Link className="btn primary" href={ADMIN_INVITES_PATH}>
            Já guardei o link
          </Link>
        }
      />
      <article className="card">
        <h6>Compartilhe com a pessoa convidada</h6>
        <p>Este convite dá acesso como Membro, pode ser usado uma vez e vale por 7 dias.</p>
        <code className="code" id="convite-copiar">
          {link}
        </code>
        <CopyButton target="convite-copiar" label="Copiar link" />
        <p>Válido até {dateText(issued.invite.expires_at)}.</p>
      </article>
    </AdminFrame>
  );
}

/** Criar convite, then the link shown once. */
export function CreateInviteFlow() {
  const admin = useAdmin();
  const [issued, setIssued] = useState<IssuedInvite | null>(null);
  const [busy, setBusy] = useState(false);
  const [failure, setFailure] = useState<Failure | null>(null);
  if (issued) return <RevealedInvite issued={issued} />;
  if (admin.status === "failed") return <AdminError tab="convites" title={TITLE} onRetry={admin.reload} />;
  if (admin.status === "loading") return <AdminLoading tab="convites" title={TITLE} />;
  async function create(email: string) {
    setBusy(true);
    setFailure(null);
    const answer = await createInvite(browserFetch, email);
    setBusy(false);
    if (answer.ok) setIssued(answer.data);
    else setFailure(answer.failure);
  }
  return <CreateInviteForm busy={busy} failure={failure} onCreate={create} />;
}

/** Revogar convite, with its confirmation. */
export function RevokeInviteFlow({ id }: { id: string }) {
  const router = useRouter();
  const { admin, list } = useAdminList(() => listInvites(browserFetch));
  const [busy, setBusy] = useState(false);
  const [failure, setFailure] = useState<Failure | null>(null);
  if (admin.status === "failed") return <AdminError tab="convites" title={TITLE} onRetry={admin.reload} />;
  if (admin.status === "loading" || list.status === "loading") return <AdminLoading tab="convites" title={TITLE} />;
  if (list.status === "failed") return <AdminError tab="convites" title={TITLE} onRetry={list.reload} />;
  const item = list.items.find((entry) => entry.id === id);
  if (!item || inviteState(item, new Date()).kind !== "open") return <AdminMissing tab="convites" title="Revogar convite" backHref={ADMIN_INVITES_PATH} backLabel="Ver convites" />;
  async function revoke() {
    setBusy(true);
    setFailure(null);
    const outcome = await revokeInvite(browserFetch, id);
    if (outcome.ok) {
      router.push(ADMIN_INVITES_PATH);
      return;
    }
    setBusy(false);
    setFailure(outcome.failure);
  }
  return (
    <ConfirmScreen
      screen="revogar-convite"
      tab="convites"
      title="Revogar este convite?"
      subtitle="O link deixará de aceitar novas pessoas."
      confirmLabel="Confirmar revogação"
      busyLabel="Revogando"
      danger
      keepLabel="Manter convite"
      keepHref={ADMIN_INVITES_PATH}
      keepPrimary
      busy={busy}
      failure={failure}
      onConfirm={revoke}
    >
      <h6>Confirme a revogação</h6>
      <p>Quem já entrou continua com seu acesso. Para interrompê-lo, vá a Pessoas.</p>
    </ConfirmScreen>
  );
}
