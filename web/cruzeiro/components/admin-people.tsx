"use client";

import Link from "next/link";
import { useRouter } from "next/navigation";
import { useState } from "react";
import type { Failure } from "../domain/account";
import { firstName, isLastOwner, listedPeople, roleAndStatus, type AdminUser } from "../domain/admin";
import { changeUser, listAdminUsers } from "../domain/admin-client";
import { AccountTitle } from "./account-screens";
import { AdminError, AdminFrame, AdminLoading, AdminMissing, ConfirmScreen, PersonCell } from "./admin-parts";
import { browserFetch, useAdminList } from "./use-account-data";
import { EmailText } from "./email-text";

const TITLE = "Pessoas";

function PersonActions({ user, users }: { user: AdminUser; users: AdminUser[] }) {
  const base = `/app/admin/pessoas/${encodeURIComponent(user.id)}`;
  if (user.status === "suspended") {
    return (
      <Link className="btn" href={`${base}/reativar`}>
        Reativar
      </Link>
    );
  }
  if (isLastOwner(user, users)) {
    return (
      <>
        <button type="button" className="btn" disabled aria-describedby={`last-owner-${user.id}`}>
          Alterar papel
        </button>{" "}
        <button type="button" className="btn" disabled aria-describedby={`last-owner-${user.id}`}>
          Suspender
        </button>
        <p className="meta" id={`last-owner-${user.id}`}>
          {firstName(user.name)} é a última titular. Outro titular precisa ser definido antes de alterar seu papel ou suspender sua conta.
        </p>
      </>
    );
  }
  return (
    <div className="acts">
      <Link className="btn" href={`${base}/papel`}>
        Alterar papel
      </Link>
      <Link className="btn" href={`${base}/suspender`}>
        Suspender
      </Link>
    </div>
  );
}

function statusChip(user: AdminUser): string {
  return user.status === "suspended" ? "danger" : "positive";
}

/** The people with access or suspended, with the role and status of each. */
export function PeopleList({ users }: { users: AdminUser[] }) {
  return (
    <AdminFrame screen="pessoas" tab="pessoas" wide>
      <AccountTitle title={TITLE} subtitle="Veja os acessos e os papéis de cada pessoa." />
      <article className="card table-card">
        <h6>Pessoas com acesso</h6>
        <table className="grid">
          <thead>
            <tr>
              <th scope="col">Pessoa</th>
              <th scope="col">Papel e situação</th>
              <th scope="col">Ações</th>
            </tr>
          </thead>
          <tbody>
            {listedPeople(users).map((user) => (
              <tr key={user.id}>
                <td>
                  <PersonCell name={user.name} email={user.email} />
                </td>
                <td>
                  <span className="cell-label">Papel e situação</span>
                  <span className={`chip status-chip ${statusChip(user)}`}>{roleAndStatus(user)}</span>
                </td>
                <td>
                  <PersonActions user={user} users={users} />
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      </article>
    </AdminFrame>
  );
}

/** Pessoas: everyone who has or had access. */
export function PeopleFlow() {
  const { admin, list } = useAdminList(() => listAdminUsers(browserFetch));
  if (admin.status === "failed") return <AdminError tab="pessoas" title={TITLE} onRetry={admin.reload} />;
  if (admin.status === "loading" || list.status === "loading") return <AdminLoading tab="pessoas" title={TITLE} />;
  if (list.status === "failed") return <AdminError tab="pessoas" title={TITLE} onRetry={list.reload} />;
  return <PeopleList users={list.items} />;
}

export type PersonChange = "role" | "suspend" | "reactivate";

type ChangeText = { screen: string; title: string; subtitle?: string; card: string; body: string[]; confirm: string; busy: string; keep: string; danger: boolean };

/** The words of each person change. The role change reads both ways: Member to Titular and Titular to Member. */
export function changeText(change: PersonChange, user: AdminUser): ChangeText {
  const name = firstName(user.name);
  if (change === "suspend") {
    return {
      screen: "suspender-pessoa",
      title: `Suspender ${name}?`,
      subtitle: `O acesso e todas as chaves de ${name} serão interrompidos.`,
      card: "Confirme a suspensão",
      body: ["A conta fica guardada e pode ser reativada pelo titular."],
      confirm: "Confirmar suspensão",
      busy: "Suspendendo",
      keep: "Manter acesso",
      danger: true,
    };
  }
  if (change === "reactivate") {
    return {
      screen: "reativar-pessoa",
      title: `Reativar o acesso de ${user.name}?`,
      card: "Confirme a reativação",
      body: ["A pessoa poderá voltar a entrar. Chaves canceladas ou vencidas continuam sem funcionar."],
      confirm: "Confirmar reativação",
      busy: "Reativando",
      keep: "Voltar",
      danger: false,
    };
  }
  if (user.role === "owner") {
    return {
      screen: "alterar-papel",
      title: `Alterar o papel de ${name}`,
      card: `Tornar ${name} um Membro?`,
      body: [`${name} é Titular.`, "Ao se tornar Membro, deixa de decidir pedidos, administrar convites, pessoas e limites e consultar o histórico."],
      confirm: "Tornar Membro",
      busy: "Alterando o papel",
      keep: "Voltar",
      danger: false,
    };
  }
  return {
    screen: "alterar-papel",
    title: `Alterar o papel de ${name}`,
    card: `Tornar ${name} um Titular?`,
    body: [`${name} é Membro.`, "Ao se tornar Titular, também poderá decidir pedidos, administrar convites, pessoas e limites e consultar o histórico."],
    confirm: "Tornar Titular",
    busy: "Alterando o papel",
    keep: "Voltar",
    danger: false,
  };
}

/** What the API is asked to store for each change. Role and status are always sent together. */
export function changeBody(change: PersonChange, user: AdminUser): Pick<AdminUser, "role" | "status"> {
  if (change === "suspend") return { role: user.role, status: "suspended" };
  if (change === "reactivate") return { role: user.role, status: "active" };
  return { role: user.role === "owner" ? "member" : "owner", status: user.status };
}

export function PersonChangeScreen({ change, user, busy, failure, onConfirm }: { change: PersonChange; user: AdminUser; busy: boolean; failure: Failure | null; onConfirm: () => void }) {
  const text = changeText(change, user);
  return (
    <ConfirmScreen
      screen={text.screen}
      tab="pessoas"
      title={text.title}
      subtitle={change === "reactivate" ? <EmailText address={user.email} /> : text.subtitle}
      confirmLabel={text.confirm}
      busyLabel={text.busy}
      danger={text.danger}
      keepLabel={text.keep}
      keepHref="/app/admin/pessoas"
      keepPrimary={text.danger}
      busy={busy}
      failure={failure}
      onConfirm={onConfirm}
    >
      <h6>{text.card}</h6>
      {text.body.map((line) => (
        <p key={line}>{line}</p>
      ))}
    </ConfirmScreen>
  );
}

/** Alterar papel, Suspender and Reativar: the confirmation for one person. */
export function PersonChangeFlow({ id, change }: { id: string; change: PersonChange }) {
  const router = useRouter();
  const { admin, list } = useAdminList(() => listAdminUsers(browserFetch));
  const [busy, setBusy] = useState(false);
  const [failure, setFailure] = useState<Failure | null>(null);
  if (admin.status === "failed") return <AdminError tab="pessoas" title={TITLE} onRetry={admin.reload} />;
  if (admin.status === "loading" || list.status === "loading") return <AdminLoading tab="pessoas" title={TITLE} />;
  if (list.status === "failed") return <AdminError tab="pessoas" title={TITLE} onRetry={list.reload} />;
  const user = list.items.find((entry) => entry.id === id);
  const applicable = user && (change === "reactivate" ? user.status === "suspended" : user.status === "active");
  if (!user || !applicable) return <AdminMissing tab="pessoas" title={TITLE} backHref="/app/admin/pessoas" backLabel="Ver pessoas" />;
  async function confirm() {
    if (!user) return;
    setBusy(true);
    setFailure(null);
    const answer = await changeUser(browserFetch, id, changeBody(change, user));
    if (answer.ok) {
      router.push("/app/admin/pessoas");
      return;
    }
    setBusy(false);
    setFailure(answer.failure);
  }
  return <PersonChangeScreen change={change} user={user} busy={busy} failure={failure} onConfirm={confirm} />;
}
