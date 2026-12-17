"use client";

import Link from "next/link";
import type { ReactNode } from "react";
import type { Failure } from "../domain/account";
import { AccountFrame, AccountTitle } from "./account-screens";
import { EmailText } from "./email-text";
import { adminTabPath } from "../domain/account-routes";

export type AdminTab = "pedidos" | "convites" | "pessoas" | "chaves" | "historico";

const adminTabs: { tab: AdminTab; label: string }[] = [
  { tab: "pedidos", label: "Pedidos" },
  { tab: "convites", label: "Convites" },
  { tab: "pessoas", label: "Pessoas" },
  { tab: "chaves", label: "Chaves" },
  { tab: "historico", label: "Histórico" },
];

/** The administration section row, as in the approved screens. */
export function AdminTabs({ current }: { current: AdminTab }) {
  return (
    <nav className="tabs account-tabs" aria-label="Administração">
      {adminTabs.map(({ tab, label }) => (
        <Link key={tab} href={adminTabPath(tab)} aria-current={tab === current ? "page" : undefined} data-on={tab === current ? "" : undefined}>
          {label}
        </Link>
      ))}
    </nav>
  );
}

/** One administration screen. Screens with a table use the full width. */
export function AdminFrame({ screen, tab, wide = false, children }: { screen: string; tab: AdminTab; wide?: boolean; children: ReactNode }) {
  return (
    <AccountFrame screen={screen} wide={wide} tabs={<AdminTabs current={tab} />}>
      {children}
    </AccountFrame>
  );
}

/** Shown while an administration list is read. */
export function AdminLoading({ tab, title }: { tab: AdminTab; title: string }) {
  return (
    <AdminFrame screen="carregando" tab={tab}>
      <AccountTitle title={title} subtitle="Aguarde um instante." />
      <article className="card">
        <h6>Carregando a lista</h6>
        <p role="status">Buscando as informações da administração.</p>
      </article>
    </AdminFrame>
  );
}

/** Shown when an administration list cannot be read. */
export function AdminError({ tab, title, onRetry }: { tab: AdminTab; title: string; onRetry: () => void }) {
  return (
    <AdminFrame screen="erro" tab={tab}>
      <AccountTitle
        title={title}
        subtitle="A lista está indisponível no momento."
        action={
          <button type="button" className="btn primary" onClick={onRetry}>
            Tentar de novo
          </button>
        }
      />
      <article className="card">
        <h6>Não foi possível mostrar a lista</h6>
        <p role="alert">Não foi possível carregar agora. Tente de novo.</p>
        <p className="meta">Se continuar, fale com a equipe do Cruzeiro.</p>
      </article>
    </AdminFrame>
  );
}

/** The item in the address is no longer on the list: decided, canceled or never there. */
export function AdminMissing({ tab, title, backHref, backLabel }: { tab: AdminTab; title: string; backHref: string; backLabel: string }) {
  return (
    <AdminFrame screen="indisponivel" tab={tab}>
      <AccountTitle title={title} subtitle="Este item não está mais na lista." />
      <article className="card">
        <h6>Nada a fazer aqui</h6>
        <p>Outra pessoa pode ter decidido ou cancelado este item. Volte à lista para ver a situação atual.</p>
        <Link className="btn primary" href={backHref}>
          {backLabel}
        </Link>
      </article>
    </AdminFrame>
  );
}

type ConfirmProps = {
  screen: string;
  tab: AdminTab;
  title: string;
  subtitle?: ReactNode;
  /** Text of the card, before the buttons. */
  children: ReactNode;
  /** Text after the buttons, in the muted style. */
  after?: ReactNode;
  confirmLabel: string;
  busyLabel: string;
  danger?: boolean;
  keepLabel: string;
  keepHref: string;
  keepPrimary?: boolean;
  busy: boolean;
  failure: Failure | null;
  onConfirm: () => void;
};

/** The confirmation screen every administration decision shares: what happens, then confirm or keep. */
export function ConfirmScreen(props: ConfirmProps) {
  const confirmClass = props.danger ? "btn danger-button" : "btn primary";
  return (
    <AdminFrame screen={props.screen} tab={props.tab}>
      <AccountTitle title={props.title} subtitle={props.subtitle} />
      <article className="card">
        {props.children}
        {props.failure ? <p role="alert">{props.failure.message}</p> : null}
        <div className="acts">
          <button type="button" className={confirmClass} disabled={props.busy} onClick={props.onConfirm}>
            {props.busy ? props.busyLabel : props.confirmLabel}
          </button>
          <Link className={props.keepPrimary ? "btn primary" : "btn"} href={props.keepHref}>
            {props.keepLabel}
          </Link>
        </div>
        {props.after}
      </article>
    </AdminFrame>
  );
}

/** A name and e-mail, the way the approved lists write a person. */
export function PersonCell({ name, email }: { name: string; email: string }) {
  return (
    <>
      <span className="cell-label">Pessoa</span>
      {name}
      <br />
      <EmailText address={email} />
    </>
  );
}
