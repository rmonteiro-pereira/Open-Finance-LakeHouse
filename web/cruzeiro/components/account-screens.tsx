"use client";

import Link from "next/link";
import { useRef, type FormEvent, type ReactNode } from "react";
import { dateText, inviteSubtitle, inviteValidity, requestSentText, roleLabel, type Failure, type InvitePreview, type Person } from "../domain/account";
import { reasonLimit } from "../domain/account-client";
import { ACCESS_PATH, ACCOUNT_PATH, DELETE_ACCOUNT_PATH, PEOPLE_PATH, REQUEST_PATH } from "../domain/account-routes";
import { AccountTabs } from "./account-tabs";
import { EmailText } from "./email-text";

/** The approved heading: accent bar, title, one line below it and an optional action on the right. */
export function AccountTitle({ title, subtitle, action }: { title: string; subtitle?: ReactNode; action?: ReactNode }) {
  return (
    <div className="titlebar">
      <div className="name-row">
        <span className="name-bar" aria-hidden="true" />
        <div className="heading">
          <h5>{title}</h5>
          {subtitle ? <p className="meta">{subtitle}</p> : null}
        </div>
      </div>
      {action}
    </div>
  );
}

/** One approved account screen: a narrow column of cards. */
export function AccountFrame({ screen, children, tabs, wide = false }: { screen: string; children: ReactNode; tabs?: ReactNode; wide?: boolean }) {
  return (
    <div className={wide ? "account col" : "account col focused-screen"} data-account={screen}>
      {tabs}
      {children}
    </div>
  );
}

function FailureText({ failure }: { failure: Failure | null }) {
  return failure ? <p role="alert">{failure.message}</p> : null;
}

/** Shown while the account is being read. */
export function LoadingScreen() {
  return (
    <AccountFrame screen="carregando" tabs={<AccountTabs current="conta" />}>
      <AccountTitle title="Minha conta" subtitle="Aguarde um instante." />
      <article className="card">
        <h6>Carregando sua conta</h6>
        <p role="status">Buscando as informações da sua conta.</p>
      </article>
    </AccountFrame>
  );
}

/** Shown when the account cannot be read. Says what happened and what to do. */
export function ErrorScreen({ onRetry }: { onRetry: () => void }) {
  return (
    <AccountFrame screen="erro" tabs={<AccountTabs current="conta" />}>
      <AccountTitle
        title="Minha conta"
        subtitle="Sua conta está indisponível no momento."
        action={
          <button type="button" className="btn primary" onClick={onRetry}>
            Tentar de novo
          </button>
        }
      />
      <article className="card">
        <h6>Não foi possível mostrar sua conta</h6>
        <p role="alert">Não foi possível carregar agora. Tente de novo.</p>
        <p className="meta">Se continuar, fale com o titular.</p>
      </article>
    </AccountFrame>
  );
}

/** A visitor is asked to sign in with Google. */
export function VisitorScreen({ signInHref, onBack }: { signInHref: string; onBack: () => void }) {
  return (
    <AccountFrame screen="baixar-acesso">
      <AccountTitle title="Entre para usar os dados" />
      <article className="card">
        <h6>Peça acesso</h6>
        <p>Para baixar os dados, entre com o Google e peça acesso. O titular responde aqui mesmo.</p>
        <div className="acts">
          <a className="btn primary" href={signInHref}>
            Entrar com o Google
          </a>
          <button type="button" className="btn" onClick={onBack}>
            Voltar ao gráfico
          </button>
        </div>
      </article>
    </AccountFrame>
  );
}

/** The form that asks the owner for access. */
export function RequestScreen({
  person,
  reason,
  busy,
  failure,
  onReason,
  onSubmit,
}: {
  person: Person;
  reason: string;
  busy: boolean;
  failure: Failure | null;
  onReason: (value: string) => void;
  onSubmit: () => void;
}) {
  const reasonField = useRef<HTMLTextAreaElement>(null);
  function submit(event: FormEvent) {
    event.preventDefault();
    const field = reasonField.current;
    // A reason of only spaces passes the browser's required check but the service refuses it, so it gets the same native message.
    field?.setCustomValidity(reason.trim() === "" ? "Conte como pretende usar os dados." : "");
    if (field && !field.reportValidity()) return;
    onSubmit();
  }
  return (
    <AccountFrame screen="pedir">
      <AccountTitle
        title="Pedir acesso"
        subtitle={
          <>
            Você entrou como {person.name} · <EmailText address={person.email} />
          </>
        }
      />
      <article className="card">
        <form className="request-form" onSubmit={submit}>
          <h6>Conte como pretende usar os dados</h6>
          <label>
            Motivo do pedido
            <textarea ref={reasonField} rows={4} required maxLength={reasonLimit} value={reason} onChange={(event) => onReason(event.target.value)} />
          </label>
          <p>O titular verá seu nome, e-mail, motivo e a data do pedido.</p>
          <FailureText failure={failure} />
          <button type="submit" className="btn primary" disabled={busy}>
            {busy ? "Enviando o pedido" : "Enviar pedido"}
          </button>
        </form>
      </article>
    </AccountFrame>
  );
}

/** Someone who came through a download, follow or save button while their request waits. */
export function PendingEntryScreen({ onBack }: { onBack: () => void }) {
  return (
    <AccountFrame screen="baixar-pendente">
      <AccountTitle title="Seu pedido está em análise" />
      <article className="card">
        <h6>Aguarde a resposta do titular</h6>
        <span className="chip">Pendente</span>
        <p>Quando houver resposta, ela aparece aqui ao entrar.</p>
        <p>Você pode continuar consultando os gráficos abertos.</p>
        <div className="acts">
          <Link className="btn primary" href={REQUEST_PATH}>
            Ver meu pedido
          </Link>
          <button type="button" className="btn" onClick={onBack}>
            Voltar ao gráfico
          </button>
        </div>
      </article>
    </AccountFrame>
  );
}

/** The request waits for the owner; the subtitle names the day it was sent when the API gives it. */
export function PendingScreen({ requestedAt }: { requestedAt?: string | null }) {
  return (
    <AccountFrame screen="pendente">
      <AccountTitle title="Pedido enviado" subtitle={requestSentText(requestedAt)} />
      <article className="card">
        <h6>Pedido em análise</h6>
        <span className="chip">Pendente</span>
        <p>Quando houver resposta, ela aparece aqui ao entrar.</p>
      </article>
    </AccountFrame>
  );
}

/** The request was refused; a new one is possible after the wait. */
export function RefusedScreen({ retryAt, canAskAgain, onAskAgain }: { retryAt: string | null | undefined; canAskAgain: boolean; onAskAgain: () => void }) {
  const retryDate = dateText(retryAt);
  return (
    <AccountFrame screen="recusado">
      <AccountTitle title="Pedido recusado" subtitle="Seu pedido não foi aceito desta vez." />
      <article className="card">
        <h6>Quando pedir de novo</h6>
        <p className="meta">{canAskAgain ? "O prazo terminou. Você já pode enviar outro pedido." : "Por enquanto, o envio fica indisponível."}</p>
        <div className="retry-date">
          <button type="button" className="btn" disabled={!canAskAgain} aria-describedby="retry-date" onClick={onAskAgain}>
            Enviar outro pedido
          </button>
          {retryDate ? (
            <span className="meta" id="retry-date">
              A partir de {retryDate}.
            </span>
          ) : null}
        </div>
        <p className="meta">Após uma recusa, é possível pedir de novo em 30 dias. Pedidos recusados são apagados após 90 dias.</p>
      </article>
    </AccountFrame>
  );
}

/** The account has no access to the data. */
export function SuspendedScreen() {
  return (
    <AccountFrame screen="suspenso">
      <AccountTitle title="Acesso suspenso" subtitle="Sua conta está sem acesso aos dados." />
      <article className="card">
        <h6>Chaves interrompidas</h6>
        <p>Suas chaves não podem fazer consultas enquanto a conta estiver suspensa. Procure o titular para pedir a reativação.</p>
      </article>
    </AccountFrame>
  );
}

/** What an invitation says before it is used: the inviter and the last day when the preview is known. */
export function InviteScreen({
  signInHref,
  progress,
  failure,
  preview = null,
}: {
  signInHref: string | null;
  progress: "waiting" | "accepting" | "failed" | "incomplete";
  failure: Failure | null;
  preview?: InvitePreview | null;
}) {
  const incomplete = progress === "incomplete";
  return (
    <AccountFrame screen="receber-convite">
      <AccountTitle title="Você recebeu um convite" subtitle={inviteSubtitle(preview)} />
      <article className="card">
        <h6>Aceitar convite</h6>
        {incomplete ? (
          <p role="alert">Este link de convite está incompleto. Peça um novo link ao titular.</p>
        ) : (
          <>
            <p>Entre com sua conta do Google para aceitar. O titular verá seu nome e e-mail.</p>
            <p>{inviteValidity(preview)}</p>
          </>
        )}
        {progress === "accepting" ? <p role="status">Aceitando o convite.</p> : null}
        <FailureText failure={failure} />
        {signInHref ? (
          <a className="btn primary" href={signInHref}>
            Entrar com o Google e aceitar
          </a>
        ) : null}
        {progress === "failed" ? (
          <Link className="btn" href={ACCESS_PATH}>
            Ver meu acesso
          </Link>
        ) : null}
      </article>
    </AccountFrame>
  );
}

/** The member's data, the way out of the account and the link to the connection guide. */
export function AccountScreen({ person, signOutHref }: { person: Person; signOutHref: string | null }) {
  return (
    <AccountFrame screen="conta" tabs={<AccountTabs current="conta" saved />}>
      <AccountTitle
        title="Minha conta"
        subtitle="Seus dados de acesso."
        action={
          signOutHref ? (
            <a className="btn" href={signOutHref}>
              Sair
            </a>
          ) : undefined
        }
      />
      <article className="card">
        <h6>Dados pessoais</h6>
        <dl>
          <dt>Nome</dt>
          <dd>{person.name}</dd>
          <dt>E-mail</dt>
          <dd>
            <EmailText address={person.email} />
          </dd>
          <dt>Papel</dt>
          <dd>{roleLabel(person.role)}</dd>
        </dl>
      </article>
      <article className="card">
        <h6>Excluir conta</h6>
        <p>Ao excluir sua conta, você perde o acesso e todas as suas chaves deixam de funcionar.</p>
        <Link className="btn danger-button" href={DELETE_ACCOUNT_PATH}>
          Excluir minha conta
        </Link>
      </article>
      <article className="card">
        <h6>Conectar</h6>
        <p>Use os dados no seu programa ou em um assistente de IA.</p>
        <Link className="btn" href="/conectar">
          Conectar
        </Link>
      </article>
    </AccountFrame>
  );
}

/** The confirmation before the account is erased. */
export function DeleteScreen({ busy, failure, onConfirm }: { busy: boolean; failure: Failure | null; onConfirm: () => void }) {
  return (
    <AccountFrame screen="excluir-conta" tabs={<AccountTabs current="conta" />}>
      <AccountTitle title="Excluir sua conta?" subtitle="Esta ação não pode ser desfeita." />
      <article className="card">
        <h6>O que é apagado e o que fica</h6>
        <p>
          <strong>Apagados:</strong> seu nome, e-mail, motivos informados e nomes das chaves. Todas as chaves são canceladas imediatamente.
        </p>
        <p>
          <strong>Mantidos:</strong> o histórico de ações, sem nome nem e-mail. No histórico, sua identificação passa a ser “Pessoa excluída”.
        </p>
        <p>A exclusão não apaga sua conta do Google nem dados que você já baixou.</p>
        <FailureText failure={failure} />
        <div className="acts">
          <button type="button" className="btn danger-button" disabled={busy} onClick={onConfirm}>
            {busy ? "Excluindo a conta" : "Excluir conta definitivamente"}
          </button>
          <Link className="btn primary" href={ACCOUNT_PATH}>
            Manter minha conta
          </Link>
        </div>
      </article>
    </AccountFrame>
  );
}

/** The last owner cannot erase the account: another Titular must exist first. */
export function LastOwnerScreen({ person }: { person: Person }) {
  return (
    <AccountFrame screen="conta-ultimo-dono" tabs={<AccountTabs current="conta" saved />}>
      <AccountTitle title="Minha conta" subtitle={`${person.name} · última titular`} />
      <article className="card">
        <h6>Dados pessoais</h6>
        <dl>
          <dt>Nome</dt>
          <dd>{person.name}</dd>
          <dt>E-mail</dt>
          <dd>
            <EmailText address={person.email} />
          </dd>
          <dt>Papel</dt>
          <dd>{roleLabel(person.role)}</dd>
        </dl>
      </article>
      <article className="card">
        <h6>Excluir conta</h6>
        <button type="button" className="btn" disabled aria-describedby="last-owner-reason">
          Excluir minha conta
        </button>
        <p id="last-owner-reason">Você é a última titular. Defina outra pessoa como Titular antes de excluir sua conta.</p>
        <Link className="btn" href={PEOPLE_PATH}>
          Ir para Pessoas
        </Link>
      </article>
      <article className="card">
        <h6>Dados no seu programa</h6>
        <p>Veja como consultar os dados com uma chave de acesso.</p>
        <Link className="btn" href="/conectar">
          Conectar
        </Link>
      </article>
    </AccountFrame>
  );
}
