"use client";

import Link from "next/link";
import { useState, type FormEvent } from "react";
import { dateText, type Failure } from "../domain/account";
import {
  DEFAULT_OVERLAP_HOURS,
  MAX_ACTIVE_KEYS,
  defaultLimitsText,
  keyFormProblem,
  keyPrefix,
  lastUseText,
  limitLines,
  overlapChoices,
  scopeChips,
  scopeChoices,
  usageText,
  validityChoices,
  validityDays,
  type ApiKey,
  type Scope,
  type Validity,
} from "../domain/keys";
import { KEYS_PATH } from "../domain/account-routes";
import { AccountTabs } from "./account-tabs";
import { AccountFrame, AccountTitle } from "./account-screens";
import { CopyButton } from "./copy-button";

function FailureLine({ failure }: { failure: Failure | null }) {
  return failure ? <p role="alert">{failure.message}</p> : null;
}

function KeysFrame({ screen, children }: { screen: string; children: React.ReactNode }) {
  return (
    <AccountFrame
      screen={screen}
      wide={screen === "chaves" || screen === "dez-chaves"}
      tabs={<AccountTabs current="chaves" saved={screen === "chaves" || screen === "chaves-vazio" || screen === "dez-chaves"} />}
    >
      {children}
    </AccountFrame>
  );
}

/** Shown while the list of keys is read. */
export function KeysLoading() {
  return (
    <KeysFrame screen="carregando">
      <AccountTitle title="Minhas chaves" subtitle="Aguarde um instante." />
      <article className="card">
        <h6>Carregando suas chaves</h6>
        <p role="status">Buscando as informações das suas chaves.</p>
      </article>
    </KeysFrame>
  );
}

/** Shown when the keys cannot be read. */
export function KeysError({ onRetry }: { onRetry: () => void }) {
  return (
    <KeysFrame screen="erro">
      <AccountTitle
        title="Minhas chaves"
        subtitle="Suas chaves estão indisponíveis no momento."
        action={
          <button type="button" className="btn primary" onClick={onRetry}>
            Tentar de novo
          </button>
        }
      />
      <article className="card">
        <h6>Não foi possível mostrar suas chaves</h6>
        <p role="alert">Não foi possível carregar agora. Tente de novo.</p>
        <p className="meta">Se continuar, fale com o titular.</p>
      </article>
    </KeysFrame>
  );
}

/** No active keys yet. */
export function KeysEmpty() {
  return (
    <KeysFrame screen="chaves-vazio">
      <AccountTitle title="Minhas chaves" subtitle="Use uma chave para consultar os dados no seu programa." />
      <article className="card">
        <h6>Você ainda não tem chaves</h6>
        <p>
          Crie uma chave, escolha suas permissões e <span className="whole-word">guarde-a</span> em um lugar seguro.
        </p>
        <Link className="btn primary" href="/app/chaves/nova">
          Criar chave
        </Link>
      </article>
    </KeysFrame>
  );
}

function KeyActions({ id }: { id: string }) {
  return (
    <div className="acts">
      <Link className="btn" href={`/app/chaves/${encodeURIComponent(id)}/renovar`}>
        Renovar
      </Link>
      <Link className="btn" href={`/app/chaves/${encodeURIComponent(id)}/cancelar`}>
        Cancelar
      </Link>
    </div>
  );
}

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

function KeyRow({ item }: { item: ApiKey }) {
  const limits = limitLines(item);
  return (
    <tr>
      <td>
        <span className="cell-label">Nome e chave</span>
        {item.name}
        <br />
        Começa com <code>{keyPrefix(item)}</code>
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
        <span className="cell-label">Válida até</span>
        {dateText(item.expires_at)}
      </td>
      <td>
        <span className="cell-label">Último uso</span>
        {lastUseText(item.last_used_at)}
      </td>
      <td>
        <KeyActions id={item.id} />
      </td>
    </tr>
  );
}

/** The person's active keys, with the way to create, renew and cancel. */
export function KeysList({ keys }: { keys: ApiKey[] }) {
  return (
    <KeysFrame screen="chaves">
      <AccountTitle
        title="Minhas chaves"
        subtitle={usageText(keys.length)}
        action={
          <Link className="btn primary" href="/app/chaves/nova">
            Criar chave
          </Link>
        }
      />
      <article className="card table-card">
        <h6>Chaves ativas</h6>
        <table className="grid">
          <thead>
            <tr>
              <th scope="col">Nome e chave</th>
              <th scope="col" className="permission-column">
                Permissões
              </th>
              <th scope="col">Limites</th>
              <th scope="col">Válida até</th>
              <th scope="col">Último uso</th>
              <th scope="col">Ações</th>
            </tr>
          </thead>
          <tbody>
            {keys.map((item) => (
              <KeyRow key={item.id} item={item} />
            ))}
          </tbody>
        </table>
      </article>
      <p className="meta">{defaultLimitsText}</p>
    </KeysFrame>
  );
}

/** Ten keys are in use: creating or renewing waits until one is canceled. */
export function KeysAtLimit({ keys }: { keys: ApiKey[] }) {
  return (
    <KeysFrame screen="dez-chaves">
      <AccountTitle title="Minhas chaves" subtitle={`Você chegou ao limite de ${MAX_ACTIVE_KEYS} chaves ativas.`} />
      <article className="card">
        <h6>Cancele uma chave para criar outra</h6>
        <p>Você pode manter até {MAX_ACTIVE_KEYS} chaves ativas. Escolha uma que não usa mais.</p>
      </article>
      <article className="card table-card">
        <h6>Suas {keys.length} chaves</h6>
        <table className="grid">
          <thead>
            <tr>
              <th>Nome</th>
              <th>Situação</th>
              <th>Último uso</th>
              <th>Ação</th>
            </tr>
          </thead>
          <tbody>
            {keys.map((item) => (
              <tr key={item.id}>
                <td>
                  <span className="cell-label">Nome</span>
                  {item.name}
                </td>
                <td>
                  <span className="cell-label">Situação</span>
                  <span className="chip status-chip positive">Ativa</span>
                </td>
                <td>
                  <span className="cell-label">Último uso</span>
                  {lastUseText(item.last_used_at)}
                </td>
                <td>
                  <Link className="btn" href={`/app/chaves/${encodeURIComponent(item.id)}/cancelar`}>
                    Cancelar
                  </Link>
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      </article>
    </KeysFrame>
  );
}

/** The form that creates a key. Validation runs on submit and says what is missing. */
export function CreateKeyScreen({ busy, failure, onCreate }: { busy: boolean; failure: Failure | null; onCreate: (name: string, scopes: Scope[], validity: Validity) => void }) {
  const [name, setName] = useState("");
  const [scopes, setScopes] = useState<Scope[]>(["catalog:read", "series:read"]);
  const [validity, setValidity] = useState<Validity>(365);
  const [problem, setProblem] = useState<string | null>(null);
  function toggle(scope: Scope) {
    setScopes((current) => (current.includes(scope) ? current.filter((entry) => entry !== scope) : [...current, scope]));
  }
  function submit(event: FormEvent) {
    event.preventDefault();
    const found = keyFormProblem(name, scopes);
    setProblem(found);
    if (!found) onCreate(name, scopes, validity);
  }
  return (
    <KeysFrame screen="criar-chave">
      <AccountTitle title="Criar chave" subtitle="Dê um nome que ajude a lembrar onde a chave será usada." />
      <article className="card">
        <form className="request-form" noValidate onSubmit={submit}>
          <h6>Detalhes da chave</h6>
          <label>
            Nome
            <input type="text" value={name} maxLength={200} aria-invalid={problem !== null && name.trim().length === 0} onChange={(event) => setName(event.target.value)} />
          </label>
          <fieldset>
            <legend>O que esta chave pode fazer</legend>
            {scopeChoices.map(({ scope, label, help }) => (
              <label className="check" key={scope}>
                <input type="checkbox" checked={scopes.includes(scope)} onChange={() => toggle(scope)} /> {label}: {help}
              </label>
            ))}
          </fieldset>
          <label>
            Validade
            <select value={validity} onChange={(event) => setValidity(Number(event.target.value) as Validity)}>
              {validityChoices.map((days) => (
                <option key={days} value={days}>
                  {days} dias
                </option>
              ))}
            </select>
          </label>
          <p className="meta">{defaultLimitsText}</p>
          {problem ? <p role="alert">{problem}</p> : null}
          <FailureLine failure={failure} />
          <div className="acts">
            <button type="submit" className="btn primary" disabled={busy}>
              {busy ? "Criando a chave" : "Criar chave"}
            </button>
            <Link className="btn" href={KEYS_PATH}>
              Voltar
            </Link>
          </div>
        </form>
      </article>
    </KeysFrame>
  );
}

/** The only moment the full key is on screen. It lives in this component's props and nowhere else. */
export function RevealedKeyScreen({ credential }: { credential: string }) {
  return (
    <KeysFrame screen="chave-revelada">
      <AccountTitle title="Guarde sua chave agora" subtitle="Esta é a única vez em que a chave completa aparece." />
      <article className="card">
        <h6>Chave criada</h6>
        <p role="alert">
          <strong>Copie e guarde em um lugar seguro. Ao sair desta tela, você não poderá ver a chave completa de novo.</strong>
        </p>
        <code className="code" id="chave-copiar">
          {credential}
        </code>
        <CopyButton target="chave-copiar" label="Copiar chave" />
        <p>Não compartilhe a chave e não a coloque em páginas públicas.</p>
        <Link className="btn primary" href={KEYS_PATH}>
          Já guardei minha chave
        </Link>
      </article>
    </KeysFrame>
  );
}

/** Choose how long the old key keeps working, then renew. */
export function RenewKeyScreen({ item, busy, failure, onRenew }: { item: ApiKey; busy: boolean; failure: Failure | null; onRenew: (overlapHours: number) => void }) {
  const [hours, setHours] = useState(DEFAULT_OVERLAP_HOURS);
  return (
    <KeysFrame screen="renovar-chave">
      <AccountTitle title="Renovar chave" subtitle={`Uma nova chave substitui a chave ${item.name}.`} />
      <article className="card">
        <h6>Prazo de troca</h6>
        <label>
          Por quanto tempo a antiga ainda funciona?
          <select value={hours} onChange={(event) => setHours(Number(event.target.value))}>
            {overlapChoices.map((choice) => (
              <option key={choice.hours} value={choice.hours}>
                {choice.label}
              </option>
            ))}
          </select>
        </label>
        <p>Por padrão, a chave antiga funciona por mais 24 horas. Você pode escolher de 0 horas a 7 dias.</p>
        <p>Troque a chave no seu programa antes do fim desse prazo.</p>
        <p className="retained-validity">A nova chave também vale por {validityDays(item)} dias.</p>
        <FailureLine failure={failure} />
        <div className="acts">
          <button type="button" className="btn primary" disabled={busy} onClick={() => onRenew(hours)}>
            {busy ? "Renovando a chave" : "Renovar e ver nova chave"}
          </button>
          <Link className="btn" href={KEYS_PATH}>
            Voltar
          </Link>
        </div>
      </article>
    </KeysFrame>
  );
}

/** Confirmation before a key stops working for good. */
export function CancelKeyScreen({ item, busy, failure, onCancel }: { item: ApiKey; busy: boolean; failure: Failure | null; onCancel: () => void }) {
  return (
    <KeysFrame screen="cancelar-chave">
      <AccountTitle title={`Cancelar a chave ${item.name}?`} subtitle="Esta ação não pode ser desfeita." />
      <article className="card">
        <h6>As consultas com esta chave vão parar</h6>
        <p>O programa que usa esta chave precisará de outra para voltar a consultar dados.</p>
        <FailureLine failure={failure} />
        <div className="acts">
          <button type="button" className="btn danger-button" disabled={busy} onClick={onCancel}>
            {busy ? "Cancelando a chave" : "Confirmar cancelamento"}
          </button>
          <Link className="btn primary" href={KEYS_PATH}>
            Manter chave
          </Link>
        </div>
      </article>
    </KeysFrame>
  );
}

/** The key in the address is not an active key of this person. */
export function KeyMissingScreen() {
  return (
    <KeysFrame screen="chave-indisponivel">
      <AccountTitle title="Chave não encontrada" subtitle="Esta chave não está mais ativa." />
      <article className="card">
        <h6>Escolha outra chave</h6>
        <p>A chave pode ter sido cancelada ou ter vencido. Volte à lista para ver as chaves ativas.</p>
        <Link className="btn primary" href={KEYS_PATH}>
          Ver minhas chaves
        </Link>
      </article>
    </KeysFrame>
  );
}
