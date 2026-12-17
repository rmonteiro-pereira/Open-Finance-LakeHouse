"use client";

import { Dialog } from "@base-ui/react/dialog";
import Link from "next/link";
import { useContext, useEffect, useRef, useState } from "react";
import { accessStage, type Failure } from "../domain/account";
import { MAX_COMPARISON_NAME, comparisonNameProblem, followButtonText, listFollowedSeriesKeys, storedDefinition, type FollowStatus } from "../domain/saved";
import { followSeries, listFollowedSeries, saveComparison, unfollowSeries } from "../domain/saved-client";
import { OverlayHost } from "./primitives";
import { browserFetch } from "../domain/account-client";
import { useSession } from "./use-session";
import { ACCESS_PATH, COMPARISONS_PATH, SERIES_PATH } from "../domain/account-routes";

/** True once the person is an admitted member. Everyone else, and the moment before the answer, keeps the link to the access page. */
function useIsMember(): boolean {
  const { session } = useSession();
  return session?.kind === "person" && accessStage(session.person) === "member";
}

function Message({ text, failure }: { text: string; failure: Failure | null }) {
  if (failure) return <span role="alert">{failure.message}</span>;
  return text ? <span role="status">{text}</span> : null;
}

/** "Seguir a série" and "Seguir a ação". Visitors go to the access page; members follow and stop following in place. */
export function FollowButton({ seriesKey, noun }: { seriesKey: string; noun: "série" | "ação" }) {
  const member = useIsMember();
  const [status, setStatus] = useState<FollowStatus>("unknown");
  const [busy, setBusy] = useState(false);
  const [text, setText] = useState("");
  const [failure, setFailure] = useState<Failure | null>(null);
  useEffect(() => {
    if (!member) return;
    let current = true;
    listFollowedSeries(browserFetch).then((read) => {
      if (!current) return;
      if (read.kind === "items") setStatus(listFollowedSeriesKeys(read.items).includes(seriesKey) ? "following" : "not-following");
      else setStatus("unavailable");
    });
    return () => {
      current = false;
    };
  }, [member, seriesKey]);
  if (!member) {
    return (
      <Link className="btn" href={ACCESS_PATH}>
        Seguir a {noun}
      </Link>
    );
  }
  async function toggle() {
    const wasFollowing = status === "following";
    setBusy(true);
    setFailure(null);
    setText("");
    const outcome = wasFollowing ? await unfollowSeries(browserFetch, seriesKey) : await followSeries(browserFetch, seriesKey);
    setBusy(false);
    if (!outcome.ok) {
      setFailure(outcome.failure);
      return;
    }
    setStatus(wasFollowing ? "not-following" : "following");
    setText(wasFollowing ? `Você parou de seguir a ${noun}.` : `Você segue a ${noun}.`);
  }
  const view = followButtonText(status, noun);
  return (
    <>
      <button type="button" className="btn" disabled={busy || !view.usable} onClick={toggle} aria-pressed={status === "following"} aria-label={view.accessibleName}>
        {view.label}
      </button>
      {status === "unavailable" ? <span role="status">Não foi possível carregar suas séries seguidas. Recarregue a página para tentar de novo.</span> : null}
      <Message text={text} failure={failure} />
      {text ? <Link href={SERIES_PATH}>Ver Minhas séries</Link> : null}
    </>
  );
}

/** "Salvar comparação": visitors go to the access page; members name the comparison in a dialog. */
export function SaveComparisonButton({ keys, period, mode }: { keys: string[]; period: string; mode: string }) {
  const member = useIsMember();
  const host = useContext(OverlayHost);
  const nameField = useRef<HTMLTextAreaElement>(null);
  const [open, setOpen] = useState(false);
  const [name, setName] = useState("");
  const [busy, setBusy] = useState(false);
  const [problem, setProblem] = useState<string | null>(null);
  const [failure, setFailure] = useState<Failure | null>(null);
  const [saved, setSaved] = useState(false);
  if (!member) {
    return (
      <Link className="btn primary" href={ACCESS_PATH}>
        Salvar comparação
      </Link>
    );
  }
  async function submit() {
    const found = comparisonNameProblem(name);
    setProblem(found);
    if (found) return;
    setBusy(true);
    setFailure(null);
    const answer = await saveComparison(browserFetch, { name, series: keys, ...storedDefinition(period, mode) });
    setBusy(false);
    if (!answer.ok) {
      setFailure(answer.failure);
      return;
    }
    setSaved(true);
    setOpen(false);
    setName("");
  }
  return (
    <>
      <Dialog.Root open={open} onOpenChange={setOpen}>
        <Dialog.Trigger className="btn" disabled={keys.length === 0} onClick={() => setSaved(false)}>
          Salvar comparação
        </Dialog.Trigger>
        <Dialog.Portal container={host ?? undefined}>
          <Dialog.Backdrop className="backdrop" />
          <Dialog.Popup className="card saved-dialog" initialFocus={nameField}>
            <div>
              <Dialog.Title render={<h6 />}>Salvar comparação</Dialog.Title>
              <label htmlFor="comparison-name">Nome da comparação</label>
              <textarea
                ref={nameField}
                id="comparison-name"
                rows={5}
                maxLength={MAX_COMPARISON_NAME}
                value={name}
                aria-invalid={problem !== null}
                aria-describedby="comparison-name-hint"
                onChange={(event) => setName(event.target.value)}
              />
              <p className="meta" id="comparison-name-hint">
                De 1 a {MAX_COMPARISON_NAME} caracteres.
              </p>
              {problem ? <p role="alert">{problem}</p> : null}
              {failure ? <p role="alert">{failure.message}</p> : null}
              <div className="acts">
                <button type="button" className="btn" onClick={() => setOpen(false)}>
                  Cancelar
                </button>
                <button type="button" className="btn primary" disabled={busy} onClick={submit}>
                  {busy ? "Salvando a comparação" : "Salvar comparação"}
                </button>
              </div>
            </div>
          </Dialog.Popup>
        </Dialog.Portal>
      </Dialog.Root>
      {keys.length === 0 ? <span role="status">Escolha ao menos uma série para salvar.</span> : null}
      {saved ? (
        <span role="status">
          Comparação salva. <Link href={COMPARISONS_PATH}>Ver Minhas comparações</Link>
        </span>
      ) : null}
    </>
  );
}
