"use client";

import { Dialog } from "@base-ui/react/dialog";
import Link from "next/link";
import { useContext, useEffect, useState } from "react";
import { accessStage, type Failure } from "../domain/account";
import { MAX_COMPARISON_NAME, catalogOnly, comparisonNameProblem, listFollowedSeriesKeys, storedDefinition } from "../domain/saved";
import { followSeries, listFollowedSeries, saveComparison, unfollowSeries } from "../domain/saved-client";
import { OverlayHost } from "./primitives";
import { browserFetch } from "./use-account-data";
import { useSession } from "./use-session";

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
  const [following, setFollowing] = useState<boolean | null>(null);
  const [text, setText] = useState("");
  const [failure, setFailure] = useState<Failure | null>(null);
  const followable = catalogOnly([seriesKey]).length === 1;
  useEffect(() => {
    if (!member || !followable) return;
    let current = true;
    listFollowedSeries(browserFetch).then((read) => {
      if (current && read.kind === "items") setFollowing(listFollowedSeriesKeys(read.items).includes(seriesKey));
    });
    return () => {
      current = false;
    };
  }, [member, followable, seriesKey]);
  if (!member) {
    return (
      <Link className="btn" href="/app/acesso">
        Seguir a {noun}
      </Link>
    );
  }
  async function toggle() {
    setFailure(null);
    setText("");
    if (!followable) {
      setText("Ainda não é possível seguir ações: o serviço de conta guarda apenas séries do catálogo.");
      return;
    }
    const outcome = following ? await unfollowSeries(browserFetch, seriesKey) : await followSeries(browserFetch, seriesKey);
    if (!outcome.ok) {
      setFailure(outcome.failure);
      return;
    }
    setFollowing(!following);
    setText(following ? `Você parou de seguir a ${noun}.` : `Você segue a ${noun}.`);
  }
  return (
    <>
      <button type="button" className="btn" onClick={toggle} aria-pressed={following ?? false}>
        {following ? `Parar de seguir a ${noun}` : `Seguir a ${noun}`}
      </button>
      <Message text={text} failure={failure} />
      {text && followable ? <Link href="/app/minhas-series">Ver Minhas séries</Link> : null}
    </>
  );
}

/** "Salvar comparação": visitors go to the access page; members name the comparison in a dialog. */
export function SaveComparisonButton({ keys, period, mode }: { keys: string[]; period: string; mode: string }) {
  const member = useIsMember();
  const host = useContext(OverlayHost);
  const [open, setOpen] = useState(false);
  const [name, setName] = useState("");
  const [busy, setBusy] = useState(false);
  const [problem, setProblem] = useState<string | null>(null);
  const [failure, setFailure] = useState<Failure | null>(null);
  const [saved, setSaved] = useState(false);
  const storable = catalogOnly(keys);
  if (!member) {
    return (
      <Link className="btn primary" href="/app/acesso">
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
    const answer = await saveComparison(browserFetch, { name, series: storable, ...storedDefinition(period, mode) });
    setBusy(false);
    if (!answer.ok) {
      setFailure(answer.failure);
      return;
    }
    setSaved(true);
    setOpen(false);
    setName("");
  }
  const leftOut = storable.length !== keys.length;
  return (
    <>
      <Dialog.Root open={open} onOpenChange={setOpen}>
        <Dialog.Trigger className="btn primary" disabled={storable.length === 0} onClick={() => setSaved(false)}>
          Salvar comparação
        </Dialog.Trigger>
        <Dialog.Portal container={host ?? undefined}>
          <Dialog.Backdrop className="backdrop" />
          <Dialog.Popup className="modal dialog saved-dialog">
            <div className="drawer-head">
              <Dialog.Title>Salvar comparação</Dialog.Title>
              <Dialog.Close className="icon-button" aria-label="Fechar">
                ×
              </Dialog.Close>
            </div>
            <label htmlFor="comparison-name">Nome da comparação</label>
            <textarea
              id="comparison-name"
              rows={4}
              maxLength={MAX_COMPARISON_NAME}
              value={name}
              aria-invalid={problem !== null}
              aria-describedby="comparison-name-hint"
              onChange={(event) => setName(event.target.value)}
            />
            <p className="meta" id="comparison-name-hint">
              De 1 a {MAX_COMPARISON_NAME} caracteres.
            </p>
            {leftOut ? <p className="meta">As ações ficam de fora: o serviço de conta guarda apenas séries do catálogo.</p> : null}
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
          </Dialog.Popup>
        </Dialog.Portal>
      </Dialog.Root>
      {storable.length === 0 ? <span role="status">Escolha ao menos uma série do catálogo para salvar.</span> : null}
      {saved ? (
        <span role="status">
          Comparação salva. <Link href="/app/minhas-comparacoes">Ver Minhas comparações</Link>
        </span>
      ) : null}
    </>
  );
}
