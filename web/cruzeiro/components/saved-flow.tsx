"use client";

import { useState } from "react";
import type { Failure } from "../domain/account";
import { type SavedComparison } from "../domain/saved";
import { deleteSavedComparison, followSeries, listFollowedSeries, listSavedComparisons, saveComparison, unfollowSeries } from "../domain/saved-client";
import type { SeriesCard } from "../domain/saved-view";
import { DeleteComparisonDialog, SavedComparisonList, SavedError, SavedLoading, SavedNotice, SavedSeriesList } from "./saved-screens";
import { browserFetch } from "../domain/account-client";
import { useAccountList, useAdmittedMember } from "./use-account-data";

/** Minhas séries: follow state lives on the server; this page lists it, stops following and undoes. */
export function SavedSeriesFlow({ cards }: { cards: Record<string, SeriesCard> }) {
  const member = useAdmittedMember();
  const list = useAccountList(() => listFollowedSeries(browserFetch), member.status === "ready");
  const [busy, setBusy] = useState(false);
  const [text, setText] = useState("");
  const [failure, setFailure] = useState<Failure | null>(null);
  const [undo, setUndo] = useState<string | null>(null);
  if (member.status === "failed") return <SavedError tab="series" onRetry={member.reload} />;
  if (member.status === "loading" || list.status === "loading") return <SavedLoading tab="series" />;
  if (list.status === "failed") return <SavedError tab="series" onRetry={list.reload} />;
  async function unfollow(series: string) {
    setBusy(true);
    setFailure(null);
    const outcome = await unfollowSeries(browserFetch, series);
    setBusy(false);
    if (!outcome.ok) return setFailure(outcome.failure);
    setText("Você parou de seguir a série.");
    setUndo(series);
    list.reload();
  }
  async function undoUnfollow() {
    if (!undo) return;
    setBusy(true);
    setFailure(null);
    const answer = await followSeries(browserFetch, undo);
    setBusy(false);
    if (!answer.ok) return setFailure(answer.failure);
    setText("Série seguida novamente.");
    setUndo(null);
    list.reload();
  }
  const notice = <SavedNotice text={text} failure={failure} onUndo={undo ? undoUnfollow : undefined} />;
  return <SavedSeriesList items={list.items} cards={cards} busy={busy} notice={notice} onUnfollow={unfollow} />;
}

/** Minhas comparações: lists, deletes after confirmation and undoes by saving the same definition again. */
export function SavedComparisonFlow({ names }: { names: Record<string, string> }) {
  const member = useAdmittedMember();
  const list = useAccountList(() => listSavedComparisons(browserFetch), member.status === "ready");
  const [asking, setAsking] = useState<SavedComparison | null>(null);
  const [busy, setBusy] = useState(false);
  const [text, setText] = useState("");
  const [failure, setFailure] = useState<Failure | null>(null);
  const [removed, setRemoved] = useState<SavedComparison | null>(null);
  if (member.status === "failed") return <SavedError tab="comparacoes" onRetry={member.reload} />;
  if (member.status === "loading" || list.status === "loading") return <SavedLoading tab="comparacoes" />;
  if (list.status === "failed") return <SavedError tab="comparacoes" onRetry={list.reload} />;
  async function confirmDelete() {
    if (!asking) return;
    setBusy(true);
    setFailure(null);
    const outcome = await deleteSavedComparison(browserFetch, asking.id);
    setBusy(false);
    if (!outcome.ok) return setFailure(outcome.failure);
    setRemoved(asking);
    setText("Comparação excluída.");
    setAsking(null);
    list.reload();
  }
  async function undoDelete() {
    if (!removed) return;
    setBusy(true);
    setFailure(null);
    const answer = await saveComparison(browserFetch, { name: removed.name, series: removed.series, period: removed.period, mode: removed.mode });
    setBusy(false);
    if (!answer.ok) return setFailure(answer.failure);
    setText("Comparação restaurada.");
    setRemoved(null);
    list.reload();
  }
  const notice = <SavedNotice text={text} failure={asking ? null : failure} onUndo={removed ? undoDelete : undefined} />;
  return (
    <>
      <SavedComparisonList items={list.items} names={names} notice={notice} onDelete={setAsking} />
      <DeleteComparisonDialog item={asking} busy={busy} failure={failure} onConfirm={confirmDelete} onClose={() => setAsking(null)} />
    </>
  );
}
