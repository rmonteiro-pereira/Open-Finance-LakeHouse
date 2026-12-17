"use client";

import { useCallback, useEffect, useRef, useState } from "react";
import { dateTimeText, type Failure } from "../domain/account";
import { auditDirectory, auditSentence, worthListing, type AuditDirectory, type AuditEvent } from "../domain/admin";
import { listAdminUsers, listAllKeys, listInvites, readAuditPage } from "../domain/admin-client";
import { AccountTitle } from "./account-screens";
import { AdminError, AdminFrame, AdminLoading } from "./admin-parts";
import { browserFetch, useAccountList, useAdmin } from "./use-account-data";

const TITLE = "Histórico";
const PAGE_SIZE = 20;

type Pages = { status: "loading" } | { status: "failed"; failure: Failure } | { status: "ready"; events: AuditEvent[]; nextCursor: string | null; loadingMore: boolean };

/** The history, newest first, one page at a time. */
function useAuditPages(enabled: boolean): { pages: Pages; loadMore: () => void; retry: () => void } {
  const [pages, setPages] = useState<Pages>({ status: "loading" });
  const [round, setRound] = useState(0);
  useEffect(() => {
    if (!enabled) return;
    let current = true;
    readAuditPage(browserFetch, PAGE_SIZE, null).then((read) => {
      if (!current) return;
      if (read.kind === "page") setPages({ status: "ready", events: read.items, nextCursor: read.nextCursor, loadingMore: false });
      else setPages({ status: "failed", failure: read.kind === "failed" ? read.failure : { code: "session_ended", message: "Sua sessão terminou. Entre de novo para continuar." } });
    });
    return () => {
      current = false;
    };
  }, [enabled, round]);
  const loadMore = useCallback(() => {
    if (pages.status !== "ready" || !pages.nextCursor) return;
    const { events, nextCursor } = pages;
    setPages({ ...pages, loadingMore: true });
    readAuditPage(browserFetch, PAGE_SIZE, nextCursor).then((read) => {
      if (read.kind === "page") setPages({ status: "ready", events: [...events, ...read.items], nextCursor: read.nextCursor, loadingMore: false });
      else setPages({ status: "ready", events, nextCursor, loadingMore: false });
    });
  }, [pages]);
  const retry = useCallback(() => {
    setPages({ status: "loading" });
    setRound((value) => value + 1);
  }, []);
  return { pages, loadMore, retry };
}

/** "Ver mais" as the telas draw it: a details summary with the browser's own triangle. Opening it loads the next page and it closes again. */
function MoreHistory({ loading, onOpen }: { loading: boolean; onOpen: () => void }) {
  const details = useRef<HTMLDetailsElement>(null);
  function toggled() {
    const element = details.current;
    if (!element?.open || loading) return;
    onOpen();
    element.open = false;
  }
  return (
    <details ref={details} onToggle={toggled}>
      <summary className="btn">{loading ? "Carregando mais" : "Ver mais"}</summary>
    </details>
  );
}

/** The recorded actions as sentences, newest first. */
export function HistoryScreen({
  events,
  directory,
  canLoadMore,
  loadingMore,
  onLoadMore,
}: {
  events: AuditEvent[];
  directory: AuditDirectory;
  canLoadMore: boolean;
  loadingMore: boolean;
  onLoadMore: () => void;
}) {
  const listed = events.filter(worthListing);
  return (
    <AdminFrame screen="historico" tab="historico" wide>
      <AccountTitle title={TITLE} subtitle={listed.length === 0 ? "Nenhuma atividade registrada ainda." : "As ações mais recentes aparecem primeiro."} />
      {listed.length === 0 ? null : (
        <article className="card table-card">
          <h6>Atividade da conta</h6>
          <table className="grid">
            <thead>
              <tr>
                <th scope="col">O que aconteceu</th>
                <th scope="col">Quando</th>
              </tr>
            </thead>
            <tbody>
              {listed.map((event) => (
                <tr key={event.id}>
                  <td>
                    <span className="cell-label">O que aconteceu</span>
                    {auditSentence(event, directory)}
                  </td>
                  <td>
                    <span className="cell-label">Quando</span>
                    {dateTimeText(event.occurred_at)}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </article>
      )}
      {canLoadMore ? <MoreHistory loading={loadingMore} onOpen={onLoadMore} /> : null}
    </AdminFrame>
  );
}

/** Histórico: who did what, with names where the account service lets us know them. */
export function HistoryFlow() {
  const admin = useAdmin();
  const ready = admin.status === "ready";
  const { pages, loadMore, retry } = useAuditPages(ready);
  const users = useAccountList(() => listAdminUsers(browserFetch), ready);
  const invites = useAccountList(() => listInvites(browserFetch), ready);
  const keys = useAccountList(() => listAllKeys(browserFetch), ready);
  if (admin.status === "failed") return <AdminError tab="historico" title={TITLE} onRetry={admin.reload} />;
  if (pages.status === "failed") return <AdminError tab="historico" title={TITLE} onRetry={retry} />;
  if (admin.status === "loading" || pages.status === "loading" || users.status === "loading" || invites.status === "loading" || keys.status === "loading")
    return <AdminLoading tab="historico" title={TITLE} />;
  // Names are a convenience: when one of the lists cannot be read the sentences fall back to "Pessoa excluída" and generic wording.
  const directory = auditDirectory(users.status === "ready" ? users.items : null, invites.status === "ready" ? invites.items : [], keys.status === "ready" ? keys.items : []);
  return <HistoryScreen events={pages.events} directory={directory} canLoadMore={pages.nextCursor !== null} loadingMore={pages.loadingMore} onLoadMore={loadMore} />;
}
