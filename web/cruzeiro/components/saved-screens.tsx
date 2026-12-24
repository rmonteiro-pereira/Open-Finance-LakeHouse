"use client";

import { Dialog } from "@base-ui/react/dialog";
import Link from "next/link";
import { useContext, type ReactNode } from "react";
import { shortDate, type Failure } from "../domain/account";
import { MAX_FOLLOWED_SERIES, MAX_SAVED_COMPARISONS, comparisonDetails, comparisonHref, type FollowedSeries, type SavedComparison } from "../domain/saved";
import { sparklinePoints, type SeriesCard } from "../domain/saved-view";
import { dateLabel } from "../domain/numbers";
import { AccountFrame, AccountTitle } from "./account-screens";
import { AccountTabs, type AccountTab } from "./account-tabs";
import { ChangeLabel } from "./change-label";
import { OverlayHost } from "./primitives";

function SavedFrame({ tab, title, subtitle, children }: { tab: AccountTab; title: string; subtitle: string; children: ReactNode }) {
  return (
    <AccountFrame screen={tab === "series" ? "minhas-series" : "minhas-comparacoes"} tabs={<AccountTabs current={tab} saved />}>
      <div className="saved-heading">
        <AccountTitle title={title} subtitle={subtitle} />
      </div>
      {children}
    </AccountFrame>
  );
}

/** The heading line while the count is unknown (loading or failed): only the limit, which is always true. */
function limitText(tab: "series" | "comparacoes"): string {
  return tab === "series" ? `Limite de ${MAX_FOLLOWED_SERIES} séries` : `Limite de ${MAX_SAVED_COMPARISONS} comparações`;
}

function countText(count: number, one: string, many: string, limit: number): string {
  return `${count} ${count === 1 ? one : many} · limite de ${limit}`;
}

/** Message under the heading: what just happened, with an optional undo. */
export function SavedNotice({ text, failure, onUndo }: { text: string; failure: Failure | null; onUndo?: () => void }) {
  if (failure)
    return (
      <div className="notice" role="alert">
        {failure.message}
      </div>
    );
  if (!text) return null;
  return (
    <div className="notice" role="status">
      {text}
      {onUndo ? (
        <button type="button" className="btn" onClick={onUndo}>
          Desfazer
        </button>
      ) : null}
    </div>
  );
}

/** The list is being read. */
export function SavedLoading({ tab }: { tab: "series" | "comparacoes" }) {
  const series = tab === "series";
  return (
    <SavedFrame tab={tab} title={series ? "Minhas séries" : "Minhas comparações"} subtitle={limitText(tab)}>
      <div className="card" role="status">
        <h6>{series ? "Carregando suas séries" : "Carregando suas comparações"}</h6>
        <p>Aguarde a leitura da lista.</p>
        <div className="skeleton saved-skeleton" />
      </div>
    </SavedFrame>
  );
}

/** The list cannot be read. */
export function SavedError({ tab, onRetry }: { tab: "series" | "comparacoes"; onRetry: () => void }) {
  return (
    <SavedFrame tab={tab} title={tab === "series" ? "Minhas séries" : "Minhas comparações"} subtitle={limitText(tab)}>
      <div className="notice" role="alert">
        <h6>A lista não pôde ser carregada</h6>
        <p>Tente novamente para ver seus itens.</p>
        <button type="button" className="btn" onClick={onRetry}>
          Tentar de novo
        </button>
      </div>
    </SavedFrame>
  );
}

function SavedSparkline({ card }: { card: SeriesCard }) {
  const points = sparklinePoints(card.trend);
  if (!points) return null;
  return (
    <svg className="saved-spark" viewBox="0 0 152 44" role="img" aria-label={`Evolução em 12 meses de ${card.name}`}>
      <polyline points={points} fill="none" stroke="var(--d-c1)" strokeWidth="2" />
    </svg>
  );
}

function SeriesRow({ item, card, busy, onUnfollow }: { item: FollowedSeries; card: SeriesCard | undefined; busy: boolean; onUnfollow: () => void }) {
  const name = card?.name ?? item.series;
  return (
    <article className="saved-series-row">
      <div className="saved-series-identity">
        {card ? (
          <Link className="saved-name" href={card.href}>
            {name}
          </Link>
        ) : (
          <span className="saved-name">{name}</span>
        )}
        <div className="meta">{card ? card.source : "Sem dados publicados para esta série agora."}</div>
      </div>
      {card ? (
        <>
          <div className="saved-series-value">
            <b>
              {card.value}
              {card.valueNote ? ` ${card.valueNote}` : ""}
            </b>
            <div className="meta">
              {dateLabel(card.date)}
              {card.returnNote && ` · ${card.returnNote}`}
            </div>
          </div>
          <div className="saved-series-change">
            <ChangeLabel value={card.changeValue} text={card.change} />
            <div className="meta">{card.changeNote}</div>
          </div>
          <div className="saved-series-trend">
            <SavedSparkline card={card} />
          </div>
        </>
      ) : (
        <>
          <div />
          <div />
          <div />
        </>
      )}
      <button type="button" className="btn saved-unfollow" disabled={busy} aria-label={`Parar de seguir ${name}`} onClick={onUnfollow}>
        <svg viewBox="0 0 24 24" aria-hidden="true">
          <path d="M6 20V4h12v16l-6-4-6 4ZM9 9h6" />
        </svg>
        <span>Parar de seguir</span>
      </button>
    </article>
  );
}

/** Minhas séries: the followed series, empty, full or listed. */
export function SavedSeriesList({
  items,
  cards,
  busy,
  notice,
  onUnfollow,
}: {
  items: FollowedSeries[];
  cards: Record<string, SeriesCard>;
  busy: boolean;
  notice: ReactNode;
  onUnfollow: (series: string) => void;
}) {
  const full = items.length >= MAX_FOLLOWED_SERIES;
  return (
    <SavedFrame tab="series" title="Minhas séries" subtitle={countText(items.length, "série", "séries", MAX_FOLLOWED_SERIES)}>
      {notice}
      {full ? (
        <div className="notice" role="status">
          Limite de {MAX_FOLLOWED_SERIES} séries atingido. Pare de seguir uma série antes de adicionar outra.
        </div>
      ) : null}
      {items.length === 0 ? (
        <div className="card">
          <h6>Você ainda não segue nenhuma série</h6>
          <p>Abra uma série e escolha “Seguir a série” para encontrá-la aqui.</p>
          <Link className="btn" href="/series">
            Ver séries
          </Link>
        </div>
      ) : (
        <div className="card saved-list">
          <div className="saved-column-headings meta">
            <span>Série ou ação</span>
            <span>Último valor</span>
            <span>Variação em 12 meses</span>
            <span>Últimos 12 meses</span>
            <span />
          </div>
          {items.map((item) => (
            <SeriesRow key={item.series} item={item} card={cards[item.series]} busy={busy} onUnfollow={() => onUnfollow(item.series)} />
          ))}
        </div>
      )}
    </SavedFrame>
  );
}

function Chips({ keys, names }: { keys: string[]; names: Record<string, string> }) {
  const colors = ["--d-c1", "--d-c2", "--d-c3", "--d-c4", "--d-c5"];
  return (
    <div className="saved-chips">
      {keys.map((key, index) => (
        <span className="chip" key={key}>
          <i style={{ background: `var(${colors[index % colors.length]})` }} />
          {names[key] ?? key}
        </span>
      ))}
    </div>
  );
}

function ComparisonRow({ item, names, onDelete }: { item: SavedComparison; names: Record<string, string>; onDelete: () => void }) {
  return (
    <article className="saved-comparison-row">
      <div>
        <h6>{item.name}</h6>
        <Chips keys={item.series} names={names} />
        <p className="meta">{comparisonDetails(item, shortDate(item.created_at))}</p>
      </div>
      <div className="acts">
        <Link className="btn" href={comparisonHref(item)}>
          Abrir
        </Link>
        <button type="button" className="btn" onClick={onDelete}>
          Excluir
        </button>
      </div>
    </article>
  );
}

/** Minhas comparações: the saved definitions, empty, full or listed. */
export function SavedComparisonList({ items, names, notice, onDelete }: { items: SavedComparison[]; names: Record<string, string>; notice: ReactNode; onDelete: (item: SavedComparison) => void }) {
  const full = items.length >= MAX_SAVED_COMPARISONS;
  return (
    <SavedFrame tab="comparacoes" title="Minhas comparações" subtitle={countText(items.length, "comparação", "comparações", MAX_SAVED_COMPARISONS)}>
      {notice}
      {full ? (
        <div className="notice" role="status">
          Limite de {MAX_SAVED_COMPARISONS} comparações atingido. Exclua uma comparação antes de adicionar outra.
        </div>
      ) : null}
      {items.length === 0 ? (
        <div className="card">
          <h6>Você ainda não salvou uma comparação</h6>
          <p>Compare as séries e escolha “Salvar comparação” para encontrá-la aqui.</p>
          <Link className="btn" href="/comparar">
            Comparar séries
          </Link>
        </div>
      ) : (
        <div className="card saved-list">
          {items.map((item) => (
            <ComparisonRow key={item.id} item={item} names={names} onDelete={() => onDelete(item)} />
          ))}
        </div>
      )}
    </SavedFrame>
  );
}

/** Confirmation before a saved comparison is deleted. */
export function DeleteComparisonDialog({
  item,
  busy,
  failure,
  onConfirm,
  onClose,
}: {
  item: SavedComparison | null;
  busy: boolean;
  failure: Failure | null;
  onConfirm: () => void;
  onClose: () => void;
}) {
  const host = useContext(OverlayHost);
  return (
    <Dialog.Root open={item !== null} onOpenChange={(open) => (open ? undefined : onClose())}>
      <Dialog.Portal container={host ?? undefined}>
        <Dialog.Backdrop className="backdrop" />
        <Dialog.Popup className="card saved-dialog">
          <div>
            <Dialog.Title render={<h6 />}>Excluir comparação?</Dialog.Title>
            <p>Excluir “{item?.name}” da sua lista?</p>
            {failure ? <p role="alert">{failure.message}</p> : null}
            <div className="acts">
              <button type="button" className="btn" onClick={onClose}>
                Cancelar
              </button>
              <button type="button" className="btn primary" disabled={busy} onClick={onConfirm}>
                {busy ? "Excluindo" : "Excluir"}
              </button>
            </div>
          </div>
        </Dialog.Popup>
      </Dialog.Portal>
    </Dialog.Root>
  );
}
