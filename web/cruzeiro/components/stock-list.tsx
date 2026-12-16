"use client";

import Link from "next/link";
import { useRouter } from "next/navigation";
import { useState, useSyncExternalStore } from "react";
import { STACKED_LAYOUT_MAX_WIDTH } from "../domain/stock-candles";
import { dateLabel, number } from "../domain/numbers";
import { dayChange, filterStocks, formatFinancialVolume, stockSectors, type StockSortField } from "../domain/stock-figures";
import { stockPath } from "../domain/stock-path";
import type { StockSummary } from "../domain/stock-types";
import { StockChange } from "./stock-change";
import { StockMiniChart } from "./stock-mini-chart";
import { StockSourceNote } from "./stock-source-note";

const PHONE_QUERY = `(max-width: ${STACKED_LAYOUT_MAX_WIDTH}px)`;

function watchPhoneWidth(notify: () => void): () => void {
  const viewport = window.matchMedia(PHONE_QUERY);
  viewport.addEventListener("change", notify);
  return () => viewport.removeEventListener("change", notify);
}

function isPhoneWidth(): boolean {
  return window.matchMedia(PHONE_QUERY).matches;
}

const COLUMNS: [StockSortField, string][] = [
  ["name", "Ação"],
  ["price", "Último preço"],
  ["change", "No dia"],
  ["volume", "Volume financeiro"],
  ["range", "Faixa em 12 meses"],
];

type Sorting = { field: StockSortField; descending: boolean };

function SortHeading({ field, label, sorting, onSort }: { field: StockSortField; label: string; sorting: Sorting; onSort: (field: StockSortField) => void }) {
  const active = sorting.field === field;
  let direction: "none" | "ascending" | "descending" = "none";
  let marker = "";
  if (active && sorting.descending) {
    direction = "descending";
    marker = " ↓";
  }
  if (active && !sorting.descending) {
    direction = "ascending";
    marker = " ↑";
  }
  return (
    <th scope="col" aria-sort={direction}>
      <button type="button" className="plain" aria-label={`Ordenar por ${label}`} onClick={() => onSort(field)}>
        {label}
        {marker}
      </button>
    </th>
  );
}

function DesktopRow({ item }: { item: StockSummary }) {
  const router = useRouter();
  const { company, last } = item;
  return (
    <tr onClick={() => router.push(stockPath(company.code))}>
      <td className="l">
        <Link className="stock-list-name" href={stockPath(company.code)}>
          {company.name}
        </Link>
        <small>
          {company.code} · {company.sector}
        </small>
      </td>
      <td>R$ {number(last.close)}</td>
      <td>
        <StockChange change={dayChange(last)} />
      </td>
      <td>
        <StockMiniChart name={company.name} rows={item.recent} />
      </td>
      <td>{formatFinancialVolume(last.volume)}</td>
      <td>
        R$ {number(item.yearLow)} a R$ {number(item.yearHigh)}
      </td>
    </tr>
  );
}

function PhoneRow({ item }: { item: StockSummary }) {
  const { company, last } = item;
  return (
    <Link className="stock-phone-row" href={stockPath(company.code)}>
      <div className="stock-phone-name">
        <b>{company.name}</b>
        <small>{company.code}</small>
      </div>
      <div className="stock-phone-price">
        <b>R$ {number(last.close)}</b>
        <StockChange change={dayChange(last)} />
        <small>Volume financeiro {formatFinancialVolume(last.volume)}</small>
      </div>
      <StockMiniChart name={company.name} rows={item.recent} />
    </Link>
  );
}

/** Searchable, sortable list of the stocks the release carries, with a small candle chart per row. */
export function StockList({ summaries }: { summaries: StockSummary[] }) {
  const phone = useSyncExternalStore(watchPhoneWidth, isPhoneWidth, () => false);
  const [query, setQuery] = useState("");
  const [sector, setSector] = useState("Todos");
  const [sorting, setSorting] = useState<Sorting>({ field: "name", descending: false });
  const shown = filterStocks(summaries, query, sector, sorting.field, sorting.descending);
  const total = summaries.length;
  const lastDate = summaries.reduce((latest, item) => (item.last.date > latest ? item.last.date : latest), "");
  function sortBy(field: StockSortField) {
    setSorting({ field, descending: field === sorting.field ? !sorting.descending : false });
  }
  function clearFilters() {
    setQuery("");
    setSector("Todos");
  }
  let content = (
    <div className="card">
      <h6>Nenhuma ação neste recorte</h6>
      <p>Busque por outro nome ou código, ou escolha outro setor.</p>
      <button type="button" className="btn" onClick={clearFilters}>
        Limpar filtros
      </button>
    </div>
  );
  if (shown.length && phone) {
    content = (
      <div className="card stock-list-card stock-phone-list">
        {shown.map((item) => (
          <PhoneRow key={item.company.code} item={item} />
        ))}
      </div>
    );
  }
  if (shown.length && !phone) {
    content = (
      <div className="card stock-list-card">
        <table className="grid stocks-table">
          <thead>
            <tr>
              {COLUMNS.slice(0, 3).map(([field, label]) => (
                <SortHeading key={field} field={field} label={label} sorting={sorting} onSort={sortBy} />
              ))}
              <th scope="col">Últimos 20 dias</th>
              {COLUMNS.slice(3).map(([field, label]) => (
                <SortHeading key={field} field={field} label={label} sorting={sorting} onSort={sortBy} />
              ))}
            </tr>
          </thead>
          <tbody>
            {shown.map((item) => (
              <DesktopRow key={item.company.code} item={item} />
            ))}
          </tbody>
        </table>
      </div>
    );
  }
  return (
    <section className="stocks-screen col">
      <div className="titlebar">
        <div className="name-row">
          <span className="name-bar" aria-hidden="true" />
          <div>
            <h5>Ações</h5>
            <span className="meta">{total} ações</span>
          </div>
        </div>
        <StockSourceNote lastDate={lastDate} />
      </div>
      <label className="search stocks-search">
        <input aria-label="Buscar ação por nome ou código" placeholder="Buscar ação por nome ou código" value={query} onChange={(event) => setQuery(event.target.value)} />
      </label>
      <div className="chips stocks-sectors" role="group" aria-label="Setor">
        {stockSectors(summaries.map((item) => item.company)).map((name) => (
          <button type="button" className="chip" key={name} data-on={name === sector ? "" : undefined} aria-pressed={name === sector} onClick={() => setSector(name)}>
            {name}
          </button>
        ))}
      </div>
      <span className="meta">
        {shown.length === total ? `${total} ações` : `${shown.length} de ${total} ações`} · {dateLabel(lastDate)}
      </span>
      {content}
    </section>
  );
}
