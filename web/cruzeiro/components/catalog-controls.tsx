"use client";

import { useRouter } from "next/navigation";
import { useEffect, useRef, useSyncExternalStore, type KeyboardEvent, type MouseEvent, type ReactNode } from "react";
import { CatalogCards, CatalogTable } from "./catalog-table";
import type { CatalogRow } from "../domain/series";
import { queryHref, type Query } from "../domain/query";

/** A catalog action retains its shareable URL while using the approved button markup. */
export function CatalogButton({
  children,
  query,
  updates,
  href,
  ...attributes
}: {
  children: ReactNode;
  query: Query;
  updates?: Record<string, string>;
  href?: string;
} & React.ButtonHTMLAttributes<HTMLButtonElement>) {
  const router = useRouter();
  function activate(event: MouseEvent<HTMLButtonElement>) {
    event.stopPropagation();
    router.push(href ?? queryHref("/series", query, updates ?? {}), { scroll: false });
  }
  return (
    <button {...attributes} type="button" onClick={activate}>
      {children}
    </button>
  );
}

/** Select a catalog row with the mouse or keyboard. */
export function CatalogPick({ children, seriesKey, query, card = false, selected }: { children: ReactNode; seriesKey: string; query: Query; card?: boolean; selected: boolean }) {
  const router = useRouter();
  function activate() {
    router.push(queryHref("/series", query, { selected: seriesKey }), { scroll: false });
  }
  function activateKeyboard(event: KeyboardEvent<HTMLElement>) {
    if (event.target !== event.currentTarget || !["Enter", " "].includes(event.key)) return;
    event.preventDefault();
    activate();
  }
  const attributes = { "data-pick": seriesKey, "data-on": selected ? "" : undefined, tabIndex: 0, onClick: activate, onKeyDown: activateKeyboard };
  if (card)
    return (
      <div className="pcard" {...attributes}>
        {children}
      </div>
    );
  return <tr {...attributes}>{children}</tr>;
}

/** Keep the search label and input structure while updating the catalog URL. */
export function CatalogSearch({ value, query }: { value: string; query: Query }) {
  const router = useRouter();
  const input = useRef<HTMLInputElement>(null);
  useEffect(() => {
    if (input.current && document.activeElement !== input.current) input.current.value = value;
  }, [value]);
  function search(event: React.ChangeEvent<HTMLInputElement>) {
    router.replace(queryHref("/series", query, { q: event.target.value, page: "" }), { scroll: false });
  }
  return (
    <label className="search">
      <input ref={input} aria-label="Buscar por nome ou código" placeholder="Buscar por nome ou código" data-search="query" defaultValue={value} onChange={search} />
      <kbd>/</kbd>
    </label>
  );
}

function subscribe(callback: () => void) {
  const viewport = window.matchMedia("(max-width: 1100px)");
  viewport.addEventListener("change", callback);
  return () => viewport.removeEventListener("change", callback);
}

/** Render the catalog's approved table or compact cards without hidden duplicate markup. */
export function CatalogLayout({
  rows,
  columns,
  tableQuery,
  cardQuery,
  publication,
  drawer,
  pagination,
  selected,
  query,
}: {
  query: Query;
  rows: CatalogRow[];
  columns: string[];
  tableQuery: Query;
  cardQuery: Query;
  publication: string;
  drawer: ReactNode;
  pagination: ReactNode;
  selected: boolean;
}) {
  const phone = useSyncExternalStore(
    subscribe,
    () => window.innerWidth <= 1100,
    () => false,
  );
  const router = useRouter();
  useEffect(() => {
    if (query.size) return;
    const size = window.innerWidth <= 900 ? "5" : "25";
    router.replace(queryHref("/series", query, { size }), { scroll: false });
  }, [router, query]);
  if (phone)
    return (
      <>
        <CatalogCards rows={rows} query={cardQuery} />
        {pagination}
        {drawer}
      </>
    );
  return (
    <>
      <div className={selected ? "split" : "col"}>
        <CatalogTable rows={rows} columns={columns} query={tableQuery} publication={publication} />
        {drawer}
      </div>
      {pagination}
    </>
  );
}
