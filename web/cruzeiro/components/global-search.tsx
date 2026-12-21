"use client";

import Link from "next/link";
import { lazy, Suspense, useDeferredValue, useEffect, useRef, useState } from "react";
import { matchesSearch } from "../domain/search-match";
import type { SearchItem } from "./shell";

const DialogPopup = lazy(() => import("./dialog-popup"));

function SearchResults({ items, query, dismiss }: { items: SearchItem[]; query: string; dismiss: () => void }) {
  // Let the dialog open and focus its field before rendering a broad first result list.
  const resultQuery = useDeferredValue<string | null>(query, null);
  if (resultQuery === null) return null;
  const found = items.filter((item) => matchesSearch(item, resultQuery));
  if (!found.length) return <p>Nenhuma série ou ação encontrada.</p>;
  return found.map((item) => (
    <Link prefetch={false} className="btn" key={item.key} href={item.href ?? `/series/${item.key}`} onClick={dismiss}>
      {item.label} · {item.code}
    </Link>
  ));
}

/** Search the public catalog in a dismissible, themed modal. */
export function Search({ items }: { items: SearchItem[] }) {
  const [query, setQuery] = useState("");
  // The dialog stays open while its own field is emptied, so a reader can clear the term and type a new one.
  const [open, setOpen] = useState(false);
  const input = useRef<HTMLInputElement>(null);
  const dialogInput = useRef<HTMLInputElement>(null);
  useEffect(() => {
    function shortcut(event: KeyboardEvent) {
      if (event.key !== "/" || event.target instanceof HTMLInputElement || event.target instanceof HTMLTextAreaElement) return;
      event.preventDefault();
      input.current?.focus();
    }
    document.addEventListener("keydown", shortcut);
    return () => document.removeEventListener("keydown", shortcut);
  }, []);
  function dismiss() {
    setQuery("");
    setOpen(false);
  }
  function typeInHeader(value: string) {
    setQuery(value);
    if (value) setOpen(true);
  }
  return (
    <>
      <label className="search">
        <input
          ref={input}
          aria-label="Buscar série, ação ou código"
          placeholder="Buscar série, ação ou código"
          data-search="global"
          value={query}
          onChange={(event) => typeInHeader(event.target.value)}
        />
        <kbd>/</kbd>
      </label>
      {open && (
        <Suspense fallback={null}>
          <DialogPopup title="Buscar séries e ações" id="search-results" dismiss={dismiss} initialFocus={dialogInput} returnFocus={input}>
            <input ref={dialogInput} aria-label="Pesquisar no catálogo" className="search" value={query} onChange={(event) => setQuery(event.target.value)} />
            <SearchResults items={items} query={query} dismiss={dismiss} />
          </DialogPopup>
        </Suspense>
      )}
    </>
  );
}
