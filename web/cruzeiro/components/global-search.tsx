"use client";

import { Dialog } from "@base-ui/react/dialog";
import Link from "next/link";
import { useContext, useEffect, useRef, useState } from "react";
import { OverlayHost } from "./primitives";
import type { SearchItem } from "./shell";

/** Search the public catalog in a dismissible, themed modal. */
export function Search({ items }: { items: SearchItem[] }) {
  const [query, setQuery] = useState("");
  const input = useRef<HTMLInputElement>(null);
  const host = useContext(OverlayHost);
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
  }
  function changeOpen(open: boolean) {
    if (!open) dismiss();
  }
  const found = items.filter((item) => [item.label, item.code, item.sourceLabel, item.key].join(" ").toLocaleLowerCase("pt-BR").includes(query.toLocaleLowerCase("pt-BR")));
  return (
    <>
      <label className="search">
        <input
          ref={input}
          aria-label="Buscar série, fonte ou código"
          placeholder="Buscar série, fonte ou código"
          data-search="global"
          value={query}
          onChange={(event) => setQuery(event.target.value)}
        />
        <kbd>/</kbd>
      </label>
      <Dialog.Root open={Boolean(query)} onOpenChange={changeOpen}>
        <Dialog.Portal container={host ?? undefined}>
          <Dialog.Backdrop className="backdrop" />
          <Dialog.Popup className="modal dialog" id="search-results" initialFocus={dialogInput} finalFocus={input}>
            <div className="drawer-head">
              <Dialog.Title>Buscar séries</Dialog.Title>
              <Dialog.Close className="icon-button" aria-label="Fechar">
                ×
              </Dialog.Close>
            </div>
            <input ref={dialogInput} aria-label="Pesquisar no catálogo" className="search" value={query} onChange={(event) => setQuery(event.target.value)} />
            {found.length === 0 && <p>Nenhuma série encontrada.</p>}
            {found.map((item) => (
              <Link className="btn" key={item.key} href={`/series/${item.key}`} onClick={dismiss}>
                {item.label} · {item.code}
              </Link>
            ))}
          </Dialog.Popup>
        </Dialog.Portal>
      </Dialog.Root>
    </>
  );
}
