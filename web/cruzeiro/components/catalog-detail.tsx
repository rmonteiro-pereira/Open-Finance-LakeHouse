"use client";

import { useEffect, useRef, useSyncExternalStore, type ReactNode } from "react";
import { useRouter } from "next/navigation";
import { field, queryHref, type Query } from "../domain/query";

function subscribe(callback: () => void) {
  const viewport = window.matchMedia("(max-width: 900px)");
  viewport.addEventListener("change", callback);
  return () => viewport.removeEventListener("change", callback);
}

/** The approved aside becomes a native modal drawer after a compact-row selection. */
export function CatalogDetail({ children, title, query }: { children: ReactNode; title: string; query: Query }) {
  const phone = useSyncExternalStore(
    subscribe,
    () => window.innerWidth <= 900,
    () => false,
  );
  const router = useRouter();
  const dialog = useRef<HTMLDialogElement>(null);
  const selected = field(query, "selected");
  const modal = phone && selected !== "" && selected !== "none";
  useEffect(() => {
    if (modal && dialog.current && !dialog.current.open) dialog.current.showModal();
  }, [modal]);
  function close() {
    router.push(queryHref("/series", query, { selected: "none" }), { scroll: false });
  }
  const label = `Detalhe de ${title}`;
  if (modal)
    return (
      <dialog className="drawer mobile-drawer" aria-label={label} ref={dialog} onCancel={close}>
        <span className="handle" />
        {children}
      </dialog>
    );
  return (
    <aside className="drawer" aria-label={label}>
      {phone && <span className="handle" />}
      {children}
    </aside>
  );
}
