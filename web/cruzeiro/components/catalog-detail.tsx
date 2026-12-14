"use client";

import { useEffect, useRef, useSyncExternalStore, type ReactNode } from "react";
import { useRouter, useSearchParams } from "next/navigation";

function subscribe(callback: () => void) {
  const viewport = window.matchMedia("(max-width: 900px)");
  viewport.addEventListener("change", callback);
  return () => viewport.removeEventListener("change", callback);
}

/** The approved aside becomes a native modal drawer after a compact-row selection. */
export function CatalogDetail({ children, title }: { children: ReactNode; title: string }) {
  const phone = useSyncExternalStore(
    subscribe,
    () => window.innerWidth <= 900,
    () => false,
  );
  const search = useSearchParams();
  const router = useRouter();
  const dialog = useRef<HTMLDialogElement>(null);
  const selected = search.get("selected");
  const modal = phone && selected !== null && selected !== "none";
  useEffect(() => {
    if (modal && dialog.current && !dialog.current.open) dialog.current.showModal();
  }, [modal]);
  function close() {
    const next = new URLSearchParams(search.toString());
    next.set("selected", "none");
    router.push(`/series?${next}`, { scroll: false });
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
