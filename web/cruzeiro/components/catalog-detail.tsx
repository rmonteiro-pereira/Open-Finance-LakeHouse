"use client";

import { Dialog } from "@base-ui/react/dialog";
import { useContext, useSyncExternalStore, type ReactNode } from "react";
import { useRouter } from "next/navigation";
import { field, queryHref, type Query } from "../domain/query";
import { OverlayHost } from "./primitives";

function subscribe(callback: () => void) {
  const viewport = window.matchMedia("(max-width: 900px)");
  viewport.addEventListener("change", callback);
  return () => viewport.removeEventListener("change", callback);
}

/** Keep the desktop aside and give the phone drawer modal dismissal and scroll locking. */
export function CatalogDetail({ children, title, query }: { children: ReactNode; title: string; query: Query }) {
  const phone = useSyncExternalStore(
    subscribe,
    () => window.innerWidth <= 900,
    () => false,
  );
  const router = useRouter();
  const host = useContext(OverlayHost);
  const selected = field(query, "selected");
  function close(open: boolean) {
    if (!open) router.push(queryHref("/series", query, { selected: "none" }), { scroll: false });
  }
  const label = `Detalhe de ${title}`;
  if (!phone)
    return (
      <aside className="drawer" aria-label={label}>
        {children}
      </aside>
    );
  return (
    <Dialog.Root open={selected !== "" && selected !== "none"} onOpenChange={close}>
      <Dialog.Portal container={host ?? undefined}>
        <Dialog.Backdrop className="backdrop" />
        <Dialog.Popup className="drawer mobile-drawer modal" aria-label={label}>
          <span className="handle" />
          {children}
        </Dialog.Popup>
      </Dialog.Portal>
    </Dialog.Root>
  );
}
