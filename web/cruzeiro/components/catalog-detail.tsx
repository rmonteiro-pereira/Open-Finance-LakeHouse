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

/**
 * The desktop keeps the aside. On the phone the approved screen shows the default series docked under the list,
 * and a series the reader taps opens as a modal drawer with dismissal and scroll locking.
 */
export function CatalogDetail({ children, title, query, compact = true }: { children: ReactNode; title: string; query: Query; compact?: boolean }) {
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
  const tapped = selected !== "" && selected !== "none";
  if (!compact || !phone || !tapped)
    return (
      <aside className="drawer" aria-label={label}>
        <span className="handle phone-only" />
        {children}
      </aside>
    );
  return (
    <Dialog.Root open onOpenChange={close}>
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
