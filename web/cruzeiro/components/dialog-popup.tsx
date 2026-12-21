"use client";

import { Dialog } from "@base-ui/react/dialog";
import { useContext, type ReactNode, type RefObject } from "react";
import { OverlayHost } from "./primitives";

/** Shared focus trap and themed portal for dialogs that open after an action. */
export default function DialogPopup({
  title,
  dismiss,
  returnFocus,
  initialFocus,
  children,
  kind = "dialog",
  id,
  closeOnLink = false,
}: {
  title: string;
  dismiss: () => void;
  returnFocus: RefObject<HTMLElement | null>;
  initialFocus?: RefObject<HTMLElement | null>;
  children: ReactNode;
  kind?: "dialog" | "drawer";
  id?: string;
  closeOnLink?: boolean;
}) {
  const host = useContext(OverlayHost);
  return (
    <Dialog.Root open onOpenChange={(open) => { if (!open) dismiss(); }}>
      <Dialog.Portal container={host ?? undefined}>
        <Dialog.Backdrop className="backdrop" />
        <Dialog.Popup
          className={`modal ${kind}`}
          id={id}
          initialFocus={initialFocus}
          finalFocus={returnFocus}
          onClickCapture={(event) => {
            if (closeOnLink && (event.target as Element).closest("a[href]")) dismiss();
          }}
        >
          <div className="drawer-head">
            <Dialog.Title>{title}</Dialog.Title>
            <Dialog.Close className="icon-button" aria-label="Fechar">×</Dialog.Close>
          </div>
          {children}
        </Dialog.Popup>
      </Dialog.Portal>
    </Dialog.Root>
  );
}
