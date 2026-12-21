"use client";

import { createContext, lazy, Suspense, useRef, useState, type ReactNode } from "react";

const DialogPopup = lazy(() => import("./dialog-popup"));

/** Portal target preserves the shell theme and typography. */
export const OverlayHost = createContext<HTMLElement | null>(null);

/** Coordinate filters so a new list dismisses the previous one. */
export const OpenChoice = createContext<{ identity: string | null; change: (identity: string | null) => void }>({ identity: null, change: () => {} });

/** Render the trigger before loading the dialog for the first open. */
export function Surface({
  title,
  trigger,
  children,
  kind = "dialog",
  navigationTrigger = false,
  active = false,
}: {
  title: string;
  trigger: ReactNode;
  children: ReactNode;
  kind?: "dialog" | "drawer";
  navigationTrigger?: boolean;
  active?: boolean;
}) {
  const [open, setOpen] = useState(false);
  const button = useRef<HTMLButtonElement>(null);
  const link = useRef<HTMLAnchorElement>(null);
  const triggerRef = navigationTrigger ? link : button;
  const props = { "aria-haspopup": "dialog", "aria-expanded": open, onClick: () => setOpen(true) } as const;
  return (
    <>
      {navigationTrigger ? (
        <a {...props} ref={link} role="button" tabIndex={0} data-on={active ? "" : undefined} onKeyDown={(event) => {
          if (event.key !== "Enter" && event.key !== " ") return;
          event.preventDefault();
          setOpen(true);
        }}>
          {trigger}
        </a>
      ) : (
        <button {...props} ref={button} type="button" className="btn">
          {trigger}
        </button>
      )}
      {open && (
        <Suspense fallback={null}>
          <DialogPopup title={title} kind={kind} dismiss={() => setOpen(false)} returnFocus={triggerRef} closeOnLink>
            {children}
          </DialogPopup>
        </Suspense>
      )}
    </>
  );
}
