"use client";

import { useSyncExternalStore, type ReactNode } from "react";

function subscribe(onChange: () => void) {
  const viewport = window.matchMedia("(max-width: 900px)");
  viewport.addEventListener("change", onChange);
  return () => viewport.removeEventListener("change", onChange);
}

/** Keep the approved desktop grid and phone element order. */
export function SeriesLayout({ hero, actions, summary }: { hero: ReactNode; actions: ReactNode; summary: ReactNode }) {
  const phone = useSyncExternalStore(
    subscribe,
    () => window.innerWidth <= 900,
    () => false,
  );
  if (phone)
    return (
      <>
        {hero}
        {actions}
        {summary}
      </>
    );
  return (
    <div className="g">
      <div className="s4">{hero}</div>
      <div className="s8">{summary}</div>
    </div>
  );
}

/** Place series actions in the desktop title bar only. */
export function DesktopActions({ children }: { children: ReactNode }) {
  const phone = useSyncExternalStore(
    subscribe,
    () => window.innerWidth <= 900,
    () => false,
  );
  return phone ? null : children;
}
