import { type ReactNode } from "react";

/** Keep the approved desktop grid and phone element order before hydration. */
export function SeriesLayout({ hero, actions, summary }: { hero: ReactNode; actions: ReactNode; summary: ReactNode }) {
  return (
    <div className="g series-layout">
      <div className="s4">{hero}</div>
      <div className="phone-only">{actions}</div>
      <div className="s8">{summary}</div>
    </div>
  );
}

/** Place series actions in the desktop title bar only. */
export function DesktopActions({ children }: { children: ReactNode }) {
  return <div className="desktop-only">{children}</div>;
}
