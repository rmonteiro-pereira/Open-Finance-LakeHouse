import { type ReactNode } from "react";

/** One actions instance keeps mutations and follow state when CSS changes the element order. */
export function SeriesLayout({ title, hero, actions, summary }: { title: ReactNode; hero: ReactNode; actions: ReactNode; summary: ReactNode }) {
  return (
    <div className="g series-layout">
      <div className="titlebar">
        {title}
        <div className="series-actions">{actions}</div>
      </div>
      <div className="s4 series-hero">{hero}</div>
      <div className="s8 series-summary">{summary}</div>
    </div>
  );
}
