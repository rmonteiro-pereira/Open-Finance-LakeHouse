"use client";

import { useEffect, useRef, useState, type ReactNode, type RefObject } from "react";
import { SelicPathCard, type SelicPathProps } from "./selic-path-card";

/** The chart of the path is never lower than this beside the table. */
export const LEAST_PATH_PLOT = 520;
/** What the card of the chart has around its plot, less what the card of the table has around its parts. */
export const TEXTS_AROUND_PLOT = 211;
/** The height beside a table of sixteen meetings, which is what most days list. The page reserves it until the table is measured. */
export const USUAL_PATH_PLOT = 570;

function partsHeight(card: Element): number {
  const boxes = [...card.children].map((part) => part.getBoundingClientRect()).filter(({ height }) => height > 0);
  return boxes.length ? Math.max(...boxes.map(({ bottom }) => bottom)) - boxes[0].top : 0;
}

/** The height that makes the chart follow the table of meetings beside it. The parts of the table are measured, because the card itself is stretched to the row. */
function useHeightBesideMeetings(row: RefObject<HTMLElement | null>): number {
  const [height, setHeight] = useState(USUAL_PATH_PLOT);
  // Another day or another view can replace the parts of the table, so they are found again after every drawing.
  useEffect(() => {
    const card = row.current?.querySelector("#meeting-card");
    if (!card) return;
    const observer = new ResizeObserver(() => setHeight(Math.max(LEAST_PATH_PLOT, Math.round(partsHeight(card) - TEXTS_AROUND_PLOT))));
    for (const part of card.children) observer.observe(part);
    return () => observer.disconnect();
  });
  return height;
}

type CopomMainProps = {
  controls: ReactNode;
  /** What the chart shows, or nothing on a day before the first one. */
  path?: SelicPathProps;
  meetingsCard?: ReactNode;
  /** Takes the place of both cards on a day without data. */
  empty?: ReactNode;
};

/**
 * The controls, the chart and the table of meetings.
 * The controls keep one place in the page in every state, so they never lose the keyboard focus. On a phone the style sheet shows them under the chart.
 */
export function CopomMain({ controls, path, meetingsCard, empty }: CopomMainProps) {
  const row = useRef<HTMLDivElement>(null);
  const height = useHeightBesideMeetings(row);
  const isShortChart = path?.view === "many" && path.kind === "di";
  return (
    <div className={isShortChart ? "copom-main di-dates" : "copom-main"} ref={row}>
      <div className={path ? "path-area card" : "path-area"}>
        {controls}
        {path ? <SelicPathCard {...path} height={height} /> : empty}
      </div>
      {meetingsCard}
    </div>
  );
}
