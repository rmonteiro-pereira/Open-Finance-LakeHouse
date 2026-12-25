"use client";

import { useLayoutEffect, useRef, useState, type CSSProperties, type ReactNode, type RefObject } from "react";
import { SelicPathCard, type SelicPathProps } from "./selic-path-card";

// Send table values across the browser boundary instead of every rendered cell.
// Import from here, not from the file itself.
export { MeetingsCard } from "./meetings-card";
export { DecisionEvesCard } from "./decision-eves-card";

/** The chart of the path is never lower than this beside the table. */
export const LEAST_PATH_PLOT = 520;
/** What the card of the chart has around its plot, less what the card of the table has around its parts. */
export const TEXTS_AROUND_PLOT = 211;
/** The height beside a table of sixteen meetings, for a browser that cannot follow the table by its styles alone. */
export const USUAL_PATH_PLOT = 570;
/** What the style sheet needs to make the plot follow the table before it is measured. */
const HEIGHTS_BESIDE_TABLE = { "--loading-plot-least-height": `${LEAST_PATH_PLOT}px`, "--loading-plot-texts-height": `${TEXTS_AROUND_PLOT}px` } as CSSProperties;

function partsHeight(card: Element): number {
  const boxes = [...card.children].map((part) => part.getBoundingClientRect()).filter(({ height }) => height > 0);
  return boxes.length ? Math.max(...boxes.map(({ bottom }) => bottom)) - boxes[0].top : 0;
}

/**
 * The height that makes the chart follow the table of meetings beside it. The parts of the table are measured, because the card itself is stretched to the row.
 * It is null until the browser measures them, before it paints the page.
 */
function useHeightBesideMeetings(row: RefObject<HTMLElement | null>): number | null {
  const [height, setHeight] = useState<number | null>(null);
  // Another day or another view can replace the parts of the table, so they are found again after every drawing.
  useLayoutEffect(() => {
    const card = row.current?.querySelector("#meeting-card");
    if (!card) return;
    const measure = () => setHeight(Math.max(LEAST_PATH_PLOT, Math.round(partsHeight(card) - TEXTS_AROUND_PLOT)));
    measure();
    const observer = new ResizeObserver(measure);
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
  // The short chart has a height of its own, whatever the table has.
  const followsStyles = path !== undefined && height === null && !isShortChart;
  return (
    <div className={isShortChart ? "copom-main di-dates" : "copom-main"} ref={row} data-unmeasured={followsStyles || undefined} style={followsStyles ? HEIGHTS_BESIDE_TABLE : undefined}>
      <div className={path ? "path-area card" : "path-area"}>
        {controls}
        {path ? <SelicPathCard {...path} height={height ?? USUAL_PATH_PLOT} /> : empty}
      </div>
      {meetingsCard}
    </div>
  );
}
