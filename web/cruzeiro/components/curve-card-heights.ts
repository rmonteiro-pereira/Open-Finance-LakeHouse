import { useEffect, useState, type RefObject } from "react";

/** The charts are never lower than this when they follow the card beside them. */
const LEAST_SLOPE_PLOT = 150;
const LEAST_HISTORY_PLOT = 220;

type Heights = readonly number[];

function contentHeight(card: Element): number {
  return card.lastElementChild!.getBoundingClientRect().bottom - card.firstElementChild!.getBoundingClientRect().top;
}

/** What a card needs besides its plot. It does not change with the height of the plot, so measuring again gives the same answer. */
function textHeight(card: Element): number {
  return contentHeight(card) - (card.querySelector(".plot")?.getBoundingClientRect().height ?? 0);
}

function areEqual(first: Heights, second: Heights): boolean {
  return first.every((height, index) => Math.abs(height - second[index]) < 0.5);
}

/** Measure the two cards of a row again whenever one of their parts changes. Cards that stand one above the other keep the usual heights. */
function useRowHeights(row: RefObject<HTMLElement | null>, usual: Heights, measure: (left: Element, right: Element) => Heights): Heights {
  const [heights, setHeights] = useState(usual);
  useEffect(() => {
    if (!row.current) return;
    const [left, right] = row.current.children;
    const observer = new ResizeObserver(() => {
      const isSideBySide = left.getBoundingClientRect().top === right.getBoundingClientRect().top;
      const next = isSideBySide ? measure(left, right) : usual;
      setHeights((current) => (areEqual(current, next) ? current : next));
    });
    for (const part of [left, right, ...left.children, ...right.children]) observer.observe(part);
    return () => observer.disconnect();
  }, [row, usual, measure]);
  return heights;
}

const measureBesideTable = (table: Element, chart: Element): Heights => [Math.max(LEAST_SLOPE_PLOT, contentHeight(table) - textHeight(chart))];

/** The plot height that makes the chart on the right of a row end with the table on its left. `usual` has to be the same array between two drawings. */
export function useHeightBesideSlopes(row: RefObject<HTMLElement | null>, usual: readonly [number]): number {
  return useRowHeights(row, usual, measureBesideTable)[0];
}

/** The usual heights of the charts of the histories row, left and right. */
export const HISTORY_PLOT_HEIGHTS = [260, 310] as const;

function measureHistories(left: Element, right: Element): Heights {
  const texts = [textHeight(left), textHeight(right)];
  const tallest = Math.max(texts[0] + HISTORY_PLOT_HEIGHTS[0], texts[1] + HISTORY_PLOT_HEIGHTS[1]);
  return texts.map((height) => Math.max(LEAST_HISTORY_PLOT, tallest - height));
}

/** The plot heights that make the two cards of the histories row end together. */
export function useHistoryPlotHeights(row: RefObject<HTMLElement | null>): Heights {
  return useRowHeights(row, HISTORY_PLOT_HEIGHTS, measureHistories);
}
