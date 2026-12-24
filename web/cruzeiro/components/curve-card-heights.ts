import { useLayoutEffect, useState, type RefObject } from "react";

/** The charts are never lower than this when they follow the card beside them. */
export const LEAST_SLOPE_PLOT = 150;
const LEAST_HISTORY_PLOT = 220;

type Heights = readonly number[];
/** Until the browser measures the cards, before it paints them, the plots have their usual heights and the style sheet makes them fill the cards. */
type RowHeights = { heights: Heights; isMeasured: boolean };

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
function useRowHeights(row: RefObject<HTMLElement | null>, usual: Heights, measure: (left: Element, right: Element) => Heights): RowHeights {
  const [measured, setMeasured] = useState<RowHeights>({ heights: usual, isMeasured: false });
  // Another day, slope or maturity replaces parts of the cards, so they are measured again after every drawing. The observer follows the window and the fonts.
  useLayoutEffect(() => {
    if (!row.current) return;
    const [left, right] = row.current.children;
    const measureRow = () => {
      const isSideBySide = left.getBoundingClientRect().top === right.getBoundingClientRect().top;
      const next = isSideBySide ? measure(left, right) : usual;
      setMeasured((current) => {
        const isSame = areEqual(current.heights, next);
        if (isSame && current.isMeasured) return current;
        return { heights: isSame ? current.heights : next, isMeasured: true };
      });
    };
    measureRow();
    const observer = new ResizeObserver(measureRow);
    for (const part of [left, right, ...left.children, ...right.children]) observer.observe(part);
    return () => observer.disconnect();
  });
  return measured;
}

const measureBesideTable = (table: Element, chart: Element): Heights => [Math.max(LEAST_SLOPE_PLOT, contentHeight(table) - textHeight(chart))];

/** The plot height that makes the chart on the right of a row end with the table on its left. */
export function useHeightBesideSlopes(row: RefObject<HTMLElement | null>, usual: readonly [number]): RowHeights {
  return useRowHeights(row, usual, measureBesideTable);
}

/** The usual heights of the charts of the histories row, left and right. */
export const HISTORY_PLOT_HEIGHTS = [260, 310] as const;

/** The approved page takes the lower border of a card for free space, and gives it to the plot when the cards stand side by side. */
export const CARD_BORDER = 1;

/** The heights of the two plots, from what each card needs for its texts. */
export function balancedHistoryHeights(texts: Heights): Heights {
  const tallest = Math.max(...texts.map((height, index) => height + HISTORY_PLOT_HEIGHTS[index]));
  return texts.map((height) => Math.max(LEAST_HISTORY_PLOT, tallest - height + CARD_BORDER));
}

function measureHistories(left: Element, right: Element): Heights {
  return balancedHistoryHeights([textHeight(left), textHeight(right)]);
}

/** The plot heights that make the two cards of the histories row end together. */
export function useHistoryPlotHeights(row: RefObject<HTMLElement | null>): RowHeights {
  return useRowHeights(row, HISTORY_PLOT_HEIGHTS, measureHistories);
}
