import { useLayoutEffect, useState, type RefObject } from "react";

/** The chart by maturity is never lower than this. */
export const LEAST_MATURITY_PLOT_HEIGHT = 300;
/** The chart by maturity has this height above its table, in a window too narrow for both. */
export const STACKED_MATURITY_PLOT_HEIGHT = 320;
/** The chart of rates of one bond alone. */
export const RATE_PLOT_HEIGHT = 340;
/** The price chart has this height when the two history cards are one above the other. */
export const PRICE_PLOT_HEIGHT = 340;
/** In a wider window the two history cards stand side by side. */
const STACKED_CARDS_WIDTH = 900;

function heightOf(element: Element): number {
  return element.getBoundingClientRect().height;
}

function totalHeight(elements: Element[]): number {
  return elements.reduce((total, element) => total + heightOf(element), 0);
}

/** Two measures of the same cards may differ by the smallest part of a pixel that a browser keeps. The height then stays, so that nothing is drawn again. */
const SAME_HEIGHT = 1 / 64;

/** The height after a new measure. */
export function heightAfter(current: number | null, measured: number): number {
  return current !== null && Math.abs(current - measured) <= SAME_HEIGHT ? current : measured;
}

/**
 * The plot height that makes the chart card as tall as the table card after it. It follows the table when the text wraps or the bonds change.
 * It is null until the browser measures the cards, before it paints them. Meanwhile the style sheet makes the plot fill its card.
 */
export function useHeightBesideTable(chartCard: RefObject<HTMLElement | null>): number | null {
  const [height, setHeight] = useState<number | null>(null);
  // Another type or another day replaces the rows, so the cards are measured again after every drawing. The observer follows the window and the fonts.
  useLayoutEffect(() => {
    const tableCard = chartCard.current?.nextElementSibling;
    if (!chartCard.current || !tableCard) return;
    const tableParts = [...tableCard.children];
    const chartTexts = [...chartCard.current.children].filter((child) => child.id !== "maturity-plot");
    const measure = () => {
      const besideTable = Math.max(LEAST_MATURITY_PLOT_HEIGHT, totalHeight(tableParts) - totalHeight(chartTexts));
      setHeight((current) => heightAfter(current, besideTable));
    };
    measure();
    const observer = new ResizeObserver(measure);
    for (const part of [...tableParts, ...chartTexts]) observer.observe(part);
    return () => observer.disconnect();
  });
  return height;
}

/** The plot height that makes the price card end with the rate card beside it, or null until the browser measures them. */
export function usePricePlotHeight(rateCard: RefObject<HTMLElement | null>, priceCard: RefObject<HTMLElement | null>): number | null {
  const [height, setHeight] = useState<number | null>(null);
  useLayoutEffect(() => {
    const rate = rateCard.current;
    const price = priceCard.current;
    if (!rate || !price) return;
    const measure = () => {
      const plot = price.querySelector(".plot");
      if (!plot) return;
      const besideRate = heightOf(rate) - (heightOf(price) - heightOf(plot));
      const isUsual = window.innerWidth <= STACKED_CARDS_WIDTH || Math.abs(besideRate - PRICE_PLOT_HEIGHT) <= 1;
      setHeight((current) => heightAfter(current, isUsual ? PRICE_PLOT_HEIGHT : besideRate));
    };
    measure();
    const observer = new ResizeObserver(measure);
    observer.observe(rate);
    observer.observe(price);
    return () => observer.disconnect();
  });
  return height;
}
