import { useEffect, useState, type RefObject } from "react";

/** The chart by maturity is never lower than this, and has this height until the table beside it is measured. */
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

/** The plot height that makes the chart card as tall as the table card. It follows the table when the text wraps or the bonds change. */
export function useHeightBesideTable(chartCard: RefObject<HTMLElement | null>, tableCard: RefObject<HTMLElement | null>): number {
  const [height, setHeight] = useState(LEAST_MATURITY_PLOT_HEIGHT);
  useEffect(() => {
    if (!chartCard.current || !tableCard.current) return;
    const tableParts = [...tableCard.current.children];
    const chartTexts = [...chartCard.current.children].filter((child) => child.id !== "maturity-plot");
    const observer = new ResizeObserver(() => setHeight(Math.max(LEAST_MATURITY_PLOT_HEIGHT, totalHeight(tableParts) - totalHeight(chartTexts))));
    for (const part of [...tableParts, ...chartTexts]) observer.observe(part);
    return () => observer.disconnect();
  }, [chartCard, tableCard]);
  return height;
}

/** The plot height that makes the price card end with the rate card beside it. */
export function usePricePlotHeight(rateCard: RefObject<HTMLElement | null>, priceCard: RefObject<HTMLElement | null>): number {
  const [height, setHeight] = useState(PRICE_PLOT_HEIGHT);
  useEffect(() => {
    const rate = rateCard.current;
    const price = priceCard.current;
    if (!rate || !price) return;
    const observer = new ResizeObserver(() => {
      const plot = price.querySelector(".plot");
      if (!plot) return;
      const besideRate = heightOf(rate) - (heightOf(price) - heightOf(plot));
      const isUsual = window.innerWidth <= STACKED_CARDS_WIDTH || Math.abs(besideRate - PRICE_PLOT_HEIGHT) <= 1;
      setHeight(isUsual ? PRICE_PLOT_HEIGHT : besideRate);
    });
    observer.observe(rate);
    observer.observe(price);
    return () => observer.disconnect();
  }, [rateCard, priceCard]);
  return height;
}
