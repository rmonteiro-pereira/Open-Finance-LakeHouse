"use client";

import { useEffect, useRef } from "react";
import type { DailyPrice } from "../domain/stock-types";
import { candleOptions, miniChartOptions, readPalette, watchTheme, type ChartLibrary } from "./stock-chart-options";

function drawCandles(library: ChartLibrary, element: HTMLDivElement, rows: DailyPrice[]) {
  const palette = readPalette();
  const chart = library.createChart(element, miniChartOptions(library, palette));
  const series = chart.addSeries(library.CandlestickSeries, { ...candleOptions(palette), lastValueVisible: false, priceLineVisible: false });
  series.setData(rows.map(({ date, open, high, low, close }) => ({ time: date, open, high, low, close })));
  chart.timeScale().fitContent();
  const stopWatching = watchTheme(() => series.applyOptions(candleOptions(readPalette())));
  return () => {
    stopWatching();
    chart.remove();
  };
}

/** One small chart per list row: the last twenty daily candles, with every interaction and scale switched off. */
export function StockMiniChart({ name, rows }: { name: string; rows: DailyPrice[] }) {
  const container = useRef<HTMLDivElement>(null);
  useEffect(() => {
    const element = container.current;
    if (!element) return;
    let active = true;
    let loading = false;
    let removeChart: (() => void) | undefined;
    const synchronize = () => {
      // Both list layouts reserve a chart box. The hidden box has no width.
      if (!element.clientWidth) {
        removeChart?.();
        removeChart = undefined;
        return;
      }
      if (removeChart || loading) return;
      loading = true;
      import("lightweight-charts").then((library) => {
        loading = false;
        if (active && element.clientWidth) removeChart = drawCandles(library, element, rows);
      });
    };
    const observer = new ResizeObserver(synchronize);
    observer.observe(element);
    return () => {
      active = false;
      observer.disconnect();
      removeChart?.();
    };
  }, [rows]);
  return <div ref={container} className="stock-mini-candles" role="img" aria-label={`${name}: velas dos últimos 20 dias`} />;
}
