"use client";

import { useCallback } from "react";
import type { DailyPrice } from "../domain/stock-types";
import { useVisiblePlot } from "./chart-plot";
import { candleOptions, miniChartOptions, readPalette, watchTheme } from "./stock-chart-options";

/** Draw only the visible copy of each row's last twenty daily candles. */
export function StockMiniChart({ name, rows }: { name: string; rows: DailyPrice[] }) {
  const load = useCallback(async () => {
    const library = await import("lightweight-charts");
    return (element: HTMLDivElement) => {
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
    };
  }, [rows]);
  const container = useVisiblePlot(load, false);
  return <div ref={container} className="stock-mini-candles" role="img" aria-label={`${name}: velas dos últimos 20 dias`} />;
}
