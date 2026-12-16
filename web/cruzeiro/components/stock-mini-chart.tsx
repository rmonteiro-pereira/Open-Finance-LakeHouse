"use client";

import { useEffect, useRef } from "react";
import type { ISeriesApi } from "lightweight-charts";
import type { DailyPrice } from "../domain/stock-types";
import { candleOptions, miniChartOptions, readPalette, watchTheme } from "./stock-chart-options";

/** One small chart per list row: the last twenty daily candles, with every interaction and scale switched off. */
export function StockMiniChart({ name, rows }: { name: string; rows: DailyPrice[] }) {
  const container = useRef<HTMLDivElement>(null);
  useEffect(() => {
    const element = container.current;
    if (!element) return;
    let cancelled = false;
    let removeChart = () => {};
    import("lightweight-charts").then((library) => {
      if (cancelled) return;
      const palette = readPalette();
      const chart = library.createChart(element, miniChartOptions(library, palette));
      const series: ISeriesApi<"Candlestick"> = chart.addSeries(library.CandlestickSeries, { ...candleOptions(palette), lastValueVisible: false, priceLineVisible: false });
      series.setData(rows.map(({ date, open, high, low, close }) => ({ time: date, open, high, low, close })));
      chart.timeScale().fitContent();
      const stopWatching = watchTheme(() => series.applyOptions(candleOptions(readPalette())));
      removeChart = () => {
        stopWatching();
        chart.remove();
      };
    });
    return () => {
      cancelled = true;
      removeChart();
    };
  }, [rows]);
  return <div ref={container} className="stock-mini-candles" role="img" aria-label={`${name}: velas dos últimos 20 dias`} />;
}
