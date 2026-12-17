"use client";

import { useEffect, useMemo, useRef, useState } from "react";
import type { IChartApi, ISeriesApi, SeriesType } from "lightweight-charts";
import { dateLabel, number } from "../domain/numbers";
import { axisLabels } from "../domain/stock-axis";
import { PHONE_MAX_WIDTH, twentyDayAverage } from "../domain/stock-candles";
import type { Candle, DailyPrice, Grouping } from "../domain/stock-types";
import { StockLegend } from "./stock-legend";
import { calendarDaysPerBar, candleOptions, mainChartOptions, readPalette, volumeData, watchTheme, type ChartLibrary, type ChartPalette } from "./stock-chart-options";

/** Narrowest room a phone candle may get before the chart scrolls instead of squeezing. */
const PHONE_BAR_SPACING = 6.5;

export type PriceStyle = "Velas" | "Linha";

type ChartInput = {
  candles: Candle[];
  allDays: DailyPrice[];
  visibleStart: number | null;
  grouping: Grouping;
  style: PriceStyle;
  showAverage: boolean;
};

type ChartSeries = { price: ISeriesApi<SeriesType>; volume: ISeriesApi<"Histogram">; average?: ISeriesApi<"Line"> };

function addSeries(library: ChartLibrary, chart: IChartApi, input: ChartInput, palette: ChartPalette): ChartSeries {
  const { candles, style, showAverage, allDays } = input;
  let price: ISeriesApi<SeriesType>;
  if (style === "Linha") {
    const line = chart.addSeries(library.LineSeries, { color: palette.line, lineWidth: 2 });
    line.setData(candles.map((candle) => ({ time: candle.start, value: candle.close })));
    price = line;
  } else {
    const bars = chart.addSeries(library.CandlestickSeries, candleOptions(palette));
    bars.setData(candles.map(({ start, open, high, low, close }) => ({ time: start, open, high, low, close })));
    price = bars;
  }
  const volume = chart.addSeries(library.HistogramSeries, { priceScaleId: "volume", priceFormat: { type: "volume" }, lastValueVisible: false, priceLineVisible: false });
  volume.priceScale().applyOptions({ scaleMargins: { top: 0.8, bottom: 0 } });
  volume.setData(volumeData(candles, palette));
  if (!showAverage) return { price, volume };
  const average = chart.addSeries(library.LineSeries, {
    color: palette.average,
    lineWidth: 2,
    lineStyle: library.LineStyle.Dashed,
    lastValueVisible: false,
    priceLineVisible: false,
    crosshairMarkerVisible: false,
  });
  average.setData(twentyDayAverage(allDays, candles));
  return { price, volume, average };
}

/** Show the period that was picked, but never squeeze phone candles below a readable width. Touch pan and pinch reveal the rest. */
function showPeriod(chart: IChartApi, candleCount: number, visibleStart: number | null, compact: boolean) {
  const timeScale = chart.timeScale();
  const lastIndex = candleCount - 1;
  if (visibleStart === null) timeScale.fitContent();
  else timeScale.setVisibleLogicalRange({ from: visibleStart - 0.5, to: lastIndex + 3 });
  if (!compact) return;
  const spacing = timeScale.width() / (lastIndex + 3 - (visibleStart ?? 0) + 0.5);
  if (spacing >= PHONE_BAR_SPACING) return;
  timeScale.applyOptions({ barSpacing: PHONE_BAR_SPACING });
  timeScale.scrollToRealTime();
}

function describeChart(name: string, code: string, period: string, last: Candle): string {
  const closing = `Último fechamento R$ ${number(last.close)} em ${dateLabel(last.date)}.`;
  return `Histórico de preços de ${name}, ${code}, período ${period}. ${closing} A tabela traz os mesmos valores.`;
}

/** The price chart: candles or a line, volume underneath, an optional 20-day average and a legend that follows the crosshair. */
export function StockChart({ name, code, period, ...input }: ChartInput & { name: string; code: string; period: string }) {
  const container = useRef<HTMLDivElement>(null);
  const [hoveredTime, setHoveredTime] = useState<string | null>(null);
  const { candles, allDays, visibleStart, grouping, style, showAverage } = input;
  const candlesByStart = useMemo(() => new Map(candles.map((candle) => [candle.start, candle])), [candles]);
  const last = candles[candles.length - 1];

  useEffect(() => {
    const element = container.current;
    if (!element) return;
    let cancelled = false;
    let chart: IChartApi | null = null;
    let stopWatching = () => {};
    import("lightweight-charts").then((library) => {
      if (cancelled) return;
      const compact = window.innerWidth <= PHONE_MAX_WIDTH;
      const visibleCalendarDays = () => {
        const range = chart?.timeScale().getVisibleLogicalRange();
        return range ? (range.to - range.from) * calendarDaysPerBar(grouping) : Infinity;
      };
      const palette = readPalette();
      const created = library.createChart(element, mainChartOptions(library, palette, compact, visibleCalendarDays));
      chart = created;
      const series = addSeries(library, created, { candles, allDays, visibleStart, grouping, style, showAverage }, palette);
      // The last-price tag is drawn over the axis, so a tick label under it is left out instead of being half covered.
      created.applyOptions({
        localization: { tickmarksPriceFormatter: (prices: readonly number[]) => axisLabels(prices, candles[candles.length - 1].close, (price) => series.price.priceToCoordinate(price), number) },
      });
      // The library applies its first layout after creation and would overwrite an earlier range, so the period is set on the next frame.
      requestAnimationFrame(() => {
        if (!cancelled) showPeriod(created, candles.length, visibleStart, compact);
      });
      created.subscribeCrosshairMove((point) => setHoveredTime(typeof point.time === "string" ? point.time : null));
      stopWatching = watchTheme(() => applyPalette(created, series, candles, style));
    });
    return () => {
      cancelled = true;
      stopWatching();
      chart?.remove();
    };
  }, [candles, allDays, visibleStart, grouping, style, showAverage]);

  const shown = (hoveredTime && candlesByStart.get(hoveredTime)) || last;
  return (
    <div className="stock-chart-frame">
      <StockLegend candle={shown} />
      <div ref={container} className="stock-canvas" role="img" aria-label={describeChart(name, code, period, last)} />
    </div>
  );
}

/** A theme change only needs the colours read again from the tokens. */
function applyPalette(chart: IChartApi, series: ChartSeries, candles: readonly Candle[], style: PriceStyle) {
  const palette = readPalette();
  chart.applyOptions({
    layout: { textColor: palette.text },
    grid: { horzLines: { color: palette.grid }, vertLines: { color: palette.grid } },
    rightPriceScale: { borderColor: palette.border },
    timeScale: { borderColor: palette.border },
    crosshair: { vertLine: { color: palette.crosshair }, horzLine: { color: palette.crosshair } },
  });
  if (style === "Linha") series.price.applyOptions({ color: palette.line });
  else series.price.applyOptions(candleOptions(palette));
  series.volume.setData(volumeData(candles, palette));
  series.average?.applyOptions({ color: palette.average });
}
