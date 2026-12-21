"use client";

import { useCallback, useId, useState } from "react";
import { ChartPlot, useVisiblePlot } from "./chart-plot";
import type { DateAxis } from "./chart-axes";
import type { ThinnedFrom } from "../domain/chart-line";
import { shiftMonths, type Point } from "../domain/numbers";

/** One rendered series, with only the observations used in this chart. */
export type ChartLine = { key: string; name: string; endLabel?: string; endLabelAtPoint?: boolean; unit: string; points: Point[]; stepped?: boolean; thinnedFrom?: ThinnedFrom };
/** A real change annotated on the history. */
export type CycleMark = { date: string; value: number; title: string; detail: string };

/** Approved SVG geometry, with public observations supplied by the route. */
/** The approved band chart writes the Selic target in its short form; the history chart keeps the full name. */
const legendNames: Record<string, string> = { selic_meta: "Meta Selic" };

export type SeriesChartProps = {
  lines: ChartLine[];
  title: string;
  bars?: boolean;
  band?: boolean;
  marks?: CycleMark[];
  compact?: boolean;
  valueScale?: number;
  valueSuffix?: string;
  dateAxis?: DateAxis;
  currencyAxis?: boolean;
  trimAxisDecimals?: boolean;
  dateDomain?: [string, string];
  endLabelGap?: number;
  unavailableLabel?: string;
};

const noMarks: CycleMark[] = [];

export function Chart({
  lines,
  title,
  bars = false,
  band = false,
  marks = noMarks,
  compact = false,
  valueScale = 1,
  valueSuffix = "",
  dateAxis = "observations",
  currencyAxis = false,
  trimAxisDecimals = false,
  dateDomain,
  endLabelGap,
  unavailableLabel = "sem dado",
}: SeriesChartProps) {
  const hasPoints = lines.some((line) => line.points.length);
  const history = title.startsWith("Histórico");
  const load = useCallback(async () => {
    if (bars) {
      const { drawBars } = await import("./chart-bars");
      return (host: HTMLDivElement) => drawBars(host, lines[0].key, lines[0].points);
    }
    const { drawSeriesChart } = await import("./chart-rendering");
    return (host: HTMLDivElement) =>
      drawSeriesChart(host, {
        lines,
        history,
        band,
        marks,
        compact,
        valueScale,
        valueSuffix,
        dateAxis,
        currencyAxis,
        trimAxisDecimals,
        dateDomain,
        endLabelGap,
        unavailableLabel,
      });
  }, [lines, history, bars, band, marks, compact, valueScale, valueSuffix, dateAxis, currencyAxis, trimAxisDecimals, dateDomain, endLabelGap, unavailableLabel]);
  return (
    <>
      {bars && (
        <div className="legend">
          <span>
            <i className="sq" style={{ background: "var(--d-bar-up)" }} />▲ Alta
          </span>
          <span>
            <i className="sq" style={{ background: "var(--d-bar-down)" }} />▼ Corte
          </span>
        </div>
      )}
      {lines.length > 1 && (
        <div className="legend">
          {lines.map((item, index) => (
            <span key={item.key}>
              <i style={{ background: index === 0 ? "var(--d-c1)" : "var(--d-neutral)" }} />
              {(band && legendNames[item.key]) || item.name}
            </span>
          ))}
        </div>
      )}
      {!hasPoints && !bars ? (
        <div className="plot">Não há valores neste período. Escolha outro período.</div>
      ) : (
        <ChartPlot className="plot" load={load} data-chart={bars ? "bars" : compact ? "mini" : band ? "band" : "history"} data-key={lines[0]?.key} data-reserve data-history={history || undefined} />
      )}
    </>
  );
}

/** Approved catalog sparkline at the measured width of its plot. */
export function Sparkline({ points, label, change = null, large = false, seriesKey = "" }: { points: Point[]; label: string; change?: number | null; large?: boolean; seriesKey?: string }) {
  const [width, setWidth] = useState(0);
  const load = useCallback(
    async () => (element: HTMLDivElement) => {
      setWidth(element.clientWidth);
      return () => setWidth(0);
    },
    [],
  );
  const host = useVisiblePlot(load);
  const gradientId = useId();
  if (!points.length) return null;
  return (
    <div className={large ? "plot drawer-spark" : undefined} data-spark={seriesKey} ref={host}>
      {width ? <SparklineSvg {...{ width, points, label, gradientId, large, change }} /> : <svg width={150} height={30} aria-hidden="true" />}
    </div>
  );
}

function SparklineSvg({ width, points, label, gradientId, large, change }: { width: number; points: Point[]; label: string; gradientId: string; large: boolean; change: number | null }) {
  const cutoff = shiftMonths(points.at(-1)![0], large ? -24 : -12);
  const drawnPoints = points.filter(([date]) => date > cutoff);
  const height = 30;
  const values = drawnPoints.map((point) => point[1]);
  const minimum = Math.min(...values);
  const span = Math.max(...values) - minimum || 1;
  const path = drawnPoints
    .map((point, index) => {
      const pointX = (index / Math.max(1, drawnPoints.length - 1)) * (width - 4) + 2;
      const pointY = height - 3 - ((point[1] - minimum) / span) * (height - 6);
      return (index === 0 ? "M" : "L") + pointX.toFixed(1) + " " + pointY.toFixed(1);
    })
    .join("");
  let colour = "var(--d-neutral)";
  if (change !== null && change !== 0) colour = change < 0 ? "var(--d-bar-down)" : "var(--d-bar-up)";
  if (large) colour = "var(--d-c1)";
  const ink = `var(--spark, ${colour})`;
  return (
    <svg width={width} height={height} viewBox={`0 0 ${width} ${height}`} role="img" aria-label={`Tendência de ${label}`}>
      <defs>
        <linearGradient id={gradientId} x1="0" y1="0" x2="0" y2="1">
          <stop offset="0%" style={{ stopColor: ink, stopOpacity: 0.42 }} />
          <stop offset="100%" style={{ stopColor: ink, stopOpacity: 0 }} />
        </linearGradient>
      </defs>
      <path className="sa" d={path + "L" + (width - 2) + " " + height + "L2 " + height + "Z"} fill={`url(#${gradientId})`} />
      <path d={path} fill="none" style={{ stroke: ink }} strokeWidth="1.75" strokeLinejoin="round" />
    </svg>
  );
}
