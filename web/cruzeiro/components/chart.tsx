"use client";

import { useEffect, useId, useRef, useState } from "react";
import { drawBars } from "./chart-bars";
import { drawLine, type RenderLine } from "./chart-rendering";
import type { DateAxis } from "./chart-axes";
import type { ThinnedFrom } from "../domain/chart-line";
import { axisTickDigits, formatValue, number, shiftMonths, type Point } from "../domain/numbers";

/** One rendered series, with only the observations used in this chart. */
export type ChartLine = { key: string; name: string; endLabel?: string; endLabelAtPoint?: boolean; unit: string; points: Point[]; stepped?: boolean; thinnedFrom?: ThinnedFrom };
/** A real change annotated on the history. */
export type CycleMark = { date: string; value: number; title: string; detail: string };

/** Approved SVG geometry, with public observations supplied by the route. */
/** The approved band chart writes the Selic target in its short form; the history chart keeps the full name. */
const legendNames: Record<string, string> = { selic_meta: "Meta Selic" };

export function Chart({
  lines,
  title,
  bars = false,
  band = false,
  marks = [],
  compact = false,
  valueScale = 1,
  valueSuffix = "",
  dateAxis = "observations",
  currencyAxis = false,
  trimAxisDecimals = false,
  dateDomain,
  endLabelGap,
  unavailableLabel = "sem dado",
}: {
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
}) {
  const plot = useRef<HTMLDivElement>(null);
  useEffect(() => {
    if (!plot.current) return;
    const host = plot.current;
    function draw() {
      if (bars) {
        drawBars(host, lines[0].key, lines[0].points);
        return;
      }
      const shortNames: Record<string, string> = {
        selic_meta: "Meta Selic",
        ipca_12m: "IPCA 12 meses",
        usd_brl: "Dólar",
        juro_real: "Juro real",
        ibge: "Desemprego",
        focus_selic_fim_ano: "Selic esperada",
      };
      const rendered: RenderLine[] = lines.map((item, index) => ({
        key: item.key,
        name: shortNames[item.key] ?? item.name,
        endLabel: item.endLabel,
        endLabelAtPoint: item.endLabelAtPoint,
        rows: item.points,
        stepped: item.stepped,
        thinnedFrom: item.thinnedFrom,
        color: index === 0 ? "var(--d-c1)" : "var(--d-neutral)",
        format: (value) => (valueScale === 1 ? formatValue(item.unit, value) : `${number(value / valueScale, 2)} ${valueSuffix}`),
        precise: valueScale === 1 ? undefined : (value) => formatValue(item.unit, value),
      }));
      let height = compact ? 150 : 230;
      if (title.startsWith("Histórico")) height = window.innerWidth < 600 ? 300 : 380;
      let left = compact && lines[0]?.unit === "brl" ? 60 : 44;
      if (currencyAxis) left = 94;
      drawLine(host, rendered, {
        height,
        left,
        dateAxis,
        dateDomain,
        endLabelGap,
        unavailableLabel,
        small: compact,
        zero: lines[0]?.key === "selic_meta",
        band,
        marks,
        axis: (value, digits, step) => {
          if (valueScale !== 1) {
            const scaledDigits = Math.min(axisTickDigits(step / valueScale), axisTickDigits(value / valueScale));
            return `${formatValue(lines[0].unit, value / valueScale, scaledDigits)} ${valueSuffix}`;
          }
          if (currencyAxis || (compact && lines[0]?.unit === "brl")) return "R$ " + number(value, trimAxisDecimals ? axisTickDigits(value) : 2);
          return number(value, digits) + (lines[0]?.unit.startsWith("percent") ? "%" : "");
        },
      });
    }
    const observer = new ResizeObserver(draw);
    observer.observe(host);
    draw();
    return () => observer.disconnect();
  }, [lines, title, bars, band, marks, compact, valueScale, valueSuffix, dateAxis, currencyAxis, trimAxisDecimals, dateDomain, endLabelGap, unavailableLabel]);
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
      <div
        className="plot"
        ref={plot}
        data-chart={bars ? "bars" : compact ? "mini" : band ? "band" : "history"}
        data-key={lines[0]?.key}
        data-reserve={lines.some((line) => line.points.length) || undefined}
        data-history={title.startsWith("Histórico") || undefined}
      />
    </>
  );
}

/** Approved catalog sparkline at the measured width of its plot. */
export function Sparkline({ points, label, change = null, large = false, seriesKey = "" }: { points: Point[]; label: string; change?: number | null; large?: boolean; seriesKey?: string }) {
  const host = useRef<HTMLDivElement>(null);
  const [measuredWidth, setMeasuredWidth] = useState(0);
  useEffect(() => {
    const element = host.current;
    if (!element) return;
    const observer = new ResizeObserver(() => setMeasuredWidth(element.clientWidth));
    observer.observe(element);
    return () => observer.disconnect();
  }, [points.length]);
  if (!points.length) return null;
  const width = measuredWidth || 150;
  return (
    <div className={large ? "plot drawer-spark" : undefined} data-spark={seriesKey} ref={host}>
      {/* Reserve the original size without generating paths for hidden layouts. */}
      <svg width={width} height={30} viewBox={`0 0 ${width} 30`} role="img" aria-label={`Tendência de ${label}`}>
        {measuredWidth > 0 && <SparklinePaths points={points} width={width} change={change} large={large} />}
      </svg>
    </div>
  );
}

function SparklinePaths({ points, width, change, large }: { points: Point[]; width: number; change: number | null; large: boolean }) {
  const gradientId = useId();
  const height = 30;
  const cutoff = shiftMonths(points.at(-1)![0], large ? -24 : -12);
  const drawnPoints = points.filter(([date]) => date > cutoff);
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
    <>
      <defs>
        <linearGradient id={gradientId} x1="0" y1="0" x2="0" y2="1">
          <stop offset="0%" style={{ stopColor: ink, stopOpacity: 0.42 }} />
          <stop offset="100%" style={{ stopColor: ink, stopOpacity: 0 }} />
        </linearGradient>
      </defs>
      <path className="sa" d={path + "L" + (width - 2) + " " + height + "L2 " + height + "Z"} fill={`url(#${gradientId})`} />
      <path d={path} fill="none" style={{ stroke: ink }} strokeWidth="1.75" strokeLinejoin="round" />
    </>
  );
}
