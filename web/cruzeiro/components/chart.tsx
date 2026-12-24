"use client";

import { useCallback, useId, useState, type ComponentType, type CSSProperties, type ReactNode } from "react";
import { ChartPlot, useVisiblePlot } from "./chart-plot";
import { CHANGE_BARS_HEIGHT, chartSettings, isHistoryChart, lineColor, windowMeasures, type ChangeBarsSettings, type ChartInteractions, type ChartLine, type SeriesChartProps } from "./chart-settings";
import { RateText } from "./rate-text";
import { shiftMonths, type Point } from "../domain/numbers";

/** The approved band chart writes the Selic target in its short form; the history chart keeps the full name. */
const legendNames: Record<string, string> = { selic_meta: "Meta Selic" };

/** A dashed line shows its pattern, so that the legend does not depend on colour. */
function LegendSample({ line, index }: { line: ChartLine; index: number }) {
  const color = lineColor(line, index);
  if (!line.dash) return <i style={{ background: color }} />;
  return (
    <svg width={22} height={10} aria-hidden="true">
      <line x1={0} x2={22} y1={5} y2={5} stroke={color} strokeWidth={line.width ?? 2.5} strokeDasharray={line.dash} />
    </svg>
  );
}

function plotHeights(wide: number, phone: number): CSSProperties {
  return { "--plot-height": `${wide}px`, "--phone-plot-height": `${phone}px` } as CSSProperties;
}

/** The heights the page keeps free until the browser draws, one for each kind of window. A chart without a height of its own takes them from the style sheet. */
function reservedHeights({ title, compact, bars, measures, phoneMeasures }: SeriesChartProps): CSSProperties | undefined {
  const ownHeights = [measures?.height, measures?.mediumHeight, phoneMeasures?.height];
  if (bars || ownHeights.every((height) => height === undefined)) return undefined;
  const settings = { history: isHistoryChart(title), compact, measures, phoneMeasures };
  const heights = plotHeights(windowMeasures(settings, "wide").height, windowMeasures(settings, "phone").height);
  if (measures?.mediumHeight === undefined) return heights;
  return { ...heights, "--medium-plot-height": `${measures.mediumHeight}px` } as CSSProperties;
}

type ChartProps = SeriesChartProps &
  ChartInteractions & {
    firstDrawing?: string;
    /** The names of several lines above the plot. A page that turns it off has to name every line in its own legend, in text. */
    legend?: boolean;
  };

/** A series chart. `firstDrawing` is the server's version of it, shown until the browser draws its own. `onChooseDot` lets people choose a dot, `onPointDot` tells which one they read, and `annotations.chosenDot` shows the choice. `onChoosePosition` lets them choose a named place of the axis, and `sharedMarker` links the chart to others. */
export function Chart({ firstDrawing, onChooseDot, onPointDot, onChoosePosition, sharedMarker, legend = true, ...props }: ChartProps) {
  const {
    lines,
    title,
    bars,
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
    minusSign,
    annotations,
    measures,
    phoneMeasures,
  } = props;
  const hasPoints = lines.some((line) => line.points.length || line.dots?.length);
  const history = isHistoryChart(title);
  const ownHeights = reservedHeights(props);
  const load = useCallback(async () => {
    if (bars) {
      const { drawBars } = await import("./chart-bars");
      return (host: HTMLDivElement) => drawBars(host, lines[0].key, lines[0].points);
    }
    const { drawSeriesChart } = await import("./chart-rendering");
    const settings = chartSettings({
      title,
      lines,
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
      minusSign,
      annotations,
      measures,
      phoneMeasures,
    });
    return (host: HTMLDivElement) => drawSeriesChart(host, settings, { onChooseDot, onPointDot, onChoosePosition, sharedMarker });
  }, [
    title,
    lines,
    bars,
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
    minusSign,
    annotations,
    measures,
    phoneMeasures,
    onChooseDot,
    onPointDot,
    onChoosePosition,
    sharedMarker,
  ]);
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
      {legend && lines.length > 1 && (
        <div className="legend">
          {lines.map((item, index) => (
            <span key={item.key}>
              <LegendSample line={item} index={index} />
              {(band && legendNames[item.key]) || item.name}
            </span>
          ))}
        </div>
      )}
      {!hasPoints && !bars ? (
        <div className="plot">Não há valores neste período. Escolha outro período.</div>
      ) : (
        <ChartPlot
          className="plot"
          load={load}
          data-chart={bars ? "bars" : compact ? "mini" : band ? "band" : "history"}
          data-key={lines[0]?.key}
          data-reserve
          data-history={history || undefined}
          data-measured={ownHeights ? true : undefined}
          data-medium-height={ownHeights && measures?.mediumHeight !== undefined ? true : undefined}
          style={ownHeights}
          firstDrawing={firstDrawing}
        />
      )}
    </>
  );
}

type DecisionKeyProps = {
  /** The sample of something else that the chart marks. */
  sample?: ReactNode;
  /** What the sample means, which comes before the text of the decisions. */
  opening?: string;
  /** Keeps the words of the page whole. */
  Text?: ComponentType<{ children: ReactNode }>;
};

/**
 * Explains the decisions marked under a chart. It has one text for changes and one for signs, and the style sheet shows the one that the drawing uses.
 * It has to come right after the chart.
 */
export function DecisionKey({ sample, opening = "", Text = RateText }: DecisionKeyProps) {
  const start = `${opening}Marcas no pé: Copom.`;
  return (
    <p className="meta decision-key">
      {sample}
      <span data-key="signs">
        <Text>{`${start} ▲ subiu, ▼ caiu, – manteve. A mudança em pontos-base aparece ao apontar a data.`}</Text>
      </span>
      <span data-key="numbers">
        <Text>{`${start} Mudança da Selic em pontos-base.`}</Text>
      </span>
    </p>
  );
}

/** The changes between two days as bars with their values, to stand under the chart that shows the days. */
export function ChangeBars({ changes, dateDomain, measures, phoneMeasures, title, subtitle }: ChangeBarsSettings) {
  const load = useCallback(async () => {
    const { drawChangeBars } = await import("./chart-bars");
    return (host: HTMLDivElement) => drawChangeBars(host, { changes, dateDomain, measures, phoneMeasures, title, subtitle });
  }, [changes, dateDomain, measures, phoneMeasures, title, subtitle]);
  if (!changes.length) return <div className="plot">Sem cotação coincidente para comparar.</div>;
  return <ChartPlot className="plot" load={load} data-chart="changes" data-reserve data-measured style={plotHeights(CHANGE_BARS_HEIGHT, CHANGE_BARS_HEIGHT)} />;
}

/**
 * The chance of one decision as a bar from 0 to 100, with a tick at an earlier chance.
 * It is hidden from assistive technology: write both numbers beside it.
 */
export function ChanceBar({ chance, earlier = null }: { chance: number | null; earlier?: number | null }) {
  const share = (value: number) => `${Math.max(0, Math.min(100, value))}%`;
  return (
    <svg width="100%" height={10} aria-hidden="true" style={{ display: "block", marginTop: 3, overflow: "visible" }}>
      <rect width="100%" height={10} fill="var(--d-elev)" />
      {chance !== null && <rect width={share(chance)} height={10} fill="var(--d-c3)" />}
      {earlier !== null && <rect x={share(earlier)} y={-3} width={2} height={16} fill="var(--d-text)" />}
    </svg>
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
