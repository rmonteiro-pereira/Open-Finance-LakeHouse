"use client";

import { useMemo } from "react";
import { contractsNote } from "../domain/futures-contracts";
import { rateText } from "../domain/numbers";
import type { CurveName, CurvePoint } from "../domain/rate-curve";
import { Chart } from "./chart";
import type { ChartAnnotations, ChartLine, ChartMeasures } from "./chart-settings";
import { curveChartMeasures, curveDateAxis } from "./curve-chart-measures";
import type { rateLineStyle } from "./rate-line-styles";

/** One line of the main chart: a curve of the day, or the same curve on one of several days. */
export type DrawnCurve = {
  curve: CurveName;
  /** Unique in the chart, and without the separator of the dot keys. */
  key: string;
  name: string;
  /** Replaces the name at the end of the line. */
  endName?: string;
  style: ReturnType<typeof rateLineStyle>;
  points: CurvePoint[];
};

const KEY_SEPARATOR = "|";
const DATE_AXIS = curveDateAxis(60);
/** The heights of the main chart, on a phone and in every other window. */
export const MAIN_PLOT_HEIGHTS = { usual: 460, phone: 370 };
const PHONE_MEASURES = { height: MAIN_PLOT_HEIGHTS.phone };
const LEFT_MARGIN = 52;
/** Names in a column stand right of the plot. Names over and under the lines need no room there. */
const COLUMN_MARGIN = 88;
const PLAIN_MARGIN = 12;

function dotKey(lineKey: string, pointKey: string): string {
  return lineKey + KEY_SEPARATOR + pointKey;
}

/** The measures of the main chart, which the bars under it share to keep each bar under its date. */
export function mainChartMeasures(namesInColumn: boolean): ChartMeasures {
  const margins = { top: 50, right: namesInColumn ? COLUMN_MARGIN : PLAIN_MARGIN, bottom: 75, left: LEFT_MARGIN };
  return { ...curveChartMeasures(MAIN_PLOT_HEIGHTS.usual, margins), lastLineOnTop: true };
}
const MEASURES = { columnAboveBelow: mainChartMeasures(true), aboveBelow: mainChartMeasures(false) };

function drawnLine({ curve, key, name, endName, style, points }: DrawnCurve, chosenKey: string): ChartLine {
  const dots = points.map((point) => ({
    key: dotKey(key, point.key),
    date: point.maturity,
    value: point.rate,
    name,
    hollow: point.hasCoupons,
    echoesChoice: point.key === chosenKey,
    details: [`${name}: ${rateText(point.rate)}${contractsNote(curve, point.contracts)}`],
  }));
  return { key, name, endLabel: endName, unit: "percent", points: points.map(({ maturity, rate }) => [maturity, rate]), ...style.line, sharp: true, hideEndDot: true, dotRadius: 3, dots };
}

type CurveChartProps = {
  lines: DrawnCurve[];
  /** Where the names of the lines stand: right of the plot for several days, or over and under the lines for the three curves. */
  names: "columnAboveBelow" | "aboveBelow";
  /** The line of the choice, and the bond or contract that is chosen. */
  chosen: { line: string; key: string };
  /** Whether the chosen point is large on every line, or only on its own. */
  echoesOnEveryLine?: boolean;
  onChoose: (lineKey: string, pointKey: string) => void;
};

/** Rates by maturity, one dot per bond or contract. A dot chooses the maturity whose history is shown. */
export function CurveChart({ lines, names, chosen, echoesOnEveryLine = false, onChoose }: CurveChartProps) {
  const { line: chosenLine, key: chosenKey } = chosen;
  const chartLines = useMemo(() => lines.map((line) => drawnLine(line, echoesOnEveryLine ? chosenKey : "")), [lines, echoesOnEveryLine, chosenKey]);
  const annotations = useMemo((): ChartAnnotations => ({ endLabels: { placement: names }, chosenDot: dotKey(chosenLine, chosenKey), nameMissingValues: true }), [names, chosenLine, chosenKey]);
  const chooseDot = useMemo(
    () => (key: string) => {
      const [lineKey, pointKey] = key.split(KEY_SEPARATOR);
      onChoose(lineKey, pointKey);
    },
    [onChoose],
  );
  return (
    <Chart
      title="Taxas por vencimento"
      lines={chartLines}
      annotations={annotations}
      measures={MEASURES[names]}
      phoneMeasures={PHONE_MEASURES}
      dateAxis={DATE_AXIS}
      legend={false}
      minusSign
      onChooseDot={chooseDot}
    />
  );
}
