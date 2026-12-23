"use client";

import { useMemo, useRef, type ReactNode } from "react";
import type { DailyValues } from "../domain/curve-history";
import type { Point } from "../domain/numbers";
import { Chart, DecisionKey } from "./chart";
import type { ChartAnnotations, ChartLine, DecisionMark } from "./chart-settings";
import { useHeightBesideSlopes } from "./curve-card-heights";
import { curveChartMeasures, curveDateAxis } from "./curve-chart-measures";
import { EmptyPlot } from "./empty-plot";
import { MAIN_LINE_WIDTH, rateLineStyle } from "./rate-line-styles";
import { RateText } from "./rate-text";

const DATE_AXIS = curveDateAxis(43);
/** A longer history has more to show, so its chart is taller. */
const USUAL_HEIGHT = [260] as const;
const LONG_HISTORY_HEIGHT = [300] as const;

type SlopeRowProps = {
  /** The card with the table of slopes, whose height the chart follows. */
  slopesCard: ReactNode;
  summary: ReactNode;
  history: DailyValues;
  isLongHistory: boolean;
  decisions: DecisionMark[];
  /** Which decisions are not known, or an empty text. */
  decisionNote: string;
  emptyReason: string | null;
};

/** A day without a value is a gap in the line, which the chart draws where a value is not a number. */
export function dailyPoints({ days, values }: DailyValues): Point[] {
  return days.map((day, index) => [day, values[index] ?? NaN]);
}

/** The table of slopes beside the history of the chosen one, with the decisions of the Copom at its foot. */
export function SlopeRow({ slopesCard, summary, history, isLongHistory, decisions, decisionNote, emptyReason }: SlopeRowProps) {
  const row = useRef<HTMLDivElement>(null);
  const height = useHeightBesideSlopes(row, isLongHistory ? LONG_HISTORY_HEIGHT : USUAL_HEIGHT);
  const lines = useMemo(
    (): ChartLine[] => [{ key: "slope", name: "Inclinação", unit: "basis_points", points: dailyPoints(history), ...rateLineStyle(0, MAIN_LINE_WIDTH).line, sharp: true, hideEndDot: true }],
    [history],
  );
  const annotations = useMemo((): ChartAnnotations => ({ endLabels: { placement: "none" }, shadeBelowZero: true, decisions: { marks: decisions, below: 2 } }), [decisions]);
  const measures = useMemo(() => curveChartMeasures(height, { top: 15, right: 12, bottom: 55, left: 46 }), [height]);
  const hasValues = history.values.some((value) => value !== null);
  return (
    <div className="curve-more slope-layout" ref={row}>
      {slopesCard}
      <section className="card">
        <h2>Histórico da inclinação</h2>
        {summary}
        {hasValues ? (
          <Chart title="Inclinação por dia" lines={lines} annotations={annotations} measures={measures} dateAxis={DATE_AXIS} legend={false} minusSign />
        ) : (
          <EmptyPlot reason={emptyReason} />
        )}
        {hasValues && (decisions.length > 0 || !decisionNote) && (
          <DecisionKey>
            <span className="inversion-key" aria-hidden="true" />
            curva invertida.{" "}
          </DecisionKey>
        )}
        {hasValues && decisionNote && (
          <p className="meta">
            <RateText>{decisionNote}</RateText>
          </p>
        )}
      </section>
    </div>
  );
}
