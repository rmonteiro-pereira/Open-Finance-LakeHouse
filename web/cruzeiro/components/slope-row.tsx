"use client";

import { decodeCurveHistory, type EncodedCurveHistory } from "../domain/curve-history";

import { decodeDecisionMarks, type EncodedDecisionMarks } from "../domain/copom-decisions";

import { useMemo, useRef, type ReactNode } from "react";
import { dailyPoints, hasValues, type DailyValues } from "../domain/rate-history";
import { Chart, DecisionKey } from "./chart";
import type { ChartAnnotations, ChartLine } from "./chart-settings";
import { useHeightBesideSlopes } from "./curve-card-heights";
import { curveChartMeasures, curveDateAxis } from "./curve-chart-measures";
import { EmptyPlot } from "./empty-plot";
import { MAIN_LINE_WIDTH, rateLineStyle } from "./rate-line-styles";
import { CurveText } from "./rate-text";

const DATE_AXIS = curveDateAxis(43);
/** The height until the table beside the chart is measured, and where the two cards stand one above the other. */
export const SLOPE_PLOT_HEIGHT = 260;
/** A longer history has more to show, so its chart is taller. */
const USUAL_HEIGHT = [SLOPE_PLOT_HEIGHT] as const;
const LONG_HISTORY_HEIGHT = [300] as const;

type SlopeRowProps = {
  /** The card with the table of slopes, whose height the chart follows. */
  slopesCard: ReactNode;
  summary: ReactNode;
  history: EncodedCurveHistory<DailyValues>;
  isLongHistory: boolean;
  decisions: EncodedDecisionMarks;
  /** Which decisions are not known, or an empty text. */
  decisionNote: string;
  emptyReason: string | null;
};

/** The table of slopes beside the history of the chosen one, with the decisions of the Copom at its foot. */
export function SlopeRow({ slopesCard, summary, history: encodedHistory, isLongHistory, decisions: encodedDecisions, decisionNote, emptyReason }: SlopeRowProps) {
  const decisions = useMemo(() => decodeDecisionMarks(encodedDecisions), [encodedDecisions]);
  const history = useMemo(() => decodeCurveHistory<DailyValues>(encodedHistory), [encodedHistory]);
  const row = useRef<HTMLDivElement>(null);
  const {
    heights: [height],
    isMeasured,
  } = useHeightBesideSlopes(row, isLongHistory ? LONG_HISTORY_HEIGHT : USUAL_HEIGHT);
  const lines = useMemo(
    (): ChartLine[] => [{ key: "slope", name: "Inclinação", unit: "basis_points", points: dailyPoints(history), ...rateLineStyle(0, MAIN_LINE_WIDTH).line, sharp: true, hideEndDot: true }],
    [history],
  );
  const annotations = useMemo((): ChartAnnotations => ({ endLabels: { placement: "none" }, shadeBelowZero: true, decisions: { marks: decisions, below: 2 } }), [decisions]);
  const measures = useMemo(() => curveChartMeasures(height, { top: 15, right: 12, bottom: 55, left: 46 }), [height]);
  const isDrawn = hasValues(history.values);
  return (
    <div className="curve-more slope-layout" ref={row} data-unmeasured={!isMeasured || undefined}>
      {slopesCard}
      <section className="card">
        <h2>Histórico da inclinação</h2>
        {summary}
        {isDrawn ? <Chart title="Inclinação por dia" lines={lines} annotations={annotations} measures={measures} dateAxis={DATE_AXIS} legend={false} minusSign /> : <EmptyPlot reason={emptyReason} />}
        {isDrawn && (decisions.length > 0 || !decisionNote) && <DecisionKey sample={<span className="inversion-key" aria-hidden="true" />} opening="curva invertida. " Text={CurveText} />}
        {isDrawn && decisionNote && (
          <p className="meta">
            <CurveText>{decisionNote}</CurveText>
          </p>
        )}
      </section>
    </div>
  );
}
