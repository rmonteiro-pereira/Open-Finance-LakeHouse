"use client";

import { decodeHistory, type EncodedHistory } from "../domain/history-days";
import { useMemo, type ReactNode } from "react";
import { decodeDecisionMarks, type EncodedDecisionMarks } from "../domain/copom-decisions";
import { FORECAST_NAMES } from "../domain/copom-query";
import type { MeetingHistory } from "../domain/meeting-history";
import { dailyPoints, hasValues } from "../domain/rate-history";
import { Chart, DecisionKey } from "./chart";
import type { ChartAnnotations, ChartLine, ChartMeasures, DecisionMark, RangePoint } from "./chart-settings";
import { COPOM_DATE_AXIS } from "./copom-chart-measures";
import { LineLegend } from "./line-legend";
import { LineSwatch } from "./line-swatch";
import { rateChartMeasures } from "./rate-chart-measures";
import { RateText } from "./rate-text";
import { FocusBandSample } from "./selic-path-card";
import { SELIC_LINE_STYLES } from "./selic-line-styles";

/** The height beside the table of past decisions, and where the two cards stand one above the other. */
export const HISTORY_PLOT_HEIGHTS = { wide: 300, stacked: 350 };

export const MEETING_LEGEND = [
  { name: FORECAST_NAMES.focus, sample: <LineSwatch {...SELIC_LINE_STYLES.focus.swatch} /> },
  { name: FORECAST_NAMES.di, sample: <LineSwatch {...SELIC_LINE_STYLES.di.swatch} /> },
  { name: "Faixa do Focus", sample: <FocusBandSample /> },
];

const MEASURES: ChartMeasures = {
  ...rateChartMeasures(HISTORY_PLOT_HEIGHTS.wide, { top: 24, right: 112, bottom: 80, left: 54 }),
  mediumHeight: HISTORY_PLOT_HEIGHTS.stacked,
  lastLineOnTop: true,
};
const PHONE_MEASURES = { height: HISTORY_PLOT_HEIGHTS.stacked, margins: { right: 94 } };

function historyLines({ days, median, di }: MeetingHistory): ChartLine[] {
  const shared = { unit: "percent", sharp: true, hideEndDot: true };
  return [
    { key: "focus", name: FORECAST_NAMES.focus, points: dailyPoints({ days, values: median }), ...SELIC_LINE_STYLES.focus.line, ...shared },
    { key: "di", name: FORECAST_NAMES.di, points: dailyPoints({ days, values: di }), ...SELIC_LINE_STYLES.di.line, ...shared },
  ];
}

function HistoryChart({ history, decisions }: { history: MeetingHistory; decisions: DecisionMark[] }) {
  const lines = useMemo(() => historyLines(history), [history]);
  const annotations = useMemo((): ChartAnnotations => {
    const { days, median, di, lowest, highest } = history;
    // The names stand in a column only when both lines reach the last day. Otherwise each stays beside the end of its own.
    const endTogether = median.at(-1) !== null && di.at(-1) !== null;
    const points = days.map((day, index): RangePoint => [day, lowest[index] ?? NaN, highest[index] ?? NaN]);
    return { endLabels: { placement: endTogether ? "column" : "atEnds" }, valueRange: { points }, decisions: { marks: decisions, below: 29 }, nameMissingValues: true };
  }, [history, decisions]);
  return <Chart title="Previsão por dia" lines={lines} annotations={annotations} measures={MEASURES} phoneMeasures={PHONE_MEASURES} dateAxis={COPOM_DATE_AXIS} legend={false} minusSign />;
}

type MeetingHistoryCardProps = {
  /** The choice of the meeting and the numbers of its history. */
  header: ReactNode;
  history: EncodedHistory<MeetingHistory>;
  note: string;
  decisions: EncodedDecisionMarks;
  /** Which decisions are not known, or an empty text. */
  decisionNote: string;
};

/** What Focus and DI expected of one meeting over time. */
export function MeetingHistoryCard({ header, history: encodedHistory, note, decisions: encodedDecisions, decisionNote }: MeetingHistoryCardProps) {
  const history = useMemo(() => decodeHistory<MeetingHistory>(encodedHistory), [encodedHistory]);
  const decisions = useMemo(() => decodeDecisionMarks(encodedDecisions), [encodedDecisions]);
  const isDrawn = hasValues(history.median) || hasValues(history.di);
  return (
    <section className="card">
      <h2>História de uma reunião</h2>
      {header}
      <div className="legend">
        <LineLegend entries={MEETING_LEGEND} />
      </div>
      <p className="meta">
        <RateText>{note}</RateText>
      </p>
      {isDrawn ? <HistoryChart history={history} decisions={decisions} /> : <div className="plot">sem dado: não há valores desta reunião no período escolhido.</div>}
      {isDrawn && (decisions.length > 0 || !decisionNote) && <DecisionKey />}
      {isDrawn && decisionNote && (
        <p className="meta">
          <RateText>{decisionNote}</RateText>
        </p>
      )}
    </section>
  );
}
