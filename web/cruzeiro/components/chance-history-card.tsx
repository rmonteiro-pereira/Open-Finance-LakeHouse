"use client";

import { decodeHistory, type EncodedHistory } from "../domain/history-days";

import { useMemo } from "react";
import { meetingName, type CopomMeeting } from "../domain/copom-day";
import type { ChanceHistory } from "../domain/meeting-history";
import { dailyPoints, hasValues } from "../domain/rate-history";
import { Chart } from "./chart";
import type { ChartAnnotations, ChartLine, ChartMeasures } from "./chart-settings";
import { COPOM_DATE_AXIS } from "./copom-chart-measures";
import { LineLegend } from "./line-legend";
import { LineSwatch } from "./line-swatch";
import { rateChartMeasures } from "./rate-chart-measures";
import { MAIN_LINE_WIDTH, rateLineStyle } from "./rate-line-styles";
import { RateOptions } from "./rate-options";
import { RateText } from "./rate-text";

export const CHANCE_HISTORY_NOTE = "Cortar, manter e subir: soma dos preços de referência de cada grupo; dias sem opções interrompem as linhas.";
/** The height of the chart, which is the same in every window. */
export const CHANCE_PLOT_HEIGHT = 300;

const GROUPS = [
  { key: "cut", name: "Cortar", style: rateLineStyle(0, MAIN_LINE_WIDTH) },
  { key: "keep", name: "Manter", style: rateLineStyle(1, MAIN_LINE_WIDTH) },
  { key: "hike", name: "Subir", style: rateLineStyle(2, MAIN_LINE_WIDTH) },
] as const;

export const CHANCE_LEGEND = GROUPS.map(({ name, style }) => ({ name, sample: <LineSwatch {...style.swatch} /> }));

const MEASURES: ChartMeasures = { ...rateChartMeasures(CHANCE_PLOT_HEIGHT, { top: 24, right: 112, bottom: 42, left: 54 }), scaleValues: [0, 100], lastLineOnTop: true };
const PHONE_MEASURES = { margins: { right: 94 } };
const ANNOTATIONS: ChartAnnotations = { endLabels: { placement: "atEnds" }, nameMissingValues: true };

function ChanceChart({ history }: { history: ChanceHistory }) {
  const lines = useMemo(
    () =>
      GROUPS.map(
        ({ key, name, style }): ChartLine => ({
          key,
          name,
          unit: "percent",
          valueDigits: 1,
          points: dailyPoints({ days: history.days, values: history[key] }),
          ...style.line,
          sharp: true,
          hideEndDot: true,
        }),
      ),
    [history],
  );
  return <Chart title="Chance por dia" lines={lines} annotations={ANNOTATIONS} measures={MEASURES} phoneMeasures={PHONE_MEASURES} dateAxis={COPOM_DATE_AXIS} legend={false} minusSign />;
}

type ChanceHistoryCardProps = {
  chosen: CopomMeeting;
  /** The meetings to choose from. Empty on a day without options. */
  meetings: CopomMeeting[];
  history: EncodedHistory<ChanceHistory>;
  /** Why the days could not be read, or null. */
  missingReason: string | null;
};

/** How the chances of one meeting moved from day to day. */
export function ChanceHistoryCard({ chosen, meetings, history: encodedHistory, missingReason }: ChanceHistoryCardProps) {
  const history = useMemo(() => decodeHistory<ChanceHistory>(encodedHistory), [encodedHistory]);
  const isDrawn = GROUPS.some(({ key }) => hasValues(history[key]));
  return (
    <section className="card">
      <div className="copom-heading">
        <h2>
          <RateText>{`Como a chance mudou · ${meetingName(chosen)}`}</RateText>
        </h2>
        {meetings.length > 0 && (
          <RateOptions id="chance-meetings" field="chance" label="Reunião das chances" value={chosen.key} options={meetings.map((meeting) => [meeting.key, meetingName(meeting)] as const)} />
        )}
      </div>
      <p className="meta">{CHANCE_HISTORY_NOTE}</p>
      <div className="legend">
        <LineLegend entries={CHANCE_LEGEND} />
      </div>
      {isDrawn ? <ChanceChart history={history} /> : <div className="plot">{missingReason ?? "sem dado: não há valores desta reunião no período escolhido."}</div>}
    </section>
  );
}
