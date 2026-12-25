"use client";

import { decodeCurveHistory, type EncodedCurveHistory } from "../domain/curve-history";

import { useMemo, useRef, type ReactNode } from "react";
import type { DailyRates } from "../domain/curve-history";
import { stepPoints, type ForwardStep } from "../domain/forward-steps";
import { contractsNote } from "../domain/futures-contracts";
import { rateText, shortDateLabel } from "../domain/numbers";
import { CURVE_NAMES, type CurveName } from "../domain/rate-curve";
import { dailyPoints, hasValues } from "../domain/rate-history";
import { Chart } from "./chart";
import type { ChartAnnotations, ChartLine, SiteColor } from "./chart-settings";
import { useHistoryPlotHeights } from "./curve-card-heights";
import { curveChartMeasures, curveDateAxis } from "./curve-chart-measures";
import { EmptyPlot } from "./empty-plot";
import { LineLegend, type LegendEntry } from "./line-legend";
import { LineSwatch } from "./line-swatch";
import { MAIN_LINE_WIDTH, rateLineStyle } from "./rate-line-styles";
import { CurveText } from "./rate-text";

const DATE_AXIS = curveDateAxis(22);

/** The three lines of the forward rates, in the order of their legend. */
const FORWARD_LINES = {
  chosen: { color: "--d-c1", dash: "", width: MAIN_LINE_WIDTH },
  earlier: { color: "--d-neutral", dash: "8 4", width: 1.75 },
  target: { color: "--d-text", dash: "1 4", width: 1 },
};
const FORWARD_ANNOTATIONS: ChartAnnotations = { endLabels: { placement: "none" }, stepValues: { line: "chosen", reference: "target" } };
/** The forward rates need more height on a phone. */
export const PHONE_FORWARD_HEIGHT = 340;
const PHONE_FORWARD_MEASURES = { height: PHONE_FORWARD_HEIGHT };

/** The history of one bond or contract. */
export type MaturityHistory = DailyRates & { name: string; curve: CurveName };
/** The forward rates of the day and of an earlier one, and the Selic target in force. */
export type ForwardRates = { day: string; steps: ForwardStep[]; earlierDay?: string; earlierSteps: ForwardStep[]; selicTarget: number | null };

function MaturityChart({ history, height, emptyReason }: { history: MaturityHistory; height: number; emptyReason: string | null }) {
  const lines = useMemo((): ChartLine[] => {
    // The history has the colour of its curve and a plain line, because it is alone in its chart.
    const { color } = rateLineStyle(CURVE_NAMES.indexOf(history.curve), MAIN_LINE_WIDTH).line;
    return [{ key: "maturity", name: history.name, unit: "percent", points: dailyPoints(history), color, width: MAIN_LINE_WIDTH, sharp: true, hideEndDot: true }];
  }, [history]);
  const annotations = useMemo((): ChartAnnotations => {
    const { curve, days, contracts } = history;
    const contractsByDay = new Map(days.map((day, index) => [day, contracts?.[index]]));
    const tooltipLines = lines.map((line) => ({ ...line, noteAt: (day: string) => contractsNote(curve, contractsByDay.get(day)) }));
    return { endLabels: { placement: "none" }, tooltipLines };
  }, [history, lines]);
  const measures = useMemo(() => curveChartMeasures(height, { top: 15, right: 12, bottom: 30, left: 52 }), [height]);
  if (!hasValues(history.values)) return <EmptyPlot reason={emptyReason} />;
  return <Chart title="Taxa do vencimento por dia" lines={lines} annotations={annotations} measures={measures} dateAxis={DATE_AXIS} legend={false} minusSign />;
}

function forwardLine(key: keyof typeof FORWARD_LINES, name: string, points: ChartLine["points"]): ChartLine {
  const { color, dash, width } = FORWARD_LINES[key];
  return { key, name, unit: "percent", points, stepped: true, color: `var(${color})` as SiteColor, dash, width, sharp: true, hideEndDot: true };
}

function ForwardChart({ forwards, height }: { forwards: ForwardRates; height: number }) {
  const { day, steps, earlierSteps, selicTarget } = forwards;
  const lines = useMemo(() => {
    const drawn = [forwardLine("chosen", shortDateLabel(day), stepPoints(steps))];
    if (earlierSteps.length) drawn.push(forwardLine("earlier", "Data de comparação", stepPoints(earlierSteps)));
    if (selicTarget !== null) {
      const lastDay = steps[steps.length - 1].end;
      drawn.push(
        forwardLine("target", "Selic meta", [
          [day, selicTarget],
          [lastDay, selicTarget],
        ]),
      );
    }
    return drawn;
  }, [day, steps, earlierSteps, selicTarget]);
  const measures = useMemo(() => ({ ...curveChartMeasures(height, { top: 30, right: 14, bottom: 35, left: 54 }), pointerTop: 20 }), [height]);
  return <Chart title="Juros a termo" lines={lines} annotations={FORWARD_ANNOTATIONS} measures={measures} phoneMeasures={PHONE_FORWARD_MEASURES} dateAxis={DATE_AXIS} legend={false} minusSign />;
}

function ForwardLegend({ day, earlierDay, earlierSteps, selicTarget }: ForwardRates) {
  const entries: LegendEntry[] = [{ name: shortDateLabel(day), sample: <LineSwatch {...FORWARD_LINES.chosen} /> }];
  if (earlierDay && earlierSteps.length > 0) entries.push({ name: shortDateLabel(earlierDay), sample: <LineSwatch {...FORWARD_LINES.earlier} /> });
  if (selicTarget !== null) entries.push({ name: `Selic meta ${rateText(selicTarget)}`, sample: <LineSwatch {...FORWARD_LINES.target} /> });
  return (
    <div id="forward-legend" className="legend">
      <LineLegend entries={entries} Text={CurveText} />
    </div>
  );
}

type HistoriesRowProps = {
  /** The title, the choices and the numbers above the history of one maturity. */
  historyHeader: ReactNode;
  history: EncodedCurveHistory<MaturityHistory>;
  emptyReason: string | null;
  forwardCaption: string;
  forwards: ForwardRates;
  /** The Selic target in words. */
  selicNote: ReactNode;
};

/** The history of one maturity beside the forward rates of the day. The cards end together. */
export function HistoriesRow({ historyHeader, history: encodedHistory, emptyReason, forwardCaption, forwards, selicNote }: HistoriesRowProps) {
  const history = useMemo(() => decodeCurveHistory<MaturityHistory>(encodedHistory), [encodedHistory]);
  const row = useRef<HTMLDivElement>(null);
  const {
    heights: [historyHeight, forwardHeight],
    isMeasured,
  } = useHistoryPlotHeights(row);
  return (
    <div className="curve-more" ref={row} data-unmeasured={!isMeasured || undefined}>
      <section className="card">
        {historyHeader}
        <MaturityChart history={history} height={historyHeight} emptyReason={emptyReason} />
        <p className="meta">Taxa cotada neste vencimento ao longo do tempo; não é rendimento passado. Dias sem dado deixam um espaço na linha.</p>
      </section>
      <section className="card">
        <h2>Juros a termo</h2>
        <p className="meta">{forwardCaption}</p>
        {forwards.steps.length ? (
          <>
            <ForwardLegend {...forwards} />
            <ForwardChart forwards={forwards} height={forwardHeight} />
          </>
        ) : (
          <div className="plot">Sem dado de juros a termo neste dia.</div>
        )}
        <p className="meta">{selicNote}</p>
      </section>
    </div>
  );
}
