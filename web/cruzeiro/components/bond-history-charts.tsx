"use client";

import { decodeBondHistory, type EncodedBondHistory } from "../domain/treasury-bond-history";
import { decodeDecisionMarks, type EncodedDecisionMarks } from "../domain/copom-decisions";
import { useMemo, useRef, useState, type ReactNode } from "react";
import { dailyPoints, hasValues } from "../domain/rate-history";
import type { HistoryWindow } from "../domain/treasury-bond-history";
import { PRICE_PLOT_HEIGHT, usePricePlotHeight } from "./bond-card-heights";
import { BOND_LINE_STYLES } from "./bond-line-styles";
import { Chart, DecisionKey } from "./chart";
import type { ChartAnnotations, ChartLine, TooltipLine } from "./chart-settings";
import { createSharedMarker } from "./chart-shared-marker";
import { RATE_DATE_AXIS, rateChartMeasures } from "./rate-chart-measures";
import { RateText } from "./rate-text";

/** The room for the names of the compared bonds, right of the plot. */
const NAMES_GUTTER = 124;
const PLAIN_GUTTER = 18;

type BondHistoryChartsProps = {
  /** The chosen bond first, then those compared with it. */
  names: string[];
  history: EncodedBondHistory;
  decisions: EncodedDecisionMarks;
  /** Which decisions are not known, or an empty text. A period without any decision is told apart from one without data by this note. */
  decisionNote: string;
  rateHeader: ReactNode;
  priceHeader: ReactNode;
  priceNote: string;
};

/** One line for each bond whose history could be read, in the style of its place among all of them. */
function rateLines(names: string[], { days, rates }: HistoryWindow): ChartLine[] {
  return rates.flatMap((values, index): ChartLine[] => {
    if (!values) return [];
    return [{ key: `bond_${index}`, name: names[index], unit: "percent", points: dailyPoints({ days, values }), ...BOND_LINE_STYLES[index].line, sharp: true, hideEndDot: true }];
  });
}

function priceLines({ days, prices }: HistoryWindow): ChartLine[] {
  return [{ key: "bond_price", name: "Preço de venda", unit: "brl", points: dailyPoints({ days, values: prices }), ...BOND_LINE_STYLES[0].line, sharp: true, hideEndDot: true }];
}

/** Both charts read the rate of every bond and the price of the chosen one, which comes right after its rate. */
function readings(rates: ChartLine[], [price]: ChartLine[]): TooltipLine[] {
  const [chosen, ...others] = rates.map(({ name, unit, points, color, dash, width }): TooltipLine => ({ name, unit, points, color, dash, width }));
  return [chosen, { name: price.name, unit: price.unit, points: price.points }, ...others];
}

/** The rate and the price in two charts that read the same date together. */
export function BondHistoryCharts({ names, history: encodedHistory, decisions: encodedDecisions, decisionNote, rateHeader, priceHeader, priceNote }: BondHistoryChartsProps) {
  const decisions = useMemo(() => decodeDecisionMarks(encodedDecisions), [encodedDecisions]);
  const history = useMemo(() => decodeBondHistory(encodedHistory), [encodedHistory]);
  const rateCard = useRef<HTMLElement>(null);
  const priceCard = useRef<HTMLElement>(null);
  const [sharedMarker] = useState(createSharedMarker);
  const priceHeight = usePricePlotHeight(rateCard, priceCard);
  const pricePlotHeight = priceHeight ?? PRICE_PLOT_HEIGHT;
  const isComparing = names.length > 1;
  const chart = useMemo(() => {
    const rates = rateLines(names, history);
    const prices = priceLines(history);
    const { days } = history;
    const dateDomain: [string, string] = [days[0], days[days.length - 1]];
    return { rates, prices, dateDomain, tooltipLines: readings(rates, prices) };
  }, [names, history]);
  const rateAnnotations = useMemo(
    (): ChartAnnotations => ({ endLabels: { placement: isComparing ? "column" : "none" }, decisions: { marks: decisions, below: 30, detailFirst: true }, tooltipLines: chart.tooltipLines }),
    [isComparing, decisions, chart],
  );
  const priceAnnotations = useMemo((): ChartAnnotations => ({ endLabels: { placement: "none" }, toldDecisions: decisions, tooltipLines: chart.tooltipLines }), [decisions, chart]);
  const rateMeasures = useMemo(
    () => ({ ...rateChartMeasures(isComparing ? 420 : 340, { top: 20, right: isComparing ? NAMES_GUTTER : PLAIN_GUTTER, bottom: 74, left: 54 }), lastLineOnTop: true }),
    [isComparing],
  );
  const priceMeasures = useMemo(() => rateChartMeasures(pricePlotHeight, { top: 20, right: PLAIN_GUTTER, bottom: 36, left: 76 }), [pricePlotHeight]);
  const shared = { dateDomain: chart.dateDomain, dateAxis: RATE_DATE_AXIS, sharedMarker, legend: false, minusSign: true };
  const hasRates = history.rates.some((values) => values !== null && hasValues(values));
  const missing = <div className="plot">sem dado: não há cotação no período.</div>;
  return (
    <div className="title-histories">
      <section className="card" ref={rateCard}>
        {rateHeader}
        {hasRates ? <Chart title="Taxa de venda por dia" lines={chart.rates} annotations={rateAnnotations} measures={rateMeasures} {...shared} /> : missing}
        <p className="meta">Taxa de venda em % ao ano cotada em cada dia; não é rendimento passado. Espaços na linha são dias sem cotação.</p>
        {hasRates && (decisions.length > 0 || !decisionNote) && <DecisionKey />}
        {hasRates && decisionNote && (
          <p className="meta">
            <RateText>{decisionNote}</RateText>
          </p>
        )}
      </section>
      <section className="card" ref={priceCard} data-unmeasured={priceHeight === null || undefined}>
        {priceHeader}
        {hasValues(history.prices) ? <Chart title="Preço de venda por dia" lines={chart.prices} annotations={priceAnnotations} measures={priceMeasures} {...shared} /> : missing}
        <p className="meta" id="price-note">
          {priceNote}
        </p>
      </section>
    </div>
  );
}

// Send table values across the browser boundary instead of every rendered cell.
// Import from here, not from the file itself.
export { ComparedBonds } from "./bond-comparison";
export { HistorySummary } from "./history-summary";
