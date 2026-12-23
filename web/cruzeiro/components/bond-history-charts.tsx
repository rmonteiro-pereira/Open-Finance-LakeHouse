"use client";

import { useMemo, useRef, useState, type ReactNode } from "react";
import type { Point } from "../domain/numbers";
import type { HistoryWindow } from "../domain/treasury-bond-history";
import { usePricePlotHeight } from "./bond-card-heights";
import { BOND_LINE_STYLES } from "./bond-line-styles";
import { Chart, DecisionKey } from "./chart";
import type { ChartAnnotations, ChartLine, ChartMeasures, DecisionMark, SpacedDates, TooltipLine } from "./chart-settings";
import { createSharedMarker } from "./chart-shared-marker";

const HISTORY_AXIS: SpacedDates = { kind: "spaced", size: 10, below: 22, spacing: 62, endSpace: 28 };
/** The room for the names of the compared bonds, right of the plot. */
const NAMES_GUTTER = 124;
const PLAIN_GUTTER = 18;

type BondHistoryChartsProps = {
  /** The chosen bond first, then those compared with it. */
  names: string[];
  history: HistoryWindow;
  decisions: DecisionMark[];
  rateHeader: ReactNode;
  priceHeader: ReactNode;
  priceNote: string;
};

/** A day without a quote is a gap in the line, which the chart draws where a value is not a number. */
function pointsOf(days: string[], values: (number | null)[]): Point[] {
  return days.map((day, index) => [day, values[index] ?? NaN]);
}

function hasValues(values: (number | null)[]): boolean {
  return values.some((value) => value !== null);
}

function rateLines(names: string[], { days, rates }: HistoryWindow): ChartLine[] {
  return names.map((name, index) => ({ key: `bond_${index}`, name, unit: "percent", points: pointsOf(days, rates[index]), ...BOND_LINE_STYLES[index].line, sharp: true, hideEndDot: true }));
}

function priceLines({ days, prices }: HistoryWindow): ChartLine[] {
  return [{ key: "bond_price", name: "Preço de venda", unit: "brl", points: pointsOf(days, prices), ...BOND_LINE_STYLES[0].line, sharp: true, hideEndDot: true }];
}

/** Both charts read the rate of every bond and the price of the chosen one, which comes right after its rate. */
function readings(rates: ChartLine[], [price]: ChartLine[]): TooltipLine[] {
  const [chosen, ...others] = rates.map(({ name, unit, points, color, dash, width }): TooltipLine => ({ name, unit, points, color, dash, width }));
  return [chosen, { name: price.name, unit: price.unit, points: price.points }, ...others];
}

function historyMeasures(height: number, margins: ChartMeasures["margins"]): ChartMeasures {
  return { height, margins: { top: 20, ...margins }, scale: "snug", gridColor: "var(--d-border)", valueText: { size: 10, gap: 9 } };
}

/** The rate and the price in two charts that read the same date together. */
export function BondHistoryCharts({ names, history, decisions, rateHeader, priceHeader, priceNote }: BondHistoryChartsProps) {
  const rateCard = useRef<HTMLElement>(null);
  const priceCard = useRef<HTMLElement>(null);
  const [sharedMarker] = useState(createSharedMarker);
  const priceHeight = usePricePlotHeight(rateCard, priceCard);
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
  const priceAnnotations = useMemo((): ChartAnnotations => ({ endLabels: { placement: "none" }, tooltipLines: chart.tooltipLines }), [chart]);
  const rateMeasures = useMemo(() => historyMeasures(isComparing ? 420 : 340, { right: isComparing ? NAMES_GUTTER : PLAIN_GUTTER, bottom: 74, left: 54 }), [isComparing]);
  const priceMeasures = useMemo(() => historyMeasures(priceHeight, { right: PLAIN_GUTTER, bottom: 36, left: 76 }), [priceHeight]);
  const shared = { dateDomain: chart.dateDomain, dateAxis: HISTORY_AXIS, sharedMarker, legend: false, minusSign: true };
  const hasRates = history.rates.some(hasValues);
  const missing = <div className="plot">sem dado: não há cotação no período.</div>;
  return (
    <div className="title-histories">
      <section className="card" ref={rateCard}>
        {rateHeader}
        {hasRates ? <Chart title="Taxa de venda por dia" lines={chart.rates} annotations={rateAnnotations} measures={rateMeasures} {...shared} /> : missing}
        <p className="meta">Taxa de venda em % ao ano cotada em cada dia; não é rendimento passado. Espaços na linha são dias sem cotação.</p>
        {hasRates && <DecisionKey />}
      </section>
      <section className="card" ref={priceCard}>
        {priceHeader}
        {hasValues(history.prices) ? <Chart title="Preço de venda por dia" lines={chart.prices} annotations={priceAnnotations} measures={priceMeasures} {...shared} /> : missing}
        <p className="meta" id="price-note">
          {priceNote}
        </p>
      </section>
    </div>
  );
}
