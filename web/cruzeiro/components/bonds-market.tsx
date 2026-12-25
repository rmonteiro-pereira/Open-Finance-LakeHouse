"use client";

import { useCallback, useEffect, useMemo, useRef, useState, type ReactNode } from "react";
import { dateLabel, number, priceText, rateText, signedPoints } from "../domain/numbers";
import { field } from "../domain/query";
import type { BondChange } from "../domain/treasury-changes";
import { Chart } from "./chart";
import type { ChartAnnotations, ChartDot, ChartLine, ChartMeasures } from "./chart-settings";
import { LEAST_MATURITY_PLOT_HEIGHT, STACKED_MATURITY_PLOT_HEIGHT, useHeightBesideTable } from "./bond-card-heights";
import { RATE_DATE_AXIS, rateChartMeasures } from "./rate-chart-measures";
import { RateText } from "./rate-text";
import { useUrlField } from "./url-controls";

const PHONE_MEASURES = { height: STACKED_MATURITY_PLOT_HEIGHT };

/** Choose a bond in the address. The bond that was asked for last needs no other request. */
function useBondChoice(): (key: string) => void {
  const update = useUrlField();
  return (key) => update("bond", (requested) => (field(requested, "bond") === key ? null : key));
}

function maturityDot({ key, name, maturity, hasCoupon, rate, buyRate, price, earlierRate }: BondChange): ChartDot[] {
  if (rate === null) return [];
  const details = [`Vencimento: ${dateLabel(maturity)}`, `Venda: ${rateText(rate)} · Compra: ${rateText(buyRate)}`, `Preço: ${priceText(price)}`];
  return [{ key, date: maturity, value: rate, name, hollow: hasCoupon, earlier: earlierRate ?? undefined, details }];
}

function KeyMark({ text, children }: { text: string; children: ReactNode }) {
  return (
    <span>
      <svg width="20" height="20" aria-hidden="true">
        {children}
      </svg>
      <RateText>{text}</RateText>
    </span>
  );
}

function MaturityKey({ earlierDay }: { earlierDay?: string }) {
  return (
    <div id="maturity-key" className="meta maturity-key">
      <KeyMark text="Paga no vencimento">
        <circle cx="10" cy="9" r="4.5" fill="var(--d-c1)" stroke="var(--d-c1)" strokeWidth="2" />
      </KeyMark>
      <KeyMark text="Juros semestrais">
        <circle cx="10" cy="9" r="4.5" fill="var(--d-surface)" stroke="var(--d-c1)" strokeWidth="2" />
      </KeyMark>
      <KeyMark text={earlierDay ? dateLabel(earlierDay) : "Comparação sem dado"}>
        <path d="M10 17V3M6 3H14" fill="none" stroke="var(--d-strong)" strokeWidth="1.5" />
      </KeyMark>
    </div>
  );
}

type MaturityCardProps = {
  bonds: BondChange[];
  chosenKey?: string;
  earlierDay?: string;
  onPoint: (key: string | null) => void;
  onChoose: (key: string) => void;
};

/** One dot per bond at its maturity, joined to its rate on the earlier day. The card of the table comes right after it. */
function MaturityCard({ bonds, chosenKey, earlierDay, onPoint, onChoose }: MaturityCardProps) {
  const card = useRef<HTMLElement>(null);
  const height = useHeightBesideTable(card);
  const plotHeight = height ?? LEAST_MATURITY_PLOT_HEIGHT;
  const lines = useMemo((): ChartLine[] => {
    const dots = bonds.flatMap(maturityDot);
    return [{ key: "bond_maturities", name: "Taxas por vencimento", unit: "percent", points: [], hideStroke: true, hideEndDot: true, dots }];
  }, [bonds]);
  const annotations = useMemo((): ChartAnnotations => ({ dotSpacing: 14, chosenDot: chosenKey, endLabels: { placement: "chosenDot" } }), [chosenKey]);
  const measures = useMemo((): ChartMeasures => ({ ...rateChartMeasures(plotHeight, { top: 38, right: 20, bottom: 48, left: 46 }), mediumHeight: STACKED_MATURITY_PLOT_HEIGHT }), [plotHeight]);
  return (
    <section className="card" id="maturity-card" ref={card} data-unmeasured={height === null || undefined}>
      <h2>Taxa por vencimento</h2>
      <MaturityKey earlierDay={earlierDay} />
      <div id="maturity-plot">
        <Chart
          title="Taxa por vencimento"
          lines={lines}
          annotations={annotations}
          measures={measures}
          phoneMeasures={PHONE_MEASURES}
          dateAxis={RATE_DATE_AXIS}
          minusSign
          onChooseDot={onChoose}
          onPointDot={onPoint}
        />
      </div>
      <p className="meta">Taxas de venda em % ao ano. Escolha um ponto ou uma linha da tabela.</p>
    </section>
  );
}

function BondCells({ bond }: { bond: BondChange }) {
  if (!bond.isQuoted) return <td colSpan={3}>sem cotação</td>;
  return (
    <>
      <td>{rateText(bond.buyRate)}</td>
      <td>
        {rateText(bond.rate)}
        <small>{bond.change === null ? "sem dado" : signedPoints(bond.change)}</small>
      </td>
      <td>{number(bond.price)}</td>
    </>
  );
}

type RateTableProps = { bonds: BondChange[]; chosenKey?: string; pointedKey: string | null; onChoose: (key: string) => void };

/** The bonds of one type. The whole row chooses its bond, through the button of its name. */
function RateTable({ bonds, chosenKey, pointedKey, onChoose }: RateTableProps) {
  return (
    <table className="title-grid grid" aria-labelledby="title-table-heading">
      <caption>
        <RateText>Taxas em % ao ano. Variação da venda em pontos-base.</RateText>
      </caption>
      <thead>
        <tr>
          <th scope="col">Título / vencimento</th>
          <th scope="col">Compra</th>
          <th scope="col">
            Venda<small>Variação</small>
          </th>
          <th scope="col">
            Preço de venda <br />
            R$
          </th>
        </tr>
      </thead>
      <tbody>
        {bonds.map((bond) => (
          <tr key={bond.key} data-bond={bond.key} data-selected={bond.key === chosenKey || undefined} className={bond.key === pointedKey ? "pointed" : undefined}>
            <td role="rowheader">
              <button type="button" aria-pressed={bond.key === chosenKey} onClick={() => onChoose(bond.key)}>
                {bond.name}
              </button>
              <small>
                <RateText>{dateLabel(bond.maturity)}</RateText>
              </small>
            </td>
            <BondCells bond={bond} />
          </tr>
        ))}
      </tbody>
    </table>
  );
}

type BondsMarketProps = {
  bonds: BondChange[];
  chosenKey?: string;
  earlierDay?: string;
  /** Why some values are missing, or an empty text. */
  reasons: string;
};

/** The chart by maturity beside the table of the same bonds. Pointing at a dot lights its row. A type with a single bond has only the table. */
export function BondsMarket({ bonds, chosenKey, earlierDay, reasons }: BondsMarketProps) {
  const [pointedKey, setPointedKey] = useState<string | null>(null);
  const chooseBond = useBondChoice();
  // The chart is drawn again when its action changes, so it keeps one that calls the newest.
  const newestChoice = useRef(chooseBond);
  useEffect(() => {
    newestChoice.current = chooseBond;
  });
  const choose = useCallback((key: string) => newestChoice.current(key), []);
  const quoted = useMemo(() => bonds.filter((bond) => bond.isQuoted), [bonds]);
  const hasChart = quoted.length > 1;
  return (
    <div className={hasChart ? "title-market" : "title-market single"}>
      {hasChart && <MaturityCard bonds={quoted} chosenKey={chosenKey} earlierDay={earlierDay} onPoint={setPointedKey} onChoose={choose} />}
      <section className="card" id="title-table-card">
        <h2 id="title-table-heading">Quanto paga cada título</h2>
        <div id="title-table">
          {bonds.length ? <RateTable bonds={bonds} chosenKey={chosenKey} pointedKey={pointedKey} onChoose={choose} /> : <p className="meta">Sem dado: nenhum título deste tipo neste dia.</p>}
        </div>
        <p className="meta" id="missing-reasons">
          {reasons && <RateText>{reasons}</RateText>}
        </p>
      </section>
    </div>
  );
}

// Send table values across the browser boundary instead of every rendered cell.
// Import from here, not from the file itself.
export { BondSheet } from "./bond-sheet";
export { CalculationNotes } from "./calculation-notes";
