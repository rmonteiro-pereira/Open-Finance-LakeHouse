"use client";

import type { ReactNode } from "react";
import { basisPointChange, number, rateText, shortDateLabel, shortMonthLabel, signedPoints } from "../domain/numbers";
import type { CurvePoint } from "../domain/rate-curve";
import { RateText } from "./rate-text";

/** The same bonds or contracts on one of the days compared. */
export type DayPoints = { day: string; points: CurvePoint[] };

/*
 * On a narrow screen each row is laid out as a grid, and a browser may then stop treating the elements as a table.
 * The roles say it again for people who hear the page.
 */

/** With more days than this, the table has no room for the contracts traded. */
const MAX_DAYS_BESIDE_CONTRACTS = 3;

type DayCellProps = { point: CurvePoint; line: DayPoints; isMain: boolean; isAgainst: boolean };

/** The rate on one day and, on the earlier ones, how much it changed from then to the chosen day. */
function DayCell({ point, line, isMain, isAgainst }: DayCellProps) {
  const rate = line.points.find(({ key }) => key === point.key)?.rate ?? null;
  const change = isMain ? null : basisPointChange(point.rate, rate);
  return (
    <td role="cell" data-date={shortDateLabel(line.day)} data-chosen={isAgainst || undefined}>
      {rateText(rate)}
      {change !== null && <small>{signedPoints(change)}</small>}
    </td>
  );
}

type CurveDaysTableProps = {
  /** The chosen day first. */
  lines: DayPoints[];
  /** The day that the bars under the chart are measured against. */
  against?: string;
  onChooseAgainst: (day: string) => void;
  onChooseMaturity: (key: string) => void;
  /** Why some rates are missing, or an empty text. */
  note: string;
};

/** The rate of each maturity on every day compared. */
export function CurveDaysTable({ lines, against, onChooseAgainst, onChooseMaturity, note }: CurveDaysTableProps) {
  const [main, ...earlier] = lines;
  const showsContracts = lines.length <= MAX_DAYS_BESIDE_CONTRACTS && main.points.some(({ contracts }) => contracts !== null);
  const againstButton = (day: string): ReactNode => (
    <button type="button" aria-pressed={day === against} onClick={() => onChooseAgainst(day)}>
      {shortDateLabel(day)}
    </button>
  );
  return (
    <section className="card">
      <h2 id="table-title">Taxa e variação por vencimento</h2>
      <p id="table-caption" className="meta">
        <RateText>{`% ao ano. Abaixo da taxa, quanto o juro mudou daquela data até ${shortDateLabel(main.day)}, em pontos-base.`}</RateText>
      </p>
      <table id="curve-table" className="grid" data-mode="many" role="table" aria-labelledby="table-title" aria-describedby="table-caption">
        <thead role="rowgroup">
          <tr role="row">
            <th scope="col" role="columnheader">
              Vencimento
            </th>
            <th scope="col" role="columnheader">
              {shortDateLabel(main.day)}
            </th>
            {earlier.map(({ day }) => (
              <th key={day} scope="col" role="columnheader" data-chosen={day === against || undefined}>
                {againstButton(day)}
              </th>
            ))}
            {showsContracts && (
              <th scope="col" role="columnheader" className="traded">
                Negociados
              </th>
            )}
          </tr>
        </thead>
        <tbody role="rowgroup">
          {main.points.map((point) => (
            <tr key={point.key} role="row">
              <td role="rowheader">
                <button type="button" onClick={() => onChooseMaturity(point.key)}>
                  {shortMonthLabel(point.maturity)}
                </button>
              </td>
              {lines.map((line) => (
                <DayCell key={line.day} point={point} line={line} isMain={line === main} isAgainst={line.day === against} />
              ))}
              {showsContracts && (
                <td role="cell" className="traded">
                  {number((point.contracts ?? 0) / 1000, 1)} mil
                </td>
              )}
            </tr>
          ))}
        </tbody>
      </table>
      {note && (
        <p id="table-note" className="meta">
          <RateText>{note}</RateText>
        </p>
      )}
    </section>
  );
}
