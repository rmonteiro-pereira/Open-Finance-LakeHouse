import { isInverted, missingSlopeReasons, SLOPE_NAMES, SLOPES, slopeOn, type SlopeColumn, type SlopeName } from "../domain/curve-slope";
import { shortDateLabel, signedPoints } from "../domain/numbers";
import { RateText } from "./rate-text";
import { SlopeChoice } from "./slope-choice";

function SlopeCell({ slope }: { slope: number | null }) {
  return (
    <td role="cell">
      {slope === null ? "sem dado" : signedPoints(slope)}
      {isInverted(slope) && (
        <>
          {" "}
          <span className="inverted">invertida</span>
        </>
      )}
    </td>
  );
}

type SlopesCardProps = {
  chosen: SlopeName;
  day: string;
  /** The chosen day first, then the earlier ones. */
  columns: SlopeColumn[];
  firstDay: string;
};

/** Long rate minus short rate on the chosen day and on three earlier ones. On a narrow screen the rows are a grid, so the roles say again that it is a table. */
export function SlopesCard({ chosen, day, columns, firstDay }: SlopesCardProps) {
  const headers = ["Trecho", shortDateLabel(day), ...columns.slice(1).map(({ title }) => title), "O que mede"];
  return (
    <section className="card">
      <h2 id="slopes-title">Inclinação da curva</h2>
      <p className="meta">Taxa longa menos curta. Negativa: curva invertida, com juros menores no prazo longo.</p>
      <div id="slopes">
        <table className="grid" role="table" aria-labelledby="slopes-title">
          <thead role="rowgroup">
            <tr role="row">
              {headers.map((header) => (
                <th key={header} scope="col" role="columnheader">
                  <RateText>{header}</RateText>
                </th>
              ))}
            </tr>
          </thead>
          <tbody role="rowgroup">
            {SLOPE_NAMES.map((name) => (
              <tr key={name} role="row" data-selected={name === chosen || undefined}>
                <td role="rowheader">
                  <SlopeChoice name={name} isChosen={name === chosen} />
                </td>
                {columns.map((column) => (
                  <SlopeCell key={column.title} slope={slopeOn(column.day, name)} />
                ))}
                <td role="cell">{SLOPES[name].meaning}</td>
              </tr>
            ))}
          </tbody>
        </table>
        <p className="meta">
          <RateText>Valores em pontos-base. Escolha um trecho para acompanhar sua história.</RateText>
        </p>
        {missingSlopeReasons(columns, firstDay).map((reason) => (
          <p className="meta" key={reason}>
            <RateText>{reason}</RateText>
          </p>
        ))}
      </div>
    </section>
  );
}
