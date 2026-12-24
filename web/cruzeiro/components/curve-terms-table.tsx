import { basisPointChange, rateText, shortDateLabel, signedPoints } from "../domain/numbers";
import { CURVE_NAMES, termRate, type CurveDay, type CurveName, type CurveTerm } from "../domain/rate-curve";
import { CurveText } from "./rate-text";

function TermCell({ term, curve, dayBefore }: { term: CurveTerm; curve: CurveName; dayBefore?: CurveDay }) {
  const rate = term[curve];
  if (rate === null) return <td>sem dado</td>;
  const change = basisPointChange(rate, termRate(dayBefore, term.years, curve));
  return (
    <td>
      {rateText(rate)}
      <small>{change === null ? "sem dado" : signedPoints(change)}</small>
    </td>
  );
}

/** The three rates at the fixed terms of a day, with the change of each since the published day before. */
export function CurveTermsTable({ shown, dayBefore, missingReason }: { shown: CurveDay; dayBefore?: CurveDay; missingReason: string }) {
  const hasMissingRates = shown.terms.some((term) => CURVE_NAMES.some((curve) => term[curve] === null));
  return (
    <section className="card">
      <h2 id="table-title">Taxas por prazo</h2>
      <p id="table-caption" className="meta">
        <CurveText>% ao ano. Abaixo da taxa, variação em 1 dia em pontos-base.</CurveText>
      </p>
      <table id="curve-table" className="grid" data-mode="three" aria-labelledby="table-title" aria-describedby="table-caption">
        <thead>
          <tr>
            <th scope="col">Prazo</th>
            <th scope="col">Prefixada</th>
            <th scope="col">Juro real</th>
            <th scope="col">
              Inflação
              <br />
              implícita
            </th>
          </tr>
        </thead>
        <tbody>
          {shown.terms.map((term) => (
            <tr key={term.years}>
              <td role="rowheader">
                {`${term.years} ${term.years === 1 ? "ano" : "anos"}`}
                <small>
                  <CurveText>{shortDateLabel(term.date)}</CurveText>
                </small>
              </td>
              {CURVE_NAMES.map((curve) => (
                <TermCell key={curve} term={term} curve={curve} dayBefore={dayBefore} />
              ))}
            </tr>
          ))}
        </tbody>
      </table>
      {hasMissingRates && (
        <p id="table-note" className="meta">
          <CurveText>{missingReason}</CurveText>
        </p>
      )}
    </section>
  );
}
