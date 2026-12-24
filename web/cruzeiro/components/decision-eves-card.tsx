import { chanceText } from "../domain/decision-chances";
import { evesNote, evesSummary, missedDecision, type DecisionEve } from "../domain/decision-eves";
import { takenDecisionText } from "../domain/decision-text";
import { number, shortDateLabel } from "../domain/numbers";
import { RateText } from "./rate-text";

export const EVE_HEADERS = ["Reunião", "Decisão", "Selic decidida", "Focus na véspera", "Chance na véspera"];

/** The space does not break, so an action stays with its number. */
function wholeText(text: string): string {
  return text.replaceAll(" ", "\u00a0");
}

type DecisionEvesCardProps = {
  eves: DecisionEve[];
  /** Why the decisions or the survey are not there, or null when both are. */
  unavailable: string | null;
  hasOptionsRelease: boolean;
};

/** The last decisions beside what was expected of each on its eve. */
export function DecisionEvesCard({ eves, unavailable, hasOptionsRelease }: DecisionEvesCardProps) {
  return (
    <section className="card">
      <h2 id="eves-title">Véspera de cada decisão</h2>
      <p className="meta">{evesSummary(eves, unavailable)}</p>
      <table className="grid copom-grid" id="past-table" aria-labelledby="eves-title">
        <thead>
          <tr>
            {EVE_HEADERS.map((header) => (
              <th key={header} scope="col">
                {header}
              </th>
            ))}
          </tr>
        </thead>
        <tbody>
          {eves.map((eve) => (
            <tr key={eve.meeting}>
              <td role="rowheader">
                <RateText>{shortDateLabel(eve.date)}</RateText>
              </td>
              <td>{wholeText(takenDecisionText(eve.change))}</td>
              <td>{number(eve.target)}</td>
              <td>
                {number(eve.median)}
                {missedDecision(eve) && <small>errou</small>}
              </td>
              <td>{chanceText(eve.chance)}</td>
            </tr>
          ))}
        </tbody>
      </table>
      {eves.length > 0 && (
        <p className="meta">
          <RateText>{evesNote(eves, hasOptionsRelease)}</RateText>
        </p>
      )}
    </section>
  );
}
