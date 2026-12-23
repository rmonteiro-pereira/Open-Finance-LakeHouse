import type { ReactNode } from "react";
import { RateText } from "./rate-text";

/** A headline figure as it is drawn: the texts of a `RateFigure`, or bars in their place while the page loads. */
type DrawnFigure = {
  name: ReactNode;
  value: ReactNode;
  /** How the number moved, in the text colour. Leave it out when the number has no value. */
  changes?: ReactNode;
  /** Smaller lines below the number: what it means, or why there is no value. */
  notes: ReactNode[];
};

/** The strip of five numbers of a rate page. */
export function RateNumbers({ figures }: { figures: DrawnFigure[] }) {
  return (
    <div className="numbers">
      {figures.map(({ name, value, changes, notes }, index) => (
        <article key={index}>
          <span>{name}</span>
          <b>
            <RateText>{value}</RateText>
          </b>
          {changes && (
            <small className="number-changes">
              <RateText>{changes}</RateText>
            </small>
          )}
          {notes.map((note, noteIndex) => (
            <small key={noteIndex}>
              <RateText>{note}</RateText>
            </small>
          ))}
        </article>
      ))}
    </div>
  );
}
