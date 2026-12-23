import { RateText } from "./rate-text";

/** The "Como calculamos" block that closes a rate page, one paragraph per rule. */
export function CalculationNotes({ notes }: { notes: string[] }) {
  return (
    <section className="card calculation">
      <h2>Como calculamos</h2>
      <div className="calculation-columns">
        {notes.map((note) => (
          <p key={note}>
            <RateText>{note}</RateText>
          </p>
        ))}
      </div>
    </section>
  );
}
