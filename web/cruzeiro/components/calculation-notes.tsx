import { RateText, type TextWriter } from "./rate-text";

const TITLE = "Como calculamos";

type CalculationNotesProps = {
  notes: string[];
  Text?: TextWriter;
  /** Writes the title of the block, on a loading page where the titles are bars too. */
  Title?: TextWriter;
};

/** The "Como calculamos" block that closes a rate page, one paragraph per rule. */
export function CalculationNotes({ notes, Text = RateText, Title }: CalculationNotesProps) {
  return (
    <section className="card calculation">
      <h2>{Title ? <Title>{TITLE}</Title> : TITLE}</h2>
      <div className="calculation-columns">
        {notes.map((note) => (
          <p key={note}>
            <Text>{note}</Text>
          </p>
        ))}
      </div>
    </section>
  );
}
