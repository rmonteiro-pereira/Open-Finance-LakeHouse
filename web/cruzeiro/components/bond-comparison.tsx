import { BOND_LINE_STYLES } from "./bond-line-styles";
import { RemoveBondButton } from "./bond-picker";
import { LineSwatch } from "./line-swatch";
import { RateText } from "./rate-text";

/** A bond on the chart of rates: its last rate and how it moved in the period. */
export type ComparedBond = { key: string; name: string; rate: string; note: string };

/** One card per line of the chart, with the sample of that line. A bond alone needs no card, because the page already names it. */
export function ComparedBonds({ bonds }: { bonds: ComparedBond[] }) {
  if (bonds.length < 2) return null;
  return (
    <div id="bond-cards">
      {bonds.map(({ key, name, rate, note }, index) => (
        <article key={key} style={{ borderTop: `3px solid ${BOND_LINE_STYLES[index].line.color}` }}>
          <span className="bond-card-name">
            <LineSwatch {...BOND_LINE_STYLES[index].swatch} />
            {name}
          </span>
          <span className="bond-card-values">
            <strong>{rate}</strong>
            <small>
              <RateText>{note}</RateText>
            </small>
          </span>
          {index > 0 && <RemoveBondButton bondKey={key} name={name} />}
        </article>
      ))}
    </div>
  );
}
