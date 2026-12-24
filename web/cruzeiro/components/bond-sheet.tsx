import Link from "next/link";
import { treasuryBondPath } from "../domain/treasury-bonds";
import type { DayBond } from "../domain/treasury-day";
import { bondFigures, UNQUOTED_BOND_SOURCE } from "../domain/treasury-sheet";
import { RateNumbers } from "./rate-numbers";

const UNREAD_SALES = "Não foi possível ler agora as vendas deste título. Tente de novo em alguns minutos.";

/** The chosen bond in a strip of numbers, with the way to its own page. A bond without quotes is known by its sales, so when they could not be read a message takes the place of the numbers. */
export function BondSheet({ bond, isUnread }: { bond: DayBond; isUnread: boolean }) {
  if (isUnread) {
    return (
      <section id="bond-sheet">
        <h2 id="bond-name">{bond.name}</h2>
        <p className="meta">{UNREAD_SALES}</p>
      </section>
    );
  }
  return (
    <section id="bond-sheet">
      <h2 id="bond-name">{bond.name}</h2>
      <div id="bond-numbers">
        <RateNumbers figures={bondFigures(bond)} />
      </div>
      <p className="meta" id="bond-link">
        {bond.isQuoted ? (
          <Link prefetch={false} href={treasuryBondPath(bond.key)}>
            {`Vendas e recompras de ${bond.name} na página do título`}
          </Link>
        ) : (
          UNQUOTED_BOND_SOURCE
        )}
      </p>
    </section>
  );
}
