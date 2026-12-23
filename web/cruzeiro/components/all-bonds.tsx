"use client";

import Link from "next/link";
import { dateLabel, number } from "../domain/numbers";
import { treasuryBondPath } from "../domain/treasury-bonds";
import { rateText, type BondGroup, type ListedBond } from "../domain/treasury-day";
import { RateText } from "./rate-text";

/** The whole row opens the page of the bond, through the link of its name. */
function BondRow({ bond, isChosen }: { bond: ListedBond; isChosen: boolean }) {
  return (
    <tr data-bond={bond.key} data-selected={isChosen || undefined}>
      <td>
        <Link prefetch={false} href={treasuryBondPath(bond.key)}>
          <span>{bond.name}</span>
          {bond.code && <span className="bond-code"> · {bond.code}</span>}
        </Link>
        <small>
          <RateText>{dateLabel(bond.maturity)}</RateText>
        </small>
      </td>
      {bond.isQuoted ? (
        <>
          <td>{rateText(bond.buyRate)}</td>
          <td>{rateText(bond.rate)}</td>
          <td>{number(bond.price)}</td>
        </>
      ) : (
        <td colSpan={3}>sem cotação</td>
      )}
    </tr>
  );
}

function BondGroupTable({ group, chosenKey }: { group: BondGroup; chosenKey?: string }) {
  return (
    <section>
      <h3>{group.name}</h3>
      <table className="title-grid contracts complete">
        <thead>
          <tr>
            <th>
              Título
              <br />
              data
            </th>
            <th>Compra</th>
            <th>Venda</th>
            <th>
              Preço de venda <br />
              R$
            </th>
          </tr>
        </thead>
        <tbody>
          {group.bonds.map((bond) => (
            <BondRow key={bond.key} bond={bond} isChosen={bond.key === chosenKey} />
          ))}
        </tbody>
      </table>
    </section>
  );
}

/**
 * Every bond of the day, by type, including those that the Treasury sells without a quote.
 * It is a browser component because its values are several times smaller than its rows written out in the page data.
 */
export function AllBonds({ columns, count, chosenKey }: { columns: BondGroup[][]; count: number; chosenKey?: string }) {
  const unquoted = columns.flatMap((groups) => groups.flatMap(({ bonds }) => bonds.filter((bond) => !bond.isQuoted)));
  return (
    <section className="card">
      <h2 id="all-bonds-heading">Todos os títulos do dia · {count}</h2>
      <p className="meta">O nome abre a página do título.</p>
      <div id="all-bonds">
        {columns.map((groups, index) => (
          <div key={index}>
            {groups.map((group) => (
              <BondGroupTable key={group.name} group={group} chosenKey={chosenKey} />
            ))}
          </div>
        ))}
      </div>
      {unquoted.map((bond) => (
        <p className="meta" key={bond.key}>
          {bond.name}: o Tesouro publica as vendas, mas não a taxa nem o preço.
        </p>
      ))}
    </section>
  );
}
