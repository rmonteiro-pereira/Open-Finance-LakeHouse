"use client";

import Link from "next/link";
import { dateLabel, number, rateText } from "../domain/numbers";
import { treasuryBondPath } from "../domain/treasury-bonds";
import { decodeBondColumns, type BondColumnRows, type BondGroup, type ListedBond } from "../domain/treasury-day";
import { RateText } from "./rate-text";

/*
 * On a narrow screen the rows are laid out as a grid, and a browser may then stop treating the elements as a table.
 * The roles say it again for people who hear the page.
 */

/** The whole row opens the page of the bond, through the link of its name. */
function BondRow({ bond, isChosen }: { bond: ListedBond; isChosen: boolean }) {
  return (
    <tr role="row" data-bond={bond.key} data-selected={isChosen || undefined}>
      <td role="rowheader">
        <Link prefetch={false} href={treasuryBondPath(bond.key)}>
          <span>{bond.name}</span>
          {bond.code && <span className="bond-code">{` · ${bond.code}`}</span>}
        </Link>
        <small>
          <RateText>{dateLabel(bond.maturity)}</RateText>
        </small>
      </td>
      {bond.isQuoted ? (
        <>
          <td role="cell">{rateText(bond.buyRate)}</td>
          <td role="cell">{rateText(bond.rate)}</td>
          <td role="cell">{number(bond.price)}</td>
        </>
      ) : (
        <td role="cell" colSpan={3} aria-colspan={3}>
          sem cotação
        </td>
      )}
    </tr>
  );
}

function BondGroupTable({ group, chosenKey }: { group: BondGroup; chosenKey?: string }) {
  const headingId = `all-bonds-${group.type}`;
  return (
    <section>
      <h3 id={headingId}>{group.name}</h3>
      <table className="title-grid contracts complete" role="table" aria-labelledby={headingId}>
        <thead role="rowgroup">
          <tr role="row">
            <th scope="col" role="columnheader">
              Título
              <br />
              data
            </th>
            <th scope="col" role="columnheader">
              Compra
            </th>
            <th scope="col" role="columnheader">
              Venda
            </th>
            <th scope="col" role="columnheader">
              Preço de venda <br />
              R$
            </th>
          </tr>
        </thead>
        <tbody role="rowgroup">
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
 * `count` is left out when some bonds may be missing.
 * It is a browser component because its values are several times smaller than its rows written out in the page data.
 */
export function AllBonds({ columns: encodedColumns, count, chosenKey }: { columns: BondColumnRows; count?: number; chosenKey?: string }) {
  const columns = decodeBondColumns(encodedColumns);
  const unquoted = columns.flatMap((groups) => groups.flatMap(({ bonds }) => bonds.filter((bond) => !bond.isQuoted)));
  return (
    <section className="card">
      <h2 id="all-bonds-heading">{count === undefined ? "Todos os títulos do dia" : `Todos os títulos do dia · ${count}`}</h2>
      <p className="meta">O nome abre a página do título.</p>
      <div id="all-bonds">
        {columns.map((groups, index) => (
          <div key={index}>
            {groups.map((group) => (
              <BondGroupTable key={group.type} group={group} chosenKey={chosenKey} />
            ))}
          </div>
        ))}
      </div>
      {unquoted.map((bond) => (
        <p className="meta" key={bond.key}>
          {`${bond.name}: o Tesouro publica as vendas, mas não a taxa nem o preço.`}
        </p>
      ))}
    </section>
  );
}
