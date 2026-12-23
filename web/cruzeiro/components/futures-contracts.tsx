"use client";

import type { ListedContract } from "../domain/futures-contracts";
import { number, rateText, shortMonthLabel, signedPoints } from "../domain/numbers";

/**
 * Every DI contract of the day, traded or not, in three tables side by side.
 * It is a browser component because its values are several times smaller than its rows written out in the page data.
 */
export function FuturesContracts({ columns }: { columns: ListedContract[][] }) {
  return (
    <section className="card" id="all-contracts">
      <h2 id="contracts-title">Todos os contratos de DI do dia</h2>
      <div className="contract-columns">
        {columns.map((contracts, index) => (
          <table key={index} className="contracts" aria-labelledby="contracts-title">
            <thead>
              <tr>
                <th scope="col">Contrato / prazo</th>
                <th scope="col">Taxa</th>
                <th scope="col">1 dia</th>
                <th scope="col">Negociados</th>
              </tr>
            </thead>
            <tbody>
              {contracts.map(({ symbol, maturity, rate, change, contracts: traded }) => (
                <tr key={symbol}>
                  <td role="rowheader">{`${symbol} · ${shortMonthLabel(maturity)}`}</td>
                  <td>{rateText(rate)}</td>
                  <td>{change === null ? "sem dado" : signedPoints(change)}</td>
                  <td>{number(traded, 0)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        ))}
      </div>
    </section>
  );
}
