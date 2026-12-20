"use client";

import { correlation, type ComparedSeries } from "../domain/comparison";
import { formatChange, number } from "../domain/numbers";
import { ChangeLabel } from "./change-label";
import { monthText } from "./chart-rendering";
import { UrlChoice } from "./url-controls";
import type { CSSProperties } from "react";

/** Colored series identity shared by the comparison tables. */
export function ComparisonName({ item }: { item: ComparedSeries }) {
  return (
    <span className="series-name">
      <i className="bar" style={{ background: item.color }} />
      <span>{item.name}</span>
    </span>
  );
}
/** Signed measured return, preserving direction without relying on color. */
export function ReturnValue({ value, points = false }: { value: number | null; points?: boolean }) {
  if (value === null) return <>dados insuficientes</>;
  return <ChangeLabel value={value} text={formatChange(value, points)} />;
}
function fallLabel(value: number | null) {
  if (value === null) return "dados insuficientes";
  return value === 0 ? "nenhuma" : `${number(value)}%`;
}
/** Volatility and maximum peak-to-trough decline for the selected window. */
export function ComparisonSummary({ items, noun }: { items: ComparedSeries[]; noun: string }) {
  return (
    <div className="card">
      <h6>Resumo do período</h6>
      <div className="tw">
        <table className="grid tight">
          <thead>
            <tr>
              {["Série", noun, "Volatilidade", "Maior queda"].map((text) => (
                <th key={text}>{text}</th>
              ))}
            </tr>
          </thead>
          <tbody>
            {items.map((item) => (
              <tr key={item.key}>
                <td>
                  <ComparisonName item={item} />
                </td>
                <td>
                  <ReturnValue value={item.total} />
                </td>
                <td>{item.volatility === null ? "dados insuficientes" : `${number(item.volatility)}%`}</td>
                <td>{fallLabel(item.fall)}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      <span className="meta">Volatilidade: quanto o valor costuma oscilar em um ano.</span>
    </div>
  );
}
/** Calendar return windows retain full-history baselines as in the approved calculation. */
export function ComparisonWindows({ items, noun, window }: { items: ComparedSeries[]; noun: string; window: string }) {
  return (
    <>
      <div className="comparison-compact">
        <WindowsView items={items} noun={noun} window={window} compact />
      </div>
      <div className="comparison-wide">
        <WindowsView items={items} noun={noun} window={window} compact={false} />
      </div>
    </>
  );
}

function WindowsView({ items, noun, window, compact }: { items: ComparedSeries[]; noun: string; window: string; compact: boolean }) {
  const windows = compact ? [Number(window)] : [1, 3, 6, 12, 24];
  const reference = items.find((item) => item.key === "selic_meta");
  function difference(item: ComparedSeries) {
    if (item === reference) return <>referência</>;
    if (!reference) return <>Selic fora da seleção</>;
    const value = item.windows[5];
    const benchmark = reference.windows[5];
    return <ReturnValue value={value === null || benchmark === null ? null : value - benchmark} points />;
  }
  return (
    <div className="card windows">
      <div className="card-head">
        <h6>{noun} por janela</h6>
        {compact && <UrlChoice field="window" label="Retorno em" value={window} options={[1, 3, 6, 12, 24].map((value) => [String(value), `${value} ${value === 1 ? "mês" : "meses"}`])} />}
        <span className="meta">até {monthText(items[0].points.at(-1)![0])}</span>
      </div>
      <div className="tw">
        <table className="grid">
          <thead>
            <tr>
              <th>Série</th>
              {windows.map((value) => (
                <th key={value}>
                  {value} {value === 1 ? "mês" : "meses"}
                </th>
              ))}
              <th>Desde {monthText(items[0].firstCommonMonth)}</th>
              <th>Contra a Selic</th>
            </tr>
          </thead>
          <tbody>
            {items.map((item) => (
              <tr key={item.key}>
                <td>
                  <ComparisonName item={item} />
                </td>
                {windows.map((value) => (
                  <td key={value}>
                    <ReturnValue value={item.windows[[1, 3, 6, 12, 24].indexOf(value)]} />
                  </td>
                ))}
                <td>
                  <ReturnValue value={item.windows[5]} />
                </td>
                <td>{difference(item)}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </div>
  );
}
/** Pearson correlation of aligned monthly returns, with constant-series states. */
export function ComparisonMatrix({ items, returnsOnly }: { items: ComparedSeries[]; returnsOnly: boolean }) {
  return (
    <div className="card">
      <h6>Correlação {returnsOnly ? "dos retornos" : "das variações"} mensais</h6>
      <div className="tw">
        <table className="grid tight">
          <thead>
            <tr>
              <th>Série</th>
              {items.map((item) => (
                <th key={item.key}>{item.name}</th>
              ))}
            </tr>
          </thead>
          <tbody>
            {items.map((row) => (
              <tr key={row.key}>
                <td>
                  <ComparisonName item={row} />
                </td>
                {items.map((column) => {
                  if (row === column)
                    return (
                      <td className="same" key={column.key}>
                        a mesma
                      </td>
                    );
                  const value = correlation(row.returns, column.returns);
                  const pairedCount = row.returns.filter((value, index) => value !== null && column.returns[index] !== null).length;
                  const unavailable = pairedCount < 2 ? "dados insuficientes" : "sem dispersão";
                  return (
                    <td key={column.key} className={`cor ${(value ?? 0) < 0 ? "neg" : "pos"}`} style={{ "--share": `${Math.abs(value ?? 0) * 32}%` } as CSSProperties}>
                      {value === null ? unavailable : number(value)}
                    </td>
                  );
                })}
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      <span className="meta">De −1 a 1; o sinal informa o sentido, a cor informa a intensidade.</span>
    </div>
  );
}
