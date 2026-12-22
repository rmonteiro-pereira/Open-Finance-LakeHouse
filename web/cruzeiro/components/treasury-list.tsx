import Link from "next/link";
import { Chart } from "./chart";
import type { SeriesChartProps } from "./chart-settings";
import { firstSeriesDrawing, WIDE_PLOT } from "./first-drawing";
import { UrlChoice } from "./url-controls";
import { dateLabel, formatValue, number } from "../domain/numbers";
import { treasuryBondPath, type TreasuryBond } from "../domain/treasury-bonds";
import type { TreasuryQuote } from "../domain/treasury-rows";

/** A curve compares maturities for one retail product at one common observation date. */
export function TreasuryCurve({ curve, product, date }: { curve: Record<string, TreasuryQuote[]>; product: string; date: string }) {
  const quotes = curve[product] ?? [];
  const chart: SeriesChartProps = {
    title: "Curva de juros",
    lines: [{ key: "treasury_curve", name: "Taxa de venda", unit: "percent", points: quotes.map((quote) => [quote.maturity, quote.yield!]) }],
    dateAxis: "years",
    unavailableLabel: "indisponível",
  };
  return (
    <section className="card treasury-chart" aria-label="Curva de juros">
      <div className="titlebar">
        <div>
          <h2>Curva de juros</h2>
          <p className="meta">Taxa de venda por vencimento · % a.a. · {dateLabel(date)}</p>
        </div>
        {Object.keys(curve).length > 0 && (
          <UrlChoice
            field="product"
            label="Título"
            value={product}
            options={Object.keys(curve)
              .sort()
              .map((name) => [name, name])}
          />
        )}
      </div>
      {quotes.length ? (
        <Chart {...chart} firstDrawing={firstSeriesDrawing(chart, WIDE_PLOT.page)} />
      ) : (
        <p className="notice">Curva indisponível nesta publicação.</p>
      )}
      <details>
        <summary>Ver os pontos da curva</summary>
        <table className="grid treasury-table">
          <thead>
            <tr>
              <th>Vencimento</th>
              <th>Prazo · anos</th>
              <th>Taxa · % a.a.</th>
            </tr>
          </thead>
          <tbody>
            {quotes.map((quote) => (
              <tr key={quote.bond_key}>
                <td>{dateLabel(quote.maturity)}</td>
                <td data-label="Prazo">{number(quote.years_to_maturity, 2)}</td>
                <td data-label="Taxa">{formatValue("percent", quote.yield)}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </details>
      <p className="meta">Cada ponto é uma cotação publicada. Produtos com e sem juros semestrais são apresentados separadamente, sem interpolação.</p>
    </section>
  );
}

/** Desktop rows and phone cards share the same current quote, with no carried-forward price. */
export function TreasuryBondList({ bonds, date }: { bonds: TreasuryBond[]; date: string }) {
  return (
    <section className="card treasury-list" aria-label="Títulos do Tesouro Direto">
      <h2>Títulos por vencimento</h2>
      <p className="meta">
        {bonds.length} títulos não vencidos · cotações em {dateLabel(date)}. Sem preço indica ausência de cotação nessa data.
      </p>
      {!bonds.length && <p className="notice">Nenhum título não vencido nesta publicação.</p>}
      <p className="treasury-phone-key meta">C: taxa de compra · V: taxa de venda · taxas em % a.a.</p>
      <table className="grid treasury-table">
        <thead>
          <tr>
            <th>Título · vencimento</th>
            <th>Indexador</th>
            <th>Taxa de compra</th>
            <th>Taxa de venda</th>
            <th>Preço de venda</th>
          </tr>
        </thead>
        <tbody>
          {bonds.map((bond) => (
            <tr key={bond.key} data-bond={bond.key}>
              <td>
                <Link prefetch={false} href={treasuryBondPath(bond.key)}>
                  {bond.name} · <span className="treasury-desktop-maturity">{bond.maturity.slice(0, 4)}</span>
                  <span className="treasury-phone-maturity">{dateLabel(bond.maturity)}</span>
                </Link>
                <small>
                  {bond.family} · {dateLabel(bond.maturity)}
                </small>
              </td>
              <td data-label="Indexador">{bond.indexer}</td>
              <td data-label="Taxa de compra">
                {bond.buyRate === null ? (
                  "indisponível"
                ) : (
                  <>
                    {formatValue("percent", bond.buyRate)}
                    <span className="treasury-rate-unit"> a.a.</span>
                  </>
                )}
              </td>
              <td data-label="Taxa de venda">
                {bond.rate === null ? (
                  "indisponível"
                ) : (
                  <>
                    {formatValue("percent", bond.rate)}
                    <span className="treasury-rate-unit"> a.a.</span>
                  </>
                )}
              </td>
              <td data-label="Preço de venda" data-price={bond.price ?? ""}>
                {bond.price === null ? <span className="treasury-no-price">sem preço</span> : formatValue("brl", bond.price)}
              </td>
            </tr>
          ))}
        </tbody>
      </table>
    </section>
  );
}
