import { Chart, type ChartLine } from "./chart";
import { cappedChartLine } from "../domain/chart-line";
import { aggregateBondFlows, type TreasuryFlow } from "../domain/treasury-bonds";
import { dateLabel, formatValue, type Period, type Point } from "../domain/numbers";
import type { TreasuryQuote } from "../domain/treasury-rows";

type QuoteHistoryPoint = Pick<TreasuryQuote, "date" | "yield" | "buy_rate" | "sell_price">;

type QuoteField = "yield" | "buy_rate" | "sell_price";
function quotePoints(quotes: QuoteHistoryPoint[], field: QuoteField): Point[] {
  return quotes.flatMap((quote) => (quote[field] === null ? [] : [[quote.date, quote[field]!] as Point]));
}

function HistoryCard({ title, description, lines, period }: { title: string; description: string; lines: ChartLine[]; period: Period }) {
  return (
    <section className="card treasury-chart">
      <h2>{title}</h2>
      <p className="meta">{description}</p>
      <Chart title={`Histórico · ${title}`} lines={lines.map((line) => cappedChartLine(line, period))} />
    </section>
  );
}

/** Published prices and rates use the series renderer and its exact per-line point cap. */
export function TreasuryQuoteHistory({ quotes, period }: { quotes: QuoteHistoryPoint[]; period: Period }) {
  if (!quotes.length) return <p className="notice">Sem histórico de cotações nesta publicação.</p>;
  return (
    <>
      <HistoryCard
        title="Preço de mercado"
        description="Preço de venda por unidade · R$. O snapshot não publica preço na curva; nenhuma estimativa é acrescentada."
        period={period}
        lines={[{ key: "treasury_price", name: "A mercado", unit: "brl", points: quotePoints(quotes, "sell_price") }]}
      />
      <HistoryCard
        title="Taxas de compra e venda"
        description="Taxas indicativas do Tesouro Direto · % a.a. Para títulos indexados, a taxa é o adicional ao indexador."
        period={period}
        lines={[
          { key: "treasury_sell_rate", name: "Taxa de venda", unit: "percent", points: quotePoints(quotes, "yield") },
          { key: "treasury_buy_rate", name: "Taxa de compra", unit: "percent", points: quotePoints(quotes, "buy_rate") },
        ]}
      />
      <details className="card">
        <summary>Ver os números · últimas 20 cotações</summary>
        <table className="grid treasury-table">
          <thead>
            <tr>
              <th>Data</th>
              <th>Compra · % a.a.</th>
              <th>Venda · % a.a.</th>
              <th>Preço · R$</th>
            </tr>
          </thead>
          <tbody>
            {quotes
              .slice(-20)
              .reverse()
              .map((quote) => (
                <tr key={quote.date}>
                  <td>{dateLabel(quote.date)}</td>
                  <td data-label="Compra">{formatValue("percent", quote.buy_rate)}</td>
                  <td data-label="Venda">{formatValue("percent", quote.yield)}</td>
                  <td data-label="Preço">{formatValue("brl", quote.sell_price)}</td>
                </tr>
              ))}
          </tbody>
        </table>
      </details>
    </>
  );
}

/** Retail flows are actual published sales and buybacks, independent from indicative bond quotes. */
export function TreasuryFlowHistory({ flows, bondKey, period }: { flows: TreasuryFlow[]; bondKey: string; period: Period }) {
  const totals = aggregateBondFlows(flows, bondKey);
  if (!totals.length)
    return (
      <section className="card">
        <h2>Vendas e recompras</h2>
        <p>Sem fluxo publicado para este título.</p>
      </section>
    );
  const points = (field: "sale_value" | "buyback_value"): Point[] => totals.flatMap((row) => (row[field] === null ? [] : [[row.date, row[field]!] as Point]));
  return (
    <>
      <HistoryCard
        title="Vendas e recompras"
        description="Valores diários do Tesouro Direto · R$ · vendas a investidores e recompras pelo Tesouro. Ausência de registro não significa zero."
        period={period}
        lines={[
          { key: "treasury_sales", name: "Vendas", unit: "brl", points: points("sale_value") },
          { key: "treasury_buybacks", name: "Recompras", unit: "brl", points: points("buyback_value") },
        ]}
      />
      <details className="card">
        <summary>Ver o fluxo · últimas 20 datas</summary>
        <table className="grid treasury-table">
          <thead>
            <tr>
              <th>Data</th>
              <th>Vendas · R$</th>
              <th>Recompras · R$</th>
            </tr>
          </thead>
          <tbody>
            {totals
              .slice(-20)
              .reverse()
              .map((row) => (
                <tr key={row.date}>
                  <td>{dateLabel(row.date)}</td>
                  <td data-label="Vendas">{formatValue("brl", row.sale_value)}</td>
                  <td data-label="Recompras">{formatValue("brl", row.buyback_value)}</td>
                </tr>
              ))}
          </tbody>
        </table>
      </details>
    </>
  );
}
