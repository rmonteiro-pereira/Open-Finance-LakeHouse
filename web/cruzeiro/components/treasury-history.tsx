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

function HistoryCard({
  title,
  description,
  lines,
  period,
  valueScale = 1,
  valueSuffix = "",
  showEndDates = false,
}: {
  title: string;
  description: string;
  lines: ChartLine[];
  period: Period;
  valueScale?: number;
  valueSuffix?: string;
  showEndDates?: boolean;
}) {
  const shown = lines.map((line) => {
    const capped = cappedChartLine(line, period);
    if (showEndDates && capped.points.length) capped.endLabel = `${line.name} · ${dateLabel(capped.points.at(-1)![0])}`;
    return capped;
  });
  return (
    <section className="card treasury-chart">
      <h2>{title}</h2>
      <p className="meta">{description}</p>
      <Chart
        title={`Histórico · ${title}`}
        lines={shown}
        valueScale={valueScale}
        valueSuffix={valueSuffix}
        dateAxis="calendar"
        currencyAxis={showEndDates && lines[0]?.unit === "brl"}
        unavailableLabel="indisponível"
      />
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
        showEndDates
        lines={[{ key: "treasury_price", name: "A mercado", unit: "brl", points: quotePoints(quotes, "sell_price") }]}
      />
      <HistoryCard
        title="Taxas de compra e venda"
        description="Taxas indicativas do Tesouro Direto · % a.a. Para títulos indexados, a taxa é o adicional ao indexador."
        period={period}
        showEndDates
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
                  <td data-label="Compra">{quote.buy_rate === null ? "indisponível" : formatValue("percent", quote.buy_rate)}</td>
                  <td data-label="Venda">{quote.yield === null ? "indisponível" : formatValue("percent", quote.yield)}</td>
                  <td data-label="Preço">{quote.sell_price === null ? "indisponível" : formatValue("brl", quote.sell_price)}</td>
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
      <FlowCard title="Vendas a investidores" name="Vendas" seriesKey="treasury_sales" points={points("sale_value")} period={period} />
      <FlowCard title="Recompras pelo Tesouro" name="Recompras" seriesKey="treasury_buybacks" points={points("buyback_value")} period={period} />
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
                  <td data-label="Vendas">{row.sale_value === null ? "indisponível" : formatValue("brl", row.sale_value)}</td>
                  <td data-label="Recompras">{row.buyback_value === null ? "indisponível" : formatValue("brl", row.buyback_value)}</td>
                </tr>
              ))}
          </tbody>
        </table>
      </details>
    </>
  );
}

function FlowCard({ title, name, seriesKey, points, period }: { title: string; name: string; seriesKey: string; points: Point[]; period: Period }) {
  if (!points.length)
    return (
      <section className="card">
        <h2>{title}</h2>
        <p>Sem fluxo publicado neste histórico.</p>
      </section>
    );
  const maximum = Math.max(...points.map((point) => Math.abs(point[1])));
  let scale = 1;
  let suffix = "";
  if (maximum >= 1_000_000_000) {
    scale = 1_000_000_000;
    suffix = "bi";
  } else if (maximum >= 1_000_000) {
    scale = 1_000_000;
    suffix = "mi";
  } else if (maximum >= 1_000) {
    scale = 1_000;
    suffix = "mil";
  }
  const unit = suffix ? `R$ ${suffix}` : "R$";
  return (
    <HistoryCard
      title={title}
      description={`Valores diários · eixo em ${unit}. Valores exatos no gráfico e na tabela. Ausência de registro não significa zero.`}
      period={period}
      valueScale={scale}
      valueSuffix={suffix}
      lines={[{ key: seriesKey, name, unit: "brl", points }]}
    />
  );
}
