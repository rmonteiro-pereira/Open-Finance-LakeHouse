import { Chart } from "./chart";
import type { ChartLine } from "./chart-settings";
import { firstSeriesDrawing, WIDE_PLOT, type LineChartProps } from "./first-drawing";
import { cappedChartLine } from "../domain/chart-line";
import { aggregateBondFlows, type TreasuryFlow } from "../domain/treasury-bonds";
import { dateLabel, formatValue, periodStart, type Period, type Point } from "../domain/numbers";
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
  trimAxisDecimals = false,
  dateDomain,
  opensPage = false,
}: {
  title: string;
  description: string;
  lines: ChartLine[];
  period: Period;
  valueScale?: number;
  valueSuffix?: string;
  showEndDates?: boolean;
  trimAxisDecimals?: boolean;
  dateDomain?: [string, string];
  /** The first chart of the page is also drawn by the server; the ones below wait for the browser to keep the page small. */
  opensPage?: boolean;
}) {
  const shown = lines.map((line) => {
    const points = dateDomain ? line.points.filter(([date]) => date >= dateDomain[0] && date <= dateDomain[1]) : line.points;
    const capped = cappedChartLine({ ...line, points }, dateDomain ? "Tudo" : period);
    if (showEndDates && capped.points.length) capped.endLabel = `${line.name} · ${dateLabel(capped.points.at(-1)![0])}`;
    return capped;
  });
  const chart: LineChartProps = {
    title: `Histórico · ${title}`,
    lines: shown,
    valueScale,
    valueSuffix,
    dateAxis: "calendar",
    currencyAxis: lines[0]?.unit === "brl",
    trimAxisDecimals,
    dateDomain,
    endLabelGap: 48,
    unavailableLabel: "indisponível",
  };
  return (
    <section className="card treasury-chart">
      <h2>{title}</h2>
      <p className="meta">{description}</p>
      <Chart {...chart} firstDrawing={opensPage ? firstSeriesDrawing(chart, WIDE_PLOT.page) : undefined} />
    </section>
  );
}

/** Published prices and rates use the series renderer and its exact per-line point cap. */
export function TreasuryQuoteHistory({ quotes, period }: { quotes: QuoteHistoryPoint[]; period: Period }) {
  if (!quotes.length) return <p className="notice">Sem histórico de cotações nesta publicação.</p>;
  const reference = quotes.map((quote): Point => [quote.date, 0]);
  const cutoff = periodStart(reference, period);
  const dateDomain: [string, string] = [cutoff ?? reference[0][0], reference.at(-1)![0]];
  const selectedQuotes = cutoff ? quotes.filter((quote) => quote.date > cutoff) : quotes;
  return (
    <>
      <HistoryCard
        title="Preço de mercado"
        description="Preço de venda por unidade · R$. O Tesouro não publica preço na curva de juros; nenhuma estimativa é acrescentada."
        period={period}
        dateDomain={dateDomain}
        showEndDates
        opensPage
        lines={[{ key: "treasury_price", name: "Preço de mercado", unit: "brl", points: quotePoints(selectedQuotes, "sell_price") }]}
      />
      <HistoryCard
        title="Taxas de compra e venda"
        description="Taxas indicativas do Tesouro Direto · % a.a. Para títulos indexados, a taxa é o adicional ao indexador."
        period={period}
        dateDomain={dateDomain}
        showEndDates
        lines={[
          { key: "treasury_sell_rate", name: "Taxa de venda", unit: "percent", points: quotePoints(selectedQuotes, "yield") },
          { key: "treasury_buy_rate", name: "Taxa de compra", unit: "percent", points: quotePoints(selectedQuotes, "buy_rate") },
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
export function TreasuryFlowHistory({ flows, bondKey, period, quoteDates }: { flows: TreasuryFlow[]; bondKey: string; period: Period; quoteDates: string[] }) {
  const totals = aggregateBondFlows(flows, bondKey);
  if (!totals.length && !quoteDates.length)
    return (
      <section className="card">
        <h2>Vendas e recompras</h2>
        <p>Sem fluxo publicado para este título.</p>
      </section>
    );
  const reference = quoteDates.length ? quoteDates : totals.map((row) => row.date);
  const referencePoints = reference.map((date): Point => [date, 0]);
  const cutoff = periodStart(referencePoints, period);
  const dateDomain: [string, string] = [cutoff ?? reference[0], reference.at(-1)!];
  const points = (field: "sale_value" | "buyback_value"): Point[] => totals.flatMap((row) => (row[field] === null ? [] : [[row.date, row[field]!] as Point]));
  return (
    <>
      <FlowCard title="Vendas a investidores" name="Vendas" seriesKey="treasury_sales" points={points("sale_value")} dateDomain={dateDomain} cutoff={cutoff} />
      <FlowCard title="Recompras pelo Tesouro" name="Recompras" seriesKey="treasury_buybacks" points={points("buyback_value")} dateDomain={dateDomain} cutoff={cutoff} />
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

function FlowCard({ title, name, seriesKey, points, dateDomain, cutoff }: { title: string; name: string; seriesKey: string; points: Point[]; dateDomain: [string, string]; cutoff: string | null }) {
  const inPeriod = points.filter(([date]) => (cutoff ? date > cutoff : date >= dateDomain[0]) && date <= dateDomain[1]);
  const previous = points.findLast(([date]) => (cutoff ? date <= cutoff : date < dateDomain[0]));
  const subject = name === "Vendas" ? "vendas a investidores" : "recompras";
  if (!inPeriod.length)
    return (
      <section className="card">
        <h2>{title}</h2>
        <p>{previous ? `Sem ${subject} desde ${dateLabel(previous[0])}.` : "Sem registros no período."}</p>
      </section>
    );
  const maximum = Math.max(...inPeriod.map((point) => Math.abs(point[1])));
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
      description={`Valores diários · eixo em ${unit}. Valores exatos no gráfico e na tabela.${name === "Vendas" ? " Ausência de registro não significa zero." : ""}`}
      period="Tudo"
      dateDomain={dateDomain}
      valueScale={scale}
      valueSuffix={suffix}
      trimAxisDecimals
      showEndDates
      lines={[{ key: seriesKey, name, endLabelAtPoint: true, unit: "brl", points: inPeriod }]}
    />
  );
}
