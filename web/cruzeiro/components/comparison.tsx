import Link from "next/link";
import type { CSSProperties } from "react";
import { comparisonUnavailable, compareSeries } from "../domain/comparison";
import { yearEndNoteOf, type DisplaySeries } from "../domain/series";
import { field, type ParsedQuery } from "../domain/query";
import { STOCK_SOURCE_LINE, stockCodeFromKey } from "../domain/stock-series";
import { monthText } from "./chart-rendering";
import { firstComparisonDrawing, WIDE_PLOT } from "./first-drawing";
import { ComparisonMatrix, ComparisonSummary, ComparisonWindows } from "./comparison-tables";
import { ComparisonChart, ComparisonMode, ComparisonRisk, ComparisonSearch, RemoveComparison, HighlightComparison } from "./comparison-controls";
import { PeriodControl } from "./url-controls";
import { SaveComparisonButton } from "./member-controls";
import { ACCESS_PATH } from "../domain/account-routes";

const shortNames: Record<string, string> = { selic_meta: "Meta Selic", eur_brl: "Euro", usd_brl: "Dólar", ipca: "IPCA", inpc: "INPC", selic: "Selic" };

/** Shareable public comparison with a common monthly baseline. */
export function Comparison({ series, query }: { series: DisplaySeries[]; query: ParsedQuery }) {
  const selected = field(query, "selected")
    .split(",")
    .filter((key) => key !== "none" && key);
  const highlighted = field(query, "highlight");
  const period = query.period ?? "2A";
  const mode = query.mode ?? "Base 100";
  const items = compareSeries(
    selected.flatMap((key) => series.filter((item) => item.key === key)),
    period,
  ).map((item) => ({ ...item, name: shortNames[item.key] ?? item.name }));
  const window = query.window ?? "24";
  const returnsOnly = items.every((item) => ["selic", "ipca", "inpc", "usd_brl", "usd_brl_compra", "eur_brl"].includes(item.key) || stockCodeFromKey(item.key) !== null);
  const hasStock = items.some((item) => stockCodeFromKey(item.key) !== null);
  const hasYearEndForecast = selected.some((key) => key.startsWith("focus_") && key.endsWith("fim_ano"));
  const forecastNote = yearEndNoteOf(series.filter((item) => selected.includes(item.key)));
  const noun = returnsOnly ? "Retorno" : "Variação";
  return (
    <>
      <div className="titlebar">
        <div className="name-row">
          <span className="name-bar" />
          <div>
            <h5>Comparar séries</h5>
            <span className="meta">{items.length} séries em comparação</span>
          </div>
        </div>
        <div className="acts">
          <SaveComparisonButton keys={items.map((item) => item.key)} period={period} mode={mode} />
          <Link prefetch={false} className="btn" href={ACCESS_PATH}>
            Baixar a tabela
          </Link>
        </div>
      </div>
      <ComparisonSearch options={series.map(({ key, label, code, sourceLabel }) => ({ key, label, code, sourceLabel }))} selected={selected} />
      {!items.length ? (
        <div className="notice" role="status">
          <h5>{selected.length ? comparisonUnavailable(series.filter((item) => selected.includes(item.key))) : "Nenhuma série na comparação"}</h5>
          <p>Escolha uma série pela busca.</p>
        </div>
      ) : (
        <>
          <div className="picked">
            {items.map((item) => (
              <div className="pick" style={{ "--p": item.color } as CSSProperties} key={item.key}>
                <i style={{ background: item.color }} />
                <HighlightComparison seriesKey={item.key} active={highlighted === item.key}>
                  <b>{item.name}</b>
                  <small>
                    {item.code} · {monthText(item.points[0][0])} a {monthText(item.points.at(-1)![0])}
                  </small>
                </HighlightComparison>
                <RemoveComparison seriesKey={item.key} name={item.name} selected={selected} />
              </div>
            ))}
          </div>
          <div className="g">
            <div className="s8">
              <div className="card">
                <div className="card-head">
                  <div>
                    <h6>{items.length === 4 ? "As quatro na mesma base" : `As ${items.length} na mesma base`}</h6>
                    <span className="meta">
                      {monthText(items[0].points[0][0])} = {mode === "Base 100" ? "100" : "0%"}
                    </span>
                  </div>
                  <div className="tools">
                    <ComparisonMode value={mode} />
                    <PeriodControl value={period} />
                  </div>
                </div>
                <div className="legend">
                  {items.map((item) => (
                    <span key={item.key}>
                      <i style={{ background: item.color }} />
                      {item.name}
                    </span>
                  ))}
                </div>
                {hasYearEndForecast && <p className="meta focus-note">{forecastNote}</p>}
                <ComparisonChart items={items} mode={mode} highlight={highlighted} firstDrawing={firstComparisonDrawing(items, mode, highlighted, WIDE_PLOT.column)} />
                <div className="foot">
                  <details className="formula-inline">
                    <summary>Como a base 100 é calculada</summary>
                    <p>
                      Selic: meta publicada em cada mês. IPCA: produto de (1 + taxa mensal/100). Câmbio: preço dividido pelo preço inicial. Ações: último fechamento de cada mês. Todos são divididos
                      pelo valor inicial do período comum e multiplicados por 100. A variação % subtrai 100 dessa base.{" "}
                      {selected.includes("selic_meta") ? "Selic é a referência" : "Adicione a Selic para usá-la como referência"}.
                    </p>
                  </details>
                  <span>{selected.includes("selic_meta") ? "Selic é a referência" : "Adicione a Selic para usá-la como referência"}</span>
                  {hasStock && <span className="meta">Fonte das ações: {STOCK_SOURCE_LINE}</span>}
                </div>
              </div>
            </div>
            <div className="s4">
              <ComparisonSummary items={items} noun={noun} />
            </div>
          </div>
          <ComparisonWindows items={items} noun={noun} window={window} />
          <div className="g">
            <div className="s7">
              <ComparisonMatrix items={items} returnsOnly={returnsOnly} />
            </div>
            <div className="s5">
              <div className="card">
                <div className="card-head">
                  <div>
                    <h6>{returnsOnly ? "Risco contra retorno" : "Dispersão contra variação"}</h6>
                    <span className="meta">Uma marca por série · variação (%) e volatilidade anual (%)</span>
                  </div>
                </div>
                <ComparisonRisk items={items} />
              </div>
            </div>
          </div>
        </>
      )}
    </>
  );
}
