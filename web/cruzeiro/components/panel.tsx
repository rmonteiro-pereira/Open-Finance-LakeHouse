import Link from "next/link";
import type { CSSProperties } from "react";
import { rangePosition } from "../domain/comparison";
import { isYearEndForecast, show, type DisplaySeries } from "../domain/series";
import { change12, dateLabel, extremes, formatChange, periodPoints, type Period } from "../domain/numbers";
import { type ParsedQuery } from "../domain/query";
import { ChangeLabel } from "./change-label";
import { Chart, Sparkline } from "./chart";
import { monthText } from "./chart-rendering";
import { PanelCalendar, PanelLayout } from "./panel-calendar";
import { SourcePublication } from "./source-publication";
import { PeriodControl, UrlChoice } from "./url-controls";

const sets: Record<string, string[]> = {
  "Macro Brasil": ["selic_meta", "ipca_12m", "juro_real", "usd_brl", "reservas_internacionais", "ibge"],
  Juros: ["selic_meta", "over", "tlp", "tr", "focus_selic_fim_ano"],
  Inflação: ["ipca", "ipca_12m", "inpc", "ipca_15"],
  Câmbio: ["usd_brl", "eur_brl", "usd_brl_compra", "focus_cambio_fim_ano", "reservas_internacionais", "focus_ipca_12m"],
  "Contas públicas": ["divida_pib", "dlsp_pib", "resultado_primario", "ipea_pib", "ipea_nfsp_primario", "ipea_divida_liquida"],
};
const labels: Record<string, string> = { selic_meta: "Meta Selic", reservas_internacionais: "Reservas", ipca_12m: "IPCA em 12 meses", ibge: "Desemprego (PNAD)" };

function Indicators({ series }: { series: DisplaySeries[] }) {
  return (
    <div className="kpis" style={{ "--indicator-count": series.length } as CSSProperties}>
      {series.map((item, index) => {
        const color = ({ usd_brl: 5, reservas_internacionais: 4 } as Record<string, number>)[item.key] ?? index + 1;
        const focus = isYearEndForecast(item.key);
        const change = change12(item.points, item.unit.startsWith("percent"));
        const trend = periodPoints(item.points, "1A");
        const style = { "--k": `var(--d-c${color})` } as CSSProperties;
        return (
          <Link className="kpi" style={style} key={item.key} href={`/series/${item.key}`}>
            <span className="lbl">{labels[item.key] ?? item.label}</span>
            <b>{show(item, item.points.at(-1)![1])}</b>
            <small>
              {focus ? (
                `previsão de ${dateLabel(item.last_date)} para o fim de ${item.last_date!.slice(0, 4)}${item.returnNote ? ` · ${item.returnNote}` : ""}`
              ) : (
                <>
                  <ChangeLabel value={change} text={formatChange(change, item.unit.startsWith("percent"))} /> em 12 meses
                </>
              )}
            </small>
            <Sparkline points={trend} label={item.label} seriesKey={item.key} />
          </Link>
        );
      })}
    </div>
  );
}

function RangeRanking({ series, period }: { series: DisplaySeries[]; period: Period }) {
  const keys = ["selic_meta", "reservas_internacionais", "focus_selic_fim_ano", "usd_brl", "ipca_12m", "juro_real", "ibge"];
  const ranked = keys
    .flatMap((key) => {
      const item = series.find((entry) => entry.key === key);
      if (!item) return [];
      const rows = periodPoints(item.points, period);
      const range = extremes(rows);
      if (!range) return [];
      return [{ item, ...range, position: rangePosition(rows.at(-1)![1], range.minimum[1], range.maximum[1]) }];
    })
    .sort((first, second) => second.position - first.position);
  return (
    <div className="card">
      <div className="card-head">
        <div>
          <h6>Perto da máxima ou da mínima</h6>
          <span className="meta">Posição na faixa de cada série · período {period}</span>
        </div>
      </div>
      <div className="foot">
        <span>← mínima do período</span>
        <span>máxima do período →</span>
      </div>
      <div className="rank">
        {ranked.map(({ item, minimum, maximum, position }) => (
          <div key={item.key}>
            <div>
              <b>{item.label}</b>
              <small>
                {show(item, minimum[1]).replaceAll(" ", "\u00a0")} a {show(item, maximum[1]).replaceAll(" ", "\u00a0")}
                {isYearEndForecast(item.key) && ` · previsão de ${dateLabel(item.last_date)}`}
              </small>
            </div>
            <div className="track">
              <em style={{ width: `${position}%` }} />
              <i style={{ left: `clamp(0px,calc(${position}% - 2px),calc(100% - 4px))` }} />
            </div>
            <span className="v">{show(item, item.points.at(-1)![1])}</span>
          </div>
        ))}
      </div>
    </div>
  );
}

function InflationBand({ series, period }: { series: DisplaySeries[]; period: Period }) {
  const selic = series.find((item) => item.key === "selic_meta");
  const inflation = series.find((item) => item.key === "ipca_12m");
  const real = series.find((item) => item.key === "juro_real");
  if (!selic || !inflation)
    return (
      <div className="notice" role="status">
        Dados parciais: sem base para comparar juros e inflação.
      </div>
    );
  const lines = [selic, inflation].map((item, index) => ({
    key: item.key,
    name: index ? "IPCA em 12 meses" : "Meta Selic",
    unit: item.unit,
    points: periodPoints(item.points, period),
    stepped: item.key === "selic_meta",
  }));
  return (
    <div className="card">
      <div className="card-head">
        <div>
          <h6>Selic contra inflação</h6>
          <span className="meta">A área pintada é o juro real · inflação até {monthText(inflation.last_date!)}</span>
        </div>
        {real ? (
          <span className="now">
            <small>Juro real atual</small>
            <b>{show(real, real.points.at(-1)![1])}</b>
          </span>
        ) : (
          <span role="status">Juro real indisponível nesta publicação.</span>
        )}
      </div>
      <Chart lines={lines} title="Selic contra inflação" band />
    </div>
  );
}

/** Public snapshot indicators in the approved dashboard markup. */
export function Panel({ series, query, publication }: { series: DisplaySeries[]; query: ParsedQuery; publication: string }) {
  const set = query.set ?? "Macro Brasil";
  const period = query.period ?? "1A";
  const indicators = sets[set].flatMap((key) => series.filter((item) => item.key === key));
  const ipca = series.find((item) => item.key === "ipca");
  const latest = series.find((item) => item.key === "selic_meta")?.last_date;
  return (
    <>
      <div className="titlebar">
        <div className="name-row">
          <span className="name-bar" />
          <div>
            <h5>Painel</h5>
            <span className="meta">
              Dados até {dateLabel(latest).replace(/\/(\d{2})(\d{2})$/, "/$2")} · publicado em {publication}
            </span>
          </div>
        </div>
        <div className="tools">
          <UrlChoice field="set" label="Conjunto" value={set} options={Object.keys(sets).map((key) => [key, key])} />
          <PeriodControl value={period} />
        </div>
      </div>
      <Indicators series={indicators} />
      <PanelLayout
        calendar={ipca ? <PanelCalendar series={ipca} /> : <div className="notice">IPCA sem observações.</div>}
        ranking={<RangeRanking series={series} period={period} />}
        band={<InflationBand series={series} period={period} />}
        sources={<SourcePublication series={series} publication={publication} />}
      />
    </>
  );
}
