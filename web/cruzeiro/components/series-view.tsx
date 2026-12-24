import { alignHistory, comparisonUnavailable } from "../domain/comparison";
import Link from "next/link";
import { ChangeLabel } from "./change-label";
import { FollowButton } from "./member-controls";
import { SeriesLayout } from "./series-layout";
import type { DisplaySeries } from "../domain/series";
import { comparisonForecastNote, isYearEndForecast, show, yearEndNote } from "../domain/series";
import { change12, dateLabel, extremes, formatChange, monthlyChanges, monthlyBarChanges, monthlyRows, number, periodPoints, periodStart, publicationLabel, shortMonthLabel, yearTotal, type Period } from "../domain/numbers";
import { NO_COMPARISON, field } from "../domain/query";
import { Chart } from "./chart";
import type { CycleMark } from "./chart-settings";
import { firstSeriesDrawing, WIDE_PLOT, type LineChartProps } from "./first-drawing";
import { QualityCard, NameRow } from "./series-facts";
import { SourcePublication } from "./source-publication";
import { PeriodControl, SeriesTabs, UrlChoice } from "./url-controls";
import { ACCESS_PATH } from "../domain/account-routes";
import { COMPACT_POINT_CAP, chartLine } from "../domain/chart-line";
import { defaultComparison, defaultSecondLine, tabShowsComparison, tabShowsSecondLine, type SeriesViewChoices } from "../domain/series-view-request";

function monthText(date: string | null | undefined) {
  return date ? shortMonthLabel(date) : "sem dado";
}
function observationDate(item: DisplaySeries, date: string | null | undefined) {
  return item.frequencyLabel === "mensal" ? monthText(date) : dateLabel(date);
}
function decisions(item: DisplaySeries) {
  return item.points.slice(1).flatMap((point, index) => (point[1] === item.points[index][1] ? [] : [{ date: point[0], value: point[1], change: point[1] - item.points[index][1] }]));
}
function cycleMarks(item: DisplaySeries, period: Period): CycleMark[] {
  const start = periodStart(item.points, period);
  const changes = decisions(item).filter((entry) => !start || entry.date > start);
  if (item.key !== "selic_meta")
    return periodPoints(item.points, period)
      .filter((_, index, rows) => index === 0 || index === rows.length - 1)
      .map(([date, value]) => ({ date, value, title: dateLabel(date), detail: show(item, value) }));
  const firstCut = changes.find((entry) => entry.change < 0);
  const latest = changes.at(-1);
  const pauses = changes.filter((entry, index) => index < changes.length - 1 && (Date.parse(changes[index + 1].date) - Date.parse(entry.date)) / 86400000 >= 75).slice(-2);
  const selected = [...new Map([firstCut, ...pauses, latest].flatMap((entry) => (entry ? [[entry.date, entry] as const] : []))).values()].sort((a, b) => a.date.localeCompare(b.date));
  return selected.map((entry) => {
    const index = item.points.findIndex((point) => point[0] === entry.date);
    const previous = item.points[index - 1];
    let startIndex = index - 1;
    while (startIndex > 0 && item.points[startIndex - 1][1] === previous[1]) startIndex--;
    const months = Math.round((Date.parse(entry.date) - Date.parse(item.points[startIndex][0])) / 86400000 / 30.4375);
    let detail = `A meta passou de ${show(item, previous[1])} para ${show(item, entry.value)}.`;
    if (entry === firstCut) detail = `Primeiro corte depois de ${months} meses em ${show(item, previous[1])}.`;
    else if (pauses.includes(entry)) {
      const next = changes.find((change) => change.date > entry.date)!;
      const duration = Math.round((Date.parse(next.date) - Date.parse(entry.date)) / 86400000 / 30.4375);
      detail = `A taxa ficou em ${show(item, entry.value)} por ${duration} meses.`;
    }
    return { date: entry.date, value: entry.value, title: cycleTitle(entry, latest, firstCut, item), detail };
  });
}
function cycleTitle(entry: { value: number }, latest: unknown, firstCut: unknown, item: DisplaySeries) {
  if (entry === latest) return "Última mudança da meta";
  if (entry === firstCut) return "Começam os cortes";
  return `Pausa em ${show(item, entry.value)}`;
}
function Summary({ item, series, period }: { item: DisplaySeries; series: DisplaySeries[]; period: Period }) {
  const bounds = extremes(periodPoints(item.points, period));
  const changes = monthlyChanges(item.points, period);
  const start = periodStart(item.points, period);
  const allDecisions = decisions(item);
  const measured = item.key === "selic_meta" ? allDecisions.filter((entry) => !start || entry.date > start).map((entry) => entry.change) : changes.map((point) => point[1]);
  const latestChange = item.key === "selic_meta" ? (allDecisions.at(-1)?.change ?? null) : (changes.findLast((point) => point[1] !== 0)?.[1] ?? 0);
  const tiles = [
    ["Mínima no período", show(item, bounds?.minimum[1]), observationDate(item, bounds?.minimum[0])],
    ["Máxima no período", show(item, bounds?.maximum[1]), observationDate(item, bounds?.maximum[0])],
    [
      item.key === "selic_meta" ? "Última decisão" : "Última mudança mensal",
      item.unit.startsWith("percent") ? formatChange(latestChange) : show(item, latestChange),
      item.key === "selic_meta" ? dateLabel(allDecisions.at(-1)?.date) : "Entre os valores publicados",
    ],
    [
      "Mudanças no período",
      `${measured.filter((value) => value !== 0).length} mudanças`,
      `${measured.filter((value) => value > 0).length} altas, ${measured.filter((value) => value < 0).length} quedas`,
    ],
  ];
  for (const key of ["ipca_12m", "over"]) {
    const related = series.find((entry) => entry.key === key);
    if (related && related.key !== item.key) tiles.push([related.label, show(related, related.points.at(-1)![1]), monthText(related.last_date)]);
  }
  return (
    <div className="tiles">
      {tiles.map(([label, value, note], index) => (
        <div className="tile" key={label}>
          <span>{label}</span>
          <b>{index === 2 ? <ChangeLabel value={latestChange} text={value} /> : value}</b>
          <span>{note}</span>
        </div>
      ))}
    </div>
  );
}
function Formula({ item, publication }: { item: DisplaySeries; publication: string }) {
  const formulas: Record<string, string> = {
    juro_real: "((1 + média da meta Selic no mês/100) ÷ (1 + IPCA em 12 meses/100) − 1) × 100. A média usa as observações diárias do mesmo mês.",
    ipca_12m: "Produto de (1 + taxa mensal/100) nos 12 meses, menos 1, vezes 100.",
    inpc_12m: "Produto das taxas mensais do INPC nos 12 meses, menos 1, vezes 100.",
  };
  return (
    <details className="formula-inline">
      <summary>Como este número é calculado</summary>
      <p>{formulas[item.key] ?? "Valor publicado pela fonte, sem acumulação. No histórico, no período Tudo, a linha mostra os pontos máximos e mínimos de cada trecho; a tabela e o download trazem todas as observações."}</p>
      <p className="meta">Publicação: {publication}</p>
    </details>
  );
}
/** The series a history can be compared with, after the choice of drawing it alone. */
function comparisonOptions(series: DisplaySeries[]): [string, string][] {
  return [[NO_COMPARISON, "Sem comparação"], ...series.map((entry): [string, string] => [entry.key, entry.label])];
}
function HistoryCard({ item, series, period, query, publication }: { item: DisplaySeries; series: DisplaySeries[]; period: Period; query: SeriesViewChoices; publication: string }) {
  const comparison = series.find((entry) => entry.key === field(query, "comparison", defaultComparison(item.key)));
  const lines = [chartLine(item, period)];
  if (comparison && comparison.key !== item.key) {
    const line = chartLine(comparison, period);
    lines.push(line);
  }
  const incompatible = comparison && !(item.unit.startsWith("percent") && comparison.unit.startsWith("percent")) && item.unit !== comparison.unit;
  if (incompatible) {
    const aligned = alignHistory([item, comparison], period);
    lines.forEach((line, index) => {
      line.points = aligned[index];
      line.unit = "index";
    });
  }
  const forecastNote = comparisonForecastNote(item, comparison);
  const chart: LineChartProps = { lines, title: `Histórico de ${item.label}`, marks: item.key === "selic_meta" ? cycleMarks(item, period) : [] };
  return (
    <div className="card">
      <div className="card-head">
        <div>
          <h6>{item.key === "selic_meta" ? "Histórico da meta, com os marcos do ciclo" : `Histórico de ${item.label}`}</h6>
          <span className="meta">Observações publicadas · {incompatible ? "Base 100 para comparar unidades diferentes" : item.unitLabel}</span>
        </div>
        <div className="tools">
          <UrlChoice label="Comparar com" field="comparison" value={comparison?.key ?? NO_COMPARISON} options={comparisonOptions(series)} />
          <PeriodControl value={period} />
        </div>
      </div>
      {incompatible && !lines[0].points.length && <p role="status">{comparisonUnavailable([{ ...item, points: periodPoints(item.points, period) }, comparison])}</p>}
      <Chart {...chart} firstDrawing={firstSeriesDrawing(chart, WIDE_PLOT.column)} />
      {isYearEndForecast(item.key) && <p className="meta">{yearEndNote(item)}</p>}
      {forecastNote && <p className="meta focus-note">{forecastNote}</p>}
      <div className="foot">
        <Formula item={item} publication={publication} />
        <span>Publicação: {publication}</span>
      </div>
    </div>
  );
}
function BarsCard({ item, period }: { item: DisplaySeries; period: Period }) {
  const title = item.key === "selic_meta" ? "Decisões do Copom, mês a mês" : "Mudança entre os valores mensais";
  return (
    <div className="card">
      <div className="card-head">
        <div>
          <h6>{title}</h6>
          <span className="meta">{item.key === "selic_meta" ? "Mudança da meta em pontos percentuais" : `Diferença entre fechamentos · ${item.unitLabel}`}</span>
        </div>
      </div>
      <Chart title={title} lines={[{ ...chartLine(item, period), points: monthlyBarChanges(item.points, period) }]} bars />
    </div>
  );
}
function BandCard({ series, period }: { series: DisplaySeries[]; period: Period }) {
  const selic = series.find((item) => item.key === "selic_meta");
  const inflation = series.find((item) => item.key === "ipca_12m");
  const real = series.find((item) => item.key === "juro_real");
  if (!selic || !inflation)
    return (
      <div className="card" role="status">
        Parte dos dados está indisponível. A comparação entre juros e inflação precisa das duas séries.
      </div>
    );
  return (
    <div className="card">
      <div className="card-head">
        <div>
          <h6>Distância para a inflação</h6>
          <span className="meta">A área pintada é o juro real · inflação até {monthText(inflation.last_date)}</span>
        </div>
        {!real && <span role="status">Juro real indisponível nesta publicação.</span>}
        {real && (
          <span className="now">
            <small>Juro real atual</small>
            <b>{show(real, real.points.at(-1)![1])}</b>
          </span>
        )}
      </div>
      <Chart title="Meta Selic e IPCA em 12 meses" lines={[chartLine(selic, period), chartLine(inflation, period)]} band />
    </div>
  );
}
function Related({ series, period }: { series: DisplaySeries[]; period: Period }) {
  return (
    <div className="g related">
      {["usd_brl", "focus_selic_fim_ano", "ibge"].flatMap((key) => {
        const item = series.find((entry) => entry.key === key);
        if (!item) return [];
        return [
          <div className="s4" key={key}>
            <div className="card">
              <div className="card-head">
                <div>
                  <h6>{item.label}</h6>
                  <span className="meta">{item.code}</span>
                </div>
                <span className="now">
                  <small>Atual</small>
                  <b>{show(item, item.points.at(-1)![1])}</b>
                </span>
              </div>
              <Chart title={item.label} lines={[chartLine(item, period, COMPACT_POINT_CAP)]} compact />
              {key.startsWith("focus_") && <p className="meta">{yearEndNote(item)}</p>}
            </div>
          </div>,
        ];
      })}
    </div>
  );
}
const months = ["jan", "fev", "mar", "abr", "mai", "jun", "jul", "ago", "set", "out", "nov", "dez"];
function MonthlyTable({ item, series, query }: { item: DisplaySeries; series: DisplaySeries[]; query: SeriesViewChoices }) {
  const second = series.find((entry) => entry.key === field(query, "second", defaultSecondLine(item.key)));
  const primaryMap = new Map(monthlyRows(item.points).map((point) => [point[0].slice(0, 7), point[1]]));
  const secondMap = new Map(monthlyRows(second?.points ?? []).map((point) => [point[0].slice(0, 7), point[1]]));
  const latestYear = Number(item.points.at(-1)![0].slice(0, 4));
  const years = [latestYear - 2, latestYear - 1, latestYear];
  function cell(year: number, month: number) {
    const date = `${year}-${String(month + 1).padStart(2, "0")}`;
    return (
      <td key={date}>
        {number(primaryMap.get(date), item.key === "selic" ? 4 : 2)}
        {second && <small>{number(secondMap.get(date), second.key === "selic" ? 4 : 2)}</small>}
      </td>
    );
  }
  function total(year: number) {
    let kind: "inflation" | "points" | "relative" = "relative";
    if (item.unit.startsWith("percent")) kind = "points";
    if (["ipca", "inpc"].includes(item.key)) kind = "inflation";
    const value = yearTotal(item.points, year, kind);
    if (value === null) return "dados insuficientes";
    if (kind === "inflation") return number(value) + "%";
    return formatChange(value, kind === "points");
  }
  return (
    <div className="card">
      <div className="card-head">
        <div>
          <h6>Mês a mês</h6>
          <span className="meta">
            {item.label} ({item.unitLabel}); abaixo, {second?.label ?? "sem segunda série"} ({second?.unitLabel}). Último valor publicado em cada mês.
          </span>
        </div>
        <UrlChoice label="Segunda linha" field="second" value={second?.key ?? ""} options={series.map((entry) => [entry.key, entry.label])} />
      </div>
      <div className="tw monthly-desktop">
        <table className="grid tight">
          <thead>
            <tr>
              <th>Ano</th>
              {months.map((month) => (
                <th key={month}>{month}</th>
              ))}
              <th>No ano</th>
            </tr>
          </thead>
          <tbody>
            {years.map((year) => (
              <tr key={year}>
                <td>{year}</td>
                {months.map((_, index) => cell(year, index))}
                <td className="sum">
                  {["ipca", "inpc"].includes(item.key) ? total(year) : <ChangeLabel value={yearTotal(item.points, year, item.unit.startsWith("percent") ? "points" : "relative")} text={total(year)} />}
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      <div className="tw monthly-phone">
        <table className="grid tight">
          <thead>
            <tr>
              <th>Mês</th>
              {years.map((year) => (
                <th key={year}>{year}</th>
              ))}
            </tr>
          </thead>
          <tbody>
            {months.map((month, index) => (
              <tr key={month}>
                <td>{month}</td>
                {years.map((year) => cell(year, index))}
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </div>
  );
}
/** Series detail with four sections and calculations from the pinned public snapshot. */
export function SeriesView({ item, series, period, query, generatedAt }: { item: DisplaySeries; series: DisplaySeries[]; period: Period; query: SeriesViewChoices; generatedAt: string }) {
  const publication = publicationLabel(generatedAt);
  const tab = query.tab ?? "historico";
  const marks = cycleMarks(item, period);
  const latest = item.points.at(-1)!;
  const annualChange =
    item.key.startsWith("focus_") && item.key.endsWith("fim_ano")
      ? `previsão para o fim de ${latest[0].slice(0, 4)}`
      : `${formatChange(change12(item.points, item.unit.startsWith("percent")), item.unit.startsWith("percent"))} em 12 meses`;
  const real = series.find((entry) => entry.key === "juro_real");
  const latestDecision = decisions(item).at(-1);
  const actions = (
    <div className="acts">
      <Link prefetch={false} className="btn primary" href={`/comparar?selected=${item.key},selic_meta`}>
        Comparar
      </Link>
      <Link prefetch={false} className="btn" href={ACCESS_PATH}>
        Baixar os dados
      </Link>
      <FollowButton seriesKey={item.key} noun="série" />
    </div>
  );
  return (
    <>
      <div className="crumbs">
        <Link prefetch={false} href="/">Início</Link>
        <span>›</span>
        <Link prefetch={false} href="/series">Séries</Link>
        <span>›</span>
        <span>{item.label}</span>
      </div>
      <SeriesLayout
        title={<NameRow title={item.label} subtitle={`${item.code} · ${item.sourceLabel} · ${item.frequencyLabel} · ${item.unitLabel}`} />}
        actions={actions}
        summary={<Summary item={item} series={series} period={period} />}
        hero={
          <div className="col" style={{ gap: 8 }}>
            <div className="big">
              {show(item, latest[1])}
              {item.unit === "percent_per_year" && <small>a.a.</small>}
            </div>
            <div className="delta">
              <span>
                <ChangeLabel value={change12(item.points, item.unit.startsWith("percent"))} text={annualChange.replace(" em 12 meses", "")} /> em 12 meses
              </span>
              {item.key === "selic_meta" && !real && <span role="status">Juro real indisponível nesta publicação.</span>}
              {item.key === "selic_meta" && real && <span>{show(real, real.points.at(-1)![1])} de juro real</span>}
              <span>
                Último valor de {observationDate(item, latest[0])}
                {item.key === "selic_meta" && latestDecision && ` · desde ${dateLabel(latestDecision.date)}`}
                {item.returnNote && ` · ${item.returnNote}`}
              </span>
            </div>
          </div>
        }
      />
      <SeriesTabs value={tab} />
      {(item.empty > 0 || item.missing > 0) && (
        <p className="notice" role="status">
          Parte dos dados está indisponível. Os valores publicados continuam acessíveis.
        </p>
      )}
      {tab === "qualidade-e-origem" && (
        <>
          <QualityCard item={item} publication={publication} />
          <SourcePublication series={series} publication={publication} />
        </>
      )}
      {tab === "mes-a-mes" && <MonthlyTable item={item} series={series} query={query} />}
      {["historico", "indicadores"].includes(tab) && (
        <>
          {tabShowsComparison(tab) && (
            <div className="g">
              <div className="s8">
                <HistoryCard item={item} series={series} query={query} period={period} publication={publication} />
              </div>
              <div className="s4 col">
                <div className="card">
                  <h6>{item.key === "selic_meta" ? "Marcos do ciclo" : "Datas e valores do período"}</h6>
                  <ol className="marks">
                    {marks.map((mark, index) => (
                      <li key={mark.date}>
                        <i>{index + 1}</i>
                        <div>
                          <b>{mark.title}</b>
                          <small>{mark.detail}</small>
                        </div>
                        <span>
                          {monthText(mark.date)}
                          <b>{show(item, mark.value)}</b>
                        </span>
                      </li>
                    ))}
                  </ol>
                </div>
                <QualityCard item={item} publication={publication} compact />
              </div>
            </div>
          )}
          {tab === "indicadores" ? (
            <>
              <BarsCard item={item} period={period} />
              <BandCard series={series} period={period} />
            </>
          ) : (
            <div className="g">
              <div className="s6">
                <BarsCard item={item} period={period} />
              </div>
              <div className="s6">
                <BandCard series={series} period={period} />
              </div>
            </div>
          )}
          <Related series={series} period={period} />
          {tabShowsSecondLine(tab) && <MonthlyTable item={item} series={series} query={query} />}
        </>
      )}
    </>
  );
}
