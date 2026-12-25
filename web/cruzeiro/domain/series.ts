import type { Attribution, CatalogIndex, PublicSnapshot, PublicSeries } from "../../server/snapshot";
import { familyNames, frequencyNames, seriesMetadata, sourceNames, unitNames } from "./metadata";
import { change12, dateLabel, formatValue, monthlyRows, type Point, shiftMonths, periodPoints } from "./numbers";

/** A public series and the observations available in its release. */
export type DisplaySeries = PublicSeries & {
  attributions?: Attribution[];
  label: string;
  sourceLabel: string;
  family: string;
  unitLabel: string;
  frequencyLabel: string;
  code: string;
  layer: string;
  points: Point[];
  empty: number;
  repeated: number;
  missing: number;
  age: number;
  onTime: boolean;
  /** When a series on a planned pause returns, in the words of the pages; null for every other series. */
  returnNote: string | null;
};
/** Catalog row sent to the browser, without the observation history. */
export type CatalogRow = Pick<DisplaySeries, "key" | "label" | "code" | "source" | "sourceLabel" | "family" | "frequencyLabel" | "last_date" | "onTime" | "returnNote" | "unit"> & {
  latest: Point;
  annualChange: number | null;
  trend: Point[];
};
/** Keys withheld until source permission and public values exist. */
export const withheldKeys = new Set(["cdi", "cdi_anual", "igp_m", "igp_di", "igp_10", "ipc_fipe", "igpm_12m"]);

/**
 * Whether the source of a series is on a planned pause at the date of a release.
 * The catalog names the last day of the pause, so a series that does not return in time counts as late from the next day.
 */
export function isOnPlannedPause(item: Pick<PublicSeries, "expected_back_by">, asOf: string): boolean {
  return !!item.expected_back_by && asOf.slice(0, 10) <= item.expected_back_by;
}

function ageInDays(lastDate: string, asOf: string): number {
  return Math.floor((Date.parse(asOf) - Date.parse(lastDate)) / 86_400_000);
}

/**
 * Whether the newest observation is as recent as the source allows, by the limit the catalog gives for the series.
 * A snapshot from before the limit was published cannot tell, so none of its series is called late.
 */
export function isOnTime(item: Pick<PublicSeries, "expected_back_by" | "freshness_limit_days">, lastDate: string, asOf: string): boolean {
  if (!item.freshness_limit_days || isOnPlannedPause(item, asOf)) return true;
  return ageInDays(lastDate, asOf) <= item.freshness_limit_days;
}

/** The survey returns in January asking about the new year, which is the year of the last day of the pause. */
function plannedReturn(item: PublicSeries, asOf: string): string | null {
  return isOnPlannedPause(item, asOf) ? `volta em janeiro, com ${item.expected_back_by!.slice(0, 4)}` : null;
}

function decorate(item: PublicSeries, raw: PublicSnapshot["observations"][string], generatedAt: string): DisplaySeries {
  const metadata = seriesMetadata[item.key];
  const points: Point[] = raw.flatMap((row) => (row.value === null ? [] : [[row.date, row.value] as Point]));
  const dates = raw.map((row) => row.date);
  const months = new Set(dates.map((date) => date.slice(0, 7)));
  const monthIndex = (date: string) => Number(date.slice(0, 4)) * 12 + Number(date.slice(5, 7));
  const missing = dates.length && item.frequency !== "annual" ? monthIndex(dates[dates.length - 1]) - monthIndex(dates[0]) + 1 - months.size : 0;
  const newestDate = points.at(-1)?.[0] ?? generatedAt;
  return {
    ...item,
    label: metadata?.display_name ?? item.name,
    sourceLabel: sourceNames[item.source] ?? item.source,
    family: item.key === "ibc_br" ? "Atividade" : (familyNames[item.domain] ?? item.domain),
    unitLabel: unitNames[item.unit] ?? item.unit,
    frequencyLabel: frequencyNames[item.frequency] ?? item.frequency,
    code: metadata?.sgs_code ? `SGS ${metadata.sgs_code}` : ({ bacen_focus: "Focus, Banco Central", ibge: "IBGE, PNAD Contínua", ipea: "Ipea", calculated: "calculada" }[item.source] ?? item.key),
    layer: metadata?.layer ?? "prata",
    points,
    age: ageInDays(newestDate, generatedAt),
    onTime: isOnTime(item, newestDate, generatedAt),
    returnNote: plannedReturn(item, generatedAt),
    empty: raw.length - points.length,
    repeated: dates.length - new Set(dates).size,
    missing,
  };
}

function inflationRows(points: Point[]) {
  const months = monthlyRows(points);
  return months.flatMap((row, index) => {
    const window = months.slice(index - 11, index + 1);
    if (index < 11 || window[0][0].slice(0, 7) !== shiftMonths(row[0], -11).slice(0, 7)) return [];
    return [{ date: row[0], value: (window.reduce((level, point) => level * (1 + point[1] / 100), 1) - 1) * 100 }];
  });
}

function calculatedSeries(snapshot: PublicSnapshot, catalog: DisplaySeries[]): DisplaySeries[] {
  const source = catalog.find((item) => item.key === "ipca");
  if (!source) return [];
  const real = snapshot.tables.mart_real_interest ?? [];
  const result: DisplaySeries[] = [];
  for (const [key, label, column] of [
    ["ipca_12m", "IPCA em 12 meses", "ipca_accum_12m"],
    ["juro_real", "Juro real", "real_interest_rate"],
  ]) {
    const raw =
      key === "ipca_12m"
        ? inflationRows(source.points)
        : real.filter((row) => row[column] !== null && Number.isFinite(Number(row[column]))).map((row) => ({ date: (row.month as Date).toISOString().slice(0, 10), value: Number(row[column]) }));
    const item = decorate(
      {
        ...source,
        key,
        name: label,
        source: "calculated",
        domain: key === "juro_real" ? "rates" : "inflation",
        unit: key === "juro_real" ? "percent_per_year" : "percent",
        frequency: "monthly",
        rows: raw.length,
        first_date: raw[0]?.date ?? null,
        last_date: raw.at(-1)?.date ?? null,
      },
      raw,
      snapshot.manifest.generated_at,
    );
    const inputs = key === "juro_real" ? [source, catalog.find((series) => series.key === "selic_meta")] : [source];
    item.attributions = inputs.flatMap((series) => (series?.attribution ? [series.attribution] : []));
    item.attribution = undefined;
    result.push({ ...item, label, layer: "ouro" });
  }
  const inpc = catalog.find((item) => item.key === "inpc");
  if (inpc) {
    const raw = inflationRows(inpc.points);
    result.push({
      ...decorate(
        { ...inpc, key: "inpc_12m", name: "INPC em 12 meses", source: "calculated", rows: raw.length, first_date: raw[0]?.date ?? null, last_date: raw.at(-1)?.date ?? null },
        raw,
        snapshot.manifest.generated_at,
      ),
      label: "INPC em 12 meses",
      layer: "ouro",
    });
  }
  return result.filter((item) => item.points.length > 0);
}

/** Prepare labels and measured quality from one release; no mock values are used. */
export function prepareSeries(snapshot: PublicSnapshot): DisplaySeries[] {
  const catalog = snapshot.catalog
    .filter((item) => !withheldKeys.has(item.key) && item.redistribution === "open" && (snapshot.observations[item.key]?.length ?? 0) > 0)
    .map((item) => decorate(item, snapshot.observations[item.key], snapshot.manifest.generated_at))
    .filter((item) => item.points.length);
  const all = [...catalog, ...calculatedSeries(snapshot, catalog)];
  return orderSeries(all);
}

/** Series in the order the catalog shows them: the priority keys first, then the metadata order, then the rest as published. */
function orderSeries<T extends { key: string }>(items: T[]): T[] {
  const priority = ["selic_meta", "over", "juro_real", "ipca_12m", "selic", ...Object.keys(seriesMetadata)];
  return [...items].sort((first, second) => {
    const firstRank = priority.indexOf(first.key);
    const secondRank = priority.indexOf(second.key);
    return (firstRank < 0 ? priority.length : firstRank) - (secondRank < 0 ? priority.length : secondRank);
  });
}

/** Catalog series the site lists: open, not withheld and with at least one observation (the catalog row count). */
function publishedCatalog(catalog: PublicSeries[]): PublicSeries[] {
  return catalog.filter((item) => !withheldKeys.has(item.key) && item.redistribution === "open" && (item.rows ?? 0) > 0);
}

/** The header search entry of one series. */
export type SearchEntry = { key: string; label: string; code: string; sourceLabel: string };

// A twelve-month change needs twelve monthly observations before the first value exists.
const MONTHS_FOR_TWELVE_MONTH_CHANGE = 12;

/**
 * The series the header search lists, read from the catalog alone so the layout never parses observations.
 * It follows the same rules as `prepareSeries`: withheld and non-open series are left out, and so are series without observations (the catalog row count),
 * and the calculated series appear when their inputs exist. The result is in the same order.
 */
export function indexSeries({ catalog, generatedAt, hasRealInterest }: CatalogIndex): SearchEntry[] {
  const published = publishedCatalog(catalog);
  const entries = published.map((item) => ({ item, label: undefined as string | undefined }));
  const ipca = published.find((item) => item.key === "ipca");
  if (ipca) {
    const inpc = published.find((item) => item.key === "inpc");
    if ((ipca.rows ?? 0) >= MONTHS_FOR_TWELVE_MONTH_CHANGE) entries.push({ item: { ...ipca, key: "ipca_12m", name: "IPCA em 12 meses", source: "calculated" }, label: "IPCA em 12 meses" });
    if (hasRealInterest) entries.push({ item: { ...ipca, key: "juro_real", name: "Juro real", source: "calculated" }, label: "Juro real" });
    if (inpc && (inpc.rows ?? 0) >= MONTHS_FOR_TWELVE_MONTH_CHANGE) entries.push({ item: { ...inpc, key: "inpc_12m", name: "INPC em 12 meses", source: "calculated" }, label: "INPC em 12 meses" });
  }
  const decorated = entries.map(({ item, label }) => {
    const series = decorate(item, [], generatedAt);
    return { key: series.key, label: label ?? series.label, code: series.code, sourceLabel: series.sourceLabel };
  });
  return orderSeries(decorated);
}
/** The numbers on the home page: how many series are listed and how many sources they come from. */
export type HomeFigures = { series: number; sources: number };

/**
 * The home page figures, read from the catalog alone so the page never parses observations.
 * They equal what `prepareSeries` gives without the gold layer: the calculated series are all gold, so only catalog series count.
 */
export function homeFigures({ catalog }: CatalogIndex): HomeFigures {
  const listed = publishedCatalog(catalog).filter((item) => (seriesMetadata[item.key]?.layer ?? "prata") !== "ouro");
  const sources = new Set(listed.map((item) => sourceNames[item.source] ?? item.source));
  return { series: listed.length, sources: sources.size };
}

/** The date of the newest Selic target observation, for the "Dados até" note. It is the catalog's last date, as `prepareSeries` carries it. */
export function latestSelicDate({ catalog }: CatalogIndex): string | null {
  const selic = catalog.find((item) => item.key === "selic_meta" && item.redistribution === "open" && (item.rows ?? 0) > 0);
  return selic?.last_date ?? null;
}

/** Unit-aware value label for a series. */
export function show(item: Pick<DisplaySeries, "key" | "unit">, value: number | null | undefined): string {
  return formatValue(item.unit, value, item.key === "selic" ? 4 : 2);
}
/** Small chart points are exactly the monthly closes rendered by the catalog. */
export function catalogRow(item: DisplaySeries): CatalogRow {
  const { points, key, label, code, source, sourceLabel, family, frequencyLabel, last_date, onTime, returnNote, unit } = item;
  return {
    key,
    label,
    code,
    source,
    sourceLabel,
    family,
    frequencyLabel,
    last_date,
    onTime,
    returnNote,
    unit,
    latest: points[points.length - 1],
    annualChange: item.key.startsWith("focus_") && item.key.endsWith("fim_ano") ? null : change12(points, item.unit.startsWith("percent")),
    trend: periodPoints(points, "1A"),
  };
}

/** A year-end Focus forecast changes its target year in January. */
export function isYearEndForecast(key: string): boolean {
  return key.startsWith("focus_") && key.endsWith("fim_ano");
}

/** Which year a year-end forecast is about and the day of its survey, so that a paused forecast is not read as today's. */
export function yearEndSurvey(item: Pick<DisplaySeries, "last_date" | "returnNote">): string {
  const year = item.last_date!.slice(0, 4);
  const dayAndMonth = dateLabel(item.last_date).slice(0, 5);
  const lastOfYear = item.returnNote ? ", a última do ano" : "";
  return `previsão para o fim de ${year}, pesquisa de ${dayAndMonth}${lastOfYear}`;
}

/** The sentence the approved screens show beside a year-end Focus forecast. */
export const YEAR_END_NOTE = "Em janeiro, a previsão passa a se referir ao fim do novo ano.";

/** The sentence for one year-end forecast, which also says when the forecast returns while its survey is paused. */
export function yearEndNote(item: Pick<DisplaySeries, "returnNote">): string {
  return item.returnNote ? `${YEAR_END_NOTE} A previsão ${item.returnNote}.` : YEAR_END_NOTE;
}

function namedReturn(item: Pick<DisplaySeries, "label" | "returnNote">): string {
  return `${item.label}: ${item.returnNote}.`;
}

/** The sentence for several series together, where each paused forecast needs its name. */
export function yearEndNoteOf(items: Pick<DisplaySeries, "label" | "returnNote">[]): string {
  const returns = items.filter((item) => item.returnNote).map(namedReturn);
  return [YEAR_END_NOTE, ...returns].join(" ");
}

/**
 * The note the approved screens add when a year-end Focus series is only the comparison line of a series page.
 * When the page's own series is a year-end forecast the page already shows the sentence, so only a pause of the comparison is added.
 */
export function comparisonForecastNote(item: Pick<DisplaySeries, "key">, comparison: Pick<DisplaySeries, "key" | "label" | "returnNote"> | undefined): string | null {
  if (!comparison || comparison.key === item.key || !isYearEndForecast(comparison.key)) return null;
  if (isYearEndForecast(item.key)) return comparison.returnNote ? namedReturn(comparison) : null;
  return `Focus para o fim do ano: ${yearEndNote(comparison)}`;
}
