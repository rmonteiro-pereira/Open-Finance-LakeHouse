import type { Attribution, PublicSnapshot, PublicSeries } from "../../server/snapshot";
import { familyNames, frequencyNames, seriesMetadata, sourceNames, unitNames } from "./metadata";
import { change12, formatValue, monthlyRows, type Point, shiftMonths, periodPoints } from "./numbers";

/** A public series and the observations available in its release. */
export type DisplaySeries = PublicSeries & {
  label: string;
  sourceLabel: string;
  family: string;
  unitLabel: string;
  frequencyLabel: string;
  code: string;
  layer: string;
  deadline: number;
  points: Point[];
  empty: number;
  repeated: number;
  missing: number;
  age: number;
  onTime: boolean;
};
/** Catalog row sent to the browser, without the observation history. */
export type CatalogRow = Omit<DisplaySeries, "points"> & { latest: Point; annualChange: number | null; trend: Point[] };
/** Keys withheld until source permission and public values exist. */
export const withheldKeys = new Set(["cdi", "cdi_anual", "igp_m", "igp_di", "igp_10", "ipc_fipe", "igpm_12m"]);

function decorate(item: PublicSeries, raw: PublicSnapshot["observations"][string], generatedAt: string): DisplaySeries {
  const metadata = seriesMetadata[item.key];
  const points: Point[] = raw.flatMap((row) => (row.value === null ? [] : [[row.date, row.value] as Point]));
  const dates = raw.map((row) => row.date);
  const months = new Set(dates.map((date) => date.slice(0, 7)));
  const monthIndex = (date: string) => Number(date.slice(0, 4)) * 12 + Number(date.slice(5, 7));
  const missing = dates.length && item.frequency !== "annual" ? monthIndex(dates[dates.length - 1]) - monthIndex(dates[0]) + 1 - months.size : 0;
  const age = Math.floor((Date.parse(generatedAt) - Date.parse(points.at(-1)?.[0] ?? generatedAt)) / 86_400_000);
  const deadline = metadata?.deadline_days ?? 75;
  return {
    ...item,
    label: metadata?.display_name ?? item.name,
    sourceLabel: sourceNames[item.source] ?? item.source,
    family: item.key === "ibc_br" ? "Atividade" : (familyNames[item.domain] ?? item.domain),
    unitLabel: unitNames[item.unit] ?? item.unit,
    frequencyLabel: frequencyNames[item.frequency] ?? item.frequency,
    code: metadata?.sgs_code ? `SGS ${metadata.sgs_code}` : ({ bacen_focus: "Focus, Banco Central", ibge: "IBGE, PNAD Contínua", ipea: "Ipea", calculated: "calculada" }[item.source] ?? item.key),
    layer: metadata?.layer ?? "prata",
    deadline,
    points,
    age,
    onTime: age <= deadline,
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
    item.attribution = combineAttribution(inputs.flatMap((series) => (series ? [series.attribution] : [])));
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
  return result;
}

function combineAttribution(terms: Attribution[]): Attribution {
  return { ...terms[0], name: [...new Set(terms.map((item) => item.name))].join("; "), condition: [...new Set(terms.map((item) => item.condition))].join(" ") };
}

/** Prepare labels and measured quality from one release; no mock values are used. */
export function prepareSeries(snapshot: PublicSnapshot): DisplaySeries[] {
  const catalog = snapshot.catalog
    .filter((item) => !withheldKeys.has(item.key) && item.redistribution === "open" && (snapshot.observations[item.key]?.length ?? 0) > 0)
    .map((item) => decorate(item, snapshot.observations[item.key], snapshot.manifest.generated_at))
    .filter((item) => item.points.length);
  const all = [...catalog, ...calculatedSeries(snapshot, catalog)];
  const priority = ["selic_meta", "over", "juro_real", "ipca_12m", "selic", ...Object.keys(seriesMetadata)];
  return all.sort((first, second) => {
    const firstRank = priority.indexOf(first.key);
    const secondRank = priority.indexOf(second.key);
    return (firstRank < 0 ? priority.length : firstRank) - (secondRank < 0 ? priority.length : secondRank);
  });
}
/** Unit-aware value label for a series. */
export function show(item: Pick<DisplaySeries, "key" | "unit">, value: number | null | undefined): string {
  return formatValue(item.unit, value, item.key === "selic" ? 4 : 2);
}
/** Small chart points are exactly the monthly closes rendered by the catalog. */
export function catalogRow(item: DisplaySeries): CatalogRow {
  const { points, ...metadata } = item;
  return {
    ...metadata,
    latest: points[points.length - 1],
    annualChange: item.key.startsWith("focus_") && item.key.endsWith("fim_ano") ? null : change12(points, item.unit.startsWith("percent")),
    trend: periodPoints(points, "1A"),
  };
}
