import { number } from "./numbers";
import { dayChange } from "./stock-figures";
import { stockPath } from "./stock-path";
import { stockKey } from "./stock-series";
import type { StockSummary } from "./stock-types";
import { catalogRow, show, withheldKeys, type CatalogRow, type DisplaySeries } from "./series";

/** What the Minhas séries list needs about one catalog series. Plain data, so a server page can hand it to the browser. */
export type SeriesCard = {
  key: string;
  name: string;
  source: string;
  href: string;
  value: string;
  valueNote: string;
  date: string;
  /** When a series on a planned pause returns; absent for every other card. */
  returnNote?: string | null;
  change: string;
  changeValue: number | null;
  /** What the change measures, shown under it on narrow screens. */
  changeNote: string;
  trend: number[];
};

function arrow(change: number): string {
  if (change > 0) return "▲ ";
  if (change < 0) return "▼ ";
  return "→ ";
}

/** A change with its arrow and an explicit sign, so the direction never relies on colour. */
export function signedChange(change: number | null, unit: "%" | " p.p."): string {
  if (change === null) return "Sem base em 12 meses";
  const sign = change >= 0 ? "+" : "";
  return `${arrow(change)}${sign}${number(change)}${unit}`;
}

/** The twelve monthly closes behind the small chart of a followed series. */
export function seriesCard(row: CatalogRow): SeriesCard {
  const index = row.unit === "index";
  return {
    key: row.key,
    name: row.label,
    source: `${row.sourceLabel} · ${row.code}`,
    href: `/series/${encodeURIComponent(row.key)}`,
    value: index ? show(row, row.latest[1]).replace(" índice", "") : show(row, row.latest[1]),
    valueNote: index ? "índice" : row.unit === "percent_per_year" ? "a.a." : "",
    date: row.latest[0],
    returnNote: row.returnNote,
    change: signedChange(row.annualChange, row.unit.startsWith("percent") ? " p.p." : "%"),
    changeValue: row.annualChange,
    changeNote: "Em 12 meses",
    trend: row.trend.map(([, value]) => value),
  };
}

/** Cards for every series the site publishes, by key. Withheld series are absent, as everywhere else. */
export function seriesCards(series: DisplaySeries[]): Record<string, SeriesCard> {
  const cards: Record<string, SeriesCard> = {};
  for (const item of series) {
    if (withheldKeys.has(item.key) || item.points.length === 0) continue;
    cards[item.key] = seriesCard(catalogRow(item));
  }
  return cards;
}

/** The small chart's polyline points inside a 152 by 44 box, or an empty string when there are fewer than two values. */
export function sparklinePoints(values: number[]): string {
  if (values.length < 2) return "";
  const low = Math.min(...values);
  const spread = Math.max(...values) - low || 1;
  return values.map((value, index) => `${(4 + (index / (values.length - 1)) * 144).toFixed(1)},${(36 - ((value - low) / spread) * 28).toFixed(1)}`).join(" ");
}

/** A followed stock: last close and the change on the last trading day, from the stock readers. */
export function stockCard(summary: StockSummary): SeriesCard {
  const change = dayChange(summary.last);
  return {
    key: stockKey(summary.company.code),
    name: summary.company.name,
    source: `B3 · ${summary.company.code}`,
    href: stockPath(summary.company.code),
    value: `R$ ${number(summary.last.close)}`,
    valueNote: "",
    date: summary.last.date,
    change: signedChange(change, "%"),
    changeValue: change,
    changeNote: "No dia",
    trend: summary.recent.map((row) => row.close),
  };
}

/** Cards for the watchlist stocks the release carries, by `acao_<CODE>` key. */
export function stockCards(summaries: StockSummary[]): Record<string, SeriesCard> {
  return Object.fromEntries(summaries.map((summary) => [stockKey(summary.company.code), stockCard(summary)]));
}
