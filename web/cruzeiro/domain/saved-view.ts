import { formatChange } from "./numbers";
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
  change: string;
  changeValue: number | null;
  trend: number[];
};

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
    change: formatChange(row.annualChange, row.unit.startsWith("percent")).replace(" p.p.", " p.p."),
    changeValue: row.annualChange,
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
