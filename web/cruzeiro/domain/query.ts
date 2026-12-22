import type { Period } from "./numbers";
import { isWatchlistCode } from "./stock-companies";
import { stockCodeFromKey } from "./stock-series";
/** App Router query parameters at the page boundary. */
export type Query = Record<string, string | string[] | undefined>;
/** Read a scalar value, rejecting repeated URL fields. */
export function field(query: Query, key: string, fallback = ""): string {
  const value = query[key];
  return typeof value === "string" ? value : fallback;
}
/** Parse supported periods with the approved two-year default. */
export function parsePeriod(query: Query): Period {
  const value = field(query, "period");
  return ["Tudo", "2A", "1A", "6M"].includes(value) ? (value as Period) : "2A";
}
/** A key is usable when the release carries it and, for a stock key, the stock is on the watchlist. */
function isAvailableKey(key: string, keys: string[]): boolean {
  const stockCode = stockCodeFromKey(key);
  if (stockCode !== null && !isWatchlistCode(stockCode)) return false;
  return keys.includes(key);
}
/** Build a URL preserving the remaining catalog or series selections. */
export function queryHref(path: string, query: Query, updates: Record<string, string>): string {
  const params = new URLSearchParams();
  for (const [key, value] of Object.entries(query)) {
    if (typeof value === "string") params.set(key, value);
    if (Array.isArray(value)) for (const entry of value) params.append(key, entry);
  }
  for (const [key, value] of Object.entries(updates)) {
    if (value) params.set(key, value);
    else params.delete(key);
  }
  return `${path}?${params}`;
}

const enumValues = {
  family: ["Todas", "Juros", "Inflação", "Câmbio", "Atividade", "Crédito", "Fiscal", "Trabalho"],
  source: ["Banco Central", "IBGE", "Ipea"],
  frequency: ["daily", "weekly", "monthly", "quarterly", "annual"],
  layer: ["bronze", "prata", "ouro"],
  status: ["ok", "late"],
  order: ["catalog", "name", "family", "date", "value"],
  period: ["Tudo", "2A", "1A", "6M"],
  mode: ["Base 100", "Variação %"],
  window: ["1", "3", "6", "12", "24"],
  // 41 and 50 come from links shared before "todas" existed; they still show that many rows.
  size: ["5", "10", "25", "todas", "41", "50"],
  set: ["Macro Brasil", "Juros", "Inflação", "Câmbio", "Contas públicas"],
  state: ["loading", "error", "empty", "partial"],
} as const;
/** Validated URL state shared by all public controls. */
/** The comparison choice that draws a series alone. It shares the comparison field with the series keys, so no series key may be "nenhuma". */
export const NO_COMPARISON = "nenhuma";
export type ParsedQuery = Partial<{ [Name in keyof typeof enumValues]: (typeof enumValues)[Name][number] }> & {
  q?: string;
  product?: string;
  indexer?: string;
  page?: string;
  columns?: string[];
  selected?: string;
  marked?: string;
  comparison?: string;
  second?: string;
  highlight?: string;
  tab?: "historico" | "indicadores" | "mes-a-mes" | "qualidade-e-origem" | "api" | "mcp";
};
/** Parse a page index as an integer and clamp it to the available rows. */
export function catalogPage(value: string, count: number, size: number): number {
  const requested = Number(value);
  const page = Number.isSafeInteger(requested) ? requested : 0;
  return Math.max(0, Math.min(Math.max(0, Math.ceil(count / size) - 1), page));
}
/** Validate all URL fields once against declared choices and available public keys. */
export function parseQuery(raw: Query, keys: string[], screen: "catalog" | "series" | "comparison" | "public"): ParsedQuery {
  const parsed = Object.fromEntries(
    Object.entries(enumValues).flatMap(([name, options]) => {
      const value = field(raw, name);
      return (options as readonly string[]).includes(value) ? [[name, value]] : [];
    }),
  ) as ParsedQuery;
  if (typeof raw.q === "string") parsed.q = raw.q;
  const page = Number(field(raw, "page"));
  if (Number.isSafeInteger(page) && page >= 0) parsed.page = String(page);
  const columns = ["source", "family", "value", "change", "trend", "seen", "status"];
  if (raw.columns !== undefined) {
    const requested = Array.isArray(raw.columns) ? raw.columns : raw.columns.split(",");
    parsed.columns = columns.filter((column) => requested.includes(column));
  }
  for (const name of ["comparison", "second", "highlight"] as const) {
    const value = field(raw, name);
    if (isAvailableKey(value, keys)) parsed[name] = value;
  }
  if (field(raw, "comparison") === NO_COMPARISON) parsed.comparison = NO_COMPARISON;
  const defaults = screen === "comparison" ? "selic_meta,eur_brl,usd_brl,ipca" : "selic_meta";
  const selected = field(raw, "selected", field(raw, "series", defaults));
  if (screen === "comparison" || raw.selected !== undefined) {
    parsed.selected = [...new Set(selected.split(","))].filter((key) => isAvailableKey(key, keys)).join(",") || "none";
  }
  if (parsed.highlight && !parsed.selected?.split(",").includes(parsed.highlight)) delete parsed.highlight;
  parsed.marked = [...new Set(field(raw, "marked", "selic_meta,ipca_12m").split(","))].filter((key) => isAvailableKey(key, keys)).join(",");
  const tabs = screen === "series" ? ["historico", "indicadores", "mes-a-mes", "qualidade-e-origem"] : ["api", "mcp"];
  const tab = field(raw, "tab");
  if (tabs.includes(tab)) parsed.tab = tab as ParsedQuery["tab"];
  return parsed;
}

/** Convert the validated catalog size to its numeric slice length. */
export function catalogSize(query: ParsedQuery, count: number): number {
  const size = query.size ?? "25";
  return size === "todas" ? Math.max(1, count) : Number(size);
}

/** Whether the catalog address carries no filter, search or selection, the only form that is drawn once per release and cached. */
export function isPlainCatalogAddress(rawQuery: Query): boolean {
  return Object.keys(rawQuery).length === 0;
}
