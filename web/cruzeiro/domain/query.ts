import type { Period } from "./numbers";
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
/** Build a URL preserving the remaining catalog or series selections. */
export function queryHref(path: string, query: Query, updates: Record<string, string>): string {
  const params = new URLSearchParams();
  for (const [key, value] of Object.entries(query)) if (typeof value === "string") params.set(key, value);
  for (const [key, value] of Object.entries(updates)) {
    if (value) params.set(key, value);
    else params.delete(key);
  }
  return `${path}?${params}`;
}
