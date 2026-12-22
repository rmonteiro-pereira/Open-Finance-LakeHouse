import type { Period } from "./numbers";
import { NO_COMPARISON, type ParsedQuery } from "./query";

type SeriesTab = NonNullable<ParsedQuery["tab"]>;

/**
 * What a series page shows, reduced to the values that change its output.
 * It is the cache key of the rendered page together with the release, so two addresses that draw the same page share one entry.
 * Only pages with the default comparison and second line are cached, so those two choices are not part of it.
 * `year` is part of the key because the yearly totals depend on the current calendar year.
 */
export type SeriesViewRequest = { seriesKey: string; period: Period; tab: SeriesTab; year: number };

/** The only parts of the address that `SeriesView` reads. The cache key is built from exactly these, so a new field must be added here and to the key. */
export type SeriesViewChoices = Pick<ParsedQuery, "tab" | "comparison" | "second">;

/** The history tab draws the comparison line, and the history and month-by-month tabs draw the second line of the monthly table. `SeriesView` uses the same rules to decide what to draw. */
export function tabShowsComparison(tab: SeriesTab): boolean {
  return tab === "historico";
}

export function tabShowsSecondLine(tab: SeriesTab): boolean {
  return tab === "historico" || tab === "mes-a-mes";
}

/**
 * Series measured per day (the daily Selic is about 0.05%). Next to any yearly or 12-month rate on the same axis they are a flat line at zero, so they open alone.
 * The page cache decides from the key alone, which is why this is a list of keys and not a rule on the unit.
 */
const DRAWN_ALONE = new Set(["selic"]);

/** The comparison a series shows when the address does not choose one. */
export function defaultComparison(seriesKey: string): string {
  if (DRAWN_ALONE.has(seriesKey)) return NO_COMPARISON;
  return seriesKey === "ipca_12m" ? "selic_meta" : "ipca_12m";
}

/** The second line of the monthly table a series shows when the address does not choose one. */
export function defaultSecondLine(seriesKey: string): string {
  return seriesKey === "juro_real" ? "ipca_12m" : "juro_real";
}

/** A choice the tab does not show, or one equal to the default, draws the same page as no choice. */
function isDefaultChoice(shown: boolean, chosen: string | undefined, fallback: string): boolean {
  return !shown || !chosen || chosen === fallback;
}

/**
 * The key under which a series page is cached, or null when the address asks for a non-default comparison or second line.
 * Those pages are drawn on demand: they are a long tail of combinations and would push the release itself out of the cache budget.
 */
export function cacheableSeriesView(seriesKey: string, period: Period, query: ParsedQuery, year: number): SeriesViewRequest | null {
  const tab = query.tab ?? "historico";
  const comparisonIsDefault = isDefaultChoice(tabShowsComparison(tab), query.comparison, defaultComparison(seriesKey));
  const secondIsDefault = isDefaultChoice(tabShowsSecondLine(tab), query.second, defaultSecondLine(seriesKey));
  if (!comparisonIsDefault || !secondIsDefault) return null;
  return { seriesKey, period, tab, year };
}
