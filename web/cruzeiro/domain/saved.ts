import { z } from "zod";

/** A followed series as `GET /account-api/followed-series` lists it. */
export const followedSeriesSchema = z.object({ series: z.string().min(1), created_at: z.string() });
export type FollowedSeries = z.infer<typeof followedSeriesSchema>;

export const comparisonPeriods = ["all", "2y", "1y", "6m"] as const;
export const comparisonModes = ["base_100", "percent_change"] as const;

/** A saved comparison as `GET /account-api/saved-comparisons` lists it. */
export const savedComparisonSchema = z.object({
  id: z.string().min(1),
  name: z.string(),
  series: z.array(z.string()),
  period: z.enum(comparisonPeriods),
  mode: z.enum(comparisonModes),
  created_at: z.string(),
});
export type SavedComparison = z.infer<typeof savedComparisonSchema>;

/** The most items a person may keep, as the API enforces them. */
export const MAX_FOLLOWED_SERIES = 200;
export const MAX_SAVED_COMPARISONS = 50;
export const MAX_COMPARISON_NAME = 120;
export const MAX_COMPARISON_SERIES = 10;

const periodByQuery = { Tudo: "all", "2A": "2y", "1A": "1y", "6M": "6m" } as const;
const queryByPeriod = { all: "Tudo", "2y": "2A", "1y": "1A", "6m": "6M" } as const;
const modeByQuery = { "Base 100": "base_100", "Variação %": "percent_change" } as const;
const queryByMode = { base_100: "Base 100", percent_change: "Variação %" } as const;

/** The comparison screen's period and mode words as the API stores them. */
export function storedDefinition(period: string, mode: string): { period: SavedComparison["period"]; mode: SavedComparison["mode"] } {
  return { period: periodByQuery[period as keyof typeof periodByQuery] ?? "2y", mode: modeByQuery[mode as keyof typeof modeByQuery] ?? "base_100" };
}

/** The address that reopens a saved comparison on the comparison screen. */
export function comparisonHref(item: Pick<SavedComparison, "series" | "period" | "mode">): string {
  const query = new URLSearchParams({ selected: item.series.join(","), period: queryByPeriod[item.period], mode: queryByMode[item.mode] });
  return `/comparar?${query.toString()}`;
}

/** The text under a saved comparison's name: period, mode and day it was saved. */
export function comparisonDetails(item: Pick<SavedComparison, "period" | "mode" | "created_at">, savedOn: string): string {
  return `${queryByPeriod[item.period]} · ${queryByMode[item.mode]} · Salva em ${savedOn}`;
}

/** A name for a comparison: 1 to 120 characters that are not only spaces. Returns a message when it is not valid. */
export function comparisonNameProblem(name: string): string | null {
  if (name.trim().length === 0) return "Digite um nome com pelo menos um caractere.";
  if (name.length > MAX_COMPARISON_NAME) return `Use no máximo ${MAX_COMPARISON_NAME} caracteres no nome.`;
  return null;
}

/** The series keys of a followed list. */
export function listFollowedSeriesKeys(items: FollowedSeries[]): string[] {
  return items.map((item) => item.series);
}

/** What the follow button knows: not yet read, unreadable, or the person's current state. */
export type FollowStatus = "unknown" | "unavailable" | "following" | "not-following";

/** The button's words for each status. An unreadable list never offers "Seguir", because it could undo a follow the person already made. */
export function followButtonText(status: FollowStatus, noun: "série" | "ação"): { label: string; accessibleName?: string; usable: boolean } {
  if (status === "following") return { label: "Seguindo", accessibleName: `Seguindo. Parar de seguir a ${noun}`, usable: true };
  if (status === "not-following") return { label: `Seguir a ${noun}`, usable: true };
  if (status === "unavailable") return { label: "Seguir indisponível", accessibleName: `Não foi possível ver se você segue esta ${noun}`, usable: false };
  return { label: `Seguir a ${noun}`, usable: false };
}
