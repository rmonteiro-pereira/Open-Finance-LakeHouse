const DAY_MS = 86_400_000;

/** The newest snapshot may be this many days old and the data still counts as updated. */
export const MAX_FRESH_AGE_DAYS = 2;

/** Two machines may disagree on the time by this much before a snapshot counts as coming from the future. */
const MAX_CLOCK_SKEW_DAYS = 1 / 24;

export type DataStatus = { kind: "updated" | "paused" | "unreadable"; sentence: string };

const dayFormat = new Intl.DateTimeFormat("pt-BR", { day: "numeric", month: "long", year: "numeric", timeZone: "UTC" });

/** Turns the time the newest snapshot was generated into the sentence the home page shows. */
export function describeDataStatus(generatedAt: string, now: Date): DataStatus {
  // The manifest is outside input: a null would otherwise read as 1970, and a future date as fresh.
  const generated = new Date(typeof generatedAt === "string" ? generatedAt : Number.NaN);
  const ageDays = (now.getTime() - generated.getTime()) / DAY_MS;
  if (Number.isNaN(ageDays) || ageDays < -MAX_CLOCK_SKEW_DAYS) {
    throw new Error(`snapshot generated_at is not a usable date: ${JSON.stringify(generatedAt)}`);
  }
  const date = dayFormat.format(generated);
  if (ageDays <= MAX_FRESH_AGE_DAYS) {
    return { kind: "updated", sentence: `Dados atualizados em ${date}` };
  }
  return { kind: "paused", sentence: `Coleta pausada desde ${date}` };
}
