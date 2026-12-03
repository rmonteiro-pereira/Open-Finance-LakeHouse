const DAY_MS = 86_400_000;

/** The newest snapshot may be this many days old and the data still counts as updated. */
export const MAX_FRESH_AGE_DAYS = 2;

export type DataStatus = { kind: "updated" | "paused" | "unreadable"; sentence: string };

const dayFormat = new Intl.DateTimeFormat("pt-BR", { day: "numeric", month: "long", year: "numeric", timeZone: "UTC" });

/** Turns the time the newest snapshot was generated into the sentence the home page shows. */
export function describeDataStatus(generatedAt: string, now: Date): DataStatus {
  const generated = new Date(generatedAt);
  if (Number.isNaN(generated.getTime())) {
    throw new Error(`snapshot generated_at is not a date: ${JSON.stringify(generatedAt)}`);
  }
  const ageDays = (now.getTime() - generated.getTime()) / DAY_MS;
  const date = dayFormat.format(generated);
  if (ageDays <= MAX_FRESH_AGE_DAYS) {
    return { kind: "updated", sentence: `Dados atualizados em ${date}` };
  }
  return { kind: "paused", sentence: `Coleta pausada desde ${date}` };
}
