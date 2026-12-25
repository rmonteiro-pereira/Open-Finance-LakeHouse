const DAY_MILLISECONDS = 86_400_000;

/** The first ISO day followed by base-36 calendar-day gaps. No business calendar is inferred. */
export function encodeHistoryDays(days: string[]): string {
  if (!days.length) return "";
  const gaps = days
    .slice(1)
    .map((day, index) => {
      const gap = (Date.parse(day) - Date.parse(days[index])) / DAY_MILLISECONDS;
      if (!Number.isInteger(gap)) throw new Error(`History gap from ${days[index]} to ${day} is not a whole number of days`);
      return gap.toString(36);
    })
    .map((gap) => (gap.length === 1 ? gap : `(${gap})`));
  return `${days[0]}${gaps.length ? ":" + gaps.join("") : ""}`;
}

/** Rebuild every published day, including gaps for weekends, holidays and missing publications. */
export function decodeHistoryDays(encoded: string): string[] {
  if (!encoded) return [];
  const [first, gaps] = encoded.split(":");
  let milliseconds = Date.parse(first);
  const days = [first];
  if (gaps === undefined) return days;
  for (const match of gaps.matchAll(/\(([^)]+)\)|([0-9a-z])/g)) {
    const gap = match[1] ?? match[2];
    milliseconds += parseInt(gap, 36) * DAY_MILLISECONDS;
    days.push(new Date(milliseconds).toISOString().slice(0, 10));
  }
  return days;
}

export type EncodedHistory<History extends { days: string[] }> = Omit<History, "days"> & { days: string };

/** Keep the value columns unchanged while compacting their shared calendar. */
export function encodeHistory<History extends { days: string[] }>(history: History): EncodedHistory<History> {
  return { ...history, days: encodeHistoryDays(history.days) };
}

export function decodeHistory<History extends { days: string[] }>(history: EncodedHistory<History>): History {
  return { ...history, days: decodeHistoryDays(history.days) } as History;
}
