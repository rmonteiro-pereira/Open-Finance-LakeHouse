// Which day a loading page stands for, before any data is read.

const DAY_IN_MILLISECONDS = 86_400_000;

function isTradingDay(day: Date): boolean {
  const isWeekend = day.getUTCDay() === 0 || day.getUTCDay() === 6;
  const isNewYear = day.getUTCMonth() === 0 && day.getUTCDate() === 1;
  return !isWeekend && !isNewYear;
}

/** The date in UTC, on the server and in the browser alike. */
export function todayInUtc(): string {
  return new Date().toISOString().slice(0, 10);
}

/**
 * The day that the loaded page most likely shows: the last trading day before today, since the data of a day comes out after it.
 * New Year is the only holiday that is skipped, because it is the only one on which a bond matures. After another holiday the day may be one too late,
 * so a meeting held on its eve is missing from the list. The date in UTC changes at 21:00 in Brasília, so in the evening the day may be one ahead too.
 * In both cases the page corrects itself when the data arrives.
 */
export function likelyDataDay(today: string): string {
  let day = new Date(Date.parse(today) - DAY_IN_MILLISECONDS);
  while (!isTradingDay(day)) day = new Date(day.getTime() - DAY_IN_MILLISECONDS);
  return day.toISOString().slice(0, 10);
}
