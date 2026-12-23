import { expect, test } from "bun:test";
import { meetingsAhead, yearEndMeeting } from "./copom-day";

const MEETINGS_A_YEAR = 8;

/** Every meeting of the years, with a date in the ones whose calendar is known. */
function meetingsOf(years, knownYears) {
  return years.flatMap((year) => Array.from({ length: MEETINGS_A_YEAR }, (_, index) => ({ meeting: `R${index + 1}/${year}`, date: knownYears.includes(year) ? `${year}-0${index + 1}-20` : null })));
}
const listed = (day, rows) => meetingsAhead({ day, forecasts: [], outlooks: [], ...rows }).map(({ key }) => key);

test("the headline is the end of the year after the day, whatever the release knows", () => {
  expect(["2025-12-19", "2025-12-30", "2026-01-02", "2026-12-21", "2027-01-04"].map(yearEndMeeting)).toEqual(["R8/2026", "R8/2026", "R8/2027", "R8/2027", "R8/2028"]);
});

test("the list goes to the end of the second year after the day", () => {
  const everyOutlook = meetingsOf([2026, 2027], [2026]);
  // As on the approved page, a day of 2026 has the rest of its year, 2027 and 2028.
  const inJune = listed("2026-06-24", { outlooks: everyOutlook });
  expect(inJune.slice(-16)).toEqual(meetingsOf([2027, 2028], []).map(({ meeting }) => meeting));
  // A day of 2025 stops at 2027, also in a release whose survey or calendar already goes further.
  expect(listed("2025-12-19", { outlooks: everyOutlook }).at(-1)).toBe("R8/2027");
  expect(listed("2025-12-19", { outlooks: meetingsOf([2026, 2027, 2028], [2026]) }).at(-1)).toBe("R8/2027");
  expect(listed("2025-12-19", { outlooks: everyOutlook })).toHaveLength(16);
  // The survey reaches part of a year. The rest of it is listed without data.
  expect(listed("2026-01-05", { forecasts: meetingsOf([2026, 2027], [2026]).slice(0, 12) }).filter((key) => key.endsWith("/2027"))).toHaveLength(MEETINGS_A_YEAR);
});
