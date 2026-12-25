import { expect, test } from "bun:test";
import { decodeHistoryDays, encodeHistoryDays } from "./history-days";

for (const days of [[], ["2026-12-24"], ["2026-12-23", "2026-12-24", "2026-12-28", "2026-12-30", "2027-01-04"], ["2024-02-28", "2024-02-29", "2024-03-01", "2024-03-04", "2025-01-02"]]) {
  test(`history days round-trip ${days.length} dates through holidays and year ends`, () => {
    expect(decodeHistoryDays(encodeHistoryDays(days))).toEqual(days);
  });
}

test("history encoder rejects partial-day gaps", () => {
  expect(() => encodeHistoryDays(["2026-12-24", "2026-12-25T12:00:00Z"])).toThrow("whole number of days");
});
