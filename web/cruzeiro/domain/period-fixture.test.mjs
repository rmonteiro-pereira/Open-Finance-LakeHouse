import { expect, test } from "bun:test";
import committed from "./period-fixture.json";
import { extremes, monthlyChanges, periodPoints, periodStart } from "./numbers";

// PERIOD_FIXTURE points to the full example set on this machine. It cannot be committed: see period_fixture.mjs.
const fullFixture = process.env.PERIOD_FIXTURE;
const fixture = fullFixture ? await Bun.file(fullFixture).json() : committed;

test("every window matches the mock's functions on identical observations", () => {
  let checked = 0;
  for (const series of fixture) {
    for (const window of series.windows) {
      const rows = periodPoints(series.rows, window.period);
      expect(periodStart(series.rows, window.period)).toBe(window.start);
      expect(rows).toEqual(series.rows.slice(window.startIndex, window.startIndex + window.count));
      expect(extremes(rows)).toEqual({ minimum: window.minimum, maximum: window.maximum });
      const { minimum, maximum } = extremes(rows);
      const span = maximum[1] - minimum[1];
      const position = span ? ((rows.at(-1)[1] - minimum[1]) / span) * 100 : 50;
      expect(position).toBeCloseTo(window.position, 10);
      expect(monthlyChanges(series.rows, window.period)).toEqual(window.changes);
      checked++;
    }
  }
  expect(checked).toBe(fullFixture ? 164 : 20);
});
