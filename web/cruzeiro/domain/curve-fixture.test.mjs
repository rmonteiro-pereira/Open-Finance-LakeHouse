import { expect, test } from "bun:test";
import { readFileSync } from "node:fs";
import { curveFigures } from "./curve-figures";
import { curveSummary, maturityHistory } from "./curve-history";
import { curveOpeningSentence } from "./curve-reading";
import { MISSING_REAL_REASON } from "./curve-source-texts";
import { SLOPE_NAMES, slopeOn } from "./curve-slope";
import { basisPointChange, rateText, signedPoints } from "./numbers";
import { CURVE_NAMES, lacksRealContracts, termRate } from "./rate-curve";

// test-support/curve-fixture.mjs writes the file by running the functions of the approved page.
// The file of B3's futures stays in a scratch folder: CURVE_FIXTURE names it to run the same comparison there.
const committed = new URL("./curve-fixture.json", import.meta.url);
const location = process.env.CURVE_FIXTURE ?? committed;
const fixture = JSON.parse(readFileSync(location, "utf8"));
const dayAt = (day) => (day === null ? undefined : fixture.days[day]);
const written = (change) => (change === null ? "sem dado" : signedPoints(change));

test("the file in the repository has no contract of B3", () => {
  const { days, quotes } = JSON.parse(readFileSync(committed, "utf8"));
  const instruments = Object.values(days).flatMap((day) => day.instruments);
  expect(instruments.length).toBeGreaterThan(0);
  expect(instruments.filter(({ key }) => /^(DI1|DAP)/.test(key))).toEqual([]);
  expect(instruments.every(({ contracts }) => contracts === null)).toBe(true);
  expect(quotes.every(([, , , contracts]) => contracts === null)).toBe(true);
  expect(readFileSync(committed, "utf8")).not.toMatch(/DI1|DAP/);
});

test("the opening sentences match the approved page on the same rows", () => {
  expect(fixture.cases.length).toBeGreaterThan(4);
  for (const { day, before, openings } of fixture.cases) {
    for (const [distance, opening] of Object.entries(openings)) expect(curveOpeningSentence(dayAt(day), dayAt(before[distance]), distance)).toBe(opening);
  }
});

/** The texts of a figure in the order in which the approved page writes them. It has the unit of the slope always in the plural. */
function figureText({ name, value, unit, changes, notes }) {
  return [name, value, ...(unit ? ["pontos-base"] : []), ...(changes ? [changes] : []), ...notes].join("|");
}

test("the five figures match the approved page", () => {
  for (const { day, before, figures } of fixture.cases) {
    const shown = dayAt(day);
    const reason = lacksRealContracts(shown) ? MISSING_REAL_REASON : null;
    const texts = curveFigures({ shown, dayBefore: dayAt(before[1]), monthBefore: dayAt(before[30]) }, reason).map(figureText);
    expect(`|${texts.join("|")}|`).toBe(figures);
  }
});

test("the slopes match the approved page", () => {
  for (const { day, before, slopes } of fixture.cases) {
    const columns = [day, before[1], before[30], before[365]].map(dayAt);
    expect(SLOPE_NAMES.map((name) => columns.map((column) => written(slopeOn(column, name))))).toEqual(slopes);
  }
});

test("the rates at the fixed terms match the approved page", () => {
  for (const { day, before, table } of fixture.cases) {
    const rows = dayAt(day).terms.map((term) =>
      CURVE_NAMES.map((curve) => {
        if (term[curve] === null) return "|sem dado|";
        return `|${rateText(term[curve])}|${written(basisPointChange(term[curve], termRate(dayAt(before[1]), term.years, curve)))}|`;
      }),
    );
    expect(rows).toEqual(table);
  }
});

test("the summary of a maturity matches the approved page in each period", () => {
  const lastDay = fixture.publishedDays.at(-1);
  for (const { period, text } of fixture.summaries) {
    const items = curveSummary(maturityHistory(fixture.quotes, "nominal", fixture.publishedDays, lastDay, period), "rate");
    const texts = items.map(({ label, value, date }) => `|${label} |${value}|${date ? ` · ${date}|` : ""}`);
    expect(texts.join("").replace(/\|+/g, "|")).toBe(text);
  }
});
