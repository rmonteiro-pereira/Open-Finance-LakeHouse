import { expect, test } from "bun:test";
import fixture from "./bonds-fixture.json";
import { bondChanges, missingValueReasons, openingSentence } from "./treasury-changes";
import { historySummary, periodFirstDay, quotesBetween } from "./treasury-bond-history";
import { bondType, parseBondKey } from "./treasury-bonds";
import { bondsOfType, defaultBond, treasuryDay, unquotedBond } from "./treasury-day";
import { bondFigures } from "./treasury-sheet";

// bonds-fixture.json is written by test-support/bonds-fixture.mjs, which runs the functions of the approved page.
const TYPES = { pre: "prefixado", ipca: "ipca", selic: "selic", educa: "educa", renda: "renda", igpm: "igpm" };
const PERIODS = { 30: "1M", 90: "3M", 180: "6M", 365: "1A" };

function quoteOf(day, [id, rate, buyRate, price]) {
  const [key, bond] = fixture.bonds[id];
  return { date: day, bond, bond_key: key, maturity: parseBondKey(key).maturity, years_to_maturity: 0, yield: rate, buy_rate: buyRate, sell_price: price, bond_type: "other", source: "tesouro_direto" };
}

function bondsOn(day) {
  if (day === null) return [];
  const rows = fixture.rows[day];
  const quoted = rows.filter(([id]) => fixture.bonds[id][3]);
  const unquoted = rows.filter(([id]) => !fixture.bonds[id][3]);
  const bondDays = quoted.map(([id, , , , businessDays]) => ({ trade_date: day, bond_key: fixture.bonds[id][0], business_days: businessDays, first_quote_date: fixture.bonds[id][2] }));
  const quotedBonds = treasuryDay(
    quoted.map((row) => quoteOf(day, row)),
    bondDays,
  );
  return [...quotedBonds, ...unquoted.map(([id]) => unquotedBond({ ...parseBondKey(fixture.bonds[id][0]), name: fixture.bonds[id][1], quoteDate: null }))];
}

test("sentences, changes, reasons and the first bond match the approved page on the same rows", () => {
  expect(fixture.cases.length).toBeGreaterThan(80);
  for (const { day, kind, comparison, earlierDay, opening, reasons, defaultBond: expectedBond, changes } of fixture.cases) {
    const type = TYPES[kind];
    const shown = bondChanges(bondsOfType(bondsOn(day), type), bondsOn(earlierDay));
    expect(shown.map(({ key, change }) => [key, change])).toEqual(changes);
    expect(openingSentence(type, shown, String(comparison))).toBe(opening);
    expect(missingValueReasons(shown)).toBe(reasons);
    expect(defaultBond(shown)?.key ?? null).toBe(expectedBond);
  }
});

/** The texts of a figure in the order in which the approved page writes them. */
function figureText({ name, value, notes }) {
  return [name, value, ...notes].join("|");
}

test("names, codes and the figures of every bond match the approved page", () => {
  expect(fixture.sheets.length).toBeGreaterThan(150);
  for (const { day, key, name, code, figures } of fixture.sheets) {
    const bond = bondsOn(day).find((candidate) => candidate.key === key);
    expect(bond.name).toBe(name);
    expect(bond.code).toBe(code);
    expect(`|${bondFigures(bond).map(figureText).join("|")}|`).toBe(figures);
  }
});

test("every product of the approved page has a type", () => {
  for (const [, product] of fixture.bonds) expect(bondType(product)).not.toBeNull();
});

test("the summaries of the rate and of the price match the approved page in each period", () => {
  for (const { rows, windows } of fixture.histories) {
    const quotes = rows.map(([date, rate, price]) => ({ date, yield: rate, sell_price: price }));
    for (const { period, firstDay, count, rate, price } of windows) {
      expect(periodFirstDay(fixture.lastDay, PERIODS[period])).toBe(firstDay);
      const inPeriod = quotesBetween(quotes, firstDay, fixture.lastDay);
      expect(inPeriod).toHaveLength(count);
      const written = (measure) => `|${historySummary(inPeriod, measure, firstDay).map(({ label, value }) => `${label} |${value}`).join("|")}|`;
      expect(written("rate")).toBe(rate);
      expect(written("price")).toBe(price);
    }
  }
});
