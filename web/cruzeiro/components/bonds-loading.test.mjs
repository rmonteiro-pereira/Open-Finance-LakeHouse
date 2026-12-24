import { expect, test } from "bun:test";
import { readFileSync } from "node:fs";
import { createElement as h } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import fixture from "../domain/bonds-fixture.json";
import { likelyDataDay } from "../domain/loading-day";
import { bondChanges } from "../domain/treasury-changes";
import { bondColumns, bondsOfType, defaultBond, treasuryDay, unquotedBond } from "../domain/treasury-day";
import { parseBondKey } from "../domain/treasury-bonds";
import { renderAtAddress } from "../test-support/browser-address.mjs";
import { AllBonds } from "./all-bonds";
import { BondsLoading } from "./bonds-loading";
import { BondsMarket } from "./bonds-market";
import { BondSheet } from "./bond-sheet";
import { withLettersAsWide, withoutDigits } from "./rate-text";

// The day, the comparison and the period that the approved loading page covers with bars.
const { lastDay } = fixture;
const opening = fixture.cases.find(({ day, kind, comparison }) => day === lastDay && kind === "pre" && comparison === 30);
/** The first trading day after it, when its quotes are on the page. */
const DRAWN_ON = "2026-12-21";
const loadingOn = (today) => renderToStaticMarkup(h(BondsLoading, { today }));
const loading = loadingOn(DRAWN_ON);

/** Every bond of the last day of the approved page. */
function approvedBonds() {
  const rows = fixture.rows[lastDay].map(([id, rate, buyRate, price, businessDays]) => ({ identity: fixture.bonds[id], rate, buyRate, price, businessDays }));
  const quoted = rows.filter(({ identity }) => identity[3]);
  const quotes = quoted.map(({ identity: [key, bond], rate, buyRate, price }) => ({ bond, bond_key: key, maturity: parseBondKey(key).maturity, yield: rate, buy_rate: buyRate, sell_price: price }));
  const bondDays = quoted.map(({ identity: [key, , first], businessDays }) => ({ bond_key: key, business_days: businessDays, first_quote_date: first }));
  const unquoted = rows.filter(({ identity }) => !identity[3]).map(({ identity: [key, name] }) => unquotedBond({ ...parseBondKey(key), name, quoteDate: null }));
  return [...treasuryDay(quotes, bondDays), ...unquoted];
}
const bonds = approvedBonds();

/** The text of a page as its loading bars write it: a button keeps the width of each digit. */
const textOf = (html) => withoutDigits(html.replace(/<button.*?<\/button>/g, withLettersAsWide).replace(/<[^>]+>/g, ""));
/** The part of the page from one mark to the next one. */
function part(html, from, to) {
  const start = html.indexOf(from);
  expect(start).toBeGreaterThan(-1);
  const end = html.indexOf(to, start);
  return html.slice(start, end < 0 ? undefined : end);
}
const withoutBars = (html) => html.replace(/<\/?span[^>]*>/g, "");
const tagsOf = (html) => [...withoutBars(html).matchAll(/<\/?[a-z0-9]+/g)].map(([tag]) => tag);
/** What sets the size of a row: whether it is the chosen one, the text of its first cell and the boxes in it. */
function rowsOf(html) {
  return [...html.matchAll(/<tr([^>]*)>(<td.*?)<\/tr>/g)].map(([, attributes, cells]) => ({
    isChosen: attributes.includes("data-selected"),
    name: textOf(cells.split("</td>")[0]),
    tags: tagsOf(cells),
  }));
}

/** The rows of both tables on the loaded page and on the loading one are the same for these bonds. */
function expectSameTables(loadingPage, dayBonds, openingCount) {
  const shown = bondChanges(bondsOfType(dayBonds, "prefixado"), []);
  const chosenKey = defaultBond(shown).key;
  const market = renderAtAddress(h(BondsMarket, { bonds: shown, chosenKey, earlierDay: opening.earlierDay, reasons: "" }));
  const [loadedTable, loadingTable] = [market, loadingPage].map((html) => part(html, 'id="title-table"', "</table>"));
  expect(rowsOf(loadingTable)).toHaveLength(openingCount);
  expect(rowsOf(loadingTable)).toEqual(rowsOf(loadedTable));
  expect(textOf(part(loadingTable, "<caption", "<tbody"))).toBe(textOf(part(loadedTable, "<caption", "<tbody")));
  expect(tagsOf(part(loadingTable, "<caption", "<tbody"))).toEqual(tagsOf(part(loadedTable, "<caption", "<tbody")));
  const [loadedKey, loadingKey] = [market, loadingPage].map((html) => part(html, 'id="maturity-key"', "</div>"));
  expect(textOf(loadingKey)).toBe(textOf(loadedKey));

  const all = renderAtAddress(h(AllBonds, { columns: bondColumns(dayBonds), count: dayBonds.length, chosenKey }));
  const [loadedList, loadingList] = [all, loadingPage].map((html) => part(html, "Todos os títulos do dia", '<section class="card calculation">'));
  const columnsOf = (html) => part(html, '<div id="all-bonds"', "<p").split("<div>").slice(1).map(groupsOf);
  expect(columnsOf(loadedList).flat(2)).not.toHaveLength(0);
  expect(columnsOf(loadingList)).toEqual(columnsOf(loadedList));
  expect(
    columnsOf(loadingList)
      .flat()
      .flatMap(({ rows }) => rows),
  ).toHaveLength(dayBonds.length);
  const headOf = (html) => textOf(html.split("<div id=")[0]);
  expect(headOf(loadingList)).toBe(headOf(loadedList));
  expect(textOf(loadingList)).toEndWith(textOf(loadedList).slice(-60));
  expect(loadingPage.match(/<option>/g)).toHaveLength(openingCount - 1);
}
function groupsOf(html) {
  return html
    .split("<h3")
    .slice(1)
    .map((group) => ({ name: textOf(`<h3${group.split("</h3>")[0]}`), header: textOf(part(group, "<thead", "</thead>")), rows: rowsOf(group) }));
}

test("until the end of the year both tables have the bonds of the approved page", () => {
  expect(bonds).toHaveLength(59);
  for (const today of ["2026-12-18", DRAWN_ON, "2026-12-31"]) expectSameTables(loadingOn(today), bonds, 11);
});

test("a bond leaves the page with the quotes of the first trading day after its maturity", () => {
  // The first of January is a Friday. The quotes of Monday, the first without the bonds that ended, are on the page on Tuesday.
  expect(["2027-01-01", "2027-01-04", "2027-01-05"].map(likelyDataDay)).toEqual(["2026-12-31", "2026-12-31", "2027-01-04"]);
  expectSameTables(loadingOn("2027-01-04"), bonds, 11);
  const leftOn = (day) => bonds.filter(({ maturity }) => maturity > day);
  expect(leftOn("2027-01-04")).toHaveLength(57);
  expectSameTables(loadingOn("2027-01-05"), leftOn("2027-01-04"), 9);
  expect(leftOn("2027-03-01")).toHaveLength(56);
  expectSameTables(loadingOn("2027-03-02"), leftOn("2027-03-01"), 9);
});

test("the sentence, the figures and the summaries have the length of those of the approved page", () => {
  expect(textOf(part(loading, '<p class="reading"', "</p>"))).toBe(withoutDigits(opening.opening));
  const chosen = bonds.find(({ key }) => key === opening.defaultBond);
  const loadedSheet = renderToStaticMarkup(h(BondSheet, { bond: chosen, isUnread: false }));
  // The number of business days has one digit less, so that its line does not break.
  expect(textOf(part(loading, '<section id="bond-sheet"', "</section>"))).toBe(textOf(loadedSheet).replace("a.aaa dias", "aaa dias"));
  const year = fixture.histories.find(({ key }) => key === opening.defaultBond).windows.find(({ period }) => period === 365);
  for (const measure of ["rate", "price"]) {
    expect(textOf(part(loading, `<div id="${measure}-summary"`, "</div>"))).toBe(withoutDigits(year[measure].replaceAll("|", "")));
  }
});

test("the key of the decisions stands in the card of its chart, after it, where the styles choose its text", () => {
  expect(part(loading, '<div id="rate-summary"', "</section>")).toMatch(/loading-plot".*<p class="meta decision-key">/);
});

test("the charts that end with the card beside them take the room that is left", () => {
  const plots = [...loading.matchAll(/loading-plot"[^>]*style="([^"]*)"/g)].map(([, style]) => style.includes("flex-grow:1"));
  expect(plots).toEqual([true, false, true]);
});

test("the table card keeps the room of the gaps that the chart card has more", () => {
  /** How many blocks stand one below the other in a card of the page. */
  function countBlocks(cardId) {
    let count = 0;
    new HTMLRewriter().on(`#${cardId} > *`, { element: () => count++ }).transform(loading);
    return count;
  }
  const styles = readFileSync(new URL("../app/bonds-page.css", import.meta.url), "utf8");
  const [, gaps] = styles.match(/#title-table-card \{\s*padding-bottom: calc\(16px \+ (\d) \* 10px\)/);
  expect(Number(gaps)).toBe(countBlocks("maturity-card") - countBlocks("title-table-card"));
});
