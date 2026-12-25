import { expect, test } from "bun:test";
import { readFileSync } from "node:fs";
import { createElement as h } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import fixture from "../domain/bonds-fixture.json";
import { likelyDataDay } from "../domain/loading-day";
import { bondChanges } from "../domain/treasury-changes";
import { bondColumns, encodeBondColumns, bondsOfType, defaultBond, treasuryDay, unquotedBond } from "../domain/treasury-day";
import { parseBondKey } from "../domain/treasury-bonds";
import { renderAtAddress } from "../test-support/browser-address.mjs";
import { AllBonds } from "./all-bonds";
import { BondsLoading } from "./bonds-loading";
import { BondsMarket } from "./bonds-market";
import { BondSheet } from "./bond-sheet";
import { withHiddenDigits, withoutDigits } from "./rate-text";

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

const visibleText = (html) => html.replace(/<[^>]+>/g, "");
const textOf = (html) => withoutDigits(visibleText(html));
/** The text with the words that the style sheet draws in the bars. */
const drawnTextOf = (html) => visibleText(html.replace(/<span class="drawn-word" data-word="([^"]*)"><\/span>/g, "$1"));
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
    name: drawnTextOf(cells.split("</td>")[0]),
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
  expect(visibleText(loadingKey)).toBe(withHiddenDigits(visibleText(loadedKey), "proportional"));

  const all = renderAtAddress(h(AllBonds, { columns: encodeBondColumns(bondColumns(dayBonds)), count: dayBonds.length, chosenKey }));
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
  expect(visibleText(loadingList)).toEndWith(withHiddenDigits(visibleText(loadedList).slice(-60), "proportional"));
  // The hidden list has the width of the loaded one, which offers every bond of the type but the chosen one.
  const names = shown.filter(({ key }) => key !== chosenKey).map(({ name }) => name);
  expect(names).toHaveLength(openingCount - 1);
  const hiddenList = names.map((name) => `<option label="${name}"></option>`).join("");
  expect(part(loadingPage, '<div class="controls loading-content" id="history-controls" aria-hidden="true" inert="">', "</select>")).toEndWith(`<select id="add-bond" disabled="">${hiddenList}`);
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
  expect(visibleText(part(loading, '<p class="reading"', "</p>").split(">").slice(1).join(">"))).toBe(withHiddenDigits(opening.opening, "tabular"));
  const chosen = bonds.find(({ key }) => key === opening.defaultBond);
  const loadedSheet = renderToStaticMarkup(h(BondSheet, { bond: chosen, isUnread: false }));
  // A letter stands in the place of every digit, and nothing else is different.
  const sheetPattern = visibleText(loadedSheet)
    .replace(/[.*+?^${}()|[\]\\]/g, "\\$&")
    .replace(/\d/g, "[A-Za-z]");
  expect(visibleText(part(loading, '<section id="bond-sheet"', "</section>"))).toMatch(new RegExp(`^${sheetPattern}$`));
  // The digits of these two lines decide where they break on a phone, so they are those of the loaded page.
  expect(visibleText(loading)).toContain(withHiddenDigits("vencimento. 12 pontos-base acima da taxa de compra.", "proportional"));
  expect(visibleText(loading)).toContain(withHiddenDigits("5,0 anos · 1.261 dias úteis até esta data.", "proportional"));
  const year = fixture.histories.find(({ key }) => key === opening.defaultBond).windows.find(({ period }) => period === 365);
  for (const measure of ["rate", "price"]) {
    expect(textOf(part(loading, `<div id="${measure}-summary"`, "</div>"))).toBe(withoutDigits(year[measure].replaceAll("|", "")));
  }
});

test("the name and the maturity of a bond have their exact width, and are no text of the page", () => {
  const words = [...part(loading, '<div id="all-bonds"', "calculation").matchAll(/data-word="([^"]*)"/g)].map(([, word]) => word);
  const known = bonds.flatMap(({ maturity }) => [maturity.slice(0, 4), maturity.split("-").reverse().join("/")]);
  expect(words.toSorted()).toEqual(known.toSorted());
  expect(visibleText(loading)).not.toMatch(/\d/);
  // Only the names and the maturities of the bonds are drawn, and always in a bar that is hidden from a screen reader.
  const allWords = [...loading.matchAll(/data-word="([^"]*)"/g)].map(([, word]) => word);
  expect(allWords.filter((word) => !known.includes(word))).toEqual([]);
  const withoutBarsAndWords = loading.replace(/<span class="loading-bar" aria-hidden="true">(?:[^<]|<span class="(?:atomic|drawn-word)"[^>]*>|<\/span>(?=[^<]*<\/span>))*<\/span>/g, "");
  expect(withoutBarsAndWords).not.toContain("data-word");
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
