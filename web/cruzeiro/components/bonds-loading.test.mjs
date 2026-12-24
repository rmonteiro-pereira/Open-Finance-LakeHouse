import { expect, test } from "bun:test";
import { createElement as h } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import fixture from "../domain/bonds-fixture.json";
import { bondChanges } from "../domain/treasury-changes";
import { bondColumns, bondsOfType, treasuryDay, unquotedBond } from "../domain/treasury-day";
import { parseBondKey } from "../domain/treasury-bonds";
import { renderAtAddress } from "../test-support/browser-address.mjs";
import { AllBonds } from "./all-bonds";
import { BondsLoading } from "./bonds-loading";
import { BondsMarket } from "./bonds-market";
import { BondSheet } from "./bond-sheet";
import { withoutDigits } from "./rate-text";

// The day, the comparison and the period that the approved loading page covers with bars.
const { lastDay } = fixture;
const opening = fixture.cases.find(({ day, kind, comparison }) => day === lastDay && kind === "pre" && comparison === 30);
const loading = renderToStaticMarkup(h(BondsLoading));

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
const shown = bondChanges(bondsOfType(bonds, "prefixado"), []);

const textOf = (html) => withoutDigits(html.replace(/<[^>]+>/g, ""));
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

test("the table of the opening type has the rows of the approved page", () => {
  const loaded = renderAtAddress(h(BondsMarket, { bonds: shown, chosenKey: opening.defaultBond, earlierDay: opening.earlierDay, reasons: "" }));
  const [loadedTable, loadingTable] = [loaded, loading].map((html) => part(html, 'id="title-table"', "</table>"));
  expect(rowsOf(loadingTable)).toHaveLength(11);
  expect(rowsOf(loadingTable)).toEqual(rowsOf(loadedTable));
  expect(textOf(part(loadingTable, "<caption", "<tbody"))).toBe(textOf(part(loadedTable, "<caption", "<tbody")));
  expect(tagsOf(part(loadingTable, "<caption", "<tbody"))).toEqual(tagsOf(part(loadedTable, "<caption", "<tbody")));
  const [loadedKey, loadingKey] = [loaded, loading].map((html) => part(html, 'id="maturity-key"', "</div>"));
  expect(textOf(loadingKey)).toBe(textOf(loadedKey));
});

test("the full list has the groups and the rows of the approved page", () => {
  const loaded = renderAtAddress(h(AllBonds, { columns: bondColumns(bonds), count: bonds.length, chosenKey: opening.defaultBond }));
  const [loadedList, loadingList] = [loaded, loading].map((html) => part(html, "Todos os títulos do dia", '<section class="card calculation">'));
  const groupsOf = (html) =>
    html
      .split("<h3")
      .slice(1)
      .map((group) => ({ name: textOf(`<h3${group.split("</h3>")[0]}`), header: textOf(part(group, "<thead", "</thead>")), rows: rowsOf(group) }));
  expect(groupsOf(loadedList).flatMap(({ rows }) => rows)).toHaveLength(59);
  expect(groupsOf(loadingList)).toEqual(groupsOf(loadedList));
  expect(textOf(loadingList.split("<div id=")[0])).toBe(textOf(loadedList.split("<div id=")[0]));
  expect(textOf(loadingList)).toEndWith(textOf(loadedList).slice(-60));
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

test("on a phone the key of the decisions explains signs, as under the loaded chart", () => {
  expect(loading).toMatch(/<div class="plot" hidden=""><div data-size="phone"><svg data-decision-text="signs"><\/svg><\/div><\/div><p class="meta decision-key">/);
});

test("the charts that end with the card beside them take the room that is left", () => {
  const plots = [...loading.matchAll(/loading-plot"[^>]*style="([^"]*)"/g)].map(([, style]) => style.includes("flex-grow:1"));
  expect(plots).toEqual([true, false, true]);
});
