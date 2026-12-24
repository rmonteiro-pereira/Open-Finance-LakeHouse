import { expect, mock, test } from "bun:test";
import { createElement as h } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { sampleMeetings } from "./copom-loading-samples";

mock.module("next/navigation", () => ({ usePathname: () => "/renda-fixa/copom", useRouter: () => ({ push() {} }) }));
const { CopomLoading } = await import("./copom-loading");

const loadingOn = (today) => renderToStaticMarkup(h(CopomLoading, { today }));

/** How many rows, options and cards the loading page has on a date. */
function countsOn(today) {
  const html = loadingOn(today);
  const rowsOf = (id) => html.split(`id="${id}"`)[1].split("</table>")[0].split("<tbody>")[1].match(/<tr/g).length;
  const chanceButtons = html
    .split('id="chance-meetings"')[1]
    .split("</div>")[0]
    .match(/<button/g).length;
  return { rows: rowsOf("meeting-table"), options: html.match(/<option/g).length, cards: html.match(/class="chance-card"/g).length, chanceButtons, eves: rowsOf("past-table") };
}
const counts = (rows, cards) => ({ rows, options: rows, cards, chanceButtons: cards, eves: 8 });
const datedOn = (today) => sampleMeetings(today).rows.filter(({ hasDi }) => hasDi);

test("in the days of the approved page the loading page has its sixteen meetings", () => {
  for (const today of ["2026-12-18", "2026-12-22", "2026-12-24"]) expect(countsOn(today)).toEqual(counts(16, 3));
  const { rows, withChances, notes } = sampleMeetings("2026-12-22");
  expect(datedOn("2026-12-22")).toHaveLength(8);
  expect(rows.at(-1).name).toBe("8ª de 2028");
  expect(withChances.map(({ date }) => date)).toEqual(["2027-01-27", "2027-03-17", "2027-04-28"]);
  expect(notes).toEqual(["Em 2028, sem data de reunião divulgada: o DI fica sem dado. A ordem das reuniões do Focus não indica uma data."]);
});

test("with the first data of a year the list goes one year further, as on the loaded page", () => {
  // The data of Monday, the first trading day of 2027, are on the page on Tuesday.
  expect(countsOn("2027-01-04")).toEqual(counts(16, 3));
  expect(countsOn("2027-01-05")).toEqual(counts(24, 3));
  expect(sampleMeetings("2027-01-05").notes[0]).toStartWith("Em 2028 e 2029, sem data");
});

test("a meeting leaves with the data of the day after it", () => {
  // The page of the 28th still shows the 27th, and the list of a day has the meeting held on it.
  expect(countsOn("2027-01-28")).toEqual(counts(24, 3));
  expect(countsOn("2027-01-29")).toEqual(counts(23, 3));
  expect(datedOn("2027-01-29")[0].name).toBe("17/03/2027");
});

test("the last meeting of the known calendar has the only card of chances, and leaves the years without dates", () => {
  expect(countsOn("2027-12-09")).toEqual(counts(17, 1));
  expect(sampleMeetings("2027-12-09").withChances).toEqual([{ key: "R8/2027", date: "2027-12-08" }]);
  expect(countsOn("2027-12-10").rows).toBe(16);
  expect(datedOn("2027-12-10")).toEqual([]);
});

test("the opening sentence keeps the width of its tabular digits", () => {
  const sentence = loadingOn("2026-12-22").split('class="reading"')[1].split("</p>")[0];
  expect(sentence).toContain("Para a reunião de BR de janeiro de BRBR, as opções dão BR,B% de chance de manter a Selic em BR,BR%");
});

const drawnWords = (html) => [...html.matchAll(/data-word="([^"]*)"/g)].map(([, word]) => word);

test("the dates of the calendar have their exact width in the cards, in the title of the history and on its buttons, and are no text of the page", () => {
  const html = loadingOn("2027-01-29");
  const nextMeetings = ["17/03/2027", "28/04/2027", "16/06/2027"];
  expect([...html.matchAll(/<h3>(.*?)<\/h3>/g)].flatMap(([, title]) => drawnWords(title))).toEqual(nextMeetings);
  const heading = html.split('<div class="copom-heading">')[1].split("</section>")[0];
  expect(drawnWords(heading)).toEqual([nextMeetings[0], ...nextMeetings]);
  expect(html.replace(/<[^>]+>/g, "")).not.toMatch(/\d/);
});

test("only the name of a meeting is drawn with its real digits, never an invented number", () => {
  for (const today of ["2026-12-22", "2027-01-29"]) {
    const html = loadingOn(today);
    const names = sampleMeetings(today).rows.map(({ name }) => name);
    expect(drawnWords(html)).not.toHaveLength(0);
    expect(drawnWords(html).filter((word) => !names.includes(word))).toEqual([]);
    expect(html).not.toContain("<option label");
  }
});

test("the mark before the note of the chances keeps its space and does not show", () => {
  expect(loadingOn("2026-12-22")).toContain('<span class="loading-content"><span class="chance-key" aria-hidden="true"></span></span> <span class="loading-bar"');
});

test("the line about the compared trades keeps the width of its digits, because it fills a card to a few pixels", () => {
  expect(loadingOn("2026-12-22")).toContain("Comparação: tEc.oeS contratos em");
});
