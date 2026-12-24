import { expect, test } from "bun:test";
import { createElement as h } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { calculationNotes } from "../domain/curve-notes";
import { SOURCE_TEXTS } from "../domain/curve-source-texts";
import { CalculationNotes } from "./calculation-notes";
import { CurveLoading } from "./curve-loading";
import { CurveNumbers } from "./curve-numbers";
import { CurveTermsTable } from "./curve-terms-table";
import { FuturesContracts } from "./futures-contracts";
import { HistorySummary } from "./history-summary";
import { withoutDigits } from "./rate-text";

const page = renderToStaticMarkup(h(CurveLoading));
const visibleText = (html) => html.replace(/<[^>]+>/g, "");

/** Every box with its class and its text. The bars and what only a screen reader needs are left out, and the digits are hidden as in the bars. */
function boxesOf(html) {
  const boxes = [];
  const rewriter = new HTMLRewriter().on("*", {
    element(box) {
      const names = (box.getAttribute("class") ?? "").split(" ").filter((name) => name && name !== "loading-content");
      if (names.includes("loading-bar")) return;
      boxes.push({ box: [box.tagName, ...names].join("."), text: "" });
    },
    text(piece) {
      if (boxes.length) boxes.at(-1).text += piece.text;
    },
  });
  rewriter.transform(html);
  return boxes.map(({ box, text }) => [box, withoutDigits(text)]);
}

/** The part of the page from one piece of its markup to the end of another. */
function partOf(start, end) {
  const from = page.indexOf(start);
  expect(from).toBeGreaterThanOrEqual(0);
  return page.slice(from, page.indexOf(end, from) + end.length);
}

test("the numbers have the boxes and the texts of the loaded ones", () => {
  const rows = [
    ["Juro de 2 anos", "22,22%", "1 dia +2 · 1 mês −222", "Taxa fixa por ano para emprestar de 22/12/26 até dez/28."],
    ["Juro de 5 anos", "22,22%", "1 dia 0 · 1 mês −222", "Quanto o mercado pede por ano para manter a taxa fixa por cinco anos."],
    ["Juro real de 5 anos", "2,22%", "1 dia −2 · 1 mês −22", "O que sobra por ano acima da inflação (IPCA)."],
    ["Inflação implícita de 5 anos", "2,22%", "1 dia +2 · 1 mês −222", "A inflação que iguala o prefixado ao juro real."],
    ["Inclinação: 5 menos 2 anos", "+22", "1 dia −2 · 1 mês +2", "Quanto o prazo de 5 anos paga a mais que o de 2."],
  ];
  const figures = rows.map(([name, value, changes, note], index) => ({ name, value, changes, notes: [note], unit: index === 4 ? "pontos-base" : undefined }));
  expect(boxesOf(partOf('<div class="numbers">', "ponto percentual.</span></p>"))).toEqual(boxesOf(renderToStaticMarkup(h(CurveNumbers, { figures }))));
});

test("the table of terms has the rows, the empty cells and the note of the loaded one", () => {
  const terms = [1, 2, 3, 4, 5, 7, 10].map((years) => ({ years, date: "2028-12-22", nominal: 22.22, real: years === 1 ? null : 2.22, implied: years === 1 ? null : 2.22 }));
  const earlier = terms.map((term) => ({ ...term, nominal: 22.21, real: 2.23, implied: 2.23 }));
  const loaded = renderToStaticMarkup(
    h(CurveTermsTable, { shown: { day: "2026-12-22", instruments: [], terms }, dayBefore: { day: "2026-12-21", instruments: [], terms: earlier }, missingReason: SOURCE_TEXTS.di.missingTerm }),
  );
  expect(boxesOf(partOf('<section class="card"><h2>Taxas por prazo', "</section>"))).toEqual(boxesOf(loaded));
});

test("the contracts stand in three tables of the usual length", () => {
  const contract = { maturity: "2028-06-01", rate: 22.22, change: 2, contracts: 222222 };
  // Each row needs another code, and the letter of the month does not change its width much.
  const rows = Array.from({ length: 14 }, (_, row) => ({ ...contract, symbol: `DI1M${row}` }));
  const loaded = renderToStaticMarkup(h(FuturesContracts, { columns: [rows, rows, rows] }));
  const withoutCode = (html) => boxesOf(html).map(([box, text]) => [box, text.replace(/^DIaMa+/, "DIaM")]);
  expect(withoutCode(partOf('<section class="card" id="all-contracts">', "</section>"))).toEqual(withoutCode(loaded));
});

test("the notes and the numbers above a history are those of the loaded page", () => {
  const coverage = { days: ["2025-12-19", ...Array(200).fill("2026-06-30"), "2026-12-22"], daysWithoutReal: 2 };
  const notes = renderToStaticMarkup(h(CalculationNotes, { notes: calculationNotes(coverage, ["2026-12-22"]) }));
  expect(boxesOf(partOf('<section class="card calculation">', "</section>"))).toEqual(boxesOf(notes));

  const rates = ["Última", "Menor", "Maior"].map((label) => ({ label, value: "22,22%", date: label === "Última" ? "22/12/2026" : undefined }));
  const summary = renderToStaticMarkup(h(HistorySummary, { items: [...rates, { label: "Variação", value: "+3 pontos-base" }], emptyText: "" }));
  const [, rateSummary] = page.match(/<div class="history-now">.*?<\/div>/g);
  expect(boxesOf(rateSummary)).toEqual(boxesOf(summary));
});

test("no digit of a sample reaches the page", () => {
  expect(visibleText(page)).not.toMatch(/\d/);
  // The style sheet can draw a word from an attribute, which is only for public names. This page has none.
  expect(page).not.toContain("data-word");
  expect(page).not.toContain("<option label");
});
