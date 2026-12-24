import { expect, test } from "bun:test";
import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { CalculationNotes } from "./calculation-notes";
import { RateNumbers } from "./rate-numbers";
import { RateScreen } from "./rate-screen";
import { CurveText } from "./rate-text";

const render = (component, props, ...children) => renderToStaticMarkup(createElement(component, props, ...children));
const visibleText = (html) => html.replace(/<[^>]+>/g, "");

test("the tabs are links between the three pages, with only the open one marked", () => {
  const html = render(RateScreen, { current: "copom", closing: "", reading: "" });
  const links = [...html.matchAll(/<a ([^>]*)>([^<]*)<\/a>/g)].map(([, attributes, label]) => [label, attributes.match(/href="([^"]*)"/)[1], attributes.includes('aria-current="page"')]);
  expect(links).toEqual([
    ["Curva de juros", "/renda-fixa", false],
    ["Copom", "/renda-fixa/copom", true],
    ["Títulos", "/renda-fixa/titulos", false],
  ]);
  expect(html).toContain('<nav class="tabs" aria-label="Seções de renda fixa">');
});

test("the frame carries the page's class and keeps dates in one piece", () => {
  const html = render(RateScreen, { current: "titulos", closing: "Tesouro Direto: taxas e preços dos títulos públicos em 18/12/2026.", reading: "Escolha um dia com taxas publicadas." });
  expect(html).toStartWith('<div class="curve-screen titles-screen" aria-busy="false">');
  expect(html).toContain('em <span class="atomic">18/12/2026</span>.</p>');
  expect(html).toContain('<p class="reading" aria-live="polite">Escolha um dia com taxas publicadas.</p>');
  expect(html).not.toContain("loading-status");
});

test("a count of basis points keeps its punctuation on the same line", () => {
  const html = render(RateScreen, { current: "titulos", closing: "", reading: "A maior queda foi de 136 pontos-base. A menor, de 1 ponto-base; sem dado." });
  expect(html).toContain('136 <span class="atomic">pontos-base.</span> A menor');
  expect(html).toContain('1 <span class="atomic">ponto-base;</span> sem dado');
});

test("the curve page keeps the words whole without their punctuation", () => {
  const html = render(CurveText, {}, "Queda de 136 pontos-base. De 1 ponto-base em 18/12/26, sem dado.");
  expect(html).toBe('Queda de 136 <span class="atomic">pontos-base</span>. De 1 <span class="atomic">ponto-base</span> em <span class="atomic">18/12/26</span>, sem dado.');
});

test("each number shows its name, value, change and note, and a missing one shows its reason", () => {
  const html = render(RateNumbers, {
    figures: [
      { name: "Juro de 5 anos", value: "13,52%", changes: "1 dia −4 · 1 mês +12", notes: ["Quanto o mercado pede por ano para manter a taxa fixa por cinco anos."] },
      { name: "Juro real de 5 anos", value: "sem dado", notes: ["O arquivo da B3 deste dia veio sem os contratos de DAP."] },
      { name: "Próxima reunião", value: "27/01/2027", notes: ["Em 1 dia.", "Data do calendário do Banco Central."] },
    ],
  });
  expect(html).toContain('<article><span>Juro de 5 anos</span><b>13,52%</b><small class="number-changes">1 dia −4 · 1 mês +12</small><small>Quanto o mercado');
  expect(html).toContain("<b>sem dado</b><small>O arquivo da B3 deste dia veio sem os contratos de DAP.</small></article>");
  expect(html).toContain("<small>Em 1 dia.</small><small>Data do calendário do Banco Central.</small>");
});

test("the calculation block writes one paragraph per rule", () => {
  const notes = ["Uma regra em pontos-base.", "Cotações de 18/12/2021 a 18/12/2026."];
  const html = render(CalculationNotes, { notes });
  expect(html).toStartWith('<section class="card calculation"><h2>Como calculamos</h2><div class="calculation-columns"><p>');
  expect(visibleText(html)).toBe(`Como calculamos${notes.join("")}`);
  expect(html.match(/<p>/g)).toHaveLength(2);
});
