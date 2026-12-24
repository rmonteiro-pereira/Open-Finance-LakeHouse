import { expect, test } from "bun:test";
import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { ChanceBar, ChangeBars, Chart, DecisionKey } from "./chart";
import { CurveText } from "./rate-text";

const line = {
  key: "taxa",
  name: "Taxa inventada",
  unit: "percent",
  points: [
    ["2025-01-01", 2],
    ["2025-02-10", 3],
  ],
};

test("the legend shows the dash of a dashed line and keeps the plain sample of the others", () => {
  const html = renderToStaticMarkup(createElement(Chart, { title: "Taxas", lines: [line, { ...line, key: "b", name: "Outra", color: "var(--d-c2)", dash: "8 4" }] }));
  expect(html).toContain('<i style="background:var(--d-c1)"></i>Taxa inventada');
  expect(html).toMatch(/<svg[^>]*aria-hidden="true"><line[^>]*stroke="var\(--d-c2\)"[^>]*stroke-dasharray="8 4"/);
});

test("a page with its own legend can leave out the one of the chart, but not the one of the bars", () => {
  const written = (props) => renderToStaticMarkup(createElement(Chart, { title: "Taxas", lines: [line, { ...line, key: "b", name: "Outra" }], ...props }));
  expect(written({})).toContain('class="legend"');
  expect(written({ legend: false })).not.toContain('class="legend"');
  expect(written({ legend: false })).toContain('data-reserve="true"');
  const bars = written({ legend: false, bars: true });
  expect(bars).toContain("▲ Alta");
  expect(bars).not.toContain("Outra");
});

test("a chart with only dots has a plot, and one with neither says so", () => {
  const written = (dots) => renderToStaticMarkup(createElement(Chart, { title: "Taxas", lines: [{ ...line, points: [], dots }] }));
  expect(written([{ key: "a", date: "2027-01-01", value: 11, name: "Título A" }])).toContain('data-reserve="true"');
  expect(written([])).toContain("Não há valores neste período");
});

test("the page reserves the height that the chart will have in each window", () => {
  const reserved = (props) => {
    const html = renderToStaticMarkup(createElement(Chart, { title: "Taxas", lines: [line], ...props }));
    return [html.includes("data-measured"), ...[...html.matchAll(/--(?:phone-)?plot-height:(\d+)px/g)].map(([, height]) => Number(height))];
  };
  expect(reserved({})).toEqual([false]);
  expect(reserved({ measures: { height: 460 } })).toEqual([true, 460, 460]);
  expect(reserved({ measures: { height: 460 }, phoneMeasures: { height: 370 } })).toEqual([true, 460, 370]);
  expect(reserved({ phoneMeasures: { height: 370 } })).toEqual([true, 230, 370]);
  expect(reserved({ compact: true, phoneMeasures: { height: 370 } })).toEqual([true, 150, 370]);
  expect(reserved({ title: "Histórico", phoneMeasures: { height: 370 } })).toEqual([true, 380, 370]);
});

test("the page reserves a medium height only for a chart that has one", () => {
  const written = (measures) => renderToStaticMarkup(createElement(Chart, { title: "Taxas", lines: [line], measures }));
  expect(written({ height: 300, mediumHeight: 350 })).toContain("--plot-height:300px;--phone-plot-height:300px;--medium-plot-height:350px");
  expect(written({ height: 300, mediumHeight: 350 })).toContain('data-medium-height="true"');
  expect(written({ mediumHeight: 350 })).toContain("--plot-height:230px;--phone-plot-height:230px;--medium-plot-height:350px");
  expect(written({ height: 300 })).not.toContain("medium");
});

test("change bars reserve their least height, and say when there is nothing to compare", () => {
  const settings = { dateDomain: ["2027-01-01", "2030-01-01"], measures: { margins: { left: 52, right: 12 } }, title: "Variação", subtitle: "contra 21/11/26" };
  const written = (changes) => renderToStaticMarkup(createElement(ChangeBars, { ...settings, changes }));
  expect(written([["2027-01-01", 12]])).toContain("--plot-height:210px;--phone-plot-height:210px");
  expect(written([])).toContain("Sem cotação coincidente para comparar.");
});

test("the key of the decisions has one sentence for changes and one for signs, each starting with what the page adds", () => {
  const sample = createElement("i");
  const html = renderToStaticMarkup(createElement(DecisionKey, { sample, opening: "curva invertida. ", Text: CurveText }));
  const whole = '<span class="atomic">pontos-base</span>';
  expect(html).toStartWith('<p class="meta decision-key"><i></i><span data-key="signs">');
  expect(html).toContain(`<span data-key="signs">curva invertida. Marcas no pé: Copom. ▲ subiu, ▼ caiu, – manteve. A mudança em ${whole} aparece ao apontar a data.</span>`);
  expect(html).toContain(`<span data-key="numbers">curva invertida. Marcas no pé: Copom. Mudança da Selic em ${whole}.</span>`);
  // The other two pages add nothing and keep the full stop with the words.
  expect(renderToStaticMarkup(createElement(DecisionKey))).toContain('<span data-key="numbers">Marcas no pé: Copom. Mudança da Selic em <span class="atomic">pontos-base.</span></span>');
});

test("a chance bar is made of boxes that keep to their track, and draws no tick without an earlier chance", () => {
  const bar = (props) => renderToStaticMarkup(createElement(ChanceBar, props));
  const track = (parts) => `<span class="chance-bar" aria-hidden="true">${parts}</span>`;
  expect(bar({ chance: 42.5, earlier: 30 })).toBe(track('<i style="width:42.5%"></i><em style="left:30%"></em>'));
  expect(bar({ chance: 100.4, earlier: 0 })).toBe(track('<i style="width:100%"></i><em style="left:0%"></em>'));
  expect(bar({ chance: null })).toBe(track('<i style="width:0%"></i>'));
});
