import { expect, test } from "bun:test";
import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { ChanceBar, Chart } from "./chart";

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

test("a chance bar keeps to its track, and says nothing about a missing chance", () => {
  const widths = (props) => [...renderToStaticMarkup(createElement(ChanceBar, props)).matchAll(/<rect ([^>]*)>/g)].map(([, attributes]) => attributes.match(/(?:^x|^width)="([^"]+)"/)[1]);
  expect(widths({ chance: 42.5, earlier: 30 })).toEqual(["100%", "42.5%", "30%"]);
  expect(widths({ chance: 100.4, earlier: 0 })).toEqual(["100%", "100%", "0%"]);
  expect(widths({ chance: null })).toEqual(["100%"]);
});
