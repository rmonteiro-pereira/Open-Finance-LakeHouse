import { expect, mock, test } from "bun:test";
import { readFileSync } from "node:fs";
import path from "node:path";
import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { chartSettings } from "./chart-settings";
import { lineDrawing, seriesChartInput } from "./chart-rendering";
import { firstComparisonDrawing, firstSeriesDrawing } from "./first-drawing";

const WIDE = 841;
const chart = {
  title: "Histórico de teste",
  lines: [
    {
      key: "test",
      name: "Juros <reais> & \"câmbio\"",
      unit: "percent",
      points: [
        ["2025-01-01", 4],
        ["2025-07-01", 8],
        ["2026-01-01", 6],
      ],
    },
  ],
};

function browserDrawing(width) {
  const { lines, options } = seriesChartInput(chartSettings(chart), width < 500 ? "phone" : "wide");
  return lineDrawing(width, lines, options);
}

/** Where a stretched position lands when the plot is as wide as given. */
function landed(percentage, offset, width, rightSpace) {
  const left = 44;
  return left + (parseFloat(percentage) / 100) * (width - left - rightSpace) + Number(offset ?? 0);
}

function positions(html, size, width, rightSpace) {
  const version = html.split(`data-size="${size}"`)[1].split("data-size=")[0];
  return [...version.matchAll(/<text x="([^"]+)"(?: dx="([^"]+)")?[^>]*>/g)].map(([, x, dx]) => landed(x, dx, width, rightSpace));
}

test("at the reference widths every label lands where the browser draws it", () => {
  const html = firstSeriesDrawing(chart, WIDE);
  for (const [size, width, rightSpace] of [
    ["phone", 332, 16],
    ["wide", WIDE, 128],
  ]) {
    const expected = browserDrawing(width).svg.children.filter((item) => item.tag === "text");
    const placed = positions(html, size, width, rightSpace);
    expect(placed.length).toBe(expected.length);
    placed.forEach((x, index) => expect(Math.abs(x - expected[index].attributes.x)).toBeLessThan(0.1));
  }
});

test("at another width the axis labels keep their distance to the plot", () => {
  const html = firstSeriesDrawing(chart, WIDE);
  const axisLabels = browserDrawing(412 - 58).svg.children.filter((item) => item.tag === "text" && item.attributes["text-anchor"] === "end" && item.attributes.x < 44);
  const placed = positions(html, "phone", 412 - 58, 16).filter((x) => x < 44);
  expect(placed.length).toBe(axisLabels.length);
  placed.forEach((x) => expect(x).toBeCloseTo(38, 5));
});

test("heights and lines are the ones the browser draws", () => {
  const html = firstSeriesDrawing(chart, WIDE);
  for (const [size, width] of [
    ["phone", 332],
    ["wide", WIDE],
  ]) {
    const { svg } = browserDrawing(width);
    const version = html.split(`data-size="${size}"`)[1].split("data-size=")[0];
    expect(version).toContain(`height="${svg.attributes.height}"`);
    const [, drawn] = version.match(/<path d="([^"]+)"/);
    const line = svg.children.find((item) => item.tag === "path").attributes.d;
    const numbers = (text) => text.match(/-?[\d.]+/g).map(Number);
    expect(numbers(drawn).length).toBe(numbers(line).length);
    numbers(drawn).forEach((value, index) => expect(Math.abs(value - numbers(line)[index])).toBeLessThan(0.01));
  }
});

/** The height of a stepped path at a position, read the way a browser draws it. */
function steppedHeight(path, position) {
  let [, height] = path.match(/^M[\d.]+ ([\d.]+)/).map(Number);
  for (const [, x, next] of path.matchAll(/H([\d.]+)V([\d.]+)/g)) {
    if (position < Number(x)) return height;
    height = Number(next);
  }
  return height;
}

test("a stepped line leaves out the days that keep the value and still draws the same steps", () => {
  const day = (index) => new Date(Date.UTC(2025, 0, 1 + index)).toISOString().slice(0, 10);
  const rate = (index) => (index < 40 ? 12 : index < 41 ? 12.5 : index < 90 ? 13 : 12);
  const points = Array.from({ length: 120 }, (_, index) => [day(index), rate(index)]);
  const stepped = { ...chart, lines: [{ ...chart.lines[0], stepped: true, points }] };
  const { lines, options } = seriesChartInput(chartSettings(stepped), "wide");
  const full = lineDrawing(WIDE, lines, options).svg.children.find((item) => item.tag === "path").attributes.d;
  const [, short] = firstSeriesDrawing(stepped, WIDE).split('data-size="wide"')[1].match(/<path d="([^"]+)"/);
  expect(full.match(/H/g).length).toBe(119);
  expect(short.match(/H/g).length).toBe(4);
  const dayWidth = (WIDE - 128 - 44) / 119;
  for (let index = 0; index < 119; index++) {
    const middleOfDay = 44 + (index + 0.5) * dayWidth;
    expect(Math.abs(steppedHeight(short, middleOfDay) - steppedHeight(full, middleOfDay))).toBeLessThan(0.01);
  }
  expect(short.match(/H([\d.]+)V[\d.]+$/)[1]).toBe(String(WIDE - 128));
});

test("names from the catalog are escaped", () => {
  const html = firstSeriesDrawing(chart, WIDE);
  expect(html).not.toContain("<reais>");
  expect(html).toContain("&lt;reais&gt; &amp; &quot;câmbio&quot;");
});

test("a chart without points has no first drawing", () => {
  expect(firstSeriesDrawing({ ...chart, lines: [{ ...chart.lines[0], points: [] }] }, WIDE)).toBeUndefined();
});

test("the yield curve and the bond page open with a drawn chart, and only the first one", async () => {
  mock.module("next/navigation", () => ({ useRouter: () => ({ push() {}, replace() {} }), usePathname: () => "/renda-fixa" }));
  const { TreasuryCurve } = await import("./treasury-list");
  const { TreasuryQuoteHistory } = await import("./treasury-history");
  const quotes = [
    { bond_key: "a", date: "2026-01-02", maturity: "2027-01-01", yield: 13, buy_rate: 13.1, sell_price: 900 },
    { bond_key: "b", date: "2026-01-05", maturity: "2029-01-01", yield: 14, buy_rate: 14.1, sell_price: 910 },
  ];
  const screens = [
    createElement(TreasuryCurve, { curve: { Prefixado: quotes }, product: "Prefixado", date: "2026-01-05" }),
    createElement(TreasuryQuoteHistory, { quotes, period: "Tudo" }),
  ];
  for (const screen of screens) {
    const html = renderToStaticMarkup(screen);
    expect(html.match(/class="first-drawing"/g)?.length).toBe(1);
    expect(html).toMatch(/data-reserve="true"[^>]*><div class="first-drawing">/);
  }
});

test("the comparison chart shows the drawing it is given until the browser draws", async () => {
  const { ComparisonChart } = await import("./comparison-controls");
  const items = [{ key: "a", name: "A", color: "red", points: chart.lines[0].points }];
  const firstDrawing = firstComparisonDrawing(items, "Base 100", "", WIDE);
  expect(renderToStaticMarkup(createElement(ComparisonChart, { items, mode: "Base 100", highlight: "", firstDrawing }))).toContain(firstDrawing);
});

test("no browser component imports the server's drawing, so it adds nothing to the scripts", () => {
  const folder = import.meta.dir;
  const browserFiles = [...new Bun.Glob("*.tsx").scanSync(folder)].filter((file) => /^\s*"use client"/.test(readFileSync(path.join(folder, file), "utf8")));
  expect(browserFiles).toContain("chart-plot.tsx");
  for (const file of browserFiles) expect(`${file} ${readFileSync(path.join(folder, file), "utf8").includes("./first-drawing")}`).toBe(`${file} false`);
});
