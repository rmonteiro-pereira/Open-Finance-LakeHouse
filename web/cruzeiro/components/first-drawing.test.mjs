import { expect, test } from "bun:test";
import { chartSettings } from "./chart-settings";
import { lineDrawing, seriesChartInput } from "./chart-rendering";
import { firstSeriesDrawing } from "./first-drawing";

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
  const { lines, options } = seriesChartInput(chartSettings(chart), width < 500);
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

test("names from the catalog are escaped", () => {
  const html = firstSeriesDrawing(chart, WIDE);
  expect(html).not.toContain("<reais>");
  expect(html).toContain("&lt;reais&gt; &amp; &quot;câmbio&quot;");
});

test("a chart without points has no first drawing", () => {
  expect(firstSeriesDrawing({ ...chart, lines: [{ ...chart.lines[0], points: [] }] }, WIDE)).toBeUndefined();
});
