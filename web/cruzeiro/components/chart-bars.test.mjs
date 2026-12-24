import { expect, test } from "bun:test";
import { changeBarsDrawing } from "./chart-bars";
import { lineDrawing, seriesChartInput } from "./chart-rendering";
import { chartSettings } from "./chart-settings";

const settings = { dateDomain: ["2027-01-01", "2031-01-01"], measures: { margins: { left: 52, right: 12 } }, title: "Variação · pontos-base", subtitle: "contra 21/11/26" };
const changes = [
  ["2027-01-01", 40],
  ["2029-01-01", -20],
  ["2031-01-01", 0],
];

function drawingOf(values, width = 841, others = {}) {
  return changeBarsDrawing(width, { ...settings, ...others, changes: values }, width < 500 ? "phone" : "wide");
}

function shapes(drawing, tag, matches = {}) {
  return drawing.children.filter((item) => item.tag === tag && Object.entries(matches).every(([name, value]) => item.attributes[name] === value));
}

function changeTexts(drawing) {
  return shapes(drawing, "text", { "font-size": 10 });
}

/** The top and bottom of each bar. */
function barEnds(drawing) {
  return shapes(drawing, "rect").map(({ attributes: { y, height } }) => [y, y + height]);
}

test("each bar goes from zero to its change and has the change written beyond its end", () => {
  const drawing = drawingOf(changes);
  const [zero] = shapes(drawing, "line", { stroke: "var(--d-axis)" });
  const zeroY = zero.attributes.y1;
  const [rise, cut, same] = barEnds(drawing);
  expect(rise[1]).toBeCloseTo(zeroY, 9);
  expect(cut[0]).toBeCloseTo(zeroY, 9);
  expect(rise[1] - rise[0]).toBeCloseTo(2 * (cut[1] - cut[0]), 9);
  expect(same[1] - same[0]).toBeCloseTo(1, 9);
  const texts = changeTexts(drawing);
  expect(texts.map((text) => text.text)).toEqual(["+40", "−20", "0"]);
  expect(texts[0].attributes.y).toBeLessThan(rise[0]);
  expect(texts[1].attributes.y).toBeGreaterThan(cut[1]);
  expect(texts.map((text) => text.attributes.x)).toEqual([52, expect.any(Number), 829]);
});

test("each bar stands under its date in the chart above, also with the margins of a phone", () => {
  const measures = { margins: { left: 52, right: 88 } };
  const phoneMeasures = { margins: { right: 60 } };
  const chart = chartSettings({ title: "Curva", lines: [{ key: "a", name: "A", unit: "percent", points: changes }], measures, phoneMeasures, annotations: { endLabels: { placement: "none" } } });
  for (const width of [332, 841]) {
    const { lines, options } = seriesChartInput(chart, width < 500 ? "phone" : "wide");
    const above = lineDrawing(width, lines, options);
    const texts = changeTexts(drawingOf(changes, width, { measures, phoneMeasures }));
    texts.forEach((text, index) => expect(text.attributes.x).toBeCloseTo(above.inspector.x(index), 6));
  }
});

test("changes of near dates never touch, and the drawing grows to hold them", () => {
  const near = Array.from({ length: 12 }, (_, index) => [`2027-${String(index + 1).padStart(2, "0")}-01`, index % 2 ? -100 - index : 100 + index]);
  for (const width of [332, 841]) {
    const drawing = drawingOf(near, width);
    const texts = changeTexts(drawing);
    texts.forEach((text, index) => {
      const touching = texts.slice(index + 1).filter((other) => {
        const besideX = Math.abs(other.attributes.x - text.attributes.x) < (other.text.length + text.text.length) * 3;
        return besideX && Math.abs(other.attributes.y - text.attributes.y) < 12;
      });
      expect(touching).toEqual([]);
      expect(text.attributes.y).toBeGreaterThanOrEqual(52 - 1e-9);
      expect(text.attributes.y).toBeLessThan(drawing.attributes.height);
    });
  }
});

test("one bar, or bars without any change, are drawn at real positions", () => {
  for (const values of [
    [["2027-01-01", 12]],
    [
      ["2027-01-01", 0],
      ["2029-01-01", 0],
    ],
  ]) {
    const drawing = drawingOf(values);
    expect(JSON.stringify(drawing)).not.toMatch(/NaN|null|Infinity/);
    expect(drawing.attributes.height).toBe(210);
  }
});

test("the drawing tells its changes to people who hear it", () => {
  expect(drawingOf(changes).attributes["aria-label"]).toBe("Variação · pontos-base, contra 21/11/26. jan/27: +40, jan/29: −20, jan/31: 0");
});

test("the bars keep their scale with the chart above them, so that each stays under its date", () => {
  expect(drawingOf(changes, 627, { measures: { ...settings.measures, keepsScale: true } }).attributes).not.toHaveProperty("viewBox");
  expect(drawingOf(changes, 627).attributes.viewBox).toStartWith("0 0 627 ");
});
