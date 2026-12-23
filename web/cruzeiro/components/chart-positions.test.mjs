import { expect, test } from "bun:test";
import { onTestPage, PageElement } from "../test-support/page-elements.mjs";
import { drawSeriesChart, lineDrawing, seriesChartInput } from "./chart-rendering";
import { chartSettings } from "./chart-settings";
import { firstSeriesDrawing } from "./first-drawing";

const meetings = Array.from({ length: 12 }, (_, index) => ({ key: `R${index + 1}/2027`, name: `Reunião ${index + 1}`, axisText: `r${index + 1}/27` }));
const positions = [{ key: "R7/2026" }, { key: "R8/2026" }, { key: "hoje" }, ...meetings];
const dateAxis = { kind: "positions", positions, size: 9, below: 21, spacing: 46, phoneSpacing: 48 };
const line = { unit: "percent", stepped: true, hideEndDot: true };
const expected = meetings.map(({ key }, index) => [key, index === 3 ? NaN : 15 - index / 4]);
const focus = { ...line, key: "focus", name: "Focus", points: [["hoje", 15], ...expected] };
const decidedPoints = [
  ["R7/2026", 14.5],
  ["R8/2026", 14.75],
  ["hoje", 15],
];
const decided = { ...line, key: "decidida", name: "Decidida", hideInTooltip: true, points: decidedPoints };
const annotations = { dayMark: { date: "hoje", text: "21/12/2026" }, endLabels: { placement: "none" } };
const chart = { title: "Selic por reunião", lines: [focus, decided], dateAxis, annotations };

function drawingOf(changes = {}, width = 841) {
  const { lines, options } = seriesChartInput(chartSettings({ ...chart, ...changes }), width < 500);
  return lineDrawing(width, lines, options);
}

function shapes(drawing, tag, matches = {}) {
  return drawing.svg.children.filter((item) => item.tag === tag && Object.entries(matches).every(([name, value]) => item.attributes[name] === value));
}

test("the places are at equal distances, in the order given", () => {
  const drawing = drawingOf();
  const step = (drawing.right - drawing.left) / (positions.length - 1);
  meetings.forEach((_, index) => expect(drawing.inspector.x(index)).toBeCloseTo(drawing.left + (index + 3) * step, 6));
  const [mark] = shapes(drawing, "line", { "stroke-dasharray": "3 4" });
  expect(mark.attributes.x1).toBeCloseTo(drawing.left + 2 * step, 6);
});

test("the tooltip stops only at the named places and says their names", () => {
  const { inspector } = drawingOf();
  expect(inspector.count).toBe(12);
  expect(inspector.describe(0).map((part) => part.text)).toEqual(["Reunião 1", "Focus: 15,00%"]);
  expect(inspector.describe(3).map((part) => part.text)).toEqual(["Reunião 4", "Focus: sem dado"]);
});

test("the axis writes as many names as fit, with more space between them on a phone", () => {
  const written = (width) => shapes(drawingOf({}, width), "text", { "font-size": 9 });
  expect(written(841).map((text) => text.text)).toEqual(meetings.map(({ axisText }) => axisText));
  const phone = written(332).map((text) => text.attributes.x);
  expect(phone.length).toBeLessThan(12);
  phone.slice(1).forEach((x, index) => expect(x - phone[index]).toBeGreaterThanOrEqual(48));
});

test("a point at a place that the axis does not have is an error that names it", () => {
  expect(() => drawingOf({ lines: [{ ...focus, points: [["R9/2030", 15]] }] })).toThrow('no position "R9/2030"');
});

test("the server's first drawing has the names of the places, and never the days that stand for them", () => {
  const html = firstSeriesDrawing(chart, 841);
  expect(html).toContain(">r1/27<");
  expect(html).not.toMatch(/jan\/70|NaN/);
});

function drawn(onChoosePosition) {
  const plot = new PageElement("div", 400);
  drawSeriesChart(plot, chartSettings(chart), { onChoosePosition });
  const [svg, tip] = plot.children;
  return { plot, svg, tip };
}

function press(plot, key) {
  plot.onkeydown({ key, preventDefault() {} });
}

test("a click anywhere chooses the nearest named place", () => {
  onTestPage(() => {
    const chosen = [];
    const { svg } = drawn((key) => chosen.push(key));
    svg.listeners.click({ clientX: 0 });
    svg.listeners.click({ clientX: 400 });
    expect(chosen).toEqual(["R1/2027", "R12/2027"]);
  }, 390);
});

test("the arrows read the places, and Enter or the space bar chooses the one that is read", () => {
  onTestPage(() => {
    const chosen = [];
    const { plot, tip } = drawn((key) => chosen.push(key));
    press(plot, "Home");
    press(plot, "ArrowRight");
    expect(tip.children[0].textContent).toBe("Reunião 2");
    expect(chosen).toEqual([]);
    press(plot, "Enter");
    press(plot, "End");
    press(plot, " ");
    expect(chosen).toEqual(["R2/2027", "R12/2027"]);
    expect(plot.attributes["aria-label"]).toContain("Enter para escolher");
  }, 390);
});

test("without a choice, a click does nothing and the name of the chart does not offer one", () => {
  onTestPage(() => {
    const { plot, svg } = drawn();
    expect(svg.listeners.click).toBeUndefined();
    expect(plot.attributes["aria-label"]).not.toContain("escolher");
  }, 390);
});
