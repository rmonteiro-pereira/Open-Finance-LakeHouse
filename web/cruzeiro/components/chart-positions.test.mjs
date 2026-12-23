import { expect, test } from "bun:test";
import { onTestPage, PageElement } from "../test-support/page-elements.mjs";
import { drawSeriesChart, lineDrawing, seriesChartInput } from "./chart-rendering";
import { chartSettings } from "./chart-settings";
import { firstSeriesDrawing } from "./first-drawing";

const meetings = Array.from({ length: 12 }, (_, index) => ({ key: `R${index + 1}/2027`, name: `Reunião ${index + 1}`, axisText: `r${index + 1}/27` }));
const positions = [{ key: "R7/2026" }, { key: "R8/2026" }, { key: "hoje" }, ...meetings];
const dateAxis = { kind: "positions", positions, size: 9, below: 21, spacing: 46, phoneSpacing: 48 };
const line = { unit: "percent", stepped: true, hideEndDot: true };
/** The fourth meeting has no answer. */
const expected = meetings.map(({ key }, index) => [key, 15 - index / 4]).filter((_, index) => index !== 3);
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
  const { lines, options } = seriesChartInput(chartSettings({ ...chart, ...changes }), width < 500 ? "phone" : "wide");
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

test("a line without any value is named as unavailable when the chart asks", () => {
  const empty = { ...line, key: "antes", name: "21/12/25", points: meetings.map(({ key }) => [key, NaN]) };
  const told = (nameMissingValues) => {
    const { inspector } = drawingOf({ lines: [empty, focus], annotations: { ...annotations, nameMissingValues } });
    return inspector.describe(0).map((part) => part.text);
  };
  expect(told(true)).toEqual(["Reunião 1", "21/12/25: sem dado", "Focus: 15,00%"]);
  expect(told(false)).toEqual(["Reunião 1", "Focus: 15,00%"]);
});

test("the axis writes as many names as fit, with more space between them on a phone", () => {
  const written = (width) => shapes(drawingOf({}, width), "text", { "font-size": 9 });
  expect(written(841).map((text) => text.text)).toEqual(meetings.map(({ axisText }) => axisText));
  const phone = written(332).map((text) => text.attributes.x);
  expect(phone.length).toBeLessThan(12);
  phone.slice(1).forEach((x, index) => expect(x - phone[index]).toBeGreaterThanOrEqual(48));
});

test("a line has a gap at a place without a point, whatever the order of the points", () => {
  const strokes = (points) => shapes(drawingOf({ lines: [{ ...focus, points }] }), "path").map((path) => path.attributes.d);
  const [path] = strokes(focus.points);
  expect(path.match(/M/g).length).toBe(2);
  expect(strokes([...focus.points].reverse())).toEqual([path]);
});

test("marks that need real dates are an error on this axis", () => {
  const mark = { date: "2027-01-01", value: 15, title: "", detail: "" };
  const dots = [{ key: "a", date: "hoje", value: 15, name: "Hoje" }];
  const changes = [{ marks: [mark] }, { lines: [{ ...focus, dots }] }, { annotations: { decisions: { marks: [], below: 2 } } }];
  changes.forEach((change) => expect(() => drawingOf(change)).toThrow("need real dates"));
});

test("a point at a place that the axis does not have is an error that names it", () => {
  expect(() => drawingOf({ lines: [{ ...focus, points: [["R9/2030", 15]] }] })).toThrow('no position "R9/2030"');
});

test("the server's first drawing has the names of the places, and never the days that stand for them", () => {
  const html = firstSeriesDrawing(chart, 841);
  expect(html).toContain(">r1/27<");
  expect(html).not.toMatch(/jan\/70|NaN/);
});

/** The heights of the drawing at the places of two known values give the value at every other height. */
function valueReader(drawing) {
  const [path] = shapes(drawing, "path", { stroke: "var(--d-neutral)" });
  const [lowest, , highest] = path.attributes.d.match(/(?<=[ V])[\d.]+(?=[HV]|$)/g).map(Number);
  return (y) => 14.5 + ((lowest - y) / (lowest - highest)) * 0.5;
}

test("both edges of a stepped range change at a meeting, to the answers of that same meeting", () => {
  const answers = meetings.map(({ key }, index) => (index === 6 ? [key, NaN, 15] : [key, 14 - index / 2, 15.25 + index / 8]));
  const range = { points: [["hoje", 15, 15], ...answers], stepped: true };
  const drawing = drawingOf({ annotations: { ...annotations, valueRange: range } });
  const valueAt = valueReader(drawing);
  const paths = shapes(drawing, "path", { opacity: 0.1 });
  expect(paths.length).toBe(2);
  const corners = paths.map((path) => path.attributes.d.match(/[\d.]+ [\d.]+/g).map((corner) => corner.split(" ").map(Number)));
  const { left, right } = drawing;
  const place = (index) => left + ((index + 2) / (positions.length - 1)) * (right - left);
  range.points.slice(0, -1).forEach(([, low, high], index) => {
    const middle = (place(index) + place(index + 1)) / 2;
    const crossed = corners.flatMap((outline) => outline.flatMap(([x, y], at) => (crosses(outline[at + 1], x, y, middle) ? [y] : [])));
    const isGap = Number.isNaN(low) || Number.isNaN(range.points[index + 1][1]);
    const values = crossed.map(valueAt).sort((first, second) => first - second);
    expect(values.length).toBe(isGap ? 0 : 2);
    if (isGap) return;
    expect(values[0]).toBeCloseTo(low, 6);
    expect(values[1]).toBeCloseTo(high, 6);
  });
});

/** Whether the level stroke from one corner to the next passes over a place. */
function crosses(next, x, y, place) {
  return next !== undefined && Math.abs(next[1] - y) < 1e-6 && Math.min(x, next[0]) < place && Math.max(x, next[0]) > place;
}

function drawn(onChoosePosition, chosenPosition, plot = new PageElement("div", 400)) {
  drawSeriesChart(plot, chartSettings({ ...chart, annotations: { ...annotations, chosenPosition } }), { onChoosePosition });
  const [svg, tip] = plot.children;
  return { plot, svg, tip, options: svg.querySelectorAll("[data-position]") };
}

function press(option, key) {
  option.listeners.keydown({ key, preventDefault() {}, stopPropagation() {} });
}

function chartTest(name, run) {
  test(name, () => onTestPage(run, 390));
}

chartTest("the named places are one group of options over the whole plot, and the chosen one is the tab stop", () => {
  const { plot, svg, options } = drawn(() => {}, "R5/2027");
  expect(svg.attributes.role).toBe("radiogroup");
  expect(plot.tabIndex).toBe(-1);
  expect(options.map((option) => option.attributes["data-position"])).toEqual(meetings.map(({ key }) => key));
  expect(options.filter((option) => option.attributes["aria-checked"] === "true").map((option) => option.attributes["data-position"])).toEqual(["R5/2027"]);
  expect(options.map((option) => option.attributes.tabindex).indexOf("0")).toBe(4);
  expect(options[3].attributes["aria-label"]).toBe("Reunião 4, Focus: sem dado");
  options.slice(1).forEach((option, index) => {
    const before = options[index].attributes;
    expect(Number(option.attributes.x)).toBeCloseTo(Number(before.x) + Number(before.width), 6);
  });
});

chartTest("a click on a place chooses it, and a click beside every place chooses the nearest", () => {
  const chosen = [];
  const { svg, options } = drawn((key) => chosen.push(key));
  svg.listeners.click({ target: options[6], clientX: 0 });
  svg.listeners.click({ target: svg, clientX: 0 });
  svg.listeners.click({ target: svg, clientX: 400 });
  expect(chosen).toEqual(["R7/2027", "R1/2027", "R12/2027"]);
});

chartTest("columns around an unnamed place meet halfway, and every part of a column means its own place", () => {
  const named = (key) => ({ key, name: `Reunião ${key}` });
  const places = [{ key: "antes" }, { key: "hoje" }, named("a"), named("b"), { key: "sem nome" }, named("c"), { key: "depois" }];
  const points = places.map(({ key }, index) => [key, 15 - index / 4]);
  const chosen = [];
  const plot = new PageElement("div", 400);
  const settings = chartSettings({ ...chart, lines: [{ ...focus, points }], dateAxis: { ...dateAxis, positions: places } });
  drawSeriesChart(plot, settings, { onChoosePosition: (key) => chosen.push(key) });
  const [svg] = plot.children;
  const columns = svg.querySelectorAll("[data-position]").map(({ attributes }) => [Number(attributes.x), Number(attributes.x) + Number(attributes.width)]);
  expect(columns[0][1]).toBeCloseTo(columns[1][0], 6);
  expect(columns[1][1]).toBeCloseTo(columns[2][0], 6);
  columns.forEach(([start, end]) => [start + 1, end - 1].forEach((clientX) => svg.listeners.click({ target: svg, clientX })));
  expect(chosen).toEqual(["a", "a", "b", "b", "c", "c"]);
});

chartTest("a single named place has the whole plot", () => {
  const places = [{ key: "hoje" }, { key: "a", name: "Reunião" }];
  const plot = new PageElement("div", 400);
  const points = [
    ["hoje", 15],
    ["a", 14],
  ];
  drawSeriesChart(plot, chartSettings({ ...chart, lines: [{ ...focus, points }], dateAxis: { ...dateAxis, positions: places } }), { onChoosePosition() {} });
  const [svg] = plot.children;
  const [{ attributes }] = svg.querySelectorAll("[data-position]");
  expect([Number(attributes.x), Number(attributes.x) + Number(attributes.width)]).toEqual([44, 400 - 18]);
});

chartTest("the arrows read the places, and Enter or the space bar chooses the one with the focus", () => {
  const chosen = [];
  const { tip, options } = drawn((key) => chosen.push(key), "R1/2027");
  press(options[0], "ArrowRight");
  expect(document.activeElement).toBe(options[1]);
  expect(tip.children[0].textContent).toBe("Reunião 2");
  expect(chosen).toEqual([]);
  press(options[1], "Enter");
  press(options[1], "End");
  press(options[11], " ");
  expect(chosen).toEqual(["R2/2027", "R12/2027"]);
});

chartTest("the focus stays on the same place when the chart is drawn again", () => {
  const { plot, options } = drawn(() => {}, "R1/2027");
  options[7].focus();
  const again = drawn(() => {}, "R8/2027", plot);
  expect(document.activeElement).toBe(again.options[7]);
});

chartTest("without a choice there are no options, and the plot is read with the arrows as in every other chart", () => {
  const { plot, svg, options } = drawn();
  expect(options).toEqual([]);
  expect(svg.listeners.click).toBeUndefined();
  expect(plot.tabIndex).toBe(0);
});
