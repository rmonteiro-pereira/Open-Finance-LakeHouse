import { expect, test } from "bun:test";
import { lineDrawing, seriesChartInput, windowKind } from "./chart-rendering";
import { chartSettings } from "./chart-settings";
import { firstSeriesDrawing } from "./first-drawing";

const line = {
  key: "taxa",
  name: "Taxa inventada",
  unit: "percent",
  hideEndDot: true,
  points: [
    ["2025-01-01", 11.2],
    ["2025-01-20", 12.1],
    ["2025-02-01", 13.9],
    ["2025-03-01", 12.6],
  ],
};
const measures = {
  height: 300,
  margins: { top: 24, right: 20, bottom: 48, left: 54 },
  pointerTop: 15,
  scale: "snug",
  gridColor: "var(--d-border)",
  valueText: { size: 10, gap: 9 },
  lastLineOnTop: true,
};
const annotations = { endLabels: { placement: "none", gutter: 90 } };
const dateAxis = { kind: "spaced", size: 10, below: 22, spacing: 62, endSpace: 28 };

function chart(changes = {}) {
  return { title: "Taxas", lines: [line], annotations, measures, dateAxis, ...changes };
}

function drawingOf(props, width = 841) {
  const { lines, options } = seriesChartInput(chartSettings(props), width < 500 ? "phone" : "wide");
  return lineDrawing(width, lines, options);
}

/** The height of a chart drawn in a window, and that of its plot. */
function heightsIn(kind, props) {
  const { lines, options } = seriesChartInput(chartSettings(props), kind);
  const drawing = lineDrawing(841, lines, options);
  return [drawing.svg.attributes.height, drawing.inspector.bottom - drawing.inspector.top];
}

function shapes(drawing, tag, matches = {}) {
  return drawing.svg.children.filter((item) => item.tag === tag && Object.entries(matches).every(([name, value]) => item.attributes[name] === value));
}

function valueTexts(drawing) {
  return shapes(drawing, "text", { "text-anchor": "end", x: 45 }).map((text) => text.text);
}

test("the plot, the gridlines and the axis texts take the measures of the chart", () => {
  const drawing = drawingOf(chart());
  const gridlines = shapes(drawing, "line", { stroke: "var(--d-border)" });
  expect([drawing.left, drawing.right, drawing.svg.attributes.height]).toEqual([54, 821, 300]);
  expect([gridlines[0].attributes.y1, gridlines.at(-1).attributes.y1]).toEqual([252, 24]);
  expect([drawing.inspector.top, drawing.inspector.bottom]).toEqual([15, 252]);
  expect(valueTexts(drawing)).toEqual(["11%", "12%", "13%", "14%"]);
  const dates = shapes(drawing, "text", { y: 274 });
  expect(dates.map((text) => [text.text, text.attributes["text-anchor"], text.attributes["font-size"]])).toEqual([
    ["jan/25", "middle", 10],
    ["jan/25", "middle", 10],
    ["fev/25", "middle", 10],
    ["mar/25", "end", 10],
  ]);
});

test("dates keep their least distance, and can be reduced to one per month", () => {
  const dateTexts = (changes) =>
    shapes(drawingOf(chart({ dateAxis: { ...dateAxis, ...changes } })), "text")
      .filter((text) => text.text.includes("/"))
      .map((text) => text.text);
  expect(dateTexts({ spacing: 300 })).toEqual(["jan/25", "fev/25", "mar/25"]);
  expect(dateTexts({ spacing: 500 })).toEqual(["jan/25", "mar/25"]);
  expect(dateTexts({ monthly: true })).toEqual(["jan/25", "fev/25", "mar/25"]);
});

test("a snug scale ends at the first step that reaches the values, with every decimal of its steps", () => {
  const scaleOf = (values, scaleValues) =>
    valueTexts(drawingOf(chart({ lines: [{ ...line, points: values.map((value, index) => [`2025-01-0${index + 1}`, value]) }], measures: { ...measures, scaleValues } })));
  expect(scaleOf([14.1, 14.62])).toEqual(["14,0%", "14,2%", "14,4%", "14,6%", "14,8%"]);
  expect(scaleOf([14.01, 14.12])).toEqual(["14,000%", "14,025%", "14,050%", "14,075%", "14,100%", "14,125%"]);
  expect(scaleOf([11, 22])).toEqual(["10,0%", "12,5%", "15,0%", "17,5%", "20,0%", "22,5%"]);
  expect(scaleOf([3, 48], [0, 100])).toEqual(["0%", "20%", "40%", "60%", "80%", "100%"]);
});

test("a value exactly on a step ends the axis there", () => {
  const points = [
    ["2025-01-01", 0.3],
    ["2025-02-01", 0.7],
  ];
  expect(valueTexts(drawingOf(chart({ lines: [{ ...line, points }] })))).toEqual(["0,3%", "0,4%", "0,5%", "0,6%", "0,7%"]);
});

test("a half-point scale leaves room around the values and widens its steps for distant ones", () => {
  const scaleOf = (values) =>
    valueTexts(drawingOf(chart({ lines: [{ ...line, points: values.map((value, index) => [`2025-01-0${index + 1}`, value]) }], measures: { ...measures, scale: "halfPoint" } })));
  expect(scaleOf([14.25, 15])).toEqual(["14,0%", "14,5%", "15,0%", "15,5%"]);
  expect(scaleOf([10.5, 15])).toEqual(["10%", "11%", "12%", "13%", "14%", "15%", "16%"]);
});

test("basis points have a sign, no decimals and a scale that includes zero under the painted area", () => {
  const points = [
    ["2025-01-01", -41.6],
    ["2025-02-01", 12],
  ];
  const slope = { ...line, name: "Inclinação", unit: "basis_points", points };
  const drawing = drawingOf(chart({ lines: [slope], minusSign: true, annotations: { ...annotations, shadeBelowZero: true } }));
  expect(drawing.inspector.describe(0)[1].text).toBe("Inclinação: −42 pontos-base");
  expect(drawing.inspector.describe(1)[1].text).toBe("Inclinação: +12 pontos-base");
  expect(valueTexts(drawing)).toEqual(["−60", "−40", "−20", "0", "20"]);
});

test("the last line is painted on top when the chart asks, and the first one otherwise", () => {
  const lines = [line, { ...line, key: "b", name: "Outra", color: "var(--d-c2)", hideInTooltip: true, sharp: true, valueDigits: 1 }];
  const colors = (props) => shapes(drawingOf(chart(props)), "path").map((path) => path.attributes.stroke);
  expect(colors({ lines })).toEqual(["var(--d-c1)", "var(--d-c2)"]);
  expect(colors({ lines, measures: undefined })).toEqual(["var(--d-c2)", "var(--d-c1)"]);
  const drawing = drawingOf(chart({ lines }));
  expect(shapes(drawing, "path")[1].attributes).toMatchObject({ "stroke-linecap": "butt", "stroke-linejoin": "miter" });
  expect(drawing.inspector.describe(0).map((part) => part.text)).toEqual(["01/01/2025", "Taxa inventada: 11,20%"]);
});

test("the day mark is under the lines, or over them when the chart asks, whichever line is on top", () => {
  const order = (overLines, lastLineOnTop) => {
    const props = chart({ annotations: { ...annotations, dayMark: { date: "2025-02-01", text: "01/02/2025", overLines } }, measures: { ...measures, lastLineOnTop } });
    const { children } = drawingOf(props).svg;
    const mark = children.findIndex((item) => item.attributes["stroke-dasharray"] === "3 4");
    return mark < children.findIndex((item) => item.tag === "path") ? "under" : "over";
  };
  expect([order(undefined, true), order(undefined, false)]).toEqual(["under", "under"]);
  expect([order(true, true), order(true, false)]).toEqual(["over", "over"]);
});

test("the sign of negative numbers is the same on the axis and in the tooltip, and does not depend on the scale", () => {
  const points = [
    ["2025-01-01", -3],
    ["2025-02-01", -1],
  ];
  for (const scale of ["snug", undefined]) {
    for (const minusSign of [true, false]) {
      const drawing = drawingOf(chart({ lines: [{ ...line, points }], minusSign, measures: { ...measures, scale } }));
      const written = [...valueTexts(drawing), drawing.inspector.describe(0)[1].text].join(" ");
      expect(written.includes("−")).toBe(minusSign);
      expect(written.includes("-")).toBe(!minusSign);
    }
  }
});

test("a line whose values are all on one step is drawn at a real height", () => {
  const points = [
    ["2025-01-01", 15],
    ["2025-02-01", 15],
  ];
  const drawing = drawingOf(chart({ lines: [{ ...line, points }] }));
  const [path] = shapes(drawing, "path");
  expect(path.attributes.d).not.toContain("NaN");
  expect(valueTexts(drawing)).toEqual(["15,0%", "15,2%"]);
});

test("the default names keep their room when the right margin is smaller", () => {
  expect(drawingOf(chart({ annotations: undefined })).right).toBe(841 - 128);
  expect(drawingOf(chart({ annotations: undefined, measures: { ...measures, margins: { right: 150 } } })).right).toBe(841 - 150);
  expect(drawingOf(chart({ measures: { ...measures, margins: {} } })).right).toBe(841 - 90);
});

test("further rows of years add to the bottom margin and stay inside the drawing", () => {
  const points = [
    ["2025-01-01", 11],
    ["2050-01-01", 13],
  ];
  const drawing = drawingOf(chart({ lines: [{ ...line, points }], dateAxis: "years" }), 332);
  const { height } = drawing.svg.attributes;
  const years = shapes(drawing, "text").filter((text) => text.text.startsWith("jan/"));
  expect(years.length).toBe(26);
  expect(height).toBeGreaterThan(300);
  expect(drawing.inspector.bottom).toBe(300 - 48);
  expect(Math.max(...years.map((text) => text.attributes.y))).toBeLessThan(height);
});

test("a medium window is from 600 to 1100 px", () => {
  expect([390, 599, 600, 1100, 1101, 1920].map(windowKind)).toEqual(["phone", "phone", "medium", "medium", "wide", "wide"]);
});

test("a medium height replaces only the height, and only in a medium window", () => {
  const props = chart({ measures: { ...measures, mediumHeight: 350 }, phoneMeasures: { height: 370 } });
  const spaces = 48 + 15;
  expect(["phone", "medium", "wide"].map((kind) => heightsIn(kind, props))).toEqual([
    [370, 370 - spaces],
    [350, 350 - spaces],
    [300, 300 - spaces],
  ]);
  const { left, right } = drawingOf(props);
  const { lines, options } = seriesChartInput(chartSettings(props), "medium");
  const medium = lineDrawing(841, lines, options);
  expect([medium.left, medium.right]).toEqual([left, right]);
});

test("a chart without a medium height is the same in a medium and in a wide window", () => {
  const drawn = (kind, props) => {
    const { lines, options } = seriesChartInput(chartSettings(props), kind);
    return JSON.stringify(lineDrawing(841, lines, options));
  };
  const charts = [
    chart(),
    chart({ measures: undefined, annotations: undefined, dateAxis: undefined }),
    { title: "Histórico inventado", lines: [line] },
    { title: "Pequeno", lines: [line], compact: true },
  ];
  charts.forEach((props) => expect(drawn("medium", props)).toBe(drawn("wide", props)));
  expect(firstSeriesDrawing(chart(), 841)).not.toContain("data-medium-height");
  expect(firstSeriesDrawing(chart({ measures: { ...measures, mediumHeight: 350 } }), 841)).toContain('<div class="first-drawing" data-medium-height>');
});

test("a phone window has its own measures, in the browser and in the server's first drawing", () => {
  const props = chart({ phoneMeasures: { height: 370, margins: { right: 12 } } });
  const phone = drawingOf(props, 332);
  expect([phone.svg.attributes.height, phone.left, phone.right]).toEqual([370, 54, 320]);
  expect(phone.inspector.bottom).toBe(370 - 48);
  const html = firstSeriesDrawing(props, 841);
  const [phoneVersion, wideVersion] = html.split("data-size=").slice(1);
  expect(phoneVersion).toContain('height="370"');
  expect(wideVersion).toContain('height="300"');
});

test("a drawing that keeps its scale has no box to shrink with, and every other one still has it", () => {
  const scaled = drawingOf(chart(), 627).svg.attributes;
  const kept = drawingOf(chart({ measures: { ...measures, keepsScale: true } }), 627).svg.attributes;
  expect(scaled.viewBox).toBe("0 0 627 300");
  expect(kept).toEqual({ width: 627, height: 300, role: "img", "aria-label": "Taxa inventada" });
});
