import { expect, test } from "bun:test";
import { lineDrawing, seriesChartInput } from "./chart-rendering";
import { chartSettings } from "./chart-settings";
import { firstSeriesDrawing } from "./first-drawing";

const line = {
  key: "taxa",
  name: "Taxa inventada",
  unit: "percent",
  points: [
    ["2025-01-01", 2],
    ["2025-01-11", -2],
    ["2025-01-21", NaN],
    ["2025-01-31", 1],
    ["2025-02-10", 3],
  ],
};

function drawingOf(lines, annotations, width = 841, measures = undefined) {
  const { lines: rendered, options } = seriesChartInput(chartSettings({ title: "Histórico inventado", lines, annotations, measures }), width < 500 ? "phone" : "wide");
  return lineDrawing(width, rendered, options);
}

function shapes(drawing, tag, matches = {}) {
  return drawing.svg.children.filter((item) => item.tag === tag && Object.entries(matches).every(([name, value]) => item.attributes[name] === value));
}

test("a line takes its own colour, dash and width, and leaves a gap where a value is missing", () => {
  const [path] = shapes(drawingOf([{ ...line, color: "var(--d-c3)", dash: "2 4", width: 2.8 }]), "path");
  expect(path.attributes).toMatchObject({ stroke: "var(--d-c3)", "stroke-dasharray": "2 4", "stroke-width": 2.8, "stroke-linecap": "butt" });
  expect(path.attributes.d.match(/[ML]/g).join("")).toBe("MLML");
  expect(path.attributes.d).not.toContain("NaN");
});

test("a tooltip line says its note after the value, and only on a date with a value", () => {
  const { name, unit, points } = line;
  const { inspector } = drawingOf([line], { tooltipLines: [{ name, unit, points, noteAt: (date) => ` · nota de ${date}` }] });
  expect(inspector.describe(1)[1].text).toBe("Taxa inventada: -2,00% · nota de 2025-01-11");
  expect(inspector.describe(2)[1].text).toBe("Taxa inventada: sem dado");
});

test("a dot that echoes the choice is as large as the chosen one, which stays the only one chosen", () => {
  const dot = (key, date, changes) => ({ key, date, value: 1, name: key, ...changes });
  const dotted = { ...line, dotRadius: 3, hideEndDot: true, dots: [dot("a", "2025-01-01"), dot("b", "2025-01-11"), dot("c", "2025-01-31", { echoesChoice: true })] };
  const radii = shapes(drawingOf([dotted], { chosenDot: "a", endLabels: { placement: "none" } }), "circle").map(({ attributes }) => [attributes["data-dot"], attributes.r]);
  expect(radii).toEqual([
    ["a", 6],
    ["b", 3],
    ["c", 6],
  ]);
});

test("a missing value reads as missing in the tooltip", () => {
  const { inspector } = drawingOf([line]);
  expect(inspector.describe(2)[1].text).toBe("Taxa inventada: sem dado");
  expect(inspector.describe(1)[1].text).toBe("Taxa inventada: -2,00%");
});

/** The corners of the area below zero and the points of its line. */
function areaBelowZero(values) {
  const points = values.map((value, index) => [`2025-01-${String(1 + index * 10).padStart(2, "0")}`, value]);
  const drawing = drawingOf([{ ...line, points }], { shadeBelowZero: true });
  const zeroY = shapes(drawing, "line", { stroke: "var(--d-strong)" })[0].attributes.y1;
  const cornersOf = (path) => path.attributes.d.match(/[\d.]+ [\d.]+/g).map((corner) => corner.split(" ").map(Number));
  const [area] = shapes(drawing, "path", { "fill-opacity": 0.24 });
  return { zeroY, area: area && cornersOf(area), line: cornersOf(shapes(drawing, "path", { fill: "none" })[0]) };
}

test("the area below zero has the approved corners where the line falls through zero and where it comes back", () => {
  const { zeroY, area, line: corners } = areaBelowZero([2, -2, 2]);
  const [[firstX], [lowX, lowY], [lastX]] = corners;
  const falls = [(firstX + lowX) / 2, zeroY, firstX, zeroY, lowX, lowY, lowX, zeroY];
  const rises = [lowX, zeroY, lowX, lowY, (lowX + lastX) / 2, zeroY, (lowX + lastX) / 2, zeroY];
  [...falls, ...rises].forEach((value, index) => expect(area.flat()[index]).toBeCloseTo(value, 6));
});

test("the area below zero counts whole points, like the texts", () => {
  expect(areaBelowZero([0.4, -0.4, 0.4]).area).toBeUndefined();
  const { area, line: corners } = areaBelowZero([-2.4, -2, 2]);
  expect(area[1][1]).toBeCloseTo(corners[1][1], 6);
});

test("the area below zero is absent while the line stays above it", () => {
  const above = { ...line, points: line.points.slice(3) };
  const drawing = drawingOf([above], { shadeBelowZero: true });
  expect(shapes(drawing, "path", { "fill-opacity": 0.24 })).toEqual([]);
  expect(shapes(drawing, "line", { stroke: "var(--d-strong)" }).length).toBe(1);
});

const bonds = {
  ...line,
  hideStroke: true,
  points: [
    ["2027-01-01", 11],
    ["2035-01-01", 13],
  ],
  dots: [
    { key: "a", date: "2027-01-01", value: 11, name: "Título A 2027", earlier: 10 },
    { key: "b", date: "2031-01-01", value: 12, name: "Título B 2031", hollow: true },
    { key: "c", date: "2031-01-01", value: 12.5, name: "Título C 2031", earlier: 14 },
    { key: "d", date: "2035-01-01", value: 13, name: "Título D 2035" },
  ],
};

test("a line whose last value is missing ends at its last value, with its name there", () => {
  const drawing = drawingOf([{ ...line, points: [...line.points, ["2025-02-20", NaN]] }]);
  expect(JSON.stringify(drawing.svg)).not.toMatch(/NaN|null/);
  expect(shapes(drawing, "text").map((text) => text.text)).toContain("3,00%");
  const [end] = shapes(drawing, "circle", { stroke: "var(--d-surface)" });
  expect(drawing.right - end.attributes.cx).toBeGreaterThan(50);
});

test("the automatic end dot gives way to a dot of the chart at the same date", () => {
  const dots = [{ key: "end", date: "2025-02-10", value: 3, name: "Fim", hollow: true }];
  for (const width of [332, 841]) {
    expect(shapes(drawingOf([{ ...line, dots }], undefined, width), "circle").map((dot) => dot.attributes["data-dot"])).toEqual(["end"]);
    const elsewhere = [{ ...dots[0], date: "2025-01-31", value: 1 }];
    expect(shapes(drawingOf([{ ...line, dots: elsewhere }], undefined, width), "circle").length).toBeGreaterThan(1);
  }
});

test("a line with dots and no observations is drawn over the dates of its dots", () => {
  const drawing = drawingOf([{ ...bonds, points: [] }]);
  const positions = shapes(drawing, "circle").map((dot) => dot.attributes.cx);
  expect(positions).toEqual([drawing.left, positions[1], positions[1], drawing.right]);
  expect(shapes(drawing, "path")).toEqual([]);
  expect(shapes(drawing, "text").map((text) => text.text)).toEqual(expect.arrayContaining(["jan/27", "jan/35", "13,00%"]));
  expect(JSON.stringify(drawing.svg)).not.toMatch(/NaN|null/);
});

test("dots reach past the observations, and those outside the chosen dates are left out", () => {
  const dots = [{ key: "late", date: "2025-03-10", value: 4, name: "Depois" }];
  const drawing = drawingOf([{ ...line, dots }]);
  expect(shapes(drawing, "circle", { "data-dot": "late" })[0].attributes.cx).toBe(drawing.right);
  const { lines, options } = seriesChartInput(chartSettings({ title: "Taxas", lines: [{ ...line, points: [], dots }], dateDomain: ["2025-01-01", "2025-02-10"] }), "wide");
  expect(lineDrawing(841, lines, options)).toBeNull();
});

test("small dots have a thin outline, and the chosen one keeps it", () => {
  const dots = shapes(drawingOf([{ ...bonds, dotRadius: 3 }], { chosenDot: "b" }), "circle");
  expect(dots.map((dot) => [dot.attributes.r, dot.attributes["stroke-width"]])).toEqual([
    [3, 1],
    [6, 1],
    [3, 1],
    [3, 1],
  ]);
});

test("dots are filled or hollow, and the chosen one is larger", () => {
  const dots = shapes(drawingOf([bonds], { chosenDot: "c", endLabels: { placement: "none" } }), "circle");
  expect(dots.map((dot) => [dot.attributes["data-dot"], dot.attributes.fill, dot.attributes.r])).toEqual([
    ["a", "var(--d-c1)", 4.5],
    ["b", "var(--d-surface)", 4.5],
    ["c", "var(--d-c1)", 6],
    ["d", "var(--d-c1)", 4.5],
  ]);
});

test("dots at one date move apart, and the last one stays at its date", () => {
  const positions = (annotations) => shapes(drawingOf([bonds], annotations), "circle").map((dot) => dot.attributes.cx);
  const endLabels = { placement: "none" };
  const together = positions({ endLabels });
  const apart = positions({ endLabels, dotSpacing: 14 });
  expect(together[1]).toBe(together[2]);
  expect(apart[2] - apart[1]).toBe(14);
  expect(apart[3]).toBe(together[3]);
});

test("a stem reaches the earlier value, which the scale includes", () => {
  const drawing = drawingOf([bonds], {});
  const stems = shapes(drawing, "line", { stroke: "var(--d-muted)" });
  const ticks = shapes(drawing, "line", { stroke: "var(--d-strong)" });
  expect(stems.length).toBe(2);
  expect(ticks.map((tick) => tick.attributes.y1)).toEqual(stems.map((stem) => stem.attributes.y2));
  stems.forEach((stem) => expect(stem.attributes.y2).toBeGreaterThanOrEqual(14));
});

test("only the chosen dot is named, nearer to it than to any other dot", () => {
  const drawing = drawingOf([bonds], { chosenDot: "b", dotSpacing: 14, endLabels: { placement: "chosenDot" } }, 841, { margins: { top: 38 } });
  const labels = shapes(drawing, "text").filter((item) => item.attributes["paint-order"]);
  expect(labels.map((label) => label.text).join(" ")).toBe("Título B 2031 12,00%");
});

test("the tooltip stops at each dot and says what the page wrote about it", () => {
  const { inspector } = drawingOf([{ ...bonds, dots: [{ ...bonds.dots[0], details: ["Venda: 11%", "Preço: R$ 900,00"] }, bonds.dots[3]] }], {});
  expect(inspector.count).toBe(2);
  expect(inspector.describe(0).map((part) => part.text)).toEqual(["Título A 2027", "Venda: 11%", "Preço: R$ 900,00"]);
  expect(inspector.describe(1).map((part) => part.text)).toEqual(["Título D 2035", "01/01/2035: 13,00%"]);
  expect(inspector.describe(0).some((part) => part.color)).toBe(false);
  expect(inspector.dotKeys).toEqual([bonds.dots[0].key, bonds.dots[3].key]);
});

test("dots of several lines at one date share a stop", () => {
  const curve = (name, value) => ({ ...line, key: name, name, points: [["2027-01-01", value]], dots: [{ key: name, date: "2027-01-01", value, name }] });
  const { inspector } = drawingOf([curve("Prefixada", 13), curve("Juro real", 7)], {});
  expect(inspector.count).toBe(1);
  expect(inspector.describe(0).map((part) => part.text)).toEqual(["01/01/2027", "Prefixada: 13,00%", "Juro real: 7,00%"]);
});

test("the text of the chosen day stays inside the drawing at both ends", () => {
  for (const date of ["2025-01-01", "2025-02-10"]) {
    const drawing = drawingOf([line], { dayMark: { date, text: "01/01/2025" } }, 332);
    const [text] = shapes(drawing, "text", { "font-size": 10 });
    const [mark] = shapes(drawing, "line", { "stroke-dasharray": "3 4" });
    expect(text.attributes.x).toBeGreaterThanOrEqual(30);
    expect(text.attributes.x).toBeLessThanOrEqual(332 - 30);
    expect(text.attributes.y).toBeGreaterThan(10);
    expect(mark.attributes.x1).toBe(date === "2025-01-01" ? drawing.left : drawing.right);
  }
  expect(shapes(drawingOf([line], { dayMark: { date: "2026-01-01", text: "01/01/2026" } }), "line", { "stroke-dasharray": "3 4" })).toEqual([]);
});

const decisions = {
  below: 2,
  marks: [
    { date: "2024-12-11", change: 100, detail: "Fora do gráfico" },
    { date: "2025-01-11", change: -25, detail: "Copom: −25 pontos-base" },
    { date: "2025-02-10", change: 0, detail: "Copom: manteve" },
  ],
};

function decisionTexts(drawing) {
  return shapes(drawing, "text", { y: drawing.inspector.bottom + 22 }).filter((text) => text.attributes["font-weight"] === 600);
}

test("decisions show their change under the plot, and only a sign where the changes would touch", () => {
  const wide = drawingOf([line], { decisions });
  expect(decisionTexts(wide).map((text) => text.text)).toEqual(["−25", "0"]);
  expect(wide.svg.attributes["data-decision-text"]).toBe("numbers");
  const near = [...decisions.marks, { date: "2025-02-08", change: 50, detail: "" }];
  const crowded = drawingOf([line], { decisions: { ...decisions, marks: near } }, 332);
  expect(decisionTexts(crowded).map((text) => text.text)).toEqual(["▼", "▲", "–"]);
  expect(crowded.svg.attributes["data-decision-text"]).toBe("signs");
});

test("each version of the server's first drawing says which text its decisions have", () => {
  const near = [...decisions.marks, { date: "2025-02-07", change: 50, detail: "" }];
  const html = firstSeriesDrawing({ title: "Histórico inventado", lines: [line], annotations: { decisions: { ...decisions, marks: near } } }, 841);
  const texts = Object.fromEntries([...html.matchAll(/data-size="(\w+)"><svg[^>]*data-decision-text="(\w+)"/g)].map(([, size, text]) => [size, text]));
  expect(texts).toEqual({ phone: "signs", wide: "numbers" });
  expect(firstSeriesDrawing({ title: "Histórico inventado", lines: [line] }, 841)).not.toContain("data-decision-text");
});

test("the tooltip says the decision of its date, before or after the values", () => {
  const told = (settings, index) =>
    drawingOf([line], { decisions: { ...decisions, ...settings } })
      .inspector.describe(index)
      .map((part) => part.text);
  expect(told({}, 0)).toEqual(["01/01/2025", "Taxa inventada: 2,00%"]);
  expect(told({}, 1)).toEqual(["11/01/2025", "Taxa inventada: -2,00%", "Copom: −25 pontos-base"]);
  expect(told({ detailFirst: true }, 1)).toEqual(["11/01/2025", "Copom: −25 pontos-base", "Taxa inventada: -2,00%"]);
});

const forward = {
  ...line,
  key: "a-termo",
  name: "A termo",
  stepped: true,
  points: [
    ["2027-01-01", 14],
    ["2028-01-01", 12],
    ["2028-02-01", 13],
    ["2029-02-01", 16],
    ["2030-02-01", 16],
  ],
};
const target = {
  ...line,
  key: "meta",
  name: "Selic meta",
  points: [
    ["2027-01-01", 15],
    ["2030-02-01", 15],
  ],
};
const stepLook = { stepValues: { line: "a-termo", reference: "meta" }, endLabels: { placement: "none" } };

function stepTexts(drawing) {
  return shapes(drawing, "text", { "font-size": 10.5 });
}

test("the value of each step is written on it, under it when lower than the reference, and left out when it does not fit", () => {
  const drawing = drawingOf([forward, target], stepLook);
  const path = shapes(drawing, "path", { stroke: "var(--d-c1)" })[0].attributes.d;
  const [firstY] = path
    .match(/M[\d.]+ ([\d.]+)/)
    .slice(1)
    .map(Number);
  const heights = [firstY, ...[...path.matchAll(/V([\d.]+)/g)].map((match) => Number(match[1]))];
  const texts = stepTexts(drawing);
  expect(texts.map((text) => text.text)).toEqual(["14,00%", "13,00%", "16,00%"]);
  expect(texts.map((text) => text.attributes.y)).toEqual([heights[0] + 19, heights[2] + 19, heights[3] - 9]);
  expect(stepTexts(drawingOf([forward], { ...stepLook, stepValues: { line: "a-termo" } })).map((text) => text.attributes.y < heights[0])).toContain(true);
});

test("a value that another line would cross is not written", () => {
  const points = [
    ["2027-01-01", 13.8],
    ["2028-01-01", 13.8],
  ];
  const earlier = { ...forward, key: "antes", name: "Antes", points };
  expect(stepTexts(drawingOf([forward, earlier, target], stepLook)).map((text) => text.text)).toEqual(["13,00%", "16,00%"]);
});

test("the tooltip of a chart with written steps stops at each step, also at those without a text", () => {
  const { inspector, left } = drawingOf([forward, target], stepLook);
  expect(inspector.count).toBe(4);
  expect(inspector.describe(1).map((part) => part.text)).toEqual(["01/01/2028 a 01/02/2028", "12,00%"]);
  expect(inspector.x(0)).toBeGreaterThan(left);
});

test("a long step answers for all of its width, also beside the middle of a short one", () => {
  const { inspector, left, right } = drawingOf([forward, target], stepLook);
  const boundary = left + ((Date.parse("2028-01-01") - Date.parse("2027-01-01")) / (Date.parse("2030-02-01") - Date.parse("2027-01-01"))) * (right - left);
  expect(inspector.x(1) - boundary).toBeLessThan(boundary - inspector.x(0));
  expect([boundary - 1, boundary + 1, left - 20, right + 20].map(inspector.stopAt)).toEqual([0, 1, 0, 3]);
});

test("a range on dates joins its values with straight edges, leaves a gap where one is missing and widens the scale", () => {
  const points = [
    ["2025-01-01", 1, 4],
    ["2025-01-11", -3, 5],
    ["2025-01-21", NaN, 6],
    ["2025-01-31", 0, 9],
    ["2025-02-10", 1, 3],
    ["2026-02-10", -90, 90],
  ];
  const drawing = drawingOf([line], { valueRange: { points } });
  const areas = shapes(drawing, "path", { opacity: 0.1 });
  expect(areas.map((area) => area.attributes.d.match(/[MLZ]/g).join(""))).toEqual(["MLLLZ", "MLLLZ"]);
  const { top, bottom } = drawing.inspector;
  const heights = areas.flatMap((area) => [...area.attributes.d.matchAll(/ ([\d.]+)/g)].map((match) => Number(match[1])));
  heights.forEach((height) => expect(height >= top && height <= bottom).toBe(true));
  expect(Math.max(...heights) - Math.min(...heights)).toBeGreaterThan((bottom - top) / 2);
  expect(drawing.svg.children.indexOf(areas[1])).toBeLessThan(drawing.svg.children.findIndex((item) => item.attributes.class === "ln"));
});

test("a chart can name every line at each dot, and says where a line has no value", () => {
  const curve = (name, dates, look = {}) => {
    const dots = dates.map((date) => ({ key: name + date, date, value: 13, name }));
    return { ...line, key: name, name, points: dates.map((date) => [date, 13]), dots, ...look };
  };
  const lines = [curve("Prefixada", ["2027-01-01", "2029-01-01"]), curve("Juro real", ["2029-01-01"]), curve("Inflação implícita", [], { color: "var(--d-c3)", dash: "2 4" })];
  const told = (annotations, index) =>
    drawingOf(lines, annotations)
      .inspector.describe(index)
      .map((part) => part.text);
  expect(told({}, 0)).toEqual(["01/01/2027", "Prefixada: 13,00%"]);
  expect(told({ nameMissingValues: true }, 0)).toEqual(["01/01/2027", "Prefixada: 13,00%", "Juro real: sem dado", "Inflação implícita: sem dado"]);
  expect(told({ nameMissingValues: true }, 1)).toEqual(["01/01/2029", "Prefixada: 13,00%", "Juro real: 13,00%", "Inflação implícita: sem dado"]);
  expect(drawingOf(lines, { nameMissingValues: true }).inspector.describe(0)[3]).toMatchObject({ color: "var(--d-c3)", dash: "2 4" });
});

test("the tooltip can read other lines than those of the chart, only at their own dates", () => {
  const tooltipLines = [
    { name: "Tesouro A", unit: "percent", color: "var(--d-c1)", width: 2.8, points: line.points.slice(0, 2) },
    { name: "Preço de venda", unit: "brl", points: [["2025-01-01", 900]] },
  ];
  const { inspector } = drawingOf([line], { tooltipLines, decisions: { ...decisions, detailFirst: true } });
  expect(inspector.describe(0).map((part) => part.text)).toEqual(["01/01/2025", "Tesouro A: 2,00%", "Preço de venda: R$ 900,00"]);
  expect(inspector.describe(0)[1]).toMatchObject({ color: "var(--d-c1)", width: 2.8 });
  expect(inspector.describe(0)[2].color).toBeUndefined();
  expect(inspector.describe(1).map((part) => part.text)).toEqual(["11/01/2025", "Copom: −25 pontos-base", "Tesouro A: -2,00%", "Preço de venda: sem dado"]);
});

test("a chart beside the one with the decisions says them without marking them", () => {
  const drawing = drawingOf([line], { toldDecisions: decisions.marks });
  expect(drawing.inspector.describe(1).map((part) => part.text)).toEqual(["11/01/2025", "Copom: −25 pontos-base", "Taxa inventada: -2,00%"]);
  expect(drawing.svg.attributes["data-decision-text"]).toBeUndefined();
  expect(decisionTexts(drawing)).toEqual([]);
});

test("the server's first drawing has every mark", () => {
  const valueRange = { points: line.points.map(([date]) => [date, 0, 2]), stepped: true };
  const annotations = { shadeBelowZero: true, dayMark: { date: "2025-01-11", text: "11/01/2025" }, chosenDot: "x", decisions, valueRange, endLabels: { placement: "column" } };
  const dots = [{ key: "x", date: "2025-01-11", value: -2, name: "Ponto", hollow: true, earlier: 1 }];
  const html = firstSeriesDrawing({ title: "Histórico inventado", lines: [{ ...line, dash: "8 4", dots }], annotations }, 841);
  for (const size of ["phone", "wide"]) {
    const version = html.split(`data-size="${size}"`)[1].split("data-size=")[0];
    for (const mark of ['stroke-dasharray="8 4"', 'fill-opacity="0.24"', 'data-dot="x"', 'opacity="0.1"', ">11/01/2025<", ">−25<", 'paint-order="stroke"', 'stroke="var(--d-muted)"'])
      expect(version).toContain(mark);
    expect(version).not.toContain("NaN");
  }
});
