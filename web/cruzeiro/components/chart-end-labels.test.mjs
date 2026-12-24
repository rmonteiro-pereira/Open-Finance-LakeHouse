import { expect, test } from "bun:test";
import { onTestPage } from "../test-support/page-elements.mjs";
import { svgElement } from "./chart-elements";
import { lineDrawing, seriesChartInput } from "./chart-rendering";
import { chartSettings } from "./chart-settings";
import { firstSeriesDrawing } from "./first-drawing";

/** The plot of a 390 px phone and the one of a 1440 px laptop. */
const WIDTHS = [332, 1286];
const DASHES = [undefined, "8 4", "2 4", "10 3 2 3", "5 3 2 3 2 3"];
const COLORS = ["var(--d-c1)", "var(--d-c2)", "var(--d-c3)", "var(--d-c4)", "var(--d-c5)"];

/** Repeatable random numbers, so that a failing case can be drawn again. */
function randomNumbers(seed) {
  let state = seed;
  return () => {
    state = (state * 48271) % 2147483647;
    return state / 2147483647;
  };
}

function day(index) {
  return new Date(Date.UTC(2025, 0, 1 + index)).toISOString().slice(0, 10);
}

/** An invented line that wanders inside a range, with missing days, and that may end early. */
function wanderingLine(random, name, index, { low, high, days, missing = 0.05 }) {
  const length = random() < 0.3 ? Math.ceil(days * (0.5 + random() / 2)) : days;
  let value = low + random() * (high - low);
  const points = Array.from({ length }, (_, position) => {
    value = Math.min(high, Math.max(low, value + (random() - 0.5) * (high - low) * 0.2));
    return [day(position), position > 1 && random() < missing ? NaN : Number(value.toFixed(2))];
  });
  return { key: `line-${index}`, name, unit: "percent", color: COLORS[index], dash: DASHES[index], hideEndDot: true, points };
}

function drawingOf(width, lines, annotations, chart = {}) {
  const { lines: rendered, options } = seriesChartInput(chartSettings({ title: "Histórico inventado", dateDomain: [day(0), day(59)], ...chart, lines, annotations }), width < 500 ? "phone" : "wide");
  return lineDrawing(width, rendered, options);
}

function box({ attributes, text }) {
  const size = attributes["font-size"];
  const width = text.length * size * 0.6;
  const start = { start: 0, middle: width / 2, end: width }[attributes["text-anchor"]];
  return { left: attributes.x - start, right: attributes.x - start + width, top: attributes.y - size, bottom: attributes.y + size * 0.3 };
}

function overlap(first, second) {
  return first.left < second.right && second.left < first.right && first.top < second.bottom - 0.5 && second.top < first.bottom - 0.5;
}

/** The end labels carry an outline. The axis texts do not. */
function texts(drawing) {
  const all = drawing.svg.children.filter((item) => item.tag === "text");
  return { labels: all.filter((item) => item.attributes["paint-order"]), others: all.filter((item) => !item.attributes["paint-order"]) };
}

function expectReadable(drawing, width, name) {
  const { labels, others } = texts(drawing);
  const boxes = labels.map(box);
  boxes.forEach((label, index) => {
    const touched = [...boxes.slice(index + 1), ...others.map(box)].filter((other) => overlap(label, other));
    expect({ name, text: labels[index].text, touched }).toEqual({ name, text: labels[index].text, touched: [] });
    expect(label.left).toBeGreaterThanOrEqual(0);
    expect(label.right).toBeLessThanOrEqual(width);
    expect(label.top).toBeGreaterThanOrEqual(0);
    expect(label.bottom).toBeLessThanOrEqual(drawing.svg.attributes.height);
  });
}

const families = {
  "chances of three decisions": { names: ["Cortar", "Manter", "Subir"], range: { low: 0, high: 100 }, annotations: { endLabels: { placement: "atEnds" } } },
  "survey and market": { names: ["Focus", "DI"], range: { low: 9, high: 15 }, annotations: { endLabels: { placement: "atEnds" } } },
  "path with a chosen day": {
    names: ["Decidida", "Focus", "DI"],
    range: { low: 9, high: 15 },
    annotations: { endLabels: { placement: "atEnds", gutter: 96 }, dayMark: { date: day(20), text: "21/01/2025" } },
  },
  "several dates in a column": { names: ["21/12/26", "20/12/26", "21/11/26", "21/12/25", "01/02/26"], range: { low: 9, high: 15 }, annotations: { endLabels: { placement: "column" } } },
  "several dates above and below their ends": {
    names: ["21/12/26", "20/12/26", "21/11/26", "21/12/25", "01/02/26"],
    range: { low: 9, high: 15 },
    annotations: { endLabels: { placement: "columnAboveBelow", gutter: 88 } },
    measures: { margins: { top: 50, bottom: 75 } },
  },
  "long names above and below their ends": {
    names: ["Tesouro Prefixado com Juros Semestrais 2037", "Tesouro IPCA+ 2045", "Tesouro Prefixado 2029", "Tesouro Renda+ Aposentadoria Extra 2065"],
    range: { low: 6, high: 14 },
    annotations: { endLabels: { placement: "columnAboveBelow", gutter: 124 } },
  },
  "bonds with long names": {
    names: ["Tesouro Prefixado com Juros Semestrais 2037", "Tesouro IPCA+ 2045", "Tesouro Prefixado 2029", "Tesouro Renda+ Aposentadoria Extra 2065"],
    range: { low: 6, high: 14 },
    annotations: { endLabels: { placement: "column", gutter: 124 } },
  },
  "three curves": {
    names: ["Prefixada", "Juro real", "Inflação implícita"],
    range: { low: 3, high: 15, missing: 0 },
    annotations: { endLabels: { placement: "aboveBelow" } },
    measures: { margins: { top: 50 } },
  },
};

for (const [name, { names, range, annotations, measures }] of Object.entries(families)) {
  test(`${name}: every label is whole, inside the drawing and clear of the others`, () => {
    for (let seed = 1; seed <= 150; seed++) {
      const random = randomNumbers(seed * 7919);
      const lines = names.map((lineName, index) => wanderingLine(random, lineName, index, { days: 60, ...range }));
      for (const width of WIDTHS) {
        const drawing = drawingOf(width, lines, annotations, { measures });
        expectReadable(drawing, width, `${name} ${seed} ${width}`);
        const written = texts(drawing)
          .labels.map((label) => label.text)
          .join(" ");
        for (const lineName of names) expect(written).toContain(lineName);
      }
    }
  });
}

function flatLine(name, value, index, days = 60) {
  return { key: name, name, unit: "percent", color: COLORS[index], hideEndDot: true, points: [0, days - 1].map((position) => [day(position), value]) };
}

function labelTop(drawing, text) {
  return texts(drawing).labels.find((label) => label.text === text).attributes.y;
}

test("lines that end together keep their names in the order of their values, even near the bottom", () => {
  const lines = [flatLine("Manter", 92.6, 0), flatLine("Cortar", 3, 1), flatLine("Subir", 4.4, 2)];
  for (const width of WIDTHS) {
    const drawing = drawingOf(width, lines, { endLabels: { placement: "atEnds" } });
    expect(labelTop(drawing, "Manter")).toBeLessThan(labelTop(drawing, "Subir"));
    expect(labelTop(drawing, "Subir")).toBeLessThan(labelTop(drawing, "Cortar"));
  }
});

test("a label at the end of a short line stays beside that end", () => {
  const drawing = drawingOf(1286, [flatLine("Focus", 12, 0), flatLine("DI", 11, 1, 30)], { endLabels: { placement: "atEnds" } });
  const [, end] = drawing.svg.children.filter((item) => item.tag === "path").map((path) => Number(path.attributes.d.match(/L([\d.]+)/)[1]));
  const { labels } = texts(drawing);
  expect(labels.find((label) => label.text === "Focus").attributes.x).toBe(end + 12);
  expect(labels.find((label) => label.text === "DI").attributes.x).toBeLessThan(700);
});

/** The heights of the names, and those of the line ends, read from the connectors. */
function namesAndEnds(values, measures = { margins: { top: 50, bottom: 75 } }) {
  const names = values.map((_, index) => `0${index + 1}/12/26`);
  const lines = names.map((name, index) => flatLine(name, values[index], index));
  const drawing = drawingOf(841, lines, { endLabels: { placement: "columnAboveBelow", gutter: 88 } }, { measures });
  const connectors = drawing.svg.children.filter((item) => item.tag === "path" && item.attributes.stroke === "var(--d-neutral)" && item.attributes["stroke-width"] === 1);
  const ends = connectors.map((item) => Number(item.attributes.d.match(/M[\d.]+ ([\d.]+)/)[1]));
  return { drawing, names: names.map((name) => labelTop(drawing, name)), ends };
}

test("in a column above and below, each name is above its line end and the lowest one under it", () => {
  const { drawing, names, ends } = namesAndEnds([14, 12, 10]);
  expect(names[0]).toBeCloseTo(ends[0] - 28, 9);
  expect(names[1]).toBeCloseTo(ends[1] - 28, 9);
  expect(names[2]).toBeCloseTo(ends[2] + 18, 9);
  expect(texts(drawing).labels.map((label) => label.attributes.x)).toEqual(Array(6).fill(841 - 76));
});

test("a single name in a column above and below stands under its line end", () => {
  const { names, ends } = namesAndEnds([12]);
  expect(names[0]).toBeCloseTo(ends[0] + 18, 9);
});

test("names of lines that end together are 36 px apart, from the first one down", () => {
  const { names, ends } = namesAndEnds([12.03, 12.02, 12.01, 12, 9]);
  expect(names[0]).toBeCloseTo(ends[0] - 28, 9);
  names.slice(1, 4).forEach((name, index) => expect(name - names[index]).toBeCloseTo(36, 9));
});

test("names that would leave the drawing move up together and keep their distance", () => {
  const { drawing, names } = namesAndEnds([15, 9.03, 9.02, 9.01, 9], { height: 300, margins: { top: 50, bottom: 30 } });
  expect(Math.max(...names) + 15 + 3.3).toBeLessThanOrEqual(drawing.svg.attributes.height + 1e-9);
  names.slice(1).forEach((name, index) => expect(name - names[index]).toBeGreaterThanOrEqual(36 - 1e-9));
  expectReadable(drawing, 841, "names near the bottom");
});

test("a chart grows until a column of labels fits", () => {
  const names = ["Primeira", "Segunda", "Terceira", "Quarta", "Quinta"].map((order) => `${order} linha com um nome bem comprido`);
  const lines = names.map((name, index) => flatLine(name, 10 + index / 100, index));
  for (const placement of ["column", "columnAboveBelow"]) {
    const drawing = drawingOf(332, lines, { endLabels: { placement } }, { title: "Pequeno", compact: true });
    expect(drawing.svg.attributes.height).toBeGreaterThan(150);
    expectReadable(drawing, 332, `tall ${placement}`);
  }
});

test("a word wider than the space for names widens that space", () => {
  const drawing = drawingOf(332, [flatLine("Desindustrialização", 10, 0)], { endLabels: { placement: "column", gutter: 90 } });
  expect(texts(drawing).labels[0].text).toBe("Desindustrialização");
  expectReadable(drawing, 332, "wide word");
});

test("a column ties each name to its line with a connector or a sample of the line", () => {
  const lines = [flatLine("Hoje", 12, 0), { ...flatLine("Há 1 mês", 11, 1), dash: "8 4" }];
  const links = (keys) => {
    const { svg, right } = drawingOf(841, lines, { endLabels: { placement: "column", keys } });
    return svg.children.filter((item) => item.tag === "path" && Number(item.attributes.d.match(/L([\d.]+)/)[1]) > right);
  };
  expect(links(false).map((link) => link.attributes.stroke)).toEqual(["var(--d-neutral)", "var(--d-neutral)"]);
  expect(links(true).map((link) => [link.attributes.stroke, link.attributes["stroke-dasharray"]])).toEqual([
    ["var(--d-c1)", undefined],
    ["var(--d-c2)", "8 4"],
  ]);
});

test("the server writes the same labels as the browser", () => {
  const lines = [flatLine("Focus", 12, 0), flatLine("DI", 11, 1, 30)];
  const annotations = { endLabels: { placement: "atEnds" } };
  const html = firstSeriesDrawing({ title: "Histórico inventado", lines, annotations }, 1286).split('data-size="wide"')[1];
  const drawing = drawingOf(1286, lines, annotations, { dateDomain: undefined });
  const written = [...html.matchAll(/<text x="([^"]+)%"(?: dx="([^"]+)")?[^>]*paint-order[^>]*>([^<]+)</g)].map(([, share, dx, text]) => ({ share: Number(share), dx: Number(dx ?? 0), text }));
  const { left, right } = drawing;
  texts(drawing).labels.forEach((label) => {
    const { share, dx } = written.find((item) => item.text === label.text);
    expect(Math.abs(left + (share / 100) * (right - left) + dx - label.attributes.x)).toBeLessThan(0.2);
  });
});

test("a name over a level line stands at the approved distance from it, and so does the lowest one under its own", () => {
  const annotations = { endLabels: { placement: "aboveBelow" } };
  const chart = { measures: { height: 460, margins: { top: 50, right: 12, bottom: 75, left: 52 }, scaleValues: [0] } };
  const drawing = drawingOf(627, [flatLine("Alta", 14, 0), flatLine("Baixa", 8, 1)], annotations, chart);
  const heightOf = (index) => Number(/ ([\d.]+)L/.exec(drawing.svg.children.filter((item) => item.attributes.class === "ln").at(-1 - index).attributes.d)[1]);
  const [high, low] = [heightOf(0), heightOf(1)];
  expect(labelTop(drawing, "Alta") - high).toBeCloseTo(-28, 6);
  expect(labelTop(drawing, "Baixa") - low).toBeCloseTo(21, 6);
});

test("a name that fits beside the plot does not narrow it, and a longer one still gets its room", () => {
  const plotEnd = (name) => drawingOf(332, [flatLine(name, 14, 0)], { endLabels: { placement: "atEnds" } }, { measures: { margins: { right: 94 } } }).right;
  // Twelve letters of 6.6 px, 12 px from the plot, end 2.8 px before the drawing does.
  expect(plotEnd("(estimativa)")).toBe(332 - 94);
  expect(plotEnd("(estimativas)")).toBeCloseTo(332 - (12 + 13 * 6.6 + 2), 6);
});

test("the browser moves the names to the place where the approved page moves its own, and writes the position on the others", () => {
  const written = (placement) =>
    onTestPage(() => {
      const [name] = texts(drawingOf(841, [flatLine("Alta", 14, 0)], { endLabels: { placement } })).labels;
      const { x, y, transform } = svgElement(name).attributes;
      return { x: Number(x), y: Number(y), transform, place: name.attributes };
    });
  for (const placement of ["column", "atEnds"]) {
    const { place, ...element } = written(placement);
    expect(element).toEqual({ x: 0, y: 0, transform: `translate(${place.x} ${place.y})` });
  }
  for (const placement of ["aboveBelow", "columnAboveBelow"]) {
    const { place, ...element } = written(placement);
    expect(element).toEqual({ x: place.x, y: place.y, transform: undefined });
  }
});
