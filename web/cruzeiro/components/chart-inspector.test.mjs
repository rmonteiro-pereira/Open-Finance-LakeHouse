import { expect, test } from "bun:test";
import { onTestPage, PageElement } from "../test-support/page-elements.mjs";
import { chartInspector } from "./chart-inspector";

/** The sample beside one text of the tooltip. */
function sampleOf(part) {
  return onTestPage(() => {
    const plot = new PageElement("div", 400);
    const config = { width: 400, top: 0, bottom: 100, x: () => 200, count: 1, name: "Taxas", describe: () => [{ text: "Taxa: 13,00%", ...part }] };
    chartInspector(plot, new PageElement("svg", 400), config);
    plot.onfocus();
    const [tip] = plot.children;
    return tip.children[0].children[0];
  });
}

test("a readout that says which value belongs to a place is asked, and the nearest value is shown otherwise", () => {
  const shownAt = (clientX, stopAt) =>
    onTestPage(() => {
      const plot = new PageElement("div", 400);
      const svg = new PageElement("svg", 400);
      const config = { width: 400, top: 0, bottom: 100, x: (index) => [100, 210][index], count: 2, name: "Taxas", describe: (index) => [{ text: `Valor ${index}` }], stopAt };
      chartInspector(plot, svg, config);
      svg.listeners.pointermove({ clientX, clientY: 0 });
      return plot.children[0].children[0].textContent;
    });
  expect(shownAt(190)).toBe("Valor 1");
  expect(shownAt(190, (x) => (x < 200 ? 0 : 1))).toBe("Valor 0");
});

test("a line with its own width or dash shows a sample of itself, and the others a dot", () => {
  const solid = sampleOf({ color: "var(--d-c1)", width: 2.8 });
  expect(solid.tag).toBe("svg");
  // The name under which the interest rate pages keep a sample on the line of its text. Without it the rule for drawings gives it a line of its own.
  expect(solid.attributes.class).toBe("line-swatch");
  expect(solid.children[0].attributes).toMatchObject({ stroke: "var(--d-c1)", "stroke-width": "2.8" });
  const dashed = sampleOf({ color: "var(--d-c2)", dash: "8 4" });
  expect(dashed.children[0].attributes).toMatchObject({ "stroke-width": "2", "stroke-dasharray": "8 4" });
  const plain = sampleOf({ color: "var(--d-c3)" });
  expect([plain.tag, plain.style.background]).toEqual(["i", "var(--d-c3)"]);
  expect(sampleOf({})).toBeUndefined();
});

/** Where the tooltip stands while a value at `x` is read, on a plot 400 px wide. The tooltip of a test page is 80 px wide. */
function tooltipPlace(x, config = {}, plotWidth = 400) {
  return onTestPage(() => {
    const plot = new PageElement("div", plotWidth);
    chartInspector(plot, new PageElement("svg", plotWidth), { width: 400, top: 0, bottom: 100, x: () => x, count: 1, name: "Taxas", describe: () => [{ text: "13,00%" }], ...config });
    plot.onfocus();
    const { top, bottom, left } = plot.children[0].style;
    return { top, bottom, left };
  });
}

test("a tooltip at the top leaves the foot of the chart free and stands on the side of the pointer that has room", () => {
  const placeAtTop = (x, plotWidth) => tooltipPlace(x, { tooltipAtTop: true }, plotWidth);
  expect(placeAtTop(100)).toEqual({ top: "2px", bottom: "auto", left: "114px" });
  expect(placeAtTop(306).left).toBe("320px");
  expect(placeAtTop(307).left).toBe("213px");
  // Without room on either side it stays inside the plot, which may be narrower than the drawing.
  expect(placeAtTop(200, 100).left).toBe("0px");
});

test("every other chart leaves the height of its tooltip to the style sheet and keeps it right of the pointer", () => {
  expect(tooltipPlace(100)).toEqual({ top: undefined, bottom: undefined, left: "112px" });
  expect(tooltipPlace(307).left).toBe("319px");
  expect(tooltipPlace(390).left).toBe("320px");
});

test("the line under the pointer lies under the drawing where the chart asks, and over it on every other one", () => {
  const drawingWith = (config) =>
    onTestPage(() => {
      const svg = new PageElement("svg", 400);
      svg.append(new PageElement("circle"));
      chartInspector(new PageElement("div", 400), svg, { width: 400, top: 0, bottom: 100, x: () => 200, count: 1, name: "Taxas", describe: () => [], ...config });
      return svg.children.map(({ tag }) => tag);
    });
  expect(drawingWith({ pointerLineUnder: true })).toEqual(["line", "circle"]);
  expect(drawingWith({})).toEqual(["circle", "line"]);
});

test("the pointer finds a dot in both directions, in the units of the drawing", () => {
  const dots = [
    { x: 100, y: 50 },
    { x: 100, y: 100 },
  ];
  const shownAt = (clientY, config) =>
    onTestPage(() => {
      const plot = new PageElement("div", 400);
      const svg = new PageElement("svg", 200);
      chartInspector(plot, svg, { width: 400, top: 0, bottom: 100, x: () => 100, count: 2, dots, name: "Taxas", describe: (index) => [{ text: `Valor ${index}` }], ...config });
      svg.listeners.pointermove({ clientX: 50, clientY });
      return plot.children[0].children[0].textContent;
    });
  expect(shownAt(50, { keepsScale: true })).toBe("Valor 0");
  expect(shownAt(50, {})).toBe("Valor 1");
});

test("the pointer is read in the units of a drawing that keeps its scale, and in those of one that shrinks with its plot", () => {
  const shownAt = (clientX, config) =>
    onTestPage(() => {
      const plot = new PageElement("div", 400);
      // The page shows the drawing of 400 units on 200 px.
      const svg = new PageElement("svg", 200);
      chartInspector(plot, svg, { width: 400, top: 0, bottom: 100, x: (index) => [100, 200][index], count: 2, name: "Taxas", describe: (index) => [{ text: `Valor ${index}` }], ...config });
      svg.listeners.pointermove({ clientX, clientY: 0 });
      return plot.children[0].children[0].textContent;
    });
  expect(shownAt(100, { keepsScale: true })).toBe("Valor 0");
  expect(shownAt(100, {})).toBe("Valor 1");
});
