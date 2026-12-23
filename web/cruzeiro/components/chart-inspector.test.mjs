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
  expect(solid.children[0].attributes).toMatchObject({ stroke: "var(--d-c1)", "stroke-width": "2.8" });
  const dashed = sampleOf({ color: "var(--d-c2)", dash: "8 4" });
  expect(dashed.children[0].attributes).toMatchObject({ "stroke-width": "2", "stroke-dasharray": "8 4" });
  const plain = sampleOf({ color: "var(--d-c3)" });
  expect([plain.tag, plain.style.background]).toEqual(["i", "var(--d-c3)"]);
  expect(sampleOf({})).toBeUndefined();
});
