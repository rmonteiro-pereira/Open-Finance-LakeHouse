import { expect, test } from "bun:test";
import { onTestPage, PageElement } from "../test-support/page-elements.mjs";
import { drawSeriesChart } from "./chart-rendering";
import { chartSettings } from "./chart-settings";

const line = {
  key: "taxa",
  name: "Prefixada",
  unit: "percent",
  points: [
    ["2027-01-01", 13],
    ["2029-01-01", 12],
    ["2031-01-01", 14],
  ],
};
const dots = line.points.map(([date, value]) => ({ key: date, date, value, name: `Prefixada ${date.slice(0, 4)}` }));

function draw(plot, chosenDot, onChooseDot, looks = {}) {
  drawSeriesChart(plot, chartSettings({ title: "Taxas", lines: [{ ...line, dots, ...looks }], annotations: { chosenDot } }), { onChooseDot });
  const [svg, tip] = plot.children;
  return { svg, tip, options: svg.querySelectorAll("[data-dot]") };
}

function newPlot() {
  return new PageElement("div", 400);
}

function press(option, key) {
  option.listeners.keydown({ key, preventDefault() {}, stopPropagation() {} });
}

function chartTest(name, run) {
  test(name, () => onTestPage(run, 390));
}

chartTest("the dots are one named group of options, and the chosen one is the tab stop", () => {
  const plot = newPlot();
  const { svg, options } = draw(plot, "2029-01-01", () => {});
  expect(svg.attributes.role).toBe("radiogroup");
  expect(svg.attributes["aria-label"]).toBe("Prefixada. Use as setas para percorrer os pontos e Enter para escolher um.");
  expect(options.map((option) => option.attributes.role)).toEqual(["radio", "radio", "radio"]);
  expect(options.map((option) => option.attributes["aria-checked"])).toEqual(["false", "true", "false"]);
  expect(options.map((option) => option.attributes.tabindex)).toEqual(["-1", "0", "-1"]);
  expect(plot.tabIndex).toBe(-1);
  expect(plot.attributes.role).toBeUndefined();
});

chartTest("a dot announces its date, value, earlier value and details", () => {
  const announced = (looks) => draw(newPlot(), undefined, () => {}, looks).options.map((option) => option.attributes["aria-label"]);
  expect(announced({ dots: [{ ...dots[0], earlier: 12.5 }] })).toEqual(["01/01/2027, Prefixada 2027: 13,00%, Antes: 12,50%"]);
  const bond = { ...dots[0], name: "Título A", details: ["Venda: 13,00%", "Preço: R$ 900,00"], earlier: 12.5 };
  expect(announced({ hideStroke: true, dots: [bond] })).toEqual(["Título A, 01/01/2027, Venda: 13,00%, Preço: R$ 900,00, Antes: 12,50%"]);
});

chartTest("arrows move between dots and show their values, and Enter or space chooses", () => {
  const chosen = [];
  const { tip, options } = draw(newPlot(), "2029-01-01", (key) => chosen.push(key));
  press(options[1], "ArrowRight");
  expect(document.activeElement).toBe(options[2]);
  expect(options.map((option) => option.attributes.tabindex)).toEqual(["-1", "-1", "0"]);
  expect(tip.children.map((part) => part.textContent)).toEqual(["01/01/2031", "Prefixada 2031: 14,00%"]);
  press(options[2], "ArrowDown");
  expect(document.activeElement).toBe(options[2]);
  press(options[2], "ArrowUp");
  expect(document.activeElement).toBe(options[1]);
  press(options[1], "ArrowDown");
  press(options[2], "ArrowLeft");
  expect(document.activeElement).toBe(options[1]);
  expect(chosen).toEqual([]);
  press(options[1], "Enter");
  press(options[1], "Home");
  press(options[0], " ");
  expect(chosen).toEqual(["2029-01-01", "2027-01-01"]);
});

chartTest("a click near a dot chooses it, and a click far from every dot chooses none", () => {
  const chosen = [];
  const { svg, options } = draw(newPlot(), undefined, (key) => chosen.push(key));
  const { cx, cy } = options[1].attributes;
  svg.listeners.click({ target: svg, clientX: Number(cx) + 15, clientY: Number(cy) - 10 });
  svg.listeners.click({ target: options[0], clientX: 0, clientY: 0 });
  svg.listeners.click({ target: svg, clientX: Number(cx), clientY: Number(cy) - 60 });
  expect(chosen).toEqual(["2029-01-01", "2027-01-01"]);
});

chartTest("a click is read at the scale of the drawing, which may shrink with its plot or keep its size", () => {
  const chosenBy = (shareOfPlace, keepsScale) => {
    const chosen = [];
    const plot = newPlot();
    drawSeriesChart(plot, chartSettings({ title: "Taxas", lines: [{ ...line, dots }], measures: { keepsScale } }), { onChooseDot: (key) => chosen.push(key) });
    const [svg] = plot.children;
    const { cx, cy } = svg.querySelectorAll("[data-dot]")[1].attributes;
    // The page gives the drawing half of its width.
    svg.getBoundingClientRect = () => ({ left: 0, top: 0, width: svg.attributes.width / 2 });
    svg.listeners.click({ target: svg, clientX: cx * shareOfPlace, clientY: cy * shareOfPlace });
    return chosen;
  };
  expect(chosenBy(0.5, false)).toEqual(["2029-01-01"]);
  expect(chosenBy(1, true)).toEqual(["2029-01-01"]);
  expect(chosenBy(0.5, true)).toEqual([]);
});

chartTest("the focus stays on the same dot when the chart is drawn again", () => {
  const plot = newPlot();
  draw(plot, "2027-01-01", () => {}).options[2].focus();
  const { options } = draw(plot, "2031-01-01", () => {});
  expect(document.activeElement).toBe(options[2]);
});

chartTest("a new drawing does not take the focus from the rest of the page", () => {
  const plot = newPlot();
  draw(plot, undefined, () => {});
  const elsewhere = new PageElement();
  document.activeElement = elsewhere;
  draw(plot, undefined, () => {});
  expect(document.activeElement).toBe(elsewhere);
});

chartTest("dots without a choice are not options", () => {
  const { svg, options } = draw(newPlot());
  expect(options.map((option) => option.attributes.role)).toEqual([undefined, undefined, undefined]);
  expect(svg.attributes.role).toBe("img");
});

chartTest("the page is told which dot is read, and when nobody reads one", () => {
  const plot = newPlot();
  const pointed = [];
  drawSeriesChart(plot, chartSettings({ title: "Taxas", lines: [{ ...line, dots }] }), { onPointDot: (key) => pointed.push(key) });
  plot.onfocus();
  plot.onkeydown({ key: "Home", preventDefault() {} });
  plot.onblur();
  expect(pointed).toEqual(["2031-01-01", "2027-01-01", null]);
});
