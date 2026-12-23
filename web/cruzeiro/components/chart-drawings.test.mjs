import { expect, test } from "bun:test";
import { createHash } from "node:crypto";
import { drawBars } from "./chart-bars";
import { drawSeriesChart } from "./chart-rendering";
import { chartSettings } from "./chart-settings";
import { drawComparison, drawComparisonRisk } from "./comparison-chart";
import { firstSeriesDrawing } from "./first-drawing";
import { onTestPage, PageElement } from "../test-support/page-elements.mjs";

function written({ tag, attributes, style, className, hidden, textContent, children }) {
  return [tag, attributes, style, className, hidden, textContent, children.map(written)];
}

/** The gradient of a band is numbered per page, so its number says nothing about the drawing. */
function drawn(width, draw) {
  const page = onTestPage(
    () => {
      const plot = new PageElement("div", width);
      draw(plot);
      plot.onfocus();
      return written(plot);
    },
    width < 500 ? 390 : 1440,
  );
  return JSON.stringify(page).replaceAll(/band-\d+/g, "band");
}

const months = Array.from({ length: 30 }, (_, index) => new Date(Date.UTC(2024, index, 1)).toISOString().slice(0, 10));
const wave = (middle, height) => months.map((date, index) => [date, Number((middle + height * Math.sin(index / 3)).toFixed(4))]);
const rate = { key: "taxa", name: "Taxa inventada", unit: "percent", points: wave(10, 3) };
const inflation = { key: "ipca_12m", name: "Inflação inventada", unit: "percent", points: wave(4, 1.5) };
const steps = { key: "selic_meta", name: "Meta inventada", unit: "percent", stepped: true, points: wave(12, 2) };
const price = { key: "preco", name: "Preço inventado", unit: "brl", points: wave(900, 40) };
const flow = { key: "vendas", name: "Vendas inventadas com nome comprido", unit: "brl", endLabel: "Vendas do ano", endLabelAtPoint: true, points: wave(4e6, 1e6).slice(0, 20) };
const change = { date: months[8], value: 11, title: "Começo da alta", detail: "" };
const compared = [
  { key: "a", name: "Série A", color: "var(--d-c1)", points: wave(110, 8) },
  { key: "b", name: "Série B", color: "var(--d-c2)", points: wave(95, 12) },
];
const risks = [
  { ...compared[0], total: 12, volatility: 8 },
  { ...compared[1], total: 11.5, volatility: 8.2 },
  { ...compared[1], key: "c", name: "Série C", total: -4, volatility: 15 },
];

const seriesCharts = {
  history: { title: "Histórico inventado", lines: [rate] },
  "history with marks": { title: "Histórico inventado", lines: [rate, inflation], marks: [change, { ...change, date: months[20], value: 9 }] },
  steps: { title: "Histórico inventado", lines: [steps] },
  band: { title: "Meta e inflação", lines: [steps, inflation], band: true },
  compact: { title: "Pequeno", lines: [price], compact: true },
  "calendar axis": { title: "Taxa", lines: [rate], dateAxis: "calendar" },
  "yearly axis": { title: "Curva", lines: [rate], dateAxis: "years" },
  "currency with end labels at the points": {
    title: "Fluxos",
    lines: [{ ...flow, points: wave(3e6, 2e6) }, flow],
    currencyAxis: true,
    trimAxisDecimals: true,
    valueScale: 1e6,
    valueSuffix: "mi",
    dateDomain: [months[0], "2026-09-01"],
    endLabelGap: 54,
    unavailableLabel: "sem venda",
  },
};

function drawings() {
  const all = {};
  for (const width of [332, 841]) {
    for (const [name, chart] of Object.entries(seriesCharts)) all[`${name} ${width}`] = drawn(width, (plot) => drawSeriesChart(plot, chartSettings(chart)));
    all[`bars ${width}`] = drawn(width, (plot) => drawBars(plot, "taxa", wave(0, 2)));
    all[`risk ${width}`] = drawn(width, (plot) => drawComparisonRisk(plot, risks));
    for (const mode of ["Base 100", "Variação %"]) all[`comparison ${mode} ${width}`] = drawn(width, (plot) => drawComparison(plot, compared, mode, "b"));
  }
  for (const name of ["history", "history with marks", "steps", "yearly axis"]) all[`first drawing of ${name}`] = firstSeriesDrawing(seriesCharts[name], 841);
  return all;
}

/** Fingerprints of the approved drawings. A chart that asks for none of the optional marks must keep its fingerprint. */
const approved = {
  "band 332": "a5ff44b6a1b6e1f6",
  "band 841": "13654dd9d5373e0e",
  "bars 332": "608b92cdf9a7bcd6",
  "bars 841": "4e7fe316b73e4702",
  "calendar axis 332": "dfca61f1a32b50f5",
  "calendar axis 841": "b95f88c5010c6b51",
  "compact 332": "53ac18157f26c6fc",
  "compact 841": "1e18bc05a83314a5",
  "comparison Base 100 332": "033eb58a947c9d73",
  "comparison Base 100 841": "38a62f0f662cb88b",
  "comparison Variação % 332": "ddeca2bb3653fb72",
  "comparison Variação % 841": "5b6b9e13794e6ce4",
  "currency with end labels at the points 332": "29e79e866b274b4e",
  "currency with end labels at the points 841": "1df76bc2b8b69e30",
  "first drawing of history": "dd0e9a85df394473",
  "first drawing of history with marks": "aeffc283dddc0f64",
  "first drawing of steps": "f85ac598d04efb22",
  "first drawing of yearly axis": "5af287cba9168407",
  "history 332": "61c4f875b5dd1339",
  "history 841": "f9bb6e8052147f8c",
  "history with marks 332": "ef1a69bc6d2c1aa8",
  "history with marks 841": "7686a8d9887d7499",
  "risk 332": "5e9df3568de19ed6",
  "risk 841": "21444d2bc8066258",
  "steps 332": "684a3b4c42cbd37b",
  "steps 841": "2feefea423d687e7",
  "yearly axis 332": "d663670bdfaa7b78",
  "yearly axis 841": "d2fe3f9dbd072773",
};

test("charts without optional marks keep their approved drawing", () => {
  const fingerprints = Object.fromEntries(Object.entries(drawings()).map(([name, drawing]) => [name, createHash("sha256").update(drawing).digest("hex").slice(0, 16)]));
  expect(fingerprints).toEqual(approved);
});
