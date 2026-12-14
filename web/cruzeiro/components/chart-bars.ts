import type { Point } from "../domain/numbers";
import { number } from "../domain/numbers";
import { node, label, monthText, chartInspector } from "./chart-rendering";
import { niceScale, dateTickIndexes } from "./chart-axes";

/** Approved monthly change bars, ticks and element order. */
export function drawBars(plot: HTMLElement, key: string, points: Point[]) {
  const bars = points;
  const width = plot.clientWidth;
  const height = 230;
  const left = 44;
  const right = width - 10;
  const top = 14;
  const bottom = height - 28;
  const scale = niceScale(
    bars.map((row) => row[1]),
    { zero: true },
  );
  const limit = Math.max(...bars.map((row) => Math.abs(row[1])), scale.step);
  if (key === "selic_meta" && limit <= 1) {
    scale.step = 0.5;
    scale.digits = 2;
  }
  const cap = key === "selic_meta" && limit <= 1 ? 1 : Math.ceil(limit / scale.step) * scale.step;
  const reach = cap + scale.step / 2;
  const y = (value: number) => top + (1 - (value + reach) / (2 * reach)) * (bottom - top);
  const slot = (right - left) / bars.length;
  const svg = node("svg", { width, height, viewBox: "0 0 " + width + " " + height });
  const ticks = [];
  for (let value = -cap; value <= cap + scale.step / 100; value += scale.step) ticks.push(value);
  ticks.forEach((value) => {
    svg.append(node("line", { x1: left, x2: right, y1: y(value), y2: y(value), stroke: value === 0 ? "var(--d-axis)" : "var(--d-grid)" }));
    svg.append(label(left - 6, y(value) + 4, (value > 0 ? "+" : "") + number(value, scale.digits), { anchor: "end" }));
  });
  bars.forEach((row, index) => {
    const center = left + (index + 0.5) * slot;
    if (row[1] === 0) {
      svg.append(node("circle", { cx: center, cy: y(0), r: 1.5, fill: "var(--d-neutral)" }));
      return;
    }
    svg.append(
      node("rect", {
        x: left + index * slot + 1,
        y: Math.min(y(row[1]), y(0)),
        width: Math.max(2, slot - 2),
        height: Math.abs(y(row[1]) - y(0)),
        fill: row[1] > 0 ? "var(--d-bar-up)" : "var(--d-bar-down)",
        rx: 2,
      }),
    );
  });
  dateTickIndexes(
    bars.map((row) => row[0]),
    right - left,
  ).forEach((index) => {
    svg.append(label(left + (index + 0.5) * slot, height - 6, monthText(bars[index][0]), { anchor: index === 0 ? "start" : index === bars.length - 1 ? "end" : "middle" }));
  });
  plot.replaceChildren(svg);
  chartInspector(plot, svg, {
    width,
    left,
    right,
    top,
    bottom,
    x: (index) => left + (index + 0.5) * slot,
    count: bars.length,
    name: "Mudanças mensais",
    describe: (index) => "<b>" + monthText(bars[index][0]) + "</b><span>" + number(bars[index][1]) + "</span>",
  });
}
