import type { Point } from "../domain/numbers";
import { number, signedPoints } from "../domain/numbers";
import { label, node, svgElement } from "./chart-elements";
import { chartInspector } from "./chart-inspector";
import { monthText, scaling, windowKind } from "./chart-rendering";
import { datePosition, niceScale, dateTickIndexes } from "./chart-axes";
import { CHANGE_BARS_HEIGHT, windowMeasures, type ChangeBarsSettings, type WindowKind } from "./chart-settings";
import { labelShape, shape, type Shape } from "./chart-shapes";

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
    top,
    bottom,
    x: (index) => left + (index + 0.5) * slot,
    count: bars.length,
    name: "Mudanças mensais",
    describe: (index) => [{ text: monthText(bars[index][0]), strong: true }, { text: number(bars[index][1]) }],
  });
}

/** One change with the middle of its bar and the end that is away from zero. */
type ChangeBar = { x: number; y: number; value: number };

/**
 * The baseline of each change, beyond the end of its bar and of the bars beside it.
 * A text that would touch an earlier one moves further away from zero.
 */
function changeTextPositions(bars: ChangeBar[], barWidth: number): number[] {
  const placed: { x: number; y: number; halfWidth: number }[] = [];
  bars.forEach(({ x, value }) => {
    const halfWidth = signedPoints(value).length * 3.1 + 3;
    const besideEnds = bars.filter((other) => Math.abs(other.x - x) < halfWidth + barWidth / 2).map((other) => other.y);
    const rises = value > 0;
    let y = rises ? Math.min(...besideEnds) - 8 : Math.max(...besideEnds) + 14;
    while (placed.some((other) => Math.abs(other.x - x) < other.halfWidth + halfWidth && Math.abs(other.y - y) < 15)) y += rises ? -16 : 16;
    placed.push({ x, y, halfWidth });
  });
  return placed.map(({ y }) => y);
}

/** The bar of one change, its text, and a thin line between them when the text had to move away. */
function drawChange(svg: Shape, { x, y, value }: ChangeBar, { barWidth, zeroY, textY }: { barWidth: number; zeroY: number; textY: number }) {
  svg.children.push(shape("rect", { x: x - barWidth / 2, y: Math.min(zeroY, y), width: barWidth, height: Math.max(1, Math.abs(y - zeroY)), rx: 1, fill: "var(--d-c1)" }));
  if (Math.abs(textY - y) > 19) {
    const lineEnd = textY + (value > 0 ? 3 : -10);
    svg.children.push(shape("line", { x1: x, x2: x, y1: y, y2: lineEnd, stroke: "var(--d-neutral)", "stroke-width": 0.7 }));
  }
  svg.children.push(labelShape(x, textY, signedPoints(value), { size: 10, anchor: "middle", strong: true, halo: true }));
}

/** Describe the change bars at one width. The drawing grows when texts need more rows. */
export function changeBarsDrawing(width: number, { changes, dateDomain, measures, phoneMeasures, title, subtitle }: ChangeBarsSettings, kind: WindowKind): Shape {
  const { margins = {} } = windowMeasures({ history: false, measures, phoneMeasures }, kind);
  const left = margins.left ?? 44;
  const right = width - (margins.right ?? 16);
  const xDate = datePosition(dateDomain, { left, right });
  const values = changes.map((change) => change[1]);
  const highest = Math.max(0, ...values);
  const lowest = Math.min(0, ...values);
  const heightOf = (value: number) => 65 + ((highest - value) / (highest - lowest || 1)) * 95;
  const bars = changes.map(([date, value]) => ({ x: xDate(date), y: heightOf(value), value }));
  const spaces = bars.slice(1).map((bar, index) => bar.x - bars[index].x);
  const barWidth = Math.max(2, Math.min(18, Math.min(...spaces) * 0.65));
  const textPositions = changeTextPositions(bars, barWidth);
  // The title takes the first rows, so the bars move down when their highest text would reach it.
  const shift = Math.max(0, 52 - Math.min(...textPositions));
  const height = Math.max(CHANGE_BARS_HEIGHT, Math.max(...textPositions) + shift + 20);
  const spoken = changes.map(([date, value]) => `${monthText(date)}: ${signedPoints(value)}`).join(", ");
  const svg = shape("svg", { width, height, ...scaling(width, height, measures?.keepsScale), role: "img", "aria-label": `${title}, ${subtitle}. ${spoken}` });
  svg.children.push(labelShape(left, 15, title, { strong: true, halo: true }));
  svg.children.push(labelShape(left, 31, subtitle));
  const zeroY = heightOf(0) + shift;
  svg.children.push(shape("line", { x1: left, x2: right, y1: zeroY, y2: zeroY, stroke: "var(--d-axis)" }));
  bars.forEach((bar, index) => drawChange(svg, { ...bar, y: bar.y + shift }, { barWidth, zeroY, textY: textPositions[index] + shift }));
  return svg;
}

/** Draw the change bars at the plot's own width. */
export function drawChangeBars(plot: HTMLElement, settings: ChangeBarsSettings) {
  plot.replaceChildren(svgElement(changeBarsDrawing(plot.clientWidth, settings, windowKind(window.innerWidth))));
}
